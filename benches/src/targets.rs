//! Latency targets (`benches/targets.kdl`) and how measurements meet them.
//!
//! ```kdl
//! target "list.page" tier="standard" p95-ms=20 gate=#false owner="rn-xzr"
//! ```
//!
//! A target without `p95-ms` is measured first and set later. A gated target
//! that misses (or cannot run) fails the run; an ungated miss prints
//! `MISS (owner rn-…)` and does not.

use kdl::KdlDocument;
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq)]
pub struct Target {
    pub scenario: String,
    pub tier: String,
    pub p95_ms: Option<f64>,
    pub gate: bool,
    pub owner: String,
}

pub fn parse(text: &str) -> Result<Vec<Target>, String> {
    let doc: KdlDocument = text.parse().map_err(|e| format!("targets.kdl: {e}"))?;
    let mut out = Vec::new();
    for node in doc.nodes() {
        if node.name().value() != "target" {
            return Err(format!(
                "targets.kdl: unknown node `{}`",
                node.name().value()
            ));
        }
        let scenario = node
            .entries()
            .iter()
            .find(|e| e.name().is_none())
            .and_then(|e| e.value().as_string())
            .ok_or("targets.kdl: target needs a scenario name")?
            .to_string();
        let prop = |key: &str| node.entry(key).map(|e| e.value().clone());
        let tier = prop("tier")
            .and_then(|v| v.as_string().map(str::to_string))
            .ok_or_else(|| format!("target {scenario}: missing tier"))?;
        let p95_ms =
            prop("p95-ms").and_then(|v| v.as_integer().map(|i| i as f64).or_else(|| v.as_float()));
        let gate = prop("gate").and_then(|v| v.as_bool()).unwrap_or(false);
        let owner = prop("owner")
            .and_then(|v| v.as_string().map(str::to_string))
            .ok_or_else(|| format!("target {scenario}: missing owner"))?;
        out.push(Target {
            scenario,
            tier,
            p95_ms,
            gate,
            owner,
        });
    }
    Ok(out)
}

/// What one scenario produced at one tier.
#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    Measured {
        p50_ms: f64,
        p95_ms: f64,
        runs: usize,
    },
    /// Today's binary cannot run it (missing command, error exit).
    Unsupported(String),
    /// A run exceeded the per-run timeout and was killed.
    TimedOut { after_ms: f64 },
}

#[derive(Debug, Default)]
pub struct Evaluation {
    /// One line per target at this tier, for the console.
    pub lines: Vec<String>,
    pub gated_failures: usize,
    pub ungated_misses: usize,
}

impl Evaluation {
    pub fn passed(&self) -> bool {
        self.gated_failures == 0
    }
}

/// Compare outcomes with every target at `tier`.
pub fn evaluate(
    targets: &[Target],
    outcomes: &BTreeMap<String, Outcome>,
    tier: &str,
) -> Evaluation {
    let mut eval = Evaluation::default();
    for target in targets.iter().filter(|t| t.tier == tier) {
        let gate = if target.gate { "gated" } else { "ungated" };
        let line = match (outcomes.get(&target.scenario), target.p95_ms) {
            (None, _) => {
                if target.gate {
                    eval.gated_failures += 1;
                    format!(
                        "FAIL {} not run (gated, owner {})",
                        target.scenario, target.owner
                    )
                } else {
                    format!("SKIP {} not run (owner {})", target.scenario, target.owner)
                }
            }
            (Some(Outcome::Unsupported(why)), _) => {
                if target.gate {
                    eval.gated_failures += 1;
                    format!(
                        "FAIL {} unsupported: {why} (gated, owner {})",
                        target.scenario, target.owner
                    )
                } else {
                    format!(
                        "SKIP {} unsupported: {why} (owner {})",
                        target.scenario, target.owner
                    )
                }
            }
            (Some(Outcome::TimedOut { after_ms }), _) => {
                if target.gate {
                    eval.gated_failures += 1;
                    format!(
                        "FAIL {} timed out after {after_ms:.0}ms (gated, owner {})",
                        target.scenario, target.owner
                    )
                } else {
                    eval.ungated_misses += 1;
                    format!(
                        "MISS (owner {}) {} timed out after {after_ms:.0}ms",
                        target.owner, target.scenario
                    )
                }
            }
            (Some(Outcome::Measured { p95_ms, .. }), None) => format!(
                "MEASURED {} p95={p95_ms:.1}ms, no target yet (owner {})",
                target.scenario, target.owner
            ),
            (Some(Outcome::Measured { p95_ms, .. }), Some(limit)) if *p95_ms <= limit => format!(
                "ok {} p95={p95_ms:.1}ms <= {limit}ms ({gate})",
                target.scenario
            ),
            (Some(Outcome::Measured { p95_ms, .. }), Some(limit)) => {
                if target.gate {
                    eval.gated_failures += 1;
                    format!(
                        "FAIL {} p95={p95_ms:.1}ms > {limit}ms (gated, owner {})",
                        target.scenario, target.owner
                    )
                } else {
                    eval.ungated_misses += 1;
                    format!(
                        "MISS (owner {}) {} p95={p95_ms:.1}ms > {limit}ms",
                        target.owner, target.scenario
                    )
                }
            }
        };
        eval.lines.push(line);
    }
    eval
}

#[cfg(test)]
mod tests {
    use super::*;

    const TARGETS: &str = r#"
target "list.page" tier="standard" p95-ms=20 gate=#true owner="rn-xzr"
target "show.one" tier="standard" p95-ms=20 gate=#false owner="rn-xzr"
target "pull.100" tier="standard" gate=#false owner="rn-esd"
"#;

    fn measured(p95: f64) -> Outcome {
        Outcome::Measured {
            p50_ms: p95 / 2.0,
            p95_ms: p95,
            runs: 30,
        }
    }

    #[test]
    fn parses_targets() {
        let targets = parse(TARGETS).unwrap();
        assert_eq!(targets.len(), 3);
        assert_eq!(targets[0].p95_ms, Some(20.0));
        assert!(targets[0].gate);
        assert_eq!(targets[2].p95_ms, None);
        assert_eq!(targets[2].owner, "rn-esd");
    }

    #[test]
    fn bench_runner_fails_on_gated_miss() {
        let targets = parse(TARGETS).unwrap();
        let outcomes = BTreeMap::from([
            ("list.page".to_string(), measured(25.0)),
            ("show.one".to_string(), measured(5.0)),
        ]);
        let eval = evaluate(&targets, &outcomes, "standard");
        assert!(!eval.passed());
        assert_eq!(eval.gated_failures, 1);
        assert!(
            eval.lines[0].starts_with("FAIL list.page"),
            "{:?}",
            eval.lines
        );

        // A gated target that cannot run fails too.
        let outcomes = BTreeMap::from([(
            "list.page".to_string(),
            Outcome::Unsupported("exit 2".into()),
        )]);
        assert!(!evaluate(&targets, &outcomes, "standard").passed());
    }

    #[test]
    fn bench_runner_reports_ungated_miss() {
        let targets = parse(TARGETS).unwrap();
        let outcomes = BTreeMap::from([
            ("list.page".to_string(), measured(10.0)),
            ("show.one".to_string(), measured(30.0)),
            ("pull.100".to_string(), measured(80.0)),
        ]);
        let eval = evaluate(&targets, &outcomes, "standard");
        assert!(eval.passed(), "{:?}", eval.lines);
        assert_eq!(eval.ungated_misses, 1);
        assert!(
            eval.lines
                .iter()
                .any(|l| l.starts_with("MISS (owner rn-xzr) show.one")),
            "{:?}",
            eval.lines
        );
        assert!(eval
            .lines
            .iter()
            .any(|l| l.starts_with("MEASURED pull.100")));
    }

    #[test]
    fn repo_targets_file_parses_and_names_every_scenario() {
        let text = include_str!("../targets.kdl");
        let targets = parse(text).unwrap();
        for target in &targets {
            assert!(
                crate::scenarios::NAMES.contains(&target.scenario.as_str()),
                "unknown scenario {}",
                target.scenario
            );
            assert!(
                crate::fixture::Tier::parse(&target.tier).is_some(),
                "{target:?}"
            );
        }
    }
}
