//! Replica fuzz scaffold.
//!
//! Each trial makes a random set of changes, delivers them to several replicas
//! in different orders, and compares the bytes every replica ends with. A
//! failure whose signature matches a known engine bug (rn-c3w bugs 1-3) is
//! reported and counted; any other failure fails the test.
//!
//! The model here is a toy (a set of comments plus one last-writer-wins field)
//! that lands the shape: seeding, budget, trial loop and classifier. rn-zzo
//! replaces it with an engine-backed model; the harness stays.
//!
//! Environment:
//! - `RUNES_FUZZ_SEED`: base seed (decimal or 0x-hex); printed on every run.
//! - `RUNES_FUZZ_TRIALS`: trial count (default 2000).
//! - `RUNES_FUZZ_BUDGET_SECS`: wall-clock budget (default 60, never more).

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

// --- deterministic RNG ---------------------------------------------------

/// SplitMix64: small, seedable, good enough to pick orders and edits.
#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }
    fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            items.swap(i, self.below(i + 1));
        }
    }
}

// --- failures and the known-bug classifier -------------------------------

/// What went wrong in one trial, in terms the classifier can match.
#[derive(Clone, Debug, PartialEq, Eq)]
enum FailureKind {
    /// Replicas with the same changes hold different bytes.
    Divergence,
    /// A replica shows conflict markers in text that was recorded as resolved.
    MarkersAfterResolution,
    /// The engine reports a cycle conflict.
    CycleConflict,
    /// The model or engine errored.
    Error,
}

#[derive(Clone, Debug)]
struct Failure {
    kind: FailureKind,
    /// A prose conflict was resolved and recorded earlier in the trial.
    after_prose_resolution: bool,
    detail: String,
}

struct KnownBug {
    id: &'static str,
    summary: &'static str,
    matches: fn(&Failure) -> bool,
}

/// rn-c3w: three pijul-core bugs after a recorded prose resolution. Each
/// matches only failures that follow such a resolution; the same symptom
/// without one is unknown and fails.
const KNOWN_BUGS: &[KnownBug] = &[
    KnownBug {
        id: "rn-c3w/1",
        summary: "recorded resolution comes back with conflict markers",
        matches: |f| f.after_prose_resolution && f.kind == FailureKind::MarkersAfterResolution,
    },
    KnownBug {
        id: "rn-c3w/2",
        summary: "same changes, different bytes by pull order",
        matches: |f| f.after_prose_resolution && f.kind == FailureKind::Divergence,
    },
    KnownBug {
        id: "rn-c3w/3",
        summary: "recorded resolution comes back as a cycle conflict",
        matches: |f| f.after_prose_resolution && f.kind == FailureKind::CycleConflict,
    },
];

fn classify(failure: &Failure) -> Option<&'static KnownBug> {
    KNOWN_BUGS.iter().find(|bug| (bug.matches)(failure))
}

// --- the model -----------------------------------------------------------

/// One replicated document under test.
trait Model {
    type Change: Clone;
    /// The changes of one trial, all made from a common base.
    fn changes(&self, rng: &mut Rng) -> Vec<Self::Change>;
    /// Bytes a replica ends with after applying `changes` in this order.
    fn replay(&self, changes: &[Self::Change]) -> Result<Vec<u8>, Failure>;
    /// Whether this trial's changes include a recorded prose resolution.
    fn has_prose_resolution(&self, changes: &[Self::Change]) -> bool;
}

/// Toy change: add a comment, or set a last-writer-wins field. Order is
/// derived from content, so every delivery order converges.
#[derive(Clone, Debug)]
enum ToyChange {
    Comment {
        stamp: u64,
        text: String,
    },
    SetStatus {
        stamp: u64,
        value: String,
    },
    /// Stands in for a recorded prose resolution (no effect in the toy).
    ResolveProse,
}

#[derive(Default)]
struct ToyModel {
    /// Corrupts the output of delivery orders that start with a comment,
    /// to exercise the classifier: (symptom, after a prose resolution).
    fault: Option<(FailureKind, bool)>,
}

impl Model for ToyModel {
    type Change = ToyChange;

    fn changes(&self, rng: &mut Rng) -> Vec<ToyChange> {
        let n = 2 + rng.below(6);
        let mut out = Vec::new();
        for i in 0..n {
            let stamp = rng.next_u64() % 1000;
            out.push(if rng.below(3) == 0 {
                ToyChange::SetStatus {
                    stamp,
                    value: ["todo", "wip", "closed"][rng.below(3)].to_string(),
                }
            } else {
                ToyChange::Comment {
                    stamp,
                    text: format!("comment {i}"),
                }
            });
        }
        if self.fault.as_ref().is_some_and(|(_, after)| *after) {
            out.push(ToyChange::ResolveProse);
        }
        out
    }

    fn replay(&self, changes: &[ToyChange]) -> Result<Vec<u8>, Failure> {
        let mut comments = BTreeMap::new();
        let mut status: Option<(u64, String)> = None;
        for change in changes {
            match change {
                ToyChange::Comment { stamp, text } => {
                    comments.insert((*stamp, text.clone()), ());
                }
                ToyChange::SetStatus { stamp, value } => {
                    let newer = status
                        .as_ref()
                        .is_none_or(|(s, v)| (*stamp, value) > (*s, v));
                    if newer {
                        status = Some((*stamp, value.clone()));
                    }
                }
                ToyChange::ResolveProse => {}
            }
        }
        let mut out = format!("status {:?}\n", status.map(|(_, v)| v));
        for (stamp, text) in comments.keys() {
            out.push_str(&format!("{stamp} {text}\n"));
        }
        if let Some((kind, after)) = &self.fault {
            // Fault injection: only some orders are affected, like the real bugs.
            if matches!(changes.first(), Some(ToyChange::Comment { .. })) {
                match kind {
                    FailureKind::Divergence => out.push_str("drift\n"),
                    other => {
                        return Err(Failure {
                            kind: other.clone(),
                            after_prose_resolution: *after,
                            detail: "injected".to_string(),
                        })
                    }
                }
            }
        }
        Ok(out.into_bytes())
    }

    fn has_prose_resolution(&self, changes: &[ToyChange]) -> bool {
        changes.iter().any(|c| matches!(c, ToyChange::ResolveProse))
    }
}

// --- the harness ---------------------------------------------------------

struct Config {
    seed: u64,
    trials: usize,
    replicas: usize,
    budget: Duration,
}

impl Config {
    fn from_env() -> Self {
        let seed = std::env::var("RUNES_FUZZ_SEED")
            .ok()
            .and_then(|s| parse_u64(&s))
            .unwrap_or(0x5eed_0001);
        let trials = std::env::var("RUNES_FUZZ_TRIALS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(2000);
        let budget_secs = std::env::var("RUNES_FUZZ_BUDGET_SECS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(60u64)
            .min(60);
        Self {
            seed,
            trials,
            replicas: 4,
            budget: Duration::from_secs(budget_secs),
        }
    }
}

fn parse_u64(s: &str) -> Option<u64> {
    match s.strip_prefix("0x") {
        Some(hex) => u64::from_str_radix(hex, 16).ok(),
        None => s.parse().ok(),
    }
}

#[derive(Default, Debug)]
struct Report {
    trials: usize,
    known: BTreeMap<&'static str, usize>,
    unknown: Vec<String>,
}

impl Report {
    fn print(&self, seed: u64) {
        eprintln!(
            "replica fuzz: seed=0x{seed:x} trials={} known={:?} unknown={}",
            self.trials,
            self.known,
            self.unknown.len()
        );
        for bug in KNOWN_BUGS {
            if let Some(n) = self.known.get(bug.id) {
                eprintln!("  KNOWN {} ({}): {n} trial(s)", bug.id, bug.summary);
            }
        }
        for line in self.unknown.iter().take(5) {
            eprintln!("  UNKNOWN {line}");
        }
    }
}

/// Pass unless a failure matched no known bug.
fn gate(report: &Report, seed: u64) -> Result<(), String> {
    if report.unknown.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "unknown convergence failures (seed 0x{seed:x}):\n{}",
            report.unknown.join("\n")
        ))
    }
}

fn run<M: Model>(model: &M, config: &Config) -> Report {
    let started = Instant::now();
    let mut report = Report::default();
    for trial in 0..config.trials {
        if started.elapsed() > config.budget {
            break;
        }
        // Each trial has its own seed, so one failing trial replays alone.
        let trial_seed = config.seed.wrapping_add(trial as u64);
        let mut rng = Rng::new(trial_seed);
        let changes = model.changes(&mut rng);
        let resolved = model.has_prose_resolution(&changes);
        report.trials += 1;
        if let Some(failure) = trial_failure(model, &changes, config.replicas, resolved, &mut rng) {
            match classify(&failure) {
                Some(bug) => *report.known.entry(bug.id).or_default() += 1,
                None => report.unknown.push(format!(
                    "trial seed=0x{trial_seed:x}: {:?} ({})",
                    failure.kind, failure.detail
                )),
            }
        }
    }
    report
}

fn trial_failure<M: Model>(
    model: &M,
    changes: &[M::Change],
    replicas: usize,
    after_prose_resolution: bool,
    rng: &mut Rng,
) -> Option<Failure> {
    let mut first: Option<Vec<u8>> = None;
    for _ in 0..replicas {
        let mut order = changes.to_vec();
        rng.shuffle(&mut order);
        let bytes = match model.replay(&order) {
            Ok(bytes) => bytes,
            Err(failure) => return Some(failure),
        };
        match &first {
            None => first = Some(bytes),
            Some(expected) if *expected != bytes => {
                return Some(Failure {
                    kind: FailureKind::Divergence,
                    after_prose_resolution,
                    detail: format!(
                        "{:?} vs {:?}",
                        String::from_utf8_lossy(expected),
                        String::from_utf8_lossy(&bytes)
                    ),
                });
            }
            Some(_) => {}
        }
    }
    None
}

fn small_config() -> Config {
    Config {
        seed: 0xfeed,
        trials: 200,
        replicas: 4,
        budget: Duration::from_secs(10),
    }
}

/// The suite's convergence gate (toy model until rn-zzo).
#[test]
fn replica_fuzz() {
    let config = Config::from_env();
    let report = run(&ToyModel::default(), &config);
    report.print(config.seed);
    assert!(report.trials > 0);
    if let Err(e) = gate(&report, config.seed) {
        panic!("{e}");
    }
}

#[test]
fn fuzz_known_failure_is_reported_not_failed() {
    for kind in [
        FailureKind::Divergence,
        FailureKind::MarkersAfterResolution,
        FailureKind::CycleConflict,
    ] {
        let model = ToyModel {
            fault: Some((kind.clone(), true)),
        };
        let report = run(&model, &small_config());
        report.print(0xfeed);
        assert_eq!(gate(&report, 0xfeed), Ok(()), "{kind:?}");
        let counted: usize = report.known.values().sum();
        assert!(counted > 0, "{kind:?} was never detected");
    }
}

#[test]
fn fuzz_unknown_failure_fails() {
    // The same symptoms without a prior prose resolution are not rn-c3w.
    for kind in [
        FailureKind::Divergence,
        FailureKind::MarkersAfterResolution,
        FailureKind::Error,
    ] {
        let model = ToyModel {
            fault: Some((kind.clone(), false)),
        };
        let report = run(&model, &small_config());
        assert!(report.known.is_empty(), "{kind:?}: {:?}", report.known);
        assert!(
            gate(&report, 0xfeed).is_err(),
            "{kind:?} did not fail the gate"
        );
    }
}

#[test]
fn fuzz_trials_replay_from_their_seed() {
    let model = ToyModel::default();
    let a = model.changes(&mut Rng::new(42));
    let b = model.changes(&mut Rng::new(42));
    assert_eq!(model.replay(&a).unwrap(), model.replay(&b).unwrap());
}
