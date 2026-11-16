//! `cargo bench -p runes-bench -- [--tier small|standard|smoke-1m]
//!  [--scenario NAME]... [--fixture-only] [--full-samples]`
//!
//! The tier defaults to `RUNES_BENCH_TIER`, else `small`. `--fixture-only`
//! builds (or reuses) the fixture and reports its build time. `--full-samples`
//! prevents the ungated time budget from truncating a 30-sample baseline.

use runes_bench::fixture::{self, Tier, STORE_NAME};
use runes_bench::scenarios::{self, Bench, NAMES};
use runes_bench::targets::{self, Outcome};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

struct Args {
    tier: Tier,
    only: Vec<String>,
    fixture_only: bool,
    full_samples: bool,
}

fn parse_args() -> Result<Args, String> {
    let mut tier = std::env::var("RUNES_BENCH_TIER").unwrap_or_else(|_| "small".into());
    let mut only = Vec::new();
    let mut fixture_only = false;
    let mut full_samples = false;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--tier" => tier = args.next().ok_or("--tier needs a value")?,
            "--scenario" => only.push(args.next().ok_or("--scenario needs a value")?),
            "--fixture-only" => fixture_only = true,
            "--full-samples" => full_samples = true,
            // cargo passes `--bench`; libtest-style flags are ignored.
            _ => {}
        }
    }
    let tier = Tier::parse(&tier).ok_or_else(|| format!("unknown tier `{tier}`"))?;
    for name in &only {
        if !NAMES.contains(&name.as_str()) {
            return Err(format!("unknown scenario `{name}`"));
        }
    }
    Ok(Args {
        tier,
        only,
        fixture_only,
        full_samples,
    })
}

/// Build the workspace's release binary (never an installed one) unless
/// `RUNES_BENCH_BIN` names one. Runs before the environment is isolated, so
/// cargo still finds its home.
fn release_binary(target: &Path) -> Result<PathBuf, String> {
    if let Some(bin) = std::env::var_os("RUNES_BENCH_BIN") {
        return Ok(PathBuf::from(bin));
    }
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let status = Command::new(cargo)
        .args(["build", "--release", "-p", "runes", "--bin", "runes"])
        .env("CARGO_TARGET_DIR", target)
        .current_dir(runes_bench::workspace_root())
        .status()
        .map_err(|e| format!("cargo build: {e}"))?;
    if !status.success() {
        return Err("cargo build --release -p runes failed".into());
    }
    Ok(target.join("release").join("runes"))
}

fn run() -> Result<bool, String> {
    let args = parse_args()?;
    let target = runes_bench::target_dir();
    let binary = release_binary(&target)?;

    let home = target.join("bench-home").join(args.tier.name());
    let _ = std::fs::remove_dir_all(&home);
    runes_bench::isolate_process(&home)?;

    let spec = args.tier.spec();
    eprintln!(
        "tier {}: {} runes, {} edits (fixture key {})",
        args.tier.name(),
        spec.runes,
        spec.edits,
        spec.key()
    );
    let built = fixture::ensure(args.tier, &spec, &target.join("bench-fixtures"))?;
    match built.build_secs {
        Some(secs) => eprintln!("fixture built in {secs:.1}s"),
        None => eprintln!("fixture reused from cache"),
    }
    if args.fixture_only {
        return Ok(true);
    }

    let store = home.join(".runes").join("stores").join(STORE_NAME);
    scenarios::copy_tree(&built.store, &store).map_err(|e| format!("copy fixture: {e}"))?;
    scenarios::age_runes(&store).map_err(|e| format!("age fixture: {e}"))?;
    let targets_path = runes_bench::workspace_root()
        .join("benches")
        .join("targets.kdl");
    let text = std::fs::read_to_string(&targets_path).map_err(|e| e.to_string())?;
    let all_targets = targets::parse(&text)?;
    let work = home.join("work");
    // A `.runes/` dir makes `work` its own repo root, so `init` writes its
    // local config here and never into an enclosing checkout.
    std::fs::create_dir_all(work.join(".runes")).map_err(|e| e.to_string())?;
    let bench = Bench {
        binary: binary.clone(),
        home: home.clone(),
        work,
        store,
        fixture: built.store.clone(),
        spec: spec.clone(),
    };
    bench.runes(&["config", "set", "user.email", "bench@runes.dev", "--global"])?;
    bench.runes(&["config", "set", "user.name", "Bench", "--global"])?;
    bench.runes(&["config", "set", "defaults.store", STORE_NAME, "--global"])?;
    bench.runes(&[
        "init",
        "--project",
        &format!("{STORE_NAME}:{}", fixture::PROJECT),
        "--no-skill",
    ])?;
    // Steady state has a built cache: a store in use always has one.
    bench.runes(&["list", "--all"])?;
    if args.only.is_empty() || args.only.iter().any(|o| scenarios::restores(o)) {
        bench.snapshot()?;
    }

    let mut outcomes = BTreeMap::new();
    for name in NAMES {
        if !args.only.is_empty() && !args.only.iter().any(|o| o == name) {
            continue;
        }
        let outcome = bench.run(
            name,
            args.full_samples || targets::is_gated(&all_targets, name, args.tier.name()),
        );
        match &outcome {
            Outcome::Measured {
                p50_ms,
                p95_ms,
                runs,
            } => {
                eprintln!("{name:24} p50 {p50_ms:9.1}ms  p95 {p95_ms:9.1}ms  ({runs} runs)")
            }
            Outcome::Unsupported(why) => eprintln!("{name:24} unsupported: {why}"),
            Outcome::Errored(why) => eprintln!("{name:24} ERROR: {why}"),
            Outcome::TimedOut { after_ms } => {
                eprintln!("{name:24} timed out after {after_ms:.0}ms")
            }
        }
        outcomes.insert(name.to_string(), outcome);
        if scenarios::mutates(name) {
            bench.reset(name)?;
        }
    }

    let eval = targets::evaluate(&all_targets, &outcomes, args.tier.name());
    for line in &eval.lines {
        println!("{line}");
    }
    if eval.errors > 0 {
        eprintln!("{} scenario(s) errored", eval.errors);
    }

    write_results(&target, &args, &built, &binary, &outcomes)?;
    Ok(eval.passed())
}

fn write_results(
    target: &Path,
    args: &Args,
    built: &fixture::Built,
    binary: &Path,
    outcomes: &BTreeMap<String, Outcome>,
) -> Result<(), String> {
    let spec = args.tier.spec();
    let scenarios: serde_json::Map<String, serde_json::Value> = outcomes
        .iter()
        .map(|(name, outcome)| {
            let value = match outcome {
                Outcome::Measured {
                    p50_ms,
                    p95_ms,
                    runs,
                } => serde_json::json!({
                    "p50_ms": (p50_ms * 10.0).round() / 10.0,
                    "p95_ms": (p95_ms * 10.0).round() / 10.0,
                    "runs": runs,
                }),
                Outcome::Unsupported(why) => serde_json::json!({ "unsupported": why }),
                Outcome::Errored(why) => serde_json::json!({ "error": why }),
                Outcome::TimedOut { after_ms } => {
                    serde_json::json!({ "timed_out_after_ms": after_ms })
                }
            };
            (name.clone(), value)
        })
        .collect();
    let report = serde_json::json!({
        "tier": args.tier.name(),
        "binary": binary.display().to_string(),
        "engine": runes_core::engine::ENGINE_VERSION,
        "fixture": {
            "key": built.key,
            "runes": spec.runes,
            "edits": spec.edits,
            "build_secs": built.build_secs,
        },
        "warmup_runs": scenarios::WARMUP_RUNS,
        "measured_runs": scenarios::MEASURED_RUNS,
        "full_samples": args.full_samples,
        // Numbers from the workspace code as it stands: baselines until each
        // target's owning package gates it.
        "baseline": true,
        "scenarios": scenarios,
    });
    let dir = target.join("bench-results");
    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    // A `--scenario` run is partial: it must not replace the full results.
    let file = if args.only.is_empty() {
        "latest.json"
    } else {
        "partial.json"
    };
    let path = dir.join(file);
    let text = serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?;
    std::fs::write(&path, text + "\n").map_err(|e| e.to_string())?;
    eprintln!("wrote {}", path.display());
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => {
            eprintln!("gated benchmark target missed");
            ExitCode::FAILURE
        }
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}
