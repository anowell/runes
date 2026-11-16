//! `fold.detect-1000`: the production incoming detector on 1000 existing,
//! touched files with a current index and no drafts. Times native snapshot/key
//! lookup, one read-only index snapshot, actual file reads/hashes and complete
//! classification. Touched-set discovery, incoming apply and fold execution are
//! separate workloads. Dirty, equal-stat and stale-source cases have integration
//! regressions; this target is specifically the cached clean-file path.

use crate::fixture::{self, STORE_NAME};
use crate::scenarios::{percentile, MEASURED_RUNS, WARMUP_RUNS};
use crate::targets::Outcome;
use runes_core::{config::Store, engine::Engine, index};
use std::path::Path;
use std::time::Instant;

pub fn run(root: &Path, db: &Path) -> Outcome {
    measure(root, db).unwrap_or_else(Outcome::Errored)
}

fn measure(root: &Path, db: &Path) -> Result<Outcome, String> {
    let err = |e: runes_core::Error| e.to_string();
    let store = Store::new(STORE_NAME, root).with_index(db);
    // Ordinary production index catch-up primes the same graph-derived rows
    // available after a CLI read/write or a hub web read; no synthetic hashes.
    drop(index::Index::open(&store).map_err(err)?);
    let source = index::recorded_hash_source(&store).map_err(err)?;
    let engine = Engine::open(root).map_err(err)?;
    let _lock = engine.lock_write().map_err(err)?;
    let paths: Vec<_> = (1..=1000).map(fixture::relpath).collect();
    let mut samples = Vec::with_capacity(MEASURED_RUNS);
    for n in 0..WARMUP_RUNS + MEASURED_RUNS {
        let start = Instant::now();
        let (drafts, cached, rendered) = engine
            .detect_drafts_for_testing(&paths, Some(source.as_ref()))
            .map_err(err)?;
        let elapsed = start.elapsed().as_secs_f64() * 1000.0;
        if !drafts.is_empty() || cached != 1000 || rendered != 0 {
            return Err(format!(
                "run {n}: expected 1000 cached clean files, found {} drafts, {cached} cached, {rendered} rendered",
                drafts.len()
            ));
        }
        if n >= WARMUP_RUNS {
            samples.push(elapsed);
        }
    }
    Ok(Outcome::Measured {
        p50_ms: percentile(&samples, 50.0),
        p95_ms: percentile(&samples, 95.0),
        runs: samples.len(),
    })
}
