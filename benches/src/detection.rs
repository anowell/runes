//! Incoming draft classification includes native identity lookup, the index
//! snapshot, disk reads/hashes and any required fallback renders. Discovery of
//! touched paths, incoming apply and later draft folding are separate phases.

use crate::fixture::{self, STORE_NAME};
use crate::scenarios::{percentile, MEASURED_RUNS, WARMUP_RUNS};
use crate::targets::Outcome;
use runes_core::{config::Store, engine::Engine, index};
use std::collections::BTreeSet;
use std::fs::{self, File, FileTimes};
use std::path::Path;
use std::time::Instant;

pub fn run(root: &Path, db: &Path, dirty: usize) -> Outcome {
    measure(root, db, dirty).unwrap_or_else(Outcome::Errored)
}

fn measure(root: &Path, db: &Path, dirty: usize) -> Result<Outcome, String> {
    let err = |e: runes_core::Error| e.to_string();
    let store = Store::new(STORE_NAME, root).with_index(db);
    // Ordinary production index catch-up primes the same graph-derived rows
    // available after a CLI read/write or a hub web read; no synthetic hashes.
    drop(index::Index::open(&store).map_err(err)?);
    let source = index::recorded_hash_source(&store).map_err(err)?;
    let engine = Engine::open(root).map_err(err)?;
    let _lock = engine.lock_write().map_err(err)?;
    let paths: Vec<_> = (1..=1000).map(fixture::relpath).collect();
    let expected: BTreeSet<_> = (0..dirty).map(|i| fixture::relpath(1 + i * 100)).collect();
    let originals = expected
        .iter()
        .map(|path| {
            let path = root.join(path);
            let bytes = fs::read(&path).map_err(|e| e.to_string())?;
            let mtime = fs::metadata(&path)
                .and_then(|m| m.modified())
                .map_err(|e| e.to_string())?;
            Ok((path, bytes, mtime))
        })
        .collect::<Result<Vec<_>, String>>()?;
    let measured = (|| {
        for (path, bytes, mtime) in &originals {
            let text = std::str::from_utf8(bytes).map_err(|e| e.to_string())?;
            let edited = text.replacen("ordinary prose", "modified prose", 1);
            if edited.as_bytes() == bytes || edited.len() != bytes.len() {
                return Err(format!(
                    "{} lacks equal-size draft fixture text",
                    path.display()
                ));
            }
            fs::write(path, edited).map_err(|e| e.to_string())?;
            File::options()
                .write(true)
                .open(path)
                .and_then(|f| f.set_times(FileTimes::new().set_modified(*mtime)))
                .map_err(|e| e.to_string())?;
        }
        let mut samples = Vec::with_capacity(MEASURED_RUNS);
        for n in 0..WARMUP_RUNS + MEASURED_RUNS {
            let start = Instant::now();
            let (drafts, cached, rendered) = engine
                .detect_drafts_for_testing(&paths, Some(source.as_ref()))
                .map_err(err)?;
            let elapsed = start.elapsed().as_secs_f64() * 1000.0;
            if drafts.into_iter().collect::<BTreeSet<_>>() != expected
                || cached != 1000 - dirty
                || rendered != dirty
            {
                return Err(format!(
                    "run {n}: expected exact {dirty}-draft set, {} cached and {dirty} rendered; found {cached} cached, {rendered} rendered",
                    1000 - dirty
                ));
            }
            if n >= WARMUP_RUNS {
                samples.push(elapsed);
            }
        }
        Ok(samples)
    })();
    // Restore even after a failed validity check so other scenarios see the fixture.
    let mut restore_error = None;
    for (path, bytes, mtime) in &originals {
        if let Err(error) = fs::write(path, bytes).and_then(|()| {
            File::options()
                .write(true)
                .open(path)?
                .set_times(FileTimes::new().set_modified(*mtime))
        }) {
            restore_error = Some(format!("restore {}: {error}", path.display()));
        }
    }
    if let Some(error) = restore_error {
        return Err(error);
    }
    let samples = measured?;
    Ok(Outcome::Measured {
        p50_ms: percentile(&samples, 50.0),
        p95_ms: percentile(&samples, 95.0),
        runs: samples.len(),
    })
}
