//! Changes from elsewhere (rn-ghj), timed in process on the tier's store:
//! `merge::apply_incoming` of changes made as if on another replica
//! (`testing::foreign_change`: recorded against the channel in a
//! transaction that is never committed, so no second 100k-rune replica is
//! needed). In process because no command applies incoming changes until
//! rn-esd's exchange calls this path.
//!
//! - `fold.one`: one incoming comment onto a rune whose file holds a draft
//!   comment: the draft is folded on top, after the incoming one (untimed
//!   afterwards: the folded file is recorded, so every run starts clean).
//! - `apply.place-new`: one new rune arriving in the newest bucket, placed
//!   directly.

use crate::fixture::{self, Spec};
use crate::scenarios::{percentile, MEASURED_RUNS, WARMUP_RUNS};
use crate::targets::Outcome;
use runes_core::engine::{Author, ChangeMeta, Engine};
use runes_core::merge::{self, testing};
use std::path::{Path, PathBuf};
use std::time::Instant;

/// The rune `fold.one` works on: steady, used by no other scenario.
const FOLD_RUNE: usize = 41;

#[derive(Clone, Copy)]
pub enum Kind {
    Fold,
    PlaceNew,
}

fn comment(text: &str, c: &str) -> String {
    format!("{}\n\n---\n\n{c}\n", text.trim_end_matches('\n'))
}

pub fn run(store: &Path, spec: &Spec, kind: Kind) -> Outcome {
    measure(store, spec, kind).unwrap_or_else(Outcome::Errored)
}

fn measure(store: &Path, spec: &Spec, kind: Kind) -> Result<Outcome, String> {
    let s = |e: runes_core::Error| e.to_string();
    let engine = Engine::open(store).map_err(s)?;
    let meta = ChangeMeta::new("elsewhere", Author::new("other", "other@x"));
    if matches!(kind, Kind::Fold) {
        // Untimed, once: a Comments section holding one comment (the
        // fixture's ends on a separator).
        let path = fixture::relpath(FOLD_RUNE);
        let text = std::fs::read_to_string(store.join(&path)).map_err(|e| e.to_string())?;
        if let Some(at) = text.find("\n## Comments\n") {
            if !text.ends_with("first comment\n") && !text.contains("\nincoming ") {
                let lock = engine.lock_write().map_err(s)?;
                let text = format!("{}\n## Comments\n\nfirst comment\n", &text[..at]);
                std::fs::write(store.join(&path), text).map_err(|e| e.to_string())?;
                engine.record(&lock, &[path], &meta).map_err(s)?;
            }
        }
    }
    let mut samples = Vec::with_capacity(MEASURED_RUNS);
    for n in 0..WARMUP_RUNS + MEASURED_RUNS {
        let lock = engine.lock_write().map_err(s)?;
        let (h, path) = match kind {
            Kind::Fold => {
                let path = fixture::relpath(FOLD_RUNE);
                let rel = path.to_string_lossy().to_string();
                let recorded = engine
                    .recorded_text(&path)
                    .map_err(s)?
                    .ok_or("the deep rune is not recorded")?;
                let h = testing::foreign_change(
                    &engine,
                    &rel,
                    &comment(&recorded, &format!("incoming {n}")),
                    &meta,
                )
                .map_err(s)?;
                std::fs::write(store.join(&path), comment(&recorded, &format!("draft {n}")))
                    .map_err(|e| e.to_string())?;
                (h, path)
            }
            Kind::PlaceNew => {
                let newest = fixture::relpath(spec.runes);
                let path = newest
                    .parent()
                    .ok_or("no bucket")?
                    .join(format!("zz{n}x--incoming-{n}.md"));
                let text = format!(
                    "---\ntask \"{}-zz{n}x\" {{\n  status \"todo\"\n}}\n---\n\n# Incoming {n}\n",
                    fixture::PROJECT
                );
                let h = testing::foreign_change(&engine, &path.to_string_lossy(), &text, &meta)
                    .map_err(s)?;
                (h, path)
            }
        };
        let started = Instant::now();
        let out = merge::apply_incoming(&engine, &lock, &[h]).map_err(s)?;
        let ms = started.elapsed().as_secs_f64() * 1000.0;
        let ok = match kind {
            Kind::Fold => out.folded == vec![path.clone()] && out.report.conflicts.is_empty(),
            Kind::PlaceNew => out.written == vec![path.clone()],
        };
        if !ok {
            return Err(format!("run {n}: unexpected apply: {out:?}"));
        }
        if matches!(kind, Kind::Fold) {
            // Untimed: record the folded draft, so the next run is clean.
            engine
                .record(&lock, &[PathBuf::from(&path)], &meta)
                .map_err(s)?;
        }
        if n >= WARMUP_RUNS {
            samples.push(ms);
        }
    }
    Ok(Outcome::Measured {
        p50_ms: percentile(&samples, 50.0),
        p95_ms: percentile(&samples, 95.0),
        runs: samples.len(),
    })
}
