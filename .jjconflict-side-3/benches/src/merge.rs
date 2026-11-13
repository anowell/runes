//! Merge resolver scenarios (rn-zzo), timed in process: `merge::resolve`
//! on one rune with a long history, right after two concurrent changes
//! arrive. The store is a scratch store of its own under the bench's work
//! directory, not the tier fixture: every run adds changes.
//!
//! - `merge.comment-resolve`: two concurrent comments.
//! - `merge.field-resolve`: concurrent status and assignee edits (the pair
//!   rule) and a label each.
//!
//! Merge on save (rn-ghj), `merge::save` of an edit made before one change
//! that another writer recorded meanwhile:
//!
//! - `commit.merge-clean`: both add a comment (one comment resolution).
//! - `commit.merge-conflict`: both rewrite one paragraph (escalated; the
//!   conflict is resolved untimed before the next run).
//! - `fold.one`: the fold alone: a draft comment kept on top of one
//!   incoming comment (nothing recorded).

use crate::scenarios::{percentile, MEASURED_RUNS, WARMUP_RUNS};
use crate::targets::Outcome;
use runes_core::engine::{Author, ChangeMeta, Engine, WriteLock};
use runes_core::layout;
use runes_core::merge::{self, testing, Base, Edit};
use std::path::{Path, PathBuf};
use std::time::Instant;

/// Changes to the rune before the timed runs start.
pub const HISTORY: usize = 300;

const PATH: &str = "rn/0bc/m--merge-bench.md";

const BASE: &str = "---\ntask \"rn-m\" {\n  status \"todo\"\n  assignee \"a\"\n  labels \"l1\" \"l2\"\n  dep \"rn-d1\"\n}\n---\n\n# A rune with a long history\n\n## Description\n\nParagraph one.\n\nParagraph two.\n\n## Comments\n";

#[derive(Clone, Copy)]
pub enum Kind {
    Comments,
    Fields,
    SaveClean,
    SaveConflict,
    Fold,
}

fn meta(who: &str) -> ChangeMeta {
    ChangeMeta::new(format!("{who} edit"), Author::new(who, format!("{who}@x")))
}

fn comment(text: &str, c: &str) -> String {
    format!("{}\n\n---\n\n{c}\n", text.trim_end_matches('\n'))
}

fn set_line(text: &str, key: &str, value: &str) -> String {
    text.lines()
        .map(|l| {
            if l.starts_with(&format!("  {key} ")) {
                format!("  {key} {value}")
            } else {
                l.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
        + "\n"
}

fn record(engine: &Engine, lock: &WriteLock, text: &str, who: &str) -> Result<(), String> {
    let full = engine.root().join(PATH);
    std::fs::write(&full, text).map_err(|e| e.to_string())?;
    engine
        .record(lock, &[PathBuf::from(PATH)], &meta(who))
        .map_err(|e| e.to_string())?;
    Ok(())
}

/// A store holding the rune after [`HISTORY`] changes: comments, field
/// edits and resolved concurrent comments, as a busy rune collects.
fn setup(root: &Path) -> Result<Engine, String> {
    let _ = std::fs::remove_dir_all(root);
    std::fs::create_dir_all(root.join("rn/0bc")).map_err(|e| e.to_string())?;
    let engine = Engine::init(root).map_err(|e| e.to_string())?;
    let lock = engine.lock_write().map_err(|e| e.to_string())?;
    std::fs::write(root.join(PATH), BASE).map_err(|e| e.to_string())?;
    layout::prepare(&engine, &lock, Path::new(PATH)).map_err(|e| e.to_string())?;
    record(&engine, &lock, BASE, "origin")?;
    let mut text = BASE.to_string();
    for i in 0..HISTORY {
        text = match i % 3 {
            0 => comment(&text, &format!("comment {i}")),
            1 => set_line(
                &text,
                "status",
                if i % 2 == 0 { "\"wip\"" } else { "\"todo\"" },
            ),
            _ => set_line(&text, "labels", &format!("\"l1\" \"l{i}\"")),
        };
        record(&engine, &lock, &text, &format!("u{}", i % 4))?;
    }
    drop(lock);
    Ok(engine)
}

/// The two concurrent edits of run `n`.
fn edits(engine: &Engine, kind: Kind, n: usize) -> Result<Vec<(String, ChangeMeta)>, String> {
    let text = std::fs::read_to_string(engine.root().join(PATH)).map_err(|e| e.to_string())?;
    Ok(match kind {
        Kind::Comments => vec![
            (comment(&text, &format!("run {n} from a")), meta("a")),
            (comment(&text, &format!("run {n} from b")), meta("b")),
        ],
        Kind::Fields => vec![
            (
                set_line(&text, "status", &format!("\"wip:run{n}\"")),
                meta("a"),
            ),
            (
                set_line(
                    &set_line(&text, "assignee", &format!("\"b{n}\"")),
                    "labels",
                    &format!("\"l1\" \"r{n}\""),
                ),
                meta("b"),
            ),
        ],
        _ => return Err("not a resolve scenario".into()),
    })
}

/// Time `merge::resolve` after each pair of concurrent edits.
pub fn run(work: &Path, kind: Kind) -> Outcome {
    let root = work.join(match kind {
        Kind::Comments => "merge-comments",
        Kind::Fields => "merge-fields",
        Kind::SaveClean => "merge-save-clean",
        Kind::SaveConflict => "merge-save-conflict",
        Kind::Fold => "merge-fold",
    });
    let outcome = match kind {
        Kind::Comments | Kind::Fields => measure(&root, kind),
        _ => measure_save(&root, kind),
    }
    .unwrap_or_else(Outcome::Errored);
    let _ = std::fs::remove_dir_all(&root);
    outcome
}

fn measure(root: &Path, kind: Kind) -> Result<Outcome, String> {
    let engine = setup(root)?;
    let mut samples = Vec::with_capacity(MEASURED_RUNS);
    for n in 0..WARMUP_RUNS + MEASURED_RUNS {
        let lock = engine.lock_write().map_err(|e| e.to_string())?;
        let edits = edits(&engine, kind, n)?;
        testing::concurrent_edits(&engine, &lock, Path::new(PATH), &edits)
            .map_err(|e| e.to_string())?;
        let started = Instant::now();
        let report =
            merge::resolve(&engine, &lock, &[PathBuf::from(PATH)]).map_err(|e| e.to_string())?;
        let ms = started.elapsed().as_secs_f64() * 1000.0;
        if report.resolutions.len() != 1 || !report.conflicts.is_empty() {
            return Err(format!("run {n}: expected one resolution: {report:?}"));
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

/// Time `merge::save` of an edit made before another writer's change.
fn measure_save(root: &Path, kind: Kind) -> Result<Outcome, String> {
    let engine = setup(root)?;
    let path = Path::new(PATH);
    let mut samples = Vec::with_capacity(MEASURED_RUNS);
    for n in 0..WARMUP_RUNS + MEASURED_RUNS {
        let lock = engine.lock_write().map_err(|e| e.to_string())?;
        let base = Base::of(&engine, path)
            .map_err(|e| e.to_string())?
            .ok_or("the bench rune is not recorded")?;
        let two = |who: &str| format!("Paragraph two by {who} {n}.");
        let (theirs, ours) = match kind {
            Kind::SaveConflict => (
                base.text.replace("Paragraph two.", &two("them")),
                base.text.replace("Paragraph two.", &two("us")),
            ),
            _ => (
                comment(&base.text, &format!("run {n} theirs")),
                comment(&base.text, &format!("run {n} ours")),
            ),
        };
        record(&engine, &lock, &theirs, "other")?;
        let m = meta("saver");
        let edit = match kind {
            Kind::Fold => Edit {
                path,
                result: None,
                draft: Some((&ours, &base)),
            },
            _ => Edit {
                path,
                result: Some((&ours, &base, &m)),
                draft: None,
            },
        };
        let started = Instant::now();
        let saved = merge::save(&engine, &lock, &edit).map_err(|e| e.to_string())?;
        let ms = started.elapsed().as_secs_f64() * 1000.0;
        let ok = match kind {
            Kind::SaveClean => saved.merged && saved.conflicts.is_empty(),
            Kind::SaveConflict => saved.conflicts.len() == 1,
            _ => saved.draft_kept && saved.conflicts.is_empty(),
        };
        if !ok {
            return Err(format!("run {n}: unexpected save: {saved:?}"));
        }
        // Untimed: leave the rune clean and recorded for the next run.
        if matches!(kind, Kind::SaveConflict) {
            record(&engine, &lock, &base.text, "resolver")?;
        } else if matches!(kind, Kind::Fold) {
            record(&engine, &lock, &saved.file, "drafter")?;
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
