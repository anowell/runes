//! What `runes commit` may record (e2e findings H3, L7, M2): only valid rune
//! files and the store's own files, never a file deletion.
//!
//! - A recorded rune whose file was removed by hand is never recorded as a
//!   deletion (merge protocol "Deleting a rune": file deletions diverge
//!   between replicas). Its recorded text is written back and the person is
//!   told `runes delete <id>` makes a tombstone. A tombstone's file removed
//!   by hand is a local purge: skipped, nothing restored.
//! - A rune file whose name does not say the id it holds (a hand rename to
//!   another name, a hand copy holding an existing id) is skipped.
//! - A rune file that does not parse is skipped.
//! - A file outside the store's layout (`store_paths::allowed`) is skipped.
//!
//! [`check`] reports the same states for `store doctor`, read-only.

use runes_core::engine::{store_paths, Engine};
use runes_core::layout;
use runes_core::model::parse_doc_text;
use runes_core::{write_atomic, Result};
use std::path::{Path, PathBuf};

/// A path a commit did not record, and why.
#[derive(Clone, Debug)]
pub(crate) struct Skipped {
    pub path: PathBuf,
    pub id: Option<String>,
    pub reason: String,
    /// The recorded text was written back to the path.
    pub restored: bool,
}

impl Skipped {
    pub fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "path": self.path.display().to_string(),
            "id": self.id,
            "reason": self.reason,
            "restored": self.restored,
        })
    }
}

/// The id a rune file's text holds, if it parses.
fn id_in(text: &str, rel: &Path) -> std::result::Result<(String, bool), String> {
    parse_doc_text(text, rel)
        .map(|doc| (doc.id, doc.deleted))
        .map_err(|e| e.to_string())
}

/// Whether the frontmatter is a valid KDL document: the doc parser reads
/// fields line by line and accepts what KDL would not (e2e M1).
fn kdl_error(text: &str) -> Option<String> {
    let mut lines = text.lines();
    lines.next()?;
    let fm: Vec<&str> = lines.take_while(|l| l.trim() != "---").collect();
    match fm.join("\n").parse::<kdl::KdlDocument>() {
        Ok(_) => None,
        Err(e) => Some(format!("its frontmatter is not valid KDL ({e})")),
    }
}

/// Whether some file on disk other than `rel`, in the same directory,
/// holds `id` or is named for it (a hand rename of the missing file).
fn held_elsewhere(root: &Path, rel: &Path, id: &str) -> Option<PathBuf> {
    let dir = rel.parent()?;
    for entry in std::fs::read_dir(root.join(dir)).ok()?.flatten() {
        let other = dir.join(entry.file_name());
        if other == rel || !entry.file_type().is_ok_and(|k| k.is_file()) {
            continue;
        }
        if layout::path_matches(&other, id) {
            return Some(other);
        }
        if let Ok(text) = std::fs::read_to_string(entry.path()) {
            if id_in(&text, &other).is_ok_and(|(i, _)| i == id) {
                return Some(other);
            }
        }
    }
    None
}

/// Why `rel` may not be recorded, or `None` when it may. `restore` writes a
/// removed recorded rune back; `strict` also checks the file's name, layout
/// and parse (a project-wide commit; `runes commit <id>` records what the
/// person named, apart from a deletion).
fn verdict(engine: &Engine, rel: &Path, restore: bool, strict: bool) -> Result<Option<Skipped>> {
    let root = engine.root();
    let full = root.join(rel);
    let skip = |id: Option<String>, reason: String, restored: bool| {
        Ok(Some(Skipped {
            path: rel.to_path_buf(),
            id,
            reason,
            restored,
        }))
    };
    if !full.exists() {
        let Some(recorded) = engine.recorded_text(rel)? else {
            return Ok(None);
        };
        let Ok((id, deleted)) = id_in(&recorded, rel) else {
            return skip(
                None,
                "removed by hand; Runes never records a file deletion".into(),
                false,
            );
        };
        if deleted {
            // A tombstone removed from disk is a local purge, never recorded.
            return skip(
                Some(id),
                "a tombstone purged from disk (kept in history)".into(),
                false,
            );
        }
        if let Some(other) = held_elsewhere(root, rel, &id) {
            return skip(
                Some(id.clone()),
                format!(
                    "renamed or replaced by hand: {} holds or names {id}, and is not recorded in its place; rename it back to {}, or use `runes move`",
                    other.display(),
                    rel.display()
                ),
                false,
            );
        }
        if restore {
            write_atomic(&full, &recorded)?;
        }
        return skip(
            Some(id.clone()),
            format!(
                "removed by hand; Runes never records a file deletion (it diverges between replicas){}. To delete the rune: `runes delete {id}`",
                if restore { "; its recorded text was written back" } else { "" }
            ),
            restore,
        );
    }
    if full.is_dir() || !strict {
        return Ok(None);
    }
    let rel_s = rel.to_string_lossy();
    let epoch = engine.store_id()?.epoch_year;
    if !store_paths::allowed(&rel_s, epoch) {
        return skip(
            None,
            "not a file a store holds (docs/exchange-protocol.md, the store allow-rule)".into(),
            false,
        );
    }
    let Some(named) = layout::path_id(rel) else {
        // `.kinds` files and other store files.
        return Ok(None);
    };
    let text = match std::fs::read_to_string(&full) {
        Ok(t) => t,
        Err(e) => return skip(Some(named), format!("unreadable: {e}"), false),
    };
    match id_in(&text, rel) {
        Err(e) => skip(Some(named), format!("does not parse: {e}"), false),
        Ok(_) if kdl_error(&text).is_some() => skip(
            Some(named),
            format!("does not parse: {}", kdl_error(&text).unwrap_or_default()),
            false,
        ),
        Ok((id, _)) if id != named => skip(
            Some(id.clone()),
            format!(
                "holds {id}, but its name says {named}; rename it to start with the id's short part, or give it the id its name says"
            ),
            false,
        ),
        Ok(_) => Ok(None),
    }
}

/// Split `paths` into what a commit records and what it skips (writing back
/// removed recorded runes). `strict`: see [`verdict`].
pub(crate) fn screen(
    engine: &Engine,
    paths: Vec<PathBuf>,
    strict: bool,
) -> Result<(Vec<PathBuf>, Vec<Skipped>)> {
    let mut keep = Vec::new();
    let mut skipped = Vec::new();
    for p in paths {
        match verdict(engine, &p, true, strict)? {
            Some(s) => skipped.push(s),
            None => keep.push(p),
        }
    }
    Ok((keep, skipped))
}

/// What a commit would skip among the store's changed paths (for `store
/// doctor`); with `repair`, removed recorded runes are written back.
pub(crate) fn check(engine: &Engine, repair: bool) -> Result<Vec<Skipped>> {
    let mut out = Vec::new();
    for p in engine.modified_paths()? {
        if let Some(s) = verdict(engine, &p, repair, true)? {
            out.push(s);
        }
    }
    Ok(out)
}

/// Print the skips as notes on stderr.
pub(crate) fn note(skipped: &[Skipped]) {
    for s in skipped {
        eprintln!("note: not recorded: {}: {}", s.path.display(), s.reason);
    }
}
