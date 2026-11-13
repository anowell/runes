//! Merge on save (rn-ghj): how `comment`, `edit` and `edit -e` record a
//! rune when the recorded state moved since they started, or when the file
//! holds an unrecorded draft that is not theirs. See `merge::save` and
//! `docs/merge-protocol.md`, "When the merge runs".

use crate::user_config::UserConfig;
use crate::{commit_scope, engine_for, output, record_identity, resolve_commit_author};
use runes_core::cache;
use runes_core::config::Store;
use runes_core::engine::{ChangeMeta, WriteLock};
use runes_core::identity::MAILMAP_FILE;
use runes_core::merge::same_rendering;
use runes_core::merge::{self, Area, Base, Conflict, Edit, Saved};
use runes_core::Result;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

/// The recorded state of the rune at `path` (absolute), and its file's
/// text on disk; `None` for a file never recorded. A file that differs
/// from the recorded text only in its conflict markers' labels (another
/// rendering of the same conflict) is the recorded text: no draft
/// (`merge::same_rendering`).
pub fn start(store: &Store, path: &Path) -> Result<Option<(Base, String)>> {
    let rel = path.strip_prefix(&store.path).unwrap_or(path);
    let Some(base) = Base::of(&*engine_for(store)?, rel)? else {
        return Ok(None);
    };
    let mut disk = std::fs::read_to_string(path)?;
    if disk != base.text && same_rendering(disk.as_bytes(), base.text.as_bytes()) {
        disk = base.text.clone();
    }
    Ok(Some((base, disk)))
}

/// The recorded state of the rune at `path` and the draft on disk, when the
/// file holds an unrecorded edit (a draft that is not the command's own).
pub fn draft(store: &Store, path: &Path) -> Result<Option<(Base, String)>> {
    // The recorded text first: the history behind a base is read only for
    // a file that differs from it.
    let rel = path.strip_prefix(&store.path).unwrap_or(path);
    let engine = engine_for(store)?;
    let Some(recorded) = engine.recorded_bytes(rel)? else {
        return Ok(None);
    };
    if std::fs::read(path)
        .ok()
        .is_some_and(|disk| same_rendering(&disk, &recorded))
    {
        return Ok(None);
    }
    Ok(start(store, path)?.filter(|(base, disk)| *disk != base.text))
}

/// Record `result` (the whole file) for the rune at `path` (absolute, its
/// current name) as an edit made from `base`, keeping `draft` (a draft on
/// disk made from `draft_base`) unrecorded on top. The caller holds the
/// write lock.
#[allow(clippy::too_many_arguments)]
pub fn save(
    store: &Store,
    lock: &WriteLock,
    user_cfg: &UserConfig,
    path: &Path,
    base: &Base,
    result: &str,
    draft: Option<(&str, &Base)>,
    message: &str,
) -> Result<Saved> {
    let engine = engine_for(store)?;
    let author = resolve_commit_author(user_cfg, None)?;
    record_identity(store, &author.person())?;
    let (authors, claim) = crate::authors::change_authors(store, &engine, lock, &author)?;
    // A key's first claim in this store is its own change, recorded first.
    if let Some(claim) = claim {
        engine.record_each(lock, &[claim])?;
    }
    let meta = ChangeMeta {
        message: message.to_string(),
        authors,
        batch: None,
        timestamp: None,
    };
    let rel = path.strip_prefix(&store.path).unwrap_or(path).to_path_buf();
    let saved = merge::save(
        &engine,
        lock,
        &Edit {
            path: &rel,
            result: Some((result, base, &meta)),
            draft,
        },
    )?;
    // A new name in the mailmap is recorded on its own.
    let mailmap = PathBuf::from(MAILMAP_FILE);
    if store.path.join(&mailmap).exists() && engine.is_modified(&mailmap).unwrap_or(false) {
        commit_scope(store, &[mailmap], None, message, &author, false)?;
    }
    // A kept draft is not what was recorded: the row stays modified.
    let when = (saved.change.is_some() && !saved.draft_kept).then(crate::now_epoch_secs);
    cache::refresh(store, std::slice::from_ref(&rel), when)?;
    Ok(saved)
}

/// Fold `draft` (made from `base`) onto the rune at `path` (absolute, its
/// current name) without recording anything: the draft stays unrecorded,
/// made from what is recorded now. The caller holds the write lock.
pub fn fold(
    store: &Store,
    lock: &WriteLock,
    path: &Path,
    draft: &str,
    base: &Base,
) -> Result<Saved> {
    let engine = engine_for(store)?;
    let rel = path.strip_prefix(&store.path).unwrap_or(path).to_path_buf();
    let saved = merge::save(
        &engine,
        lock,
        &Edit {
            path: &rel,
            result: None,
            draft: Some((draft, base)),
        },
    )?;
    cache::refresh(store, std::slice::from_ref(&rel), None)?;
    Ok(saved)
}

/// Tell a person (stderr) what the save merged, kept or left; agents read
/// the same from [`json`].
pub fn report(id: &str, saved: &Saved) {
    if output::json() {
        return;
    }
    if saved.merged && saved.conflicts.is_empty() {
        eprintln!(
            "note: {id} changed since this edit started; merged (merge protocol v{})",
            merge::PROTOCOL_VERSION
        );
    }
    if saved.draft_kept {
        eprintln!(
            "note: {id} has unrecorded edits that are not this command's; they stay unrecorded on top. Record them with `runes commit {id}`."
        );
    }
    for conflict in &saved.conflicts {
        eprintln!("conflict: {}", conflict.prompt.trim_end());
    }
}

/// The `merge` member of a write command's JSON: null when the plain save
/// ran (nothing recorded meanwhile, no draft to keep).
pub fn json(saved: Option<&Saved>) -> Value {
    let Some(saved) = saved else {
        return Value::Null;
    };
    json!({
        "merged": saved.merged,
        "draftKept": saved.draft_kept,
        "resolutions": saved.resolutions.len(),
        "conflicts": conflicts_json(&saved.conflicts),
    })
}

/// `merge.conflicts`: `[{area, reason, prompt}]` (write commands and sync).
pub fn conflicts_json(conflicts: &[Conflict]) -> Value {
    conflicts
        .iter()
        .map(|c| {
            json!({
                "area": area(c.area),
                "reason": c.reason,
                "prompt": c.prompt,
            })
        })
        .collect()
}

fn area(area: Area) -> &'static str {
    match area {
        Area::Frontmatter => "frontmatter",
        Area::Comments => "comments",
        Area::Prose => "prose",
        Area::NewerProtocol => "newer-protocol",
    }
}
