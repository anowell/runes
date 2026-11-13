//! Merge on save and the draft fold (rn-ghj; `docs/merge-protocol.md`,
//! "When the merge runs").
//!
//! A command that edits a rune knows the recorded state it started from: its
//! [`Base`]. When it saves and that state has moved (another process
//! recorded meanwhile), its edit is recorded as a change made *from the
//! base*, so on the store it is concurrent with what was recorded since,
//! exactly as if it had come from another replica. [`super::resolve`] then
//! merges the two under protocol v1: comments ordered, the status/assignee
//! pair and other single values by the ladder, labels and deps per element,
//! prose conflicts escalated. Nothing is overwritten.
//!
//! An unrecorded draft in the working copy that is not the command's own is
//! never recorded by it. It is folded instead: recorded as a temporary change
//! made from its own base, applied on a fork of the channel on top of what is
//! recorded now, resolved there, and the result written to the working copy.
//! The fork lives in a transaction that is never committed and the temporary
//! change files are removed, so the draft stays an unrecorded edit of the
//! working copy, made from the new recorded state.
//!
//! Order, for crash safety: every change and text is computed first; the
//! working copy is written next; the command's own change is applied to the
//! channel last. A crash before the write changes nothing visible; a crash
//! between the write and the apply leaves the merged text as an unrecorded
//! edit (the next `runes commit <id>` records it); nothing is ever reverted.

use super::graph::{e, View};
use super::history::{FileRef, History};
use super::{conflicts_of, resolve, resolve_file, Conflict, Report, Resolution};
use crate::engine::raw::{self, RawChannel, RawTxn};
use crate::engine::{Author, ChangeHash, ChangeMeta, Engine, WriteLock};
use crate::{Error, Result};
use pc::{Hash, MutTxnT, MutTxnTExt, TxnTExt};
use pijul_core as pc;
use std::path::{Path, PathBuf};

/// Scratch channels, only ever inside transactions that are not committed.
const BASE_CHANNEL: &str = "runes-save-base";
const REPLAY_CHANNEL: &str = "runes-save-replay";
const PREVIEW_CHANNEL: &str = "runes-save-preview";

/// The recorded state of a rune file an edit was made from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Base {
    /// Store-relative path of the file then.
    pub path: PathBuf,
    /// Its recorded text then.
    pub text: String,
    /// The changes touching it then, oldest first.
    pub(super) changes: Vec<Hash>,
}

impl Base {
    /// The recorded state of the tracked file `path` now; `None` when the
    /// file is not tracked (a draft never recorded).
    pub fn of(engine: &Engine, path: &Path) -> Result<Option<Base>> {
        let changes = engine.raw_history(path)?;
        if changes.is_empty() {
            return Ok(None);
        }
        let Some(text) = engine.recorded_text(path)? else {
            return Ok(None);
        };
        Ok(Some(Base {
            path: path.to_path_buf(),
            text,
            changes,
        }))
    }

    /// Whether nothing touching the file was recorded since this base (the
    /// file now at `path`, which a move may have changed).
    pub fn is_current(&self, engine: &Engine, path: &Path) -> Result<bool> {
        Ok(engine.raw_history(path)? == self.changes)
    }
}

/// What to save for one rune file.
pub struct Edit<'a> {
    /// Where the file is now (store-relative).
    pub path: &'a Path,
    /// The command's own result (the whole file) and the state it was made
    /// from, to record. `None` records nothing: only `draft` is folded.
    pub result: Option<(&'a str, &'a Base, &'a ChangeMeta)>,
    /// An unrecorded draft in the working copy (the whole file) and the
    /// state it was made from; it stays unrecorded, on top of the result.
    pub draft: Option<(&'a str, &'a Base)>,
}

/// What [`save`] did.
#[derive(Clone, Debug, Default)]
pub struct Saved {
    /// The command's change, if it changed anything.
    pub change: Option<ChangeHash>,
    /// Whether the result met changes recorded since its base, so that it
    /// was merged with them.
    pub merged: bool,
    /// The text recorded for the file now, as a working copy shows it
    /// (conflict markers included).
    pub recorded: String,
    /// The text written to the working copy: `recorded`, or the draft
    /// folded on top of it.
    pub file: String,
    /// Resolutions recorded on the store for the merge.
    pub resolutions: Vec<Resolution>,
    /// Conflicts left: those of the recorded merge (as every replica
    /// reports them), then those of the folded draft, which exist only in
    /// the working copy.
    pub conflicts: Vec<Conflict>,
    /// Whether the working copy keeps an unrecorded draft.
    pub draft_kept: bool,
}

/// Save one rune file: record the command's result as an edit made from its
/// base and merge it with what was recorded since (protocol v1), fold a
/// draft that is not the command's own on top, and write the working copy.
/// The caller holds the write lock for the whole call and passes the
/// file's current tracked name (a concurrent move is followed by id).
pub fn save(engine: &Engine, lock: &WriteLock, edit: &Edit) -> Result<Saved> {
    let name = raw::raw_internal(edit.path)?;
    let history = engine.raw_history(edit.path)?;
    if history.is_empty() {
        return Err(Error::new(format!(
            "{} is no longer tracked in this store",
            edit.path.display()
        )));
    }
    let ours = match edit.result {
        Some((text, base, meta)) => record_from(engine, base, edit.path, &name, text, meta)?,
        None => None,
    };
    if let Some(h) = ours {
        // Made here, by the command's author: push signs it.
        engine.raw_note_recorded_here(h)?;
    }
    let merged = edit
        .result
        .is_some_and(|(_, base, _)| base.changes != history);
    let full = engine.root().join(edit.path);
    // What the plan is made against: the file as it is now (the caller
    // read its draft from it, or placed the draft elsewhere, as `move`
    // does). A direct edit (an editor does not take the lock) that lands
    // while the plan is computed is seen just before the write and folded
    // as a draft, never overwritten (review H2).
    let mut expect: Option<Vec<u8>> = std::fs::read(&full).ok();
    // A draft found only at write time was made from the recorded state:
    // read lazily, as the common save has none.
    let mut draft_base: Option<Base> = edit.draft.map(|(_, base)| base.clone());

    let mut draft_text: Option<String> = edit.draft.map(|(t, _)| t.to_string());
    let mut temporary_all: Vec<Hash> = Vec::new();
    let mut tries = 0;
    let preview = loop {
        let draft = match (&draft_text, &draft_base) {
            (Some(text), Some(base)) => {
                record_from(engine, base, edit.path, &name, text, &draft_meta())?
            }
            _ => None,
        };
        raw::raw_crash_point("save-after-changes");
        crate::engine::pause_point("save-before-write");
        let preview = preview(engine, edit.path, &name, ours, draft)?;
        temporary_all.extend(&preview.temporary);
        let on_disk = std::fs::read(&full).ok();
        if on_disk == expect || on_disk.as_deref() == Some(preview.file.as_bytes()) {
            if on_disk.as_deref() != Some(preview.file.as_bytes()) {
                crate::write_atomic(&full, &preview.file)?;
            }
            break preview;
        }
        // The file changed since the plan: fold what it holds now.
        tries += 1;
        if tries > 3 {
            return Err(Error::new(format!(
                "{} keeps changing on disk while it is saved; nothing was written or recorded. Run the command again.",
                edit.path.display()
            )));
        }
        let Some(now) = on_disk else {
            return Err(Error::new(format!(
                "{} was removed while it was saved; nothing was written or recorded",
                edit.path.display()
            )));
        };
        draft_text = Some(String::from_utf8(now.clone()).map_err(|_| {
            Error::new(format!(
                "{} is not UTF-8 text; nothing was written or recorded",
                edit.path.display()
            ))
        })?);
        expect = Some(now);
        if draft_base.is_none() {
            // Nothing of this save is on the channel yet: this is the
            // recorded state the new draft was made from.
            draft_base = Base::of(engine, edit.path)?;
        }
    };
    raw::raw_crash_point("save-after-write");
    let mut report = Report::default();
    if let Some(h) = ours {
        {
            let (txn, channel) = engine.raw_txn()?;
            e!(
                "apply",
                txn.write()
                    .apply_change_rec(engine.raw_changes(), &mut *channel.write(), &h)
            )?;
            e!("commit", txn.commit())?;
        }
        raw::raw_crash_point("save-after-apply");
        if merged {
            report = resolve(engine, lock, &[edit.path.to_path_buf()])?;
        }
    }
    // The fork-only changes (the draft's, and resolutions built with it)
    // are not on the channel: their files go.
    drop_temporary(engine, &temporary_all)?;
    let mut conflicts = report.conflicts;
    conflicts.extend(preview.fold_conflicts);
    Ok(Saved {
        change: ours.map(raw::change_hash),
        merged,
        draft_kept: preview.file != preview.recorded,
        recorded: preview.recorded,
        file: preview.file,
        resolutions: report.resolutions,
        conflicts,
    })
}

/// Remove the files of fork-only changes (a draft's temporary change, and
/// resolutions built on the fork with it). Invariant: none of them is on
/// the channel when a command returns. One that is would be a person's
/// unrecorded draft recorded under `unrecorded draft`, which no other
/// replica has: it is an error, never kept quietly (its file stays, for
/// the investigation).
pub(super) fn drop_temporary(engine: &Engine, temporary: &[Hash]) -> Result<()> {
    let (txn, channel) = engine.raw_txn()?;
    for h in temporary {
        if e!("has", txn.read().has_change(&channel, h))?.is_some() {
            return Err(Error::new(format!(
                "internal error: the temporary change {} of a draft fold is on the channel",
                pc::Base32::to_base32(h)
            )));
        }
        let _ = std::fs::remove_file(engine.raw_changes().filename(h));
    }
    Ok(())
}

/// Author name of a draft's temporary change. A draft is a person's edit,
/// so it is not authored `runes`: the field resolver takes its lines as a
/// person's (review C1).
pub const DRAFT_AUTHOR: &str = "unrecorded draft";

/// Meta of a draft's temporary change: never on the channel, but its
/// timestamp (now) puts the draft last in the ladder.
pub(super) fn draft_meta() -> ChangeMeta {
    ChangeMeta::new("draft (temporary)", Author::new(DRAFT_AUTHOR, ""))
}

/// Record `text` as the file `name` (now at `path`) made from `base`, on a
/// channel holding the base's state, in a transaction that is never
/// committed. The change file is saved; nothing is applied. The channel is
/// a fork of the store's with the changes recorded since the base undone,
/// so the cost grows with what changed meanwhile; if one cannot be undone
/// on the fork, the base's changes are replayed instead (cost: the file's
/// history).
pub(super) fn record_from(
    engine: &Engine,
    base: &Base,
    path: &Path,
    name: &str,
    text: &str,
    meta: &ChangeMeta,
) -> Result<Option<Hash>> {
    let now = engine.raw_history(path)?;
    let known: std::collections::HashSet<&Hash> = base.changes.iter().collect();
    let newer: Vec<Hash> = now
        .iter()
        .rev()
        .filter(|h| !known.contains(h))
        .copied()
        .collect();
    let complete = base.changes.iter().all(|h| now.contains(h));
    let (txn, main) = engine.raw_txn()?;
    let scratch = match complete
        .then(|| fork_back(engine, &txn, &main, &newer))
        .transpose()
    {
        Ok(Some(channel)) => channel,
        _ => replay(engine, &txn, &base.changes)?,
    };
    // Moved since the base: record under the base's name, so the change is
    // an edit, not a second move.
    let base_name = raw::raw_internal(&base.path)?;
    if base_name != name && !e!("tracked", txn.read().is_tracked(&base_name))? {
        e!("rename", txn.write().move_file(name, &base_name, 0))?;
    }
    // Dropped uncommitted: the scratch channel and the rename never existed.
    engine.raw_record_text(&txn, &scratch, &base_name, text.as_bytes(), meta)
}

/// A fork of `main` with `newer` (newest first) unrecorded.
pub(super) fn fork_back(
    engine: &Engine,
    txn: &RawTxn,
    main: &RawChannel,
    newer: &[Hash],
) -> Result<RawChannel> {
    let name = pc::small_string::SmallString::from_str(BASE_CHANNEL);
    e!("drop scratch", txn.write().drop_channel(&name))?;
    let fork = e!("fork", txn.write().fork(main, &name))?;
    for h in newer {
        let mut touched = Default::default();
        e!(
            "undo on fork",
            txn.write()
                .unrecord(engine.raw_changes(), &fork, h, 0, &mut touched)
        )?;
    }
    Ok(fork)
}

/// A fresh channel holding `changes` (and what they depend on).
fn replay(engine: &Engine, txn: &RawTxn, changes: &[Hash]) -> Result<RawChannel> {
    let scratch = scratch_channel(txn, REPLAY_CHANNEL)?;
    for h in changes {
        e!(
            "replay base",
            txn.write()
                .apply_change_rec(engine.raw_changes(), &mut *scratch.write(), h)
        )?;
    }
    Ok(scratch)
}

fn scratch_channel(txn: &RawTxn, name: &str) -> Result<RawChannel> {
    let name = pc::small_string::SmallString::from_str(name);
    e!("drop scratch", txn.write().drop_channel(&name))?;
    e!("scratch channel", txn.write().open_or_create_channel(&name))
}

pub(super) struct Preview {
    pub recorded: String,
    pub file: String,
    pub fold_conflicts: Vec<Conflict>,
    /// Changes that exist only on the fork.
    pub temporary: Vec<Hash>,
}

/// On a fork of the channel (never committed): apply `ours` and resolve,
/// then apply the draft and resolve; the file's text after each.
pub(super) fn preview(
    engine: &Engine,
    path: &Path,
    name: &str,
    ours: Option<Hash>,
    draft: Option<Hash>,
) -> Result<Preview> {
    let (txn, main) = engine.raw_txn()?;
    let fork_name = pc::small_string::SmallString::from_str(PREVIEW_CHANNEL);
    e!("drop fork", txn.write().drop_channel(&fork_name))?;
    let fork = e!("fork", txn.write().fork(&main, &fork_name))?;
    let v0 = Engine::raw_file_vertex(&txn, name)?
        .ok_or_else(|| Error::new(format!("{name} is not tracked")))?;
    let mut report = Report::default();
    let view = View::new(engine.raw_changes(), &txn, &fork);
    if let Some(h) = ours {
        e!(
            "apply",
            txn.write()
                .apply_change_rec(engine.raw_changes(), &mut *fork.write(), &h)
        )?;
        resolve_file(&view, path, v0, &mut report, false)?;
    }
    let recorded = view.text(v0)?;
    let mut temporary = Vec::new();
    let mut fold_conflicts = Vec::new();
    if let Some(t) = draft {
        temporary.push(t);
        let before = report.resolutions.len();
        e!(
            "apply draft",
            txn.write()
                .apply_change_rec(engine.raw_changes(), &mut *fork.write(), &t)
        )?;
        let (_, stuck) = resolve_file(&view, path, v0, &mut report, false)?;
        temporary.extend(
            report.resolutions[before..]
                .iter()
                .map(|r| raw::pijul_hash(r.change)),
        );
        let file = FileRef::new(&view, v0)?;
        let hist = History::read(&view, &file)?;
        let items = view.items(v0)?;
        let id = crate::layout::path_id(path);
        fold_conflicts = conflicts_of(&view, path, id.as_deref(), &hist, &items, &stuck)?;
    }
    let file = view.text(v0)?;
    // Dropped uncommitted: the fork never existed.
    Ok(Preview {
        recorded,
        file,
        fold_conflicts,
        temporary,
    })
}
