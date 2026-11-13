//! What `move` adds around the file move (rn-eg2, rn-7up): references to
//! the old id in the store's other runes are rewritten, and recorded in the
//! move's own change.

use crate::authors::{self, CommitAuthor};
use crate::{
    engine_for, mailmap_to_record, record_identity, resolve_commit_author, store_relative,
};
use runes_core::cache;
use runes_core::config::Store;
use runes_core::engine::ChangeMeta;
use runes_core::{layout, refs, Result};
use std::path::{Path, PathBuf};

/// Referrers rewritten by a move, store-relative.
#[derive(Default)]
pub struct Rewritten {
    /// Recorded with the move: their file held nothing unrecorded before.
    pub recorded: Vec<PathBuf>,
    /// Drafts and runes with unrecorded edits: rewritten on disk only, so
    /// the move's change does not take their pending edits with it.
    pub left: Vec<PathBuf>,
}

impl Rewritten {
    /// The referrers' ids, sorted.
    pub fn ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = self
            .recorded
            .iter()
            .chain(&self.left)
            .filter_map(|p| layout::path_id(p))
            .collect();
        ids.sort();
        ids
    }
}

/// Rewrite references to `old_id` in `store` to `new_ref` (an id, or
/// `store:id` when the rune left the store), sorting the rewritten files
/// into those the move may record and those it must leave.
pub fn rewrite_refs(store: &Store, old_id: &str, new_ref: &str) -> Result<Rewritten> {
    if old_id == new_ref {
        return Ok(Rewritten::default());
    }
    let engine = engine_for(store)?;
    // Which referrers were clean before the rewrite touched them.
    let mut clean = Vec::new();
    for referrer in cache::referrers(store, old_id)? {
        let rel = PathBuf::from(&referrer.path);
        if engine.is_tracked(&rel)? && !engine.is_modified(&rel)? {
            clean.push(rel);
        }
    }
    let (recorded, left) = refs::rewrite(store, old_id, new_ref)?
        .into_iter()
        .partition(|p| clean.contains(p));
    Ok(Rewritten { recorded, left })
}

/// Record the moved rune's `paths` (absolute) and the clean referrers as
/// ONE change (or leave them all unrecorded with `--no-commit`); referrers
/// with pending edits are re-indexed as they are and named on stderr.
pub fn record_move(
    store: &Store,
    no_commit: bool,
    user_message: Option<&str>,
    default_message: &str,
    user_cfg: &crate::user_config::UserConfig,
    paths: &[PathBuf],
    rewritten: &Rewritten,
) -> Result<bool> {
    let mut rels = store_relative(store, paths);
    if !rewritten.left.is_empty() {
        cache::refresh(store, &rewritten.left, None)?;
        for rel in &rewritten.left {
            eprintln!(
                "note: {} has unrecorded edits; its reference was rewritten on disk and records with them (`runes commit {}`)",
                rel.display(),
                layout::path_id(rel).unwrap_or_default()
            );
        }
    }
    if no_commit && user_message.is_none() {
        rels.extend(rewritten.recorded.iter().cloned());
        cache::refresh(store, &rels, None)?;
        eprintln!(
            "hint: uncommitted changes pending. Will be included in next commit or `runes commit`."
        );
        return Ok(false);
    }
    rels.extend(rewritten.recorded.iter().cloned());
    let message = user_message.unwrap_or(default_message);
    let author = resolve_commit_author(user_cfg, None)?;
    record_together(store, &rels, message, &author)?;
    Ok(true)
}

/// Record `rels` (store-relative) as one change, under the store's lock.
fn record_together(
    store: &Store,
    rels: &[PathBuf],
    message: &str,
    author: &CommitAuthor,
) -> Result<()> {
    let engine = engine_for(store)?;
    let lock = engine.lock_write()?;
    record_identity(store, &author.person())?;
    let mut group = rels.to_vec();
    if mailmap_to_record(store, &engine, &lock)? {
        group.push(PathBuf::from(runes_core::identity::MAILMAP_FILE));
    }
    let mut dirs: Vec<&Path> = rels.iter().filter_map(|p| p.parent()).collect();
    dirs.sort();
    dirs.dedup();
    for dir in dirs {
        layout::prepare_dir(&engine, &lock, dir)?;
    }
    let (authors, claim) = authors::change_authors(store, &engine, &lock, author)?;
    let meta = ChangeMeta {
        message: message.to_string(),
        authors,
        batch: None,
        timestamp: None,
    };
    let mut groups: Vec<(Vec<PathBuf>, ChangeMeta)> = claim.into_iter().collect();
    groups.push((group, meta));
    let recorded = engine.record_each(&lock, &groups)?.pop().flatten();
    drop(lock);
    let when = recorded.is_some().then(crate::now_epoch_secs);
    cache::refresh(store, rels, when)
}
