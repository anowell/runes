//! What `move` adds around the file move (rn-eg2, rn-7up): references to
//! the old id in the store's other runes are rewritten, and recorded in the
//! move's own change.

use crate::{engine_for, record_identity, resolve_commit_author, store_relative};
use runes_core::cache;
use runes_core::config::Store;
use runes_core::engine::{self, ChangeMeta};
use runes_core::identity::Identity;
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
    let (name, email) = resolve_commit_author(user_cfg, None)?;
    record_together(store, &rels, message, &name, &email)?;
    Ok(true)
}

/// Record `rels` (store-relative) as one change, under the store's lock.
fn record_together(
    store: &Store,
    rels: &[PathBuf],
    message: &str,
    name: &str,
    email: &str,
) -> Result<()> {
    let engine = engine_for(store)?;
    let lock = engine.lock_write()?;
    record_identity(store, &Identity::from_parts(name, email))?;
    let mut group = rels.to_vec();
    let mailmap = PathBuf::from(runes_core::identity::MAILMAP_FILE);
    if runes_core::identity::Mailmap::path(&store.path).exists()
        && engine.is_modified(&mailmap).unwrap_or(true)
    {
        group.push(mailmap);
    }
    let mut dirs: Vec<&Path> = rels.iter().filter_map(|p| p.parent()).collect();
    dirs.sort();
    dirs.dedup();
    for dir in dirs {
        layout::prepare_dir(&engine, &lock, dir)?;
    }
    let meta = ChangeMeta::new(message, engine::Author::new(name, email));
    let recorded = engine.record(&lock, &group, &meta)?;
    drop(lock);
    let when = recorded.is_some().then(crate::now_epoch_secs);
    cache::refresh(store, rels, when)
}
