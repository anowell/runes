//! Recording a [`Plan`] into a new Pijul store.

use super::plan::{materialize, Op, Plan, Step};
use super::{authors, Blobs, CommitIn};
use crate::engine::{ChangeHash, ChangeMeta, Engine, StoreId, WriteLock};
use crate::identity::{Identity, MAILMAP_FILE};
use crate::layout::{self, Bucket};
use crate::{Error, Result};
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

/// Applies plan steps to a store's files and tree.
pub struct Replayer<'a> {
    engine: &'a Engine,
    lock: WriteLock,
    epoch_year: i16,
    prepared: HashSet<PathBuf>,
}

/// A new store at `root` for a plan: a fresh store id whose epoch year is
/// the year of the earliest commit.
pub fn init(root: &Path, plan: &Plan) -> Result<Engine> {
    if root.exists() {
        return Err(Error::new(format!("{} already exists", root.display())));
    }
    let mut bytes = [0u8; 32];
    crate::engine::os_random(&mut bytes)?;
    fs::create_dir_all(root)?;
    Engine::init_with_id(root, &StoreId::new(bytes, plan.epoch_year))
}

impl<'a> Replayer<'a> {
    pub fn new(engine: &'a Engine) -> Result<Self> {
        Ok(Self {
            lock: engine.lock_write()?,
            epoch_year: engine.store_id()?.epoch_year,
            engine,
            prepared: HashSet::new(),
        })
    }

    /// Project and bucket directories of `path`, by their fixed-content
    /// changes, once per directory.
    fn prepare(&mut self, path: &str) -> Result<()> {
        let dir = Path::new(path)
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_default();
        if self.prepared.contains(&dir) {
            return Ok(());
        }
        layout::prepare(self.engine, &self.lock, Path::new(path))?;
        self.prepared.insert(dir);
        Ok(())
    }

    /// `.mailmap` comes from the fixed-content change Runes makes for it
    /// (rn-esd review finding 8), as `runes commit` does, so a migrated
    /// store and a fresh one create it the same way; jj's text is then
    /// recorded as an edit of the empty file.
    fn prepare_mailmap(&self) -> Result<()> {
        let path = Path::new(MAILMAP_FILE);
        if self.engine.is_tracked(path)? {
            return Ok(());
        }
        if let Some((message, secs)) =
            crate::engine::store_paths::bookkeeping_entry(MAILMAP_FILE, self.epoch_year)
        {
            self.engine.ensure_file(&self.lock, path, &message, secs)?;
        }
        Ok(())
    }

    /// Remove `path`'s parent directories that are left empty, up to (not
    /// including) project and bucket directories. Returns those removed.
    fn prune(&self, path: &str) -> Result<Vec<PathBuf>> {
        let mut out = Vec::new();
        let mut dir = Path::new(path).parent();
        while let Some(d) = dir {
            let parts = d.components().count();
            let is_bucket = parts == 2
                && d.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| Bucket::parse(n, self.epoch_year).is_some());
            if parts < 2 || is_bucket {
                break;
            }
            let full = self.engine.root().join(d);
            let empty = fs::read_dir(&full).is_ok_and(|mut it| it.next().is_none());
            if !empty {
                break;
            }
            fs::remove_dir(&full)?;
            out.push(d.to_path_buf());
            dir = d.parent();
        }
        Ok(out)
    }

    /// Apply a step's ops to the files and tree. Returns the paths to record.
    pub fn apply(&mut self, step: &Step, blobs: &dyn Blobs) -> Result<Vec<PathBuf>> {
        let root = self.engine.root().to_path_buf();
        let mut paths = Vec::new();
        for op in &step.ops {
            match op {
                Op::Delete(path) => {
                    let full = root.join(path);
                    if full.is_file() {
                        fs::remove_file(&full)?;
                    }
                    paths.push(PathBuf::from(path));
                    paths.extend(self.prune(path)?);
                }
                Op::Move { from, to } => {
                    self.prepare(to)?;
                    self.engine
                        .move_path(&self.lock, Path::new(from), Path::new(to))?;
                    paths.push(PathBuf::from(from));
                    paths.push(PathBuf::from(to));
                    paths.extend(self.prune(from)?);
                }
                Op::Write { path, content } => {
                    if path == MAILMAP_FILE {
                        self.prepare_mailmap()?;
                    }
                    self.prepare(path)?;
                    let full = root.join(path);
                    if let Some(parent) = full.parent() {
                        fs::create_dir_all(parent)?;
                    }
                    fs::write(&full, materialize(content, blobs)?)?;
                    paths.push(PathBuf::from(path));
                }
            }
        }
        Ok(paths)
    }

    /// Apply and record one commit's step as one change.
    pub fn commit(
        &mut self,
        step: &Step,
        commit: &CommitIn,
        blobs: &dyn Blobs,
        person: Option<&Identity>,
    ) -> Result<Option<ChangeHash>> {
        if step.ops.is_empty() {
            return Ok(None);
        }
        let paths = self.apply(step, blobs)?;
        let meta = ChangeMeta {
            message: commit.message.clone(),
            authors: authors(&commit.author_name, &commit.author_email, person),
            batch: None,
            timestamp: None,
        };
        self.engine
            .record_dated(&self.lock, &paths, &meta, commit.secs)
    }
}

/// Replay every main-line commit. `progress(done, total)` is called after
/// each. Returns each commit's change (`None` when it changed nothing that
/// is carried over).
pub fn replay(
    engine: &Engine,
    commits: &[CommitIn],
    plan: &Plan,
    blobs: &dyn Blobs,
    person: Option<&Identity>,
    progress: &mut dyn FnMut(usize, usize),
) -> Result<Vec<Option<ChangeHash>>> {
    let mut replayer = Replayer::new(engine)?;
    let mut out = Vec::with_capacity(commits.len());
    for (i, (commit, step)) in commits.iter().zip(&plan.steps).enumerate() {
        let hash = replayer
            .commit(step, commit, blobs, person)
            .map_err(|e| Error::new(format!("commit {} ({}): {e}", i + 1, short(&commit.id))))?;
        out.push(hash);
        progress(i + 1, commits.len());
    }
    Ok(out)
}

fn short(id: &str) -> &str {
    &id[..id.len().min(12)]
}
