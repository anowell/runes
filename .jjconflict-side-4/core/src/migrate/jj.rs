//! Reading a jj store, read-only, through `jj-lib` 0.38 (the version Runes
//! wrote these stores with).
//!
//! Nothing here writes to the store: no workspace is loaded, so the working
//! copy is never snapshotted; no repo is loaded at head, so jj never merges
//! operation heads or builds an index. The operation head is read from the
//! `op_heads` directory listing, its view from the operation store, and
//! commits and trees from the commit store.

use super::{Blobs, Change, CommitIn};
use crate::{Error, Result};
use jj_lib::backend::{CommitId, CopyId, FileId, TreeValue};
use jj_lib::commit::Commit;
use jj_lib::config::StackedConfig;
use jj_lib::conflicts::{materialize_tree_value, MaterializedTreeValue};
use jj_lib::matchers::EverythingMatcher;
use jj_lib::merge::Merge;
use jj_lib::merged_tree::{MergedTree, TreeDiffIterator};
use jj_lib::object_id::ObjectId;
use jj_lib::op_store::OperationId;
use jj_lib::repo::{RepoLoader, StoreFactories};
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::settings::UserSettings;
use jj_lib::store::Store;
use pollster::FutureExt;
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

macro_rules! jj {
    ($what:expr, $x:expr) => {
        $x.map_err(|err| Error::new(format!("jj: {}: {}", $what, err)))
    };
}

/// A commit that is not on the main line (left in the backup).
#[derive(Clone, Debug)]
pub struct OffLine {
    pub commit: String,
    pub change: String,
    pub author: String,
    pub secs: i64,
    pub summary: String,
    /// Reached through a main-line merge: its content arrives with that
    /// merge commit, but its own author, date and message do not.
    pub merged: bool,
}

/// What the migration reads from a jj store.
pub struct History {
    /// The single operation head the history was read at.
    pub op_head: String,
    /// The working-copy commit (`@`), not replayed.
    pub wc_commit: String,
    /// `first_ancestors(@-)` without the root commit, oldest first.
    pub main: Vec<CommitIn>,
    /// Main-line commits with more than one parent (diffed against the first).
    pub merges: usize,
    /// Visible commits that are neither on the main line nor `@`.
    pub off_line: Vec<OffLine>,
    /// Files of `@-` (the last main-line commit): path to blob id.
    pub head_tree: BTreeMap<String, String>,
}

/// A jj store opened for reading.
pub struct JjStore {
    root: PathBuf,
    store: Arc<Store>,
    loader: RepoLoader,
}

fn settings() -> Result<UserSettings> {
    UserSettings::from_config(StackedConfig::with_defaults())
        .map_err(|e| Error::new(format!("jj settings: {e}")))
}

/// The ids of the store's operation heads, from the directory listing only.
pub fn op_heads(root: &Path) -> Result<Vec<String>> {
    let dir = root.join(".jj/repo/op_heads/heads");
    let mut out = Vec::new();
    for entry in fs::read_dir(&dir).map_err(|e| Error::new(format!("{}: {e}", dir.display())))? {
        let name = entry?.file_name().to_string_lossy().to_string();
        if !name.starts_with('.') {
            out.push(name);
        }
    }
    out.sort();
    Ok(out)
}

impl JjStore {
    pub fn open(root: &Path) -> Result<Self> {
        let repo = root.join(".jj").join("repo");
        if !repo.is_dir() {
            // A secondary workspace keeps a pointer file here; the store it
            // points to is the one to migrate.
            return Err(Error::new(format!(
                "{} is not a jj store with its own repository",
                root.display()
            )));
        }
        let loader = jj!(
            "load",
            RepoLoader::init_from_file_system(&settings()?, &repo, &StoreFactories::default())
        )?;
        Ok(Self {
            root: root.to_path_buf(),
            store: loader.store().clone(),
            loader,
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn commit(&self, id: &CommitId) -> Result<Commit> {
        jj!("read commit", self.store.get_commit(id))
    }

    fn commit_hex(&self, hex: &str) -> Result<Commit> {
        let id = CommitId::try_from_hex(hex)
            .ok_or_else(|| Error::new(format!("jj: bad commit id {hex}")))?;
        self.commit(&id)
    }

    /// The working-copy commit and visible heads at the single operation
    /// head. Refuses when there is more than one head (concurrent
    /// operations jj has not reconciled yet).
    fn view(&self) -> Result<(String, CommitId, Vec<CommitId>)> {
        let heads = op_heads(&self.root)?;
        let [head] = heads.as_slice() else {
            return Err(Error::new(format!(
                "the jj store has {} operation heads; run the previous runes (or `jj op log`) once to reconcile them, then retry",
                heads.len()
            )));
        };
        let op_id = OperationId::try_from_hex(head)
            .ok_or_else(|| Error::new(format!("jj: bad operation id {head}")))?;
        let op_store = self.loader.op_store();
        let op = jj!("read operation", op_store.read_operation(&op_id).block_on())?;
        let view = jj!("read view", op_store.read_view(&op.view_id).block_on())?;
        let wc = match view.wc_commit_ids.len() {
            1 => view.wc_commit_ids.values().next().cloned(),
            _ => view
                .wc_commit_ids
                .iter()
                .find(|(name, _)| name.as_str() == "default")
                .map(|(_, id)| id.clone()),
        }
        .ok_or_else(|| Error::new("the jj store has no working-copy commit"))?;
        Ok((head.clone(), wc, view.head_ids.iter().cloned().collect()))
    }

    /// Read the whole history to replay (no file contents).
    pub fn history(&self) -> Result<History> {
        let (op_head, wc_id, heads) = self.view()?;
        let wc = self.commit(&wc_id)?;
        let root_id = self.store.root_commit_id().clone();
        let mut chain = Vec::new();
        let mut cursor = wc.parent_ids().first().cloned();
        while let Some(id) = cursor {
            if id == root_id {
                break;
            }
            let commit = self.commit(&id)?;
            cursor = commit.parent_ids().first().cloned();
            chain.push(commit);
        }
        chain.reverse();
        let mut main_ids: HashSet<CommitId> = chain.iter().map(|c| c.id().clone()).collect();
        main_ids.insert(root_id.clone());
        main_ids.insert(wc_id.clone());
        let mut merges = 0;
        let mut main = Vec::with_capacity(chain.len());
        let empty = self.store.empty_merged_tree();
        let mut parent_tree = empty.clone();
        for commit in &chain {
            if commit.parent_ids().len() > 1 {
                merges += 1;
            }
            let tree = commit.tree();
            main.push(self.commit_in(commit, &parent_tree, &tree)?);
            parent_tree = tree;
        }
        // Off the main line: the other parents of main-line merges (review
        // M4), then visible heads, and their ancestors not on it.
        let mut off_line = Vec::new();
        let mut seen: HashSet<CommitId> = HashSet::new();
        let merged_parents: Vec<(CommitId, bool)> = chain
            .iter()
            .flat_map(|c| c.parent_ids().iter().skip(1).cloned())
            .map(|id| (id, true))
            .collect();
        // Popped from the end: merged parents first.
        let mut queue: Vec<(CommitId, bool)> = heads.into_iter().map(|id| (id, false)).collect();
        queue.extend(merged_parents);
        while let Some((id, merged)) = queue.pop() {
            if main_ids.contains(&id) || !seen.insert(id.clone()) {
                continue;
            }
            let commit = self.commit(&id)?;
            queue.extend(commit.parent_ids().iter().cloned().map(|p| (p, merged)));
            off_line.push(OffLine {
                commit: id.hex(),
                change: commit.change_id().reverse_hex(),
                author: commit.author().email.clone(),
                secs: commit.author().timestamp.timestamp.0.div_euclid(1000),
                summary: commit
                    .description()
                    .lines()
                    .next()
                    .unwrap_or("")
                    .to_string(),
                merged,
            });
        }
        off_line.sort_by(|a, b| (a.secs, &a.commit).cmp(&(b.secs, &b.commit)));
        let head_tree = match chain.last() {
            Some(c) => self.files(&c.tree())?,
            None => BTreeMap::new(),
        };
        Ok(History {
            op_head,
            wc_commit: wc_id.hex(),
            main,
            merges,
            off_line,
            head_tree,
        })
    }

    fn commit_in(
        &self,
        commit: &Commit,
        before: &MergedTree,
        after: &MergedTree,
    ) -> Result<CommitIn> {
        let mut changes = Vec::new();
        for entry in TreeDiffIterator::new(before, after, &EverythingMatcher) {
            let path = entry.path.as_internal_file_string().to_string();
            let diff = jj!(format!("diff {path}"), entry.values)?;
            let after = blob_of(&path, &diff.after)?;
            let before = blob_of(&path, &diff.before)?;
            if before != after {
                changes.push(Change { path, after });
            }
        }
        let author = commit.author();
        Ok(CommitIn {
            id: commit.id().hex(),
            change_id: commit.change_id().reverse_hex(),
            author_name: author.name.clone(),
            author_email: author.email.clone(),
            secs: author.timestamp.timestamp.0.div_euclid(1000),
            message: commit.description().trim_end_matches('\n').to_string(),
            changes,
        })
    }

    /// Every file of a tree: path to blob id.
    fn files(&self, tree: &MergedTree) -> Result<BTreeMap<String, String>> {
        let mut out = BTreeMap::new();
        for (path, value) in tree.entries() {
            let path_text = path.as_internal_file_string().to_string();
            let value = jj!(format!("tree {path_text}"), value)?;
            if let Some(blob) = blob_of(&path_text, &value)? {
                out.insert(path_text, blob);
            }
        }
        Ok(out)
    }

    /// The files of commit `hex`.
    pub fn tree_at(&self, hex: &str) -> Result<BTreeMap<String, String>> {
        self.files(&self.commit_hex(hex)?.tree())
    }

    /// The operation head now, for the check just before the swap.
    pub fn current_op_heads(&self) -> Result<Vec<String>> {
        op_heads(&self.root)
    }
}

/// A file's blob id, `None` when absent (or a directory). Conflicts,
/// symlinks and submodules are refused: Runes never wrote them.
fn blob_of(path: &str, value: &Merge<Option<TreeValue>>) -> Result<Option<String>> {
    match value.as_resolved() {
        None => Err(Error::new(format!(
            "{path} is in conflict in the jj history; resolve it with jj first"
        ))),
        Some(None) | Some(Some(TreeValue::Tree(_))) => Ok(None),
        Some(Some(TreeValue::File { id, .. })) => Ok(Some(id.hex())),
        Some(Some(_)) => Err(Error::new(format!(
            "{path} is a symlink or submodule in the jj history; Runes cannot migrate it"
        ))),
    }
}

impl Blobs for JjStore {
    fn read(&self, path: &str, blob: &str) -> Result<Vec<u8>> {
        let id = FileId::try_from_hex(blob)
            .ok_or_else(|| Error::new(format!("jj: bad file id {blob}")))?;
        let repo_path = RepoPathBuf::from_internal_string(path.to_string())
            .map_err(|_| Error::new(format!("jj: bad path {path}")))?;
        let value = Merge::normal(TreeValue::File {
            id,
            executable: false,
            copy_id: CopyId::placeholder(),
        });
        let labels = self.store.empty_merged_tree().labels().clone();
        let materialized = jj!(
            format!("read {path}"),
            materialize_tree_value(&self.store, &repo_path, value, &labels).block_on()
        )?;
        match materialized {
            MaterializedTreeValue::File(mut file) => {
                jj!(format!("read {path}"), file.read_all(&repo_path).block_on())
            }
            _ => Err(Error::new(format!("jj: {path} is not a file"))),
        }
    }
}
