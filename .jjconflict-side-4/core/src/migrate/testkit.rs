//! Small jj stores built with `jj-lib` for tests (no `jj` binary needed):
//! a colocated store, as `runes store init` made them, with a linear
//! history, `@` on top and the files of `@` on disk.

use crate::{Error, Result};
use jj_lib::backend::{CopyId, MillisSinceEpoch, Signature, Timestamp, TreeValue};
use jj_lib::commit::Commit;
use jj_lib::config::StackedConfig;
use jj_lib::merge::Merge;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::ref_name::WorkspaceName;
use jj_lib::repo::{ReadonlyRepo, Repo};
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::settings::UserSettings;
use jj_lib::workspace::Workspace;
use pollster::FutureExt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

macro_rules! t {
    ($x:expr) => {
        $x.map_err(|e| Error::new(format!("jj test store: {e}")))
    };
}

/// A file change: path, and new bytes (`None` deletes it).
pub type Edit<'a> = (&'a str, Option<&'a [u8]>);

/// Builds a jj store commit by commit.
pub struct JjBuilder {
    root: PathBuf,
    repo: Arc<ReadonlyRepo>,
    head: Commit,
    /// The working-copy commit `jj git init` made, rewritten into the first
    /// commit (as Runes did), so it is not left as a stray head.
    init_wc: Option<Commit>,
}

fn settings() -> Result<UserSettings> {
    t!(UserSettings::from_config(StackedConfig::with_defaults()))
}

fn signature(name: &str, email: &str, secs: i64) -> Signature {
    Signature {
        name: name.to_string(),
        email: email.to_string(),
        timestamp: Timestamp {
            timestamp: MillisSinceEpoch(secs * 1000),
            tz_offset: 0,
        },
    }
}

impl JjBuilder {
    /// A new colocated jj store at `root`.
    pub fn init(root: &Path) -> Result<Self> {
        fs::create_dir_all(root)?;
        let (_, repo) = t!(Workspace::init_colocated_git(&settings()?, root))?;
        let head = repo.store().root_commit();
        let init_wc = match repo.view().get_wc_commit_id(WorkspaceName::DEFAULT) {
            Some(id) => Some(t!(repo.store().get_commit(id))?),
            None => None,
        };
        Ok(Self {
            root: root.to_path_buf(),
            repo,
            head,
            init_wc,
        })
    }

    /// Reopen an existing store to add commits after `@-`.
    pub fn open(root: &Path) -> Result<Self> {
        let ws = t!(Workspace::load(
            &settings()?,
            root,
            &jj_lib::repo::StoreFactories::default(),
            &jj_lib::workspace::default_working_copy_factories()
        ))?;
        let repo = t!(ws.repo_loader().load_at_head())?;
        let wc_id = repo
            .view()
            .get_wc_commit_id(WorkspaceName::DEFAULT)
            .cloned()
            .ok_or_else(|| Error::new("no @"))?;
        let wc = t!(repo.store().get_commit(&wc_id))?;
        let head = t!(repo.store().get_commit(&wc.parent_ids()[0]))?;
        Ok(Self {
            root: root.to_path_buf(),
            repo,
            head,
            init_wc: None,
        })
    }

    fn write(&self, base: &Commit, edits: &[Edit]) -> Result<jj_lib::merged_tree::MergedTree> {
        let store = self.repo.store();
        let mut builder = MergedTreeBuilder::new(base.tree());
        for (path, bytes) in edits {
            let repo_path = t!(RepoPathBuf::from_internal_string(path.to_string()))?;
            let value = match bytes {
                Some(bytes) => {
                    let mut reader: &[u8] = bytes;
                    let id = t!(store.write_file(&repo_path, &mut reader).block_on())?;
                    Merge::normal(TreeValue::File {
                        id,
                        executable: false,
                        copy_id: CopyId::placeholder(),
                    })
                }
                None => Merge::absent(),
            };
            builder.set_or_remove(repo_path, value);
        }
        t!(builder.write_tree())
    }

    fn add(
        &mut self,
        parent: &Commit,
        author: (&str, &str),
        secs: i64,
        message: &str,
        edits: &[Edit],
    ) -> Result<Commit> {
        let tree = self.write(parent, edits)?;
        let sig = signature(author.0, author.1, secs);
        let mut tx = self.repo.start_transaction();
        let wc = self
            .init_wc
            .take()
            .filter(|wc| wc.parent_ids() == [parent.id().clone()]);
        let builder = match &wc {
            Some(wc) => tx.repo_mut().rewrite_commit(wc).set_tree(tree),
            None => tx.repo_mut().new_commit(vec![parent.id().clone()], tree),
        };
        let commit = t!(builder
            .set_author(sig.clone())
            .set_committer(sig)
            .set_description(message)
            .write())?;
        if wc.is_some() {
            t!(tx.repo_mut().rebase_descendants())?;
        }
        self.repo = t!(tx.commit("test commit"))?;
        Ok(commit)
    }

    /// A main-line commit on top of the last one.
    pub fn commit(
        &mut self,
        author: (&str, &str),
        secs: i64,
        message: &str,
        edits: &[Edit],
    ) -> Result<String> {
        let parent = self.head.clone();
        let commit = self.add(&parent, author, secs, message, edits)?;
        self.head = commit.clone();
        Ok(jj_lib::object_id::ObjectId::hex(commit.id()))
    }

    /// A commit off the main line, on top of the main line's parent of the
    /// last commit (left as a visible head).
    pub fn side_commit(
        &mut self,
        author: (&str, &str),
        secs: i64,
        message: &str,
        edits: &[Edit],
    ) -> Result<String> {
        let parent = match self.head.parent_ids().first() {
            Some(id) => t!(self.repo.store().get_commit(id))?,
            None => self.repo.store().root_commit(),
        };
        let commit = self.add(&parent, author, secs, message, edits)?;
        Ok(jj_lib::object_id::ObjectId::hex(commit.id()))
    }

    /// A main-line merge of the last commit and `side` (a commit id in
    /// hex); its tree is the last commit's with `edits` applied.
    pub fn merge(
        &mut self,
        side: &str,
        author: (&str, &str),
        secs: i64,
        message: &str,
        edits: &[Edit],
    ) -> Result<String> {
        let side = jj_lib::backend::CommitId::try_from_hex(side)
            .ok_or_else(|| Error::new(format!("bad commit id {side}")))?;
        let parent = self.head.clone();
        let tree = self.write(&parent, edits)?;
        let sig = signature(author.0, author.1, secs);
        let mut tx = self.repo.start_transaction();
        let commit = t!(tx
            .repo_mut()
            .new_commit(vec![parent.id().clone(), side], tree)
            .set_author(sig.clone())
            .set_committer(sig)
            .set_description(message)
            .write())?;
        self.repo = t!(tx.commit("test merge"))?;
        self.head = commit.clone();
        Ok(jj_lib::object_id::ObjectId::hex(commit.id()))
    }

    /// Put `@` (empty) on top of the main line and write its files to disk.
    pub fn finish(self) -> Result<()> {
        let mut tx = self.repo.start_transaction();
        let wc = t!(tx
            .repo_mut()
            .new_commit(vec![self.head.id().clone()], self.head.tree())
            .write())?;
        t!(tx
            .repo_mut()
            .set_wc_commit(WorkspaceName::DEFAULT.to_owned(), wc.id().clone()))?;
        t!(tx.commit("test working copy"))?;
        let store = self.repo.store().clone();
        let reader = super::jj::JjStore::open(&self.root)?;
        for (path, value) in self.head.tree().entries() {
            let path = path.as_internal_file_string().to_string();
            if let Some(Some(TreeValue::File { id, .. })) = t!(value)?.as_resolved() {
                let bytes =
                    super::Blobs::read(&reader, &path, &jj_lib::object_id::ObjectId::hex(id))?;
                let full = self.root.join(&path);
                fs::create_dir_all(full.parent().unwrap_or(&self.root))?;
                fs::write(full, bytes)?;
            }
        }
        drop(store);
        Ok(())
    }
}

/// A rune document: `<kind> "<id>"` frontmatter, a title and a body.
pub fn rune(kind: &str, id: &str, title: &str, body: &str) -> Vec<u8> {
    format!("---\n{kind} \"{id}\" {{\n  status \"todo\"\n}}\n---\n\n# {title}\n\n{body}\n")
        .into_bytes()
}

/// A checksum of every file under `dir` (paths and bytes), to show a
/// directory was not written.
pub fn tree_checksum(dir: &Path) -> Result<String> {
    use sha2::{Digest, Sha256};
    fn walk(root: &Path, dir: &Path, hash: &mut Sha256) -> Result<()> {
        let mut entries: Vec<_> = fs::read_dir(dir)?.collect::<std::io::Result<_>>()?;
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            let path = entry.path();
            let rel = path
                .strip_prefix(root)
                .unwrap_or(&path)
                .to_string_lossy()
                .to_string();
            let kind = entry.file_type()?;
            hash.update(rel.as_bytes());
            if kind.is_dir() {
                hash.update(b"/");
                walk(root, &path, hash)?;
            } else if kind.is_file() {
                hash.update(fs::read(&path)?);
                if let Ok(meta) = entry.metadata() {
                    if let Ok(m) = meta.modified() {
                        hash.update(format!("{m:?}").as_bytes());
                    }
                }
            }
        }
        Ok(())
    }
    let mut hash = Sha256::new();
    walk(dir, dir, &mut hash)?;
    Ok(data_encoding::HEXLOWER.encode(&hash.finalize()))
}
