//! One-time conversion of a jj store to a Pijul store (rn-uf6), reached
//! through `runes store doctor <store> --from-jj`. Built to be deleted once
//! the user's stores are converted, with the `migrate-jj` feature and
//! `jj-lib`.
//!
//! - [`jj`] reads the jj store without writing to it.
//! - [`plan`] decides what each jj commit becomes (pure; the dry run).
//! - [`replay`] records the plan into a new store, one change per commit,
//!   with the commit's date, message and authors.
//! - [`verify`] compares the result with jj on a separate code path.
//! - [`cutover`] swaps the stores behind a recovery marker.
//!
//! Authors ([`authors`], rn-a2j): a commit by `<agent>@agents.localhost`
//! becomes two entries, the person first and then the agent (`role agent`,
//! `session jj`, `on-behalf-of` the person). The person is the one the
//! author name names (`codex (on behalf of <person>)`), else the person
//! running the migration: which person an agent acted for is not recorded
//! in jj otherwise, so that part is assumed. Other commits have one entry,
//! the jj author's name and email; a commit with no author gets
//! `{name = "unknown"}`. No entry carries a key and no change is signed:
//! nobody signed that history.

pub mod cutover;
pub mod jj;
pub mod plan;
pub mod refs;
pub mod replay;
pub mod run;
#[doc(hidden)]
pub mod testkit;
pub mod verify;

use crate::authorship;
use crate::engine::Author;
use crate::identity::Identity;
use crate::{Error, Result};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

/// One file a commit adds, edits (`after` is its new blob) or deletes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    pub path: String,
    pub after: Option<String>,
}

/// A jj commit, as the migration needs it.
#[derive(Clone, Debug)]
pub struct CommitIn {
    pub id: String,
    pub change_id: String,
    pub author_name: String,
    pub author_email: String,
    /// Author date, seconds since the epoch.
    pub secs: i64,
    pub message: String,
    pub changes: Vec<Change>,
}

/// File contents by path and blob id.
pub trait Blobs {
    fn read(&self, path: &str, blob: &str) -> Result<Vec<u8>>;
}

/// Agent authors' email domain in jj stores.
pub const AGENT_DOMAIN: &str = "@agents.localhost";
/// The session of migrated agent entries (the real one is unknown).
pub const MIGRATED_SESSION: &str = "jj";

/// The author entries of a migrated commit (see the module doc).
pub fn authors(name: &str, email: &str, person: Option<&Identity>) -> Vec<Author> {
    let person_author = |p: &Identity| Author {
        name: p.real_name().unwrap_or_default().to_string(),
        email: p.email.clone().unwrap_or_default(),
        ..Author::default()
    };
    if let Some(agent) = email.strip_suffix(AGENT_DOMAIN) {
        let named = name
            .split_once("(on behalf of ")
            .and_then(|(_, rest)| rest.strip_suffix(')'))
            .map(Identity::parse);
        let who = named.or_else(|| person.cloned());
        return match who {
            Some(p) => vec![
                person_author(&p),
                authorship::agent_entry(agent, MIGRATED_SESSION, &p),
            ],
            None => vec![
                Author::new("unknown", ""),
                authorship::agent_entry(agent, MIGRATED_SESSION, &Identity::default()),
            ],
        };
    }
    if name.is_empty() && email.is_empty() {
        return vec![Author::new("unknown", "")];
    }
    vec![person_author(&Identity::from_parts(name, email))]
}

/// How to treat uncommitted changes in the jj working copy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Uncommitted {
    /// Stop and say so (the default).
    Refuse,
    /// Lay them over the new store as unrecorded edits.
    Carry,
    /// Leave them in the backup only.
    Leave,
}

impl Uncommitted {
    pub fn parse(text: &str) -> Result<Self> {
        match text {
            "refuse" => Ok(Self::Refuse),
            "carry" => Ok(Self::Carry),
            "leave" => Ok(Self::Leave),
            _ => Err(Error::new(format!(
                "--uncommitted takes refuse, carry or leave, not '{text}'"
            ))),
        }
    }
}

/// Blob ids standing for a file on disk rather than in jj.
const DISK_BLOB: &str = "disk:";

/// Reads jj blobs, and files on disk for [`DISK_BLOB`] ids.
pub struct WithDisk<'a> {
    pub jj: &'a dyn Blobs,
    pub root: &'a Path,
}

impl Blobs for WithDisk<'_> {
    fn read(&self, path: &str, blob: &str) -> Result<Vec<u8>> {
        if blob.starts_with(DISK_BLOB) {
            return Ok(fs::read(self.root.join(path))?);
        }
        self.jj.read(path, blob)
    }
}

/// Whether a store-relative path is never migrated (`.DS_Store`).
pub fn is_junk(path: &str) -> bool {
    path.rsplit('/').next() == Some(".DS_Store")
}

/// Every file on disk in a jj store outside `.jj` and `.git`, junk left out.
pub fn disk_files(root: &Path) -> Result<BTreeMap<String, Vec<u8>>> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) -> Result<()> {
        let mut entries: Vec<_> = fs::read_dir(dir)?.collect::<std::io::Result<_>>()?;
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            let path = entry.path();
            let rel = path
                .strip_prefix(root)
                .map_err(|e| Error::new(e.to_string()))?
                .to_string_lossy()
                .replace('\\', "/");
            if rel == ".jj" || rel == ".git" || is_junk(&rel) {
                continue;
            }
            let kind = entry.file_type()?;
            if kind.is_dir() {
                walk(root, &path, out)?;
            } else if kind.is_file() {
                out.insert(rel, fs::read(&path)?);
            }
        }
        Ok(())
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out)?;
    Ok(out)
}

/// A digest of the files on disk (the working copy), to notice edits
/// made while the migration ran.
pub fn disk_digest(root: &Path) -> Result<String> {
    let mut hash = Sha256::new();
    for (path, bytes) in disk_files(root)? {
        hash.update((path.len() as u64).to_le_bytes());
        hash.update(path.as_bytes());
        hash.update((bytes.len() as u64).to_le_bytes());
        hash.update(&bytes);
    }
    Ok(data_encoding::HEXLOWER.encode(&hash.finalize()))
}

/// The working copy's differences from the last commit's tree.
pub fn working_copy_changes(
    root: &Path,
    head_tree: &BTreeMap<String, String>,
    blobs: &dyn Blobs,
) -> Result<Vec<Change>> {
    let disk = disk_files(root)?;
    let mut out = Vec::new();
    for (path, blob) in head_tree {
        if is_junk(path) {
            continue;
        }
        match disk.get(path) {
            None => out.push(Change {
                path: path.clone(),
                after: None,
            }),
            Some(bytes) => {
                if *bytes != blobs.read(path, blob)? {
                    out.push(Change {
                        path: path.clone(),
                        after: Some(format!("{DISK_BLOB}{path}")),
                    });
                }
            }
        }
    }
    for path in disk.keys() {
        if !head_tree.contains_key(path) {
            out.push(Change {
                path: path.clone(),
                after: Some(format!("{DISK_BLOB}{path}")),
            });
        }
    }
    out.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn author_mapping() {
        let me = Identity::parse("Ann <ann@example.com>");
        let human = authors("Bo", "bo@example.com", Some(&me));
        assert_eq!(human, vec![Author::new("Bo", "bo@example.com")]);
        // A name that restates the email is not a name.
        let bare = authors("bo@example.com", "bo@example.com", Some(&me));
        assert_eq!(bare, vec![Author::new("", "bo@example.com")]);

        let codex = authors(
            "codex (on behalf of cy@example.com)",
            "codex@agents.localhost",
            Some(&me),
        );
        assert_eq!(codex.len(), 2);
        assert_eq!(codex[0], Author::new("", "cy@example.com"));
        assert_eq!(codex[1].name, "codex");
        assert_eq!(
            codex[1].extra.get("role").map(String::as_str),
            Some("agent")
        );
        assert_eq!(
            codex[1].extra.get("on-behalf-of").map(String::as_str),
            Some("cy@example.com")
        );
        assert_eq!(
            codex[1].extra.get("session").map(String::as_str),
            Some("jj")
        );

        // Nobody named: the person running the migration.
        let claude = authors(
            "claude@agents.localhost",
            "claude@agents.localhost",
            Some(&me),
        );
        assert_eq!(claude[0], Author::new("Ann", "ann@example.com"));
        assert_eq!(claude[1].name, "claude");
        assert_eq!(
            claude[1].extra.get("on-behalf-of").map(String::as_str),
            Some("ann@example.com")
        );

        assert_eq!(authors("", "", Some(&me)), vec![Author::new("unknown", "")]);
    }
}
