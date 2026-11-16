//! Optional graph-hash evidence for incoming draft detection. The source is
//! configured by the receiving application, never by a peer.

use super::{ArcTxn, ChannelRef, Engine, LogPosition};
use crate::Result;
use pc::pristine::{ChangeId, Position};
use pijul_core as pc;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// A file as identified in the native snapshot before an incoming batch.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RecordedFile {
    pub path: String,
    /// Stable external inode vertex (`Engine::file_key`), not the rune ID.
    pub key: String,
}

/// Optional, receiver-owned cache of graph-derived hashes. Implementations must
/// return only rows from the exact root and checkpoint requested, read in one
/// snapshot. Unknown or unreadable state returns no evidence; it never certifies
/// working-copy hashes. Hashes use the index's recorded-content representation.
pub trait RecordedHashSource: Send + Sync {
    fn snapshot(
        &self,
        root: &Path,
        position: &LogPosition,
        files: &[RecordedFile],
    ) -> Result<BTreeMap<RecordedFile, String>>;
}

/// Evidence remains tied to its pre-batch state when forwarded to merge's plan.
/// Every consumer compares freshly read bytes; a prior clean boolean is unsafe.
pub(crate) struct BeforeHashes {
    pub position: LogPosition,
    hashes: BTreeMap<Position<ChangeId>, (String, String)>,
}

fn plain_hash(bytes: &[u8]) -> Option<String> {
    // The index normalizes marker labels. Such a hash cannot certify exact
    // output for exchange; leave all marker-like content to the old renderer.
    if bytes.split(|b| *b == b'\n').any(|line| {
        line.starts_with(b">>>>>>>") || line.starts_with(b"=======") || line.starts_with(b"<<<<<<<")
    }) {
        return None;
    }
    Some(blake3::hash(bytes).to_hex()[..32].to_string())
}

impl BeforeHashes {
    pub fn matches(&self, vertex: Position<ChangeId>, path: &str, bytes: &[u8]) -> bool {
        self.hashes
            .get(&vertex)
            .is_some_and(|(old, hash)| old == path && plain_hash(bytes).as_ref() == Some(hash))
    }
}

pub(crate) struct Detection {
    pub drafts: BTreeMap<String, Vec<u8>>,
    pub before: BeforeHashes,
    pub cached: usize,
    pub rendered: usize,
}

impl Engine {
    /// The actual pre-output exchange detector, including native identities,
    /// optional cache snapshot, disk reads and fallback rendering.
    pub(crate) fn detect_drafts(
        &self,
        txn: &ArcTxn<pc::pristine::sanakirja::Txn>,
        channel: &ChannelRef<pc::pristine::sanakirja::Txn>,
        paths: &[(Option<String>, Option<String>)],
        source: Option<&dyn RecordedHashSource>,
    ) -> Result<Detection> {
        let position = Self::position_in(txn, channel)?;
        let mut identities = Vec::with_capacity(paths.len());
        let mut files = Vec::with_capacity(paths.len());
        for (old, new) in paths {
            let at = old
                .as_ref()
                .or(new.as_ref())
                .expect("a touched file has a path");
            let vertex = match old {
                Some(old) => Self::file_vertex(txn, old)?,
                None => None,
            };
            let file = match vertex {
                Some(vertex) => {
                    let file = RecordedFile {
                        path: at.clone(),
                        key: self.key_of_position(&*txn.read(), &vertex)?,
                    };
                    files.push(file.clone());
                    Some(file)
                }
                None => None,
            };
            identities.push((at, vertex, file));
        }
        // This cache is derived and optional. Damage, an unavailable database,
        // or a stale checkpoint must not reject a valid incoming batch.
        let hashes = source
            .and_then(|s| s.snapshot(self.root(), &position, &files).ok())
            .unwrap_or_default();
        let mut out = Detection {
            drafts: BTreeMap::new(),
            before: BeforeHashes {
                position,
                hashes: BTreeMap::new(),
            },
            cached: 0,
            rendered: 0,
        };
        for (at, vertex, file) in identities {
            let full = self.root().join(at);
            if !full.is_file() {
                continue;
            }
            let disk = std::fs::read(full)?;
            if let (Some(vertex), Some(file)) = (vertex, file.as_ref()) {
                if let Some(hash) = hashes.get(file) {
                    out.before.hashes.insert(vertex, (at.clone(), hash.clone()));
                    if out.before.matches(vertex, at, &disk) {
                        out.cached += 1;
                        continue;
                    }
                }
            }
            let recorded = match vertex {
                Some(vertex) => {
                    out.rendered += 1;
                    let mut capture = super::LineCapture::default();
                    pc::output::output_file(&self.changes, txn, channel, vertex, &mut capture)
                        .map_err(|e| super::exchange::output_error(self.root(), &e.to_string()))?;
                    if let Some(hash) = plain_hash(&capture.text) {
                        out.before.hashes.insert(vertex, (at.clone(), hash));
                    }
                    Some(capture.text)
                }
                None => None,
            };
            if recorded.as_deref() != Some(disk.as_slice()) {
                out.drafts.insert(at.clone(), disk);
            }
        }
        Ok(out)
    }

    /// Benchmark/test entry to the production incoming detector. Includes its
    /// native snapshot and cache lookup, not pre-read or pre-hashed inputs.
    #[doc(hidden)]
    pub fn detect_drafts_for_testing(
        &self,
        paths: &[PathBuf],
        source: Option<&dyn RecordedHashSource>,
    ) -> Result<(Vec<PathBuf>, usize, usize)> {
        let (txn, channel) = self.read_txn()?;
        let paths: Vec<_> = paths
            .iter()
            .map(|p| {
                let path = p.to_string_lossy().to_string();
                (Some(path.clone()), Some(path))
            })
            .collect();
        let found = self.detect_drafts(&txn, &channel, &paths, source)?;
        Ok((
            found.drafts.keys().map(PathBuf::from).collect(),
            found.cached,
            found.rendered,
        ))
    }
}
