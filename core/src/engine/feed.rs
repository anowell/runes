//! What the index (rn-xzr) reads from the engine: the channel's changes from
//! a log position on, each with the files it touched, and file identities
//! that survive moves. Reads only; nothing here walks one file's history.

use super::{internal, ChangeHash, Engine, LogPosition};
use crate::{Error, Result};
use pc::change::{Atom, Hunk};
use pc::changestore::ChangeStore;
use pc::pristine::{ChangeId, Position};
use pc::{Base32, ChannelTxnT, DepsTxnT, GraphTxnT, Hash, Merkle, TreeTxnT, TxnTExt};
use pijul_core as pc;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};

static HISTORY_WALKS: AtomicUsize = AtomicUsize::new(0);

/// How many times this process walked one file's history or rebuilt its
/// past versions (test hook: reads served by the index walk none).
pub fn history_walks() -> usize {
    HISTORY_WALKS.load(Ordering::Relaxed)
}

pub(super) fn count_history_walk() {
    HISTORY_WALKS.fetch_add(1, Ordering::Relaxed);
}

/// A change as the index ingests it.
#[derive(Clone, Debug)]
pub struct FedChange {
    /// Position in the channel log (0 is the store root).
    pub seq: u64,
    pub hash: ChangeHash,
    pub timestamp: i64,
    pub authors: Vec<super::Author>,
    pub message: String,
    pub batch: Option<String>,
    /// Keys ([`Engine::file_key`]) of the files whose content or name the
    /// change touched, directories left out.
    pub files: Vec<String>,
}

/// The changes after a checkpoint and where the channel then stood.
pub struct Feed {
    pub changes: Vec<FedChange>,
    pub position: LogPosition,
}

/// A file's stable identity: its inode vertex, `<change>.<offset>`.
fn key_of(hash: &Hash, pos: u64) -> String {
    format!("{}.{pos}", hash.to_base32())
}

impl Engine {
    /// Whether the channel passed through `state` at log position `seq`
    /// (`changes - 1` of a [`LogPosition`]): false after an unrecord
    /// rewrote that part of the log.
    pub fn has_state_at(&self, state: &str, seq: u64) -> Result<bool> {
        let Some(merkle) = Merkle::from_base32(state.as_bytes()) else {
            return Ok(false);
        };
        let (txn, channel) = self.read_txn()?;
        let t = txn.read();
        let ch = channel.read();
        let found = t
            .channel_has_state(t.states(&*ch), &merkle.into())
            .map_err(|e| Error::new(format!("state: {e}")))?;
        Ok(found.map(u64::from) == Some(seq))
    }

    /// The channel's changes from log position `from` on, oldest first,
    /// read in one snapshot. Costs one header read per change, plus the
    /// whole change for one that renames or deletes without adding a file.
    pub fn changes_since(&self, from: u64) -> Result<Feed> {
        let (txn, channel) = self.read_txn()?;
        let t = txn.read();
        let ch = channel.read();
        let mut raw: Vec<(u64, Hash, ChangeId)> = Vec::new();
        for item in t
            .log(&*ch, from)
            .map_err(|e| Error::new(format!("log: {e}")))?
        {
            let (n, (hash, _)) = item.map_err(|e| Error::new(format!("log: {e}")))?;
            let hash: Hash = hash.into();
            let id = *t
                .get_internal(&hash.into())
                .map_err(|e| Error::new(format!("internal: {e}")))?
                .ok_or_else(|| Error::new("a logged change has no internal id"))?;
            raw.push((n, hash, id));
        }
        // The touched files of each change, from the pristine.
        let mut touched = Vec::with_capacity(raw.len());
        for (seq, hash, id) in raw {
            let mut files = BTreeSet::new();
            // Whether the change touched a directory without adding a file
            // under it: a rename, a move or a delete, which do not show on
            // the file's own vertex.
            let mut touched_dir = false;
            let mut added_file = false;
            for item in t
                .iter_rev_touched(&id)
                .map_err(|e| Error::new(format!("touched: {e}")))?
            {
                let (c, pos) = item.map_err(|e| Error::new(format!("touched: {e}")))?;
                if *c != id {
                    break;
                }
                match self.classify(&*t, pos)? {
                    Touched::File => {
                        if pos.change == id {
                            added_file = true;
                        }
                        files.insert(self.key_of_position(&*t, pos)?);
                    }
                    Touched::Dir => touched_dir = true,
                    Touched::Gone => {
                        files.insert(self.key_of_position(&*t, pos)?);
                    }
                }
            }
            touched.push((seq, hash, files, touched_dir && !added_file));
        }
        drop(ch);
        drop(t);
        drop(txn);
        // Headers (and the whole change of a rename) on up to 8 threads:
        // change files are independent reads, but past 8 the kernel's time
        // in open/read grows faster than the reads speed up (cold rebuild,
        // 100k-rune fixture: feed 443ms on 8 threads, 770-1086ms on 16).
        let threads = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
            .min(8);
        let chunk = touched.len().div_ceil(threads).max(1);
        let changes: Vec<FedChange> = std::thread::scope(|scope| {
            let handles: Vec<_> = touched
                .chunks_mut(chunk)
                .map(|part| scope.spawn(move || self.read_feed(part)))
                .collect();
            let mut out = Vec::new();
            for h in handles {
                out.extend(h.join().map_err(|_| Error::new("feed reader panicked"))??);
            }
            Ok::<_, Error>(out)
        })?;
        let position = self.channel_position()?;
        // A writer may have recorded between the two reads: the feed only
        // claims the position its own snapshot reached.
        let reached = changes.last().map(|c| c.seq + 1).unwrap_or(from);
        let position = if position.changes == reached {
            position
        } else {
            LogPosition {
                changes: reached,
                state: self.state_after(reached)?,
            }
        };
        Ok(Feed { changes, position })
    }

    fn read_feed(
        &self,
        part: &mut [(u64, Hash, BTreeSet<String>, bool)],
    ) -> Result<Vec<FedChange>> {
        let mut out = Vec::with_capacity(part.len());
        for (seq, hash, files, whole) in part {
            // A damaged change file is mended or noted for the next pull,
            // and shown as unreadable: one file never stops the index (e2e
            // finding H4).
            let header = if *whole {
                match self.read_healing(ChangeHash(*hash), || self.changes.get_change(hash)) {
                    Some(change) => {
                        for hunk in &change.changes {
                            if let Some(key) = moved_file_key(hunk, hash) {
                                files.insert(key);
                            }
                        }
                        Some(change.hashed.header.clone())
                    }
                    None => None,
                }
            } else {
                self.read_healing(ChangeHash(*hash), || self.changes.get_header(hash))
            };
            let header = header.unwrap_or_else(|| pc::change::ChangeHeader {
                message: super::UNREADABLE.to_string(),
                description: None,
                timestamp: jiff::Timestamp::UNIX_EPOCH,
                authors: Vec::new(),
            });
            out.push(FedChange {
                seq: *seq,
                hash: ChangeHash(*hash),
                timestamp: header.timestamp.as_second(),
                authors: header
                    .authors
                    .iter()
                    .map(super::Author::from_pijul)
                    .collect(),
                message: header.message,
                batch: header
                    .description
                    .as_deref()
                    .and_then(|d| d.strip_prefix("batch "))
                    .map(str::to_string),
                files: std::mem::take(files).into_iter().collect(),
            });
        }
        Ok(out)
    }

    /// The channel state after the first `changes` changes.
    #[doc(hidden)]
    pub fn state_after(&self, changes: u64) -> Result<String> {
        let (txn, channel) = self.read_txn()?;
        let t = txn.read();
        let ch = channel.read();
        if changes == 0 {
            return Ok(Merkle::zero().to_base32());
        }
        if let Some(item) = t
            .log(&*ch, changes - 1)
            .map_err(|e| Error::new(format!("log: {e}")))?
            .next()
        {
            let (_, (_, merkle)) = item.map_err(|e| Error::new(format!("log: {e}")))?;
            let merkle: Merkle = merkle.into();
            return Ok(merkle.to_base32());
        }
        Err(Error::new("the log ended before the checkpoint"))
    }

    fn classify<T: TreeTxnT>(&self, t: &T, pos: &Position<ChangeId>) -> Result<Touched> {
        let Some(inode) = t
            .get_revinodes(pos, None)
            .map_err(|e| Error::new(format!("revinodes: {e}")))?
        else {
            return Ok(Touched::Gone);
        };
        let is_dir =
            pc::fs::is_directory(t, *inode).map_err(|e| Error::new(format!("tree: {e}")))?;
        Ok(if is_dir { Touched::Dir } else { Touched::File })
    }

    pub(crate) fn key_of_position<T: GraphTxnT>(
        &self,
        t: &T,
        pos: &Position<ChangeId>,
    ) -> Result<String> {
        let hash: Hash = t
            .get_external(&pos.change)
            .map_err(|e| Error::new(format!("external: {e}")))?
            .into();
        Ok(key_of(&hash, u64::from(pos.pos.0)))
    }

    /// The key of the file at `path` (its inode vertex), `None` when the
    /// engine does not track it. It stays the same across moves.
    pub fn file_key(&self, path: &std::path::Path) -> Result<Option<String>> {
        let (txn, _) = self.read_txn()?;
        let Some(pos) = Self::file_vertex(&txn, &internal(path)?)? else {
            return Ok(None);
        };
        let t = txn.read();
        Ok(Some(self.key_of_position(&*t, &pos)?))
    }

    /// The current path of the file with this key, `None` when it is gone.
    pub fn path_of_key(&self, key: &str) -> Result<Option<String>> {
        let Some((hash, pos)) = key.split_once('.') else {
            return Ok(None);
        };
        let (Some(hash), Ok(pos)) = (Hash::from_base32(hash.as_bytes()), pos.parse::<u64>()) else {
            return Ok(None);
        };
        let (txn, _) = self.read_txn()?;
        let t = txn.read();
        let Some(change) = t
            .get_internal(&hash.into())
            .map_err(|e| Error::new(format!("internal: {e}")))?
            .copied()
        else {
            return Ok(None);
        };
        let position = Position {
            change,
            pos: pc::pristine::ChangePosition(pos.into()),
        };
        let Some(inode) = t
            .get_revinodes(&position, None)
            .map_err(|e| Error::new(format!("revinodes: {e}")))?
            .copied()
        else {
            return Ok(None);
        };
        pc::fs::inode_filename(&*t, inode).map_err(|e| Error::new(format!("tree: {e}")))
    }

    /// Files inside a tracked directory, bounded by that subtree rather than the store.
    pub(crate) fn descendant_file_keys(&self, path: &std::path::Path) -> Result<Vec<String>> {
        let (txn, _) = self.read_txn()?;
        let t = txn.read();
        let inode = match pc::fs::find_inode(&*t, &internal(path)?) {
            Ok(inode) => inode,
            Err(_) => return Ok(Vec::new()),
        };
        if !pc::fs::is_directory(&*t, inode).map_err(|e| Error::new(format!("tree: {e}")))? {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        for item in pc::fs::iter_working_copy(&*t, inode) {
            let (inode, _, dir) = item.map_err(|e| Error::new(format!("tree: {e}")))?;
            if !dir {
                if let Some(pos) = t
                    .get_inodes(&inode, None)
                    .map_err(|e| Error::new(format!("inodes: {e}")))?
                {
                    out.push(self.key_of_position(&*t, pos)?);
                }
            }
        }
        Ok(out)
    }

    /// Every tracked file with its key, in one pass over the tree.
    pub fn file_keys(&self) -> Result<Vec<(String, String)>> {
        let (txn, _) = self.read_txn()?;
        let t = txn.read();
        let mut out = Vec::new();
        for item in t.iter_working_copy() {
            let (inode, name, is_dir) = item.map_err(|e| Error::new(format!("tree: {e}")))?;
            if is_dir {
                continue;
            }
            if let Some(pos) = t
                .get_inodes(&inode, None)
                .map_err(|e| Error::new(format!("inodes: {e}")))?
            {
                out.push((name, self.key_of_position(&*t, pos)?));
            }
        }
        Ok(out)
    }
}

/// One read snapshot of the channel that several threads read recorded file
/// contents from, each through its own [`RecordedReader`].
pub struct RecordedSnapshot<'e> {
    engine: &'e Engine,
    txn: pc::ArcTxn<pc::pristine::sanakirja::Txn>,
    channel: pc::ChannelRef<pc::pristine::sanakirja::Txn>,
}

/// Reads recorded contents from a [`RecordedSnapshot`] with a change-file
/// cache of its own: the engine's cache sits behind one lock that is held
/// while contents decompress, so threads sharing it take turns.
pub struct RecordedReader<'s> {
    txn: &'s pc::ArcTxn<pc::pristine::sanakirja::Txn>,
    channel: &'s pc::ChannelRef<pc::pristine::sanakirja::Txn>,
    changes: super::ChangeFiles,
    root: &'s std::path::Path,
}

impl Engine {
    /// A snapshot to read many files' recorded contents from, on as many
    /// threads as the caller runs.
    pub fn recorded_snapshot(&self) -> Result<RecordedSnapshot<'_>> {
        let (txn, channel) = self.read_txn()?;
        Ok(RecordedSnapshot {
            engine: self,
            txn,
            channel,
        })
    }
}

impl RecordedSnapshot<'_> {
    /// A reader for one thread.
    pub fn reader(&self) -> RecordedReader<'_> {
        RecordedReader {
            txn: &self.txn,
            channel: &self.channel,
            changes: self.engine.changes.clone(),
            root: &self.engine.root,
        }
    }
}

impl RecordedReader<'_> {
    /// [`Engine::recorded_bytes`] in this reader's snapshot.
    pub fn bytes(&self, path: &std::path::Path) -> Result<Option<Vec<u8>>> {
        let Some(pos) = Engine::file_vertex(self.txn, &internal(path)?)? else {
            return Ok(None);
        };
        let mut out = super::LineCapture::default();
        pc::output::output_file(&self.changes, self.txn, self.channel, pos, &mut out)
            .map_err(|e| super::exchange::output_error(self.root, &e.to_string()))?;
        Ok(Some(out.text))
    }
}

enum Touched {
    File,
    Dir,
    /// No longer in the tree: deleted (file or directory).
    Gone,
}

/// The key of the file a rename/move hunk moved: the new name vertex sits
/// just above the file's inode vertex.
fn moved_file_key(hunk: &Hunk<Option<Hash>, pc::change::Local>, this: &Hash) -> Option<String> {
    let Hunk::FileMove {
        add: Atom::NewVertex(add),
        ..
    } = hunk
    else {
        return None;
    };
    let inode = add.down_context.first()?;
    let hash = inode.change.unwrap_or(*this);
    Some(key_of(&hash, u64::from(inode.pos.0)))
}
