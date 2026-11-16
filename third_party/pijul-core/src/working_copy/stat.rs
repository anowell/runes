//! The working-copy stat cache: the `(mtime, size)` of a file when it last
//! matched the pristine, stored per inode in the `inodes` table. One check,
//! shared by `record` (which skips the files it vouches for) and `output`
//! (which, given `if_modified_since`, skips them too): if the two disagreed, a
//! file could stay stale on disk while `record` sees it as edited, i.e. record
//! the reverse of the changes that should have been output there.

use crate::pristine::{Inode, TreeErr, TreeMutTxnT, TreeTxnT};
use crate::working_copy::WorkingCopyRead;
use std::time::SystemTime;

/// A file's `(mtime, size)` as the stat cache stores them: nanoseconds since
/// the epoch, and bytes (0 for a directory, whose size is meaningless).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stat {
    pub mtime: u64,
    pub size: u64,
}

fn nanos(t: SystemTime) -> Option<u64> {
    t.duration_since(SystemTime::UNIX_EPOCH)
        .ok()
        .map(|d| d.as_nanos() as u64)
}

impl Stat {
    /// The current stat of the file at `path`, or `None` if it can't be known
    /// (missing file, no mtime, or an mtime of 0, the cache's "unknown").
    pub fn of_file<W: WorkingCopyRead>(working_copy: &W, path: &str) -> Option<Stat> {
        let mtime = nanos(working_copy.modified_time(path).ok()?)?;
        let size = working_copy.file_size(path).ok()?;
        (mtime != 0).then_some(Stat { mtime, size })
    }

    /// Same for a directory: only its mtime, which changes when entries are
    /// added, removed or renamed.
    pub fn of_dir<W: WorkingCopyRead>(working_copy: &W, path: &str) -> Option<Stat> {
        let mtime = nanos(working_copy.modified_time(path).ok()?)?;
        (mtime != 0).then_some(Stat { mtime, size: 0 })
    }

    /// Whether this stat was taken too recently to prove anything: a file
    /// modified at or after `since` (when the walk started) may be modified
    /// again within the same mtime tick, with the same size, without its stat
    /// changing. Such a stat is neither trusted nor cached.
    pub fn is_ambiguous(&self, since: SystemTime) -> bool {
        nanos(since).is_none_or(|since| self.mtime >= since)
    }

    /// Whether the cache vouches for `inode`: it has this exact stat, which is
    /// not ambiguous. The file then matches the pristine and need not be read.
    pub fn is_cached<T: TreeTxnT>(&self, txn: &T, inode: &Inode, since: SystemTime) -> bool {
        !self.is_ambiguous(since)
            && txn.get_inode_stat(inode).unwrap_or(None) == Some((self.mtime, self.size))
    }

    /// Cache this stat for `inode`, which the caller knows matches the pristine.
    pub fn cache<T: TreeMutTxnT>(
        &self,
        txn: &mut T,
        inode: &Inode,
    ) -> Result<(), TreeErr<T::TreeError>> {
        txn.set_inode_stat(inode, self.mtime, self.size)
    }
}
