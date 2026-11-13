//! Crate-internal access to the engine's pristine and change files, for the
//! merge resolvers (rn-zzo), which build changes by hand and read the graph.
//! Kept in its own file so the engine module's own code stays as it is.

use super::*;
use std::cell::Cell;

pub(crate) type RawTxn = Txn;
pub(crate) type RawChannel = Channel;
pub(crate) type RawChanges = ChangeFiles;

/// Author name of Runes' own changes (bookkeeping and resolutions).
pub(crate) const AUTHOR: &str = RUNES_AUTHOR;

impl Engine {
    /// A mutable transaction and the main channel.
    pub(crate) fn raw_txn(&self) -> Result<(Txn, Channel)> {
        self.txn()
    }

    pub(crate) fn raw_changes(&self) -> &ChangeFiles {
        &self.changes
    }

    /// The inode vertex of the tracked file `path`.
    pub(crate) fn raw_file_vertex(txn: &Txn, path: &str) -> Result<Option<Position<ChangeId>>> {
        Self::file_vertex(txn, path)
    }
}

/// A Runes header: author `runes` alone, no description.
pub(crate) fn runes_header(message: &str, timestamp: jiff::Timestamp) -> ChangeHeader {
    ChangeHeader {
        message: message.to_string(),
        description: None,
        timestamp,
        authors: vec![Author::new(RUNES_AUTHOR, "").to_pijul()],
    }
}

/// The store's root change for `store_id`, as `Engine::init_with_id` makes it.
pub(crate) fn rebuild_root(store_id: &StoreId) -> Change {
    root_change(store_id)
}

/// A fixed directory change, as `Engine::ensure_dir` makes it.
pub(crate) fn rebuild_dir(
    parent: Position<Option<Hash>>,
    name: &str,
    path: &str,
    message: &str,
    secs: i64,
) -> Change {
    dir_change(parent, name, path, fixed_header(message, secs))
}

/// Where a fixed directory change puts its inode vertex.
pub(crate) const DIR_INODE: u64 = DIR_INODE_POS;

thread_local! {
    static CLOCK: Cell<Option<i64>> = const { Cell::new(None) };
}

/// Test hook: make this thread's records carry `secs` (seconds since the
/// epoch) as their timestamp, or the real time again with `None`. Lets
/// tests build equal timestamps and clock skew (rn-zzo).
pub fn set_test_clock(secs: Option<i64>) {
    CLOCK.with(|c| c.set(secs));
}

/// The timestamp a record takes.
pub(crate) fn now() -> jiff::Timestamp {
    match CLOCK.with(Cell::get) {
        Some(secs) => timestamp(secs),
        None => jiff::Timestamp::now(),
    }
}

/// `path` as the engine names it (store-relative, `/`-separated).
pub(crate) fn raw_internal(path: &Path) -> Result<String> {
    internal(path)
}

pub(crate) fn change_hash(h: Hash) -> ChangeHash {
    ChangeHash(h)
}

pub(crate) fn pijul_hash(h: ChangeHash) -> Hash {
    h.0
}

/// Whether the file whose inode vertex is `v0` is alive in `channel`.
pub(crate) fn raw_is_alive(txn: &Txn, channel: &Channel, v0: Position<ChangeId>) -> Result<bool> {
    let t = txn.read();
    let ch = channel.read();
    let v = Vertex {
        change: v0.change,
        start: v0.pos,
        end: v0.pos,
    };
    Ok(t.is_alive(&ch, &v)
        .map_err(|e| Error::new(format!("graph: {e}")))?
        && t.get_changeset(t.changes(&ch), &v0.change)
            .ok()
            .flatten()
            .is_some())
}

/// The message of a store's root change.
pub(crate) const ROOT: &str = ROOT_MESSAGE;
