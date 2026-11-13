//! Crate-internal access to the engine's pristine and change files, for the
//! merge resolvers (rn-zzo), which build changes by hand and read the graph.
//! Kept in its own file so the engine module's own code stays as it is.

use super::*;
use std::cell::Cell;

pub(crate) type RawTxn = Txn;
pub(crate) type RawChannel = Channel;
/// The change files as the merge code reads them: the files alone
/// ([`Engine::raw_changes`]), or a received batch over them
/// ([`batch_store::BatchStore::overlay`]).
pub(crate) type RawChanges = super::batch_store::BatchStore;

/// Author name of Runes' own changes (bookkeeping and resolutions).
pub(crate) const AUTHOR: &str = RUNES_AUTHOR;

impl Engine {
    /// A mutable transaction and the main channel.
    pub(crate) fn raw_txn(&self) -> Result<(Txn, Channel)> {
        self.txn()
    }

    pub(crate) fn raw_changes(&self) -> &RawChanges {
        &self.raw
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
    entry_change(parent, name, path, fixed_header(message, secs), None)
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
    match CLOCK.with(Cell::get).or_else(super::test_env_now) {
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

impl Engine {
    /// Hashes of the changes touching `path`'s file, oldest first (its own
    /// history, across moves; see [`Engine::history`]).
    pub(crate) fn raw_history(&self, path: &Path) -> Result<Vec<Hash>> {
        Ok(self
            .history_ids(path)?
            .into_iter()
            .map(|(_, h)| h)
            .collect())
    }

    /// [`Engine::raw_history`] with each change's position in the log.
    pub(crate) fn raw_history_at(&self, path: &Path) -> Result<Vec<(u64, Hash)>> {
        self.history_ids(path)
    }

    /// The pristine directory (`.pijul`), where Runes keeps its own
    /// bookkeeping files next to the pristine.
    /// Note a change made here (a person's edit saved through merge on
    /// save) so that push signs it (rn-zoy).
    pub(crate) fn raw_note_recorded_here(&self, hash: Hash) -> Result<()> {
        self.note_recorded_here(std::iter::once(&ChangeHash(hash)))
    }

    pub(crate) fn raw_dot_dir(&self) -> PathBuf {
        dot_dir(&self.root)
    }

    /// Record `text` as the content of the tracked file `path` against
    /// `channel`, from memory (the working copy is not read), and save the
    /// change file. Not applied anywhere. `None` when nothing differs.
    pub(crate) fn raw_record_text(
        &self,
        txn: &Txn,
        channel: &Channel,
        path: &str,
        text: &[u8],
        meta: &ChangeMeta,
    ) -> Result<Option<Hash>> {
        self.raw_record_text_amending(txn, channel, path, text, meta, &[])
    }

    /// [`Engine::raw_record_text`], the change declaring that it amends
    /// `amends` (beta.26 `replaces`; Runes never makes one, tests do).
    pub(crate) fn raw_record_text_amending(
        &self,
        txn: &Txn,
        channel: &Channel,
        path: &str,
        text: &[u8],
        meta: &ChangeMeta,
        amends: &[Hash],
    ) -> Result<Option<Hash>> {
        // Marker lines carrying another rendering's labels would be recorded
        // as text: give them this channel's (`merge::relabel_markers`).
        let relabelled = match self.rendering_in(txn, channel, path)? {
            Some(now) => crate::merge::relabel_markers(text, &now),
            None => None,
        };
        let text = relabelled.as_deref().unwrap_or(text);
        let mem = pc::working_copy::memory::Memory::new();
        let mut prefix = String::new();
        let parts: Vec<&str> = path.split('/').collect();
        for part in &parts[..parts.len() - 1] {
            if !prefix.is_empty() {
                prefix.push('/');
            }
            prefix.push_str(part);
            mem.add_dir(&prefix);
        }
        mem.add_file(path, text.to_vec());
        let mut builder = pc::RecordBuilder::new();
        builder.ignore_missing = true;
        builder.force_rediff = true;
        builder
            .record(
                txn.clone(),
                pc::Algorithm::default(),
                false,
                &pc::DEFAULT_SEPARATOR,
                channel.clone(),
                &mem,
                &self.changes,
                path,
                1,
            )
            .map_err(|err| Error::new(format!("record: {err}")))?;
        let recorded = builder.finish();
        if recorded.actions.is_empty() {
            return Ok(None);
        }
        let actions = recorded
            .actions
            .into_iter()
            .map(|a| {
                a.globalize(&*txn.read())
                    .map_err(|err| Error::new(format!("globalize: {err}")))
            })
            .collect::<Result<Vec<_>>>()?;
        let contents = std::mem::take(&mut *recorded.contents.lock());
        let header = ChangeHeader {
            message: meta.message.clone(),
            description: meta.batch.as_ref().map(|tag| format!("batch {tag}")),
            timestamp: match meta.timestamp {
                Some(secs) => timestamp(secs),
                None => now(),
            },
            authors: meta.authors.iter().map(Author::to_pijul).collect(),
        };
        let mut change =
            Change::make_change(&*txn.read(), channel, actions, contents, header, Vec::new())
                .map_err(|err| Error::new(format!("make change: {err}")))?;
        depend_on_file_heads(txn, channel, &mut change, &[path.to_string()])?;
        if !amends.is_empty() {
            change.hashed.set_change_metadata(amends);
        }
        let hash = self
            .changes
            .save_change(&mut change, |_, _| {
                Ok::<_, pc::changestore::filesystem::Error>(())
            })
            .map_err(|err| Error::new(format!("save change: {err}")))?;
        Ok(Some(hash))
    }
}

/// Test hook: `RUNES_TEST_CRASH_AT=<step>` kills the process at `step`.
pub(crate) fn raw_crash_point(step: &str) {
    crash_point(step)
}
