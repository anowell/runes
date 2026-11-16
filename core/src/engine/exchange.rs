//! What the exchange (rn-esd, `crate::exchange`) needs from the engine: the
//! channel's log in order and by state, change files as bytes, received
//! bytes checked and saved, and a batch of received changes applied in one
//! transaction under the write lock, without touching unrecorded edits.
//!
//! Everything a peer sends is treated as hostile: lengths and offsets are
//! checked before pijul-core reads them, names a change would create on disk
//! are checked before it is applied, and a batch either applies whole or not
//! at all.

use super::batch_store::BatchStore;
use super::{internal, Author, ChangeHash, Engine, LineCapture, WriteLock};
use crate::{Error, Result};
use pc::change::{Atom, Change, Hunk};
use pc::changestore::{ChangeStore, FileMetadata};
use pc::pristine::{Merkle, Position};
use pc::working_copy::filesystem::FileSystem as WorkingCopy;
use pc::{
    ArcTxn, Base32, ChangeId, ChannelRef, ChannelTxnT, EdgeFlags, GraphTxnT, Hash, MutTxnTExt,
    TreeTxnT, TxnTExt, Vertex,
};
use pijul_core as pc;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Under `.pijul`: change files a process saved and has not applied yet,
/// and its temporary files.
const INCOMING: &str = "runes-incoming";
/// Under `.pijul`: changes whose file was found damaged.
const DAMAGED: &str = "runes-damaged";
/// Under `.pijul`: the changes the last pull fetched, which the next checks.
const FETCHED: &str = "runes-fetched";
/// Files a batch is about to write, for [`Engine::unwind_output`].
const OUTPUT_UNDO: &str = "runes-applying.output";

/// Add `hash` to the store at `root`'s list of damaged change files.
fn note_damaged_at(root: &Path, hash: ChangeHash) {
    let file = super::dot_dir(root).join(DAMAGED);
    let mut all: BTreeSet<ChangeHash> = fs::read_to_string(&file)
        .map(|t| t.lines().filter_map(ChangeHash::parse).collect())
        .unwrap_or_default();
    if all.insert(hash) {
        let _ = write_lines(&file, &all);
    }
}

/// The error for a file whose recorded text pijul-core could not output:
/// when the read names a change whose file is missing or damaged ("while
/// retrieving <hash>"), the change is noted for the next pull and the
/// error starts with [`super::UNREADABLE`] (e2e finding H4).
pub(crate) fn output_error(root: &Path, err: &str) -> Error {
    let named = err
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|w| w.len() >= 52)
        .find_map(ChangeHash::parse);
    // pijul-core names no change when a file it reads ends early ("failed
    // to fill whole buffer"): find the cut files (e2e retest N1).
    let found = match named {
        Some(hash) => vec![hash],
        None => cut_change_files(root),
    };
    if found.is_empty() {
        return match err.starts_with("record: ") {
            true => Error::new(err),
            false => Error::new(format!("output file: {err}")),
        };
    }
    for hash in &found {
        note_damaged_at(root, *hash);
    }
    let names: Vec<String> = found.iter().map(|h| h.to_string()).collect();
    Error::new(format!(
        "{}: the file of change {} is damaged ({err}); `runes pull` fetches it again from a replica that has it",
        super::UNREADABLE,
        names.join(", ")
    ))
}

/// Whether the change file at `path` is as long as its header says (a
/// file cut short, even to nothing, is not). Reads the header only.
pub(crate) fn whole_length(path: &Path) -> bool {
    use std::io::Read;
    let size = Change::OFFSETS_SIZE as usize;
    let Ok(file) = fs::File::open(path) else {
        return false;
    };
    let Ok(len) = file.metadata().map(|m| m.len()) else {
        return false;
    };
    let mut head = Vec::with_capacity(size);
    if file.take(size as u64).read_to_end(&mut head).is_err() || head.len() < size {
        return false;
    }
    let mut total = [0u8; 8];
    total.copy_from_slice(&head[48..56]);
    u64::from_le_bytes(total) == len
}

/// The change files of the store at `root` that are shorter or longer than
/// their header says. Walks every change file: only for error paths and
/// `store doctor`.
pub(crate) fn cut_change_files(root: &Path) -> Vec<ChangeHash> {
    let mut found = Vec::new();
    let Ok(dirs) = fs::read_dir(super::dot_dir(root).join("changes")) else {
        return found;
    };
    for dir in dirs.flatten() {
        let prefix = dir.file_name().to_string_lossy().into_owned();
        let Ok(files) = fs::read_dir(dir.path()) else {
            continue;
        };
        for file in files.flatten() {
            let path = file.path();
            if path.extension().is_none_or(|e| e != "change") {
                continue;
            }
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            if let Some(hash) = ChangeHash::parse(&format!("{prefix}{stem}")) {
                if !whole_length(&path) {
                    found.push(hash);
                }
            }
        }
    }
    found
}

/// The signature written in place of one found damaged on disk
/// ([`Engine::heal_change`]): never a valid signature.
pub const DAMAGED_SIGNATURE: &str = "damaged on disk";

/// What [`Engine::heal_change`] found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChangeHealth {
    Sound,
    /// The change was sound; its damaged signature was replaced by
    /// [`DAMAGED_SIGNATURE`].
    SignatureReplaced,
    /// The change cannot be read or does not match its hash; noted for the
    /// next pull.
    Damaged(String),
}
/// Under `.pijul`: files left in conflict by an apply, re-checked on read.
const CONFLICTS: &str = "runes-conflicts";
/// The most hunks one received change may have.
pub const MAX_HUNKS: usize = 100_000;
/// The most graph steps spent finding which file a vertex belongs to.
const OWNER_STEPS: usize = 1 << 20;

macro_rules! e {
    ($what:expr, $x:expr) => {
        $x.map_err(|err| Error::new(format!("{}: {}", $what, err)))
    };
}

/// One page of the channel's log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogPage {
    /// Changes in log order.
    pub hashes: Vec<ChangeHash>,
    /// The position after the last change listed.
    pub next: u64,
    /// The channel's state after the last change listed (the state at
    /// `from` when the page is empty).
    pub state: String,
    /// Whether the log ends here.
    pub done: bool,
}

/// How received change files are saved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Saving {
    /// Written to a temporary file, synced, renamed into place: a reader
    /// sees no part of a file.
    Atomic,
    /// Written in place, synced: for a store being built (a clone), which
    /// no other process uses and which is removed whole on failure.
    Building,
}

/// Write `bytes` to `path` and `fsync` it (a plain fsync, not F_FULLFSYNC:
/// the bytes reach the device before the pristine that applies them
/// commits, without a full cache flush per change; rn-esd review finding 7,
/// pull.100). `new`: the file must not exist yet.
fn write_synced(path: &Path, bytes: &[u8], new: bool) -> Result<()> {
    let mut f = if new {
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)?
    } else {
        fs::File::create(path)?
    };
    f.write_all(bytes)?;
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;
        // SAFETY: fsync on a descriptor this function owns.
        if unsafe { libc::fsync(f.as_raw_fd()) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
    }
    Ok(())
}

/// A received change, checked against its hash and saved.
#[derive(Clone, Debug)]
pub struct Received {
    pub hash: ChangeHash,
    pub deps: Vec<ChangeHash>,
    /// Whether this call saved a new file (a refused batch removes it).
    pub saved: bool,
}

/// A received change file, parsed and checked, not yet saved.
pub(crate) struct Checked<'a> {
    pub hash: ChangeHash,
    pub bytes: &'a [u8],
    pub change: Arc<Change>,
}

/// What applying a batch did.
#[derive(Clone, Debug, Default)]
pub struct Applied {
    /// Changes applied, in order (already present ones are left out).
    pub applied: Vec<ChangeHash>,
    /// Store-relative files the applied changes touch.
    pub paths: Vec<PathBuf>,
    /// Files whose unrecorded edit was kept as it was: not overwritten,
    /// not merged (folding drafts over pulled changes is rn-ghj's).
    pub drafts_kept: Vec<PathBuf>,
    /// Touched files that hold a conflict after the apply and Runes'
    /// resolutions.
    pub conflicts: Vec<PathBuf>,
    /// What merge's post-apply step did (resolutions, conflicts with their
    /// prompts, drafts folded).
    pub merge: crate::merge::Incoming,
    /// The working-copy outputs the apply ran, in order: each prefix, and
    /// whether it was the directory of several touched files (written
    /// alone, see `Engine::output_prefixes`).
    pub outputs: Vec<(PathBuf, bool)>,
    /// The applied changes as read, checked against their hashes, for
    /// [`Applied::parsed`].
    parsed: HashMap<ChangeHash, Arc<Change>>,
}

impl Applied {
    /// The applied change `hash` as the apply read it from its file.
    pub(crate) fn parsed(&self, hash: ChangeHash) -> Option<&Change> {
        self.parsed.get(&hash).map(|c| &**c)
    }
}

/// Whether `state` is the empty channel's state.
fn zero_state() -> String {
    Merkle::zero().to_base32()
}

/// Whether `name` may be a file or directory name in a store: printable
/// ASCII, not a dot name, no separator. A first, cheap check on names a
/// change carries; the full allow-rule ([`super::store_paths::allowed`])
/// is checked on the paths they end up at.
fn safe_basename(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|b| b.is_ascii_graphic() && b != b'/' && b != b'\\')
        && !name.to_ascii_lowercase().starts_with(".pijul")
}

/// Whether `path` stays inside the store: `/`-separated plain names, no
/// `.`, `..` or empty part, nothing under `.pijul`.
pub(crate) fn safe_rel_path(path: &str) -> bool {
    !path.is_empty() && path.split('/').all(safe_basename)
}

/// Check what a change would do to the working copy before it is applied:
/// every vertex it adds lies inside its contents, every name it gives a
/// file or directory is a plain name, and every path it reports is inside
/// the store.
fn check_change(change: &Change) -> Result<()> {
    let len = change.contents.len() as u64;
    if change.hashed.changes.len() > MAX_HUNKS {
        return Err(Error::new(format!(
            "change has more than {MAX_HUNKS} hunks"
        )));
    }
    for hunk in &change.hashed.changes {
        let path = match hunk {
            Hunk::FileMove { path, .. }
            | Hunk::FileDel { path, .. }
            | Hunk::FileUndel { path, .. }
            | Hunk::FileAdd { path, .. }
            | Hunk::SolveNameConflict { path, .. }
            | Hunk::UnsolveNameConflict { path, .. } => Some(path),
            Hunk::Edit { local, .. }
            | Hunk::Replacement { local, .. }
            | Hunk::SolveOrderConflict { local, .. }
            | Hunk::UnsolveOrderConflict { local, .. }
            | Hunk::ResurrectZombies { local, .. } => Some(&local.path),
            Hunk::AddRoot { .. } | Hunk::DelRoot { .. } => None,
        };
        if let Some(path) = path {
            if !path.is_empty() && !safe_rel_path(path) {
                return Err(Error::new(format!("change names an unsafe path: {path:?}")));
            }
        }
        for atom in hunk.iter() {
            let Atom::NewVertex(v) = atom else { continue };
            let (start, end) = (u64::from(v.start.0), u64::from(v.end.0));
            if start > end || end > len {
                return Err(Error::new("change adds a vertex outside its contents"));
            }
            if v.flag.contains(pc::EdgeFlags::FOLDER) && start < end {
                let raw = &change.contents[start as usize..end as usize];
                let name =
                    std::panic::catch_unwind(|| FileMetadata::read(raw).basename.to_string())
                        .map_err(|_| Error::new("change has an unreadable file name"))?;
                if !safe_basename(&name) {
                    return Err(Error::new(format!("change names an unsafe file: {name:?}")));
                }
            }
        }
    }
    Ok(())
}

impl super::StoreId {
    /// `<64 hex digits>.<epoch year>`, as the exchange sends it.
    pub fn to_text(&self) -> String {
        let hex: String = self.bytes.iter().map(|b| format!("{b:02x}")).collect();
        format!("{hex}.{}", self.epoch_year)
    }

    pub fn from_text(text: &str) -> Option<Self> {
        let (hex, year) = text.split_once('.')?;
        if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        let mut bytes = [0u8; 32];
        for (i, b) in bytes.iter_mut().enumerate() {
            *b = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).ok()?;
        }
        Some(Self::new(bytes, year.parse().ok()?))
    }
}

/// Whether `text` is a channel state as the exchange sends it.
pub fn is_state(text: &str) -> bool {
    text.len() <= 64 && Merkle::from_base32(text.as_bytes()).is_some()
}

fn merkle(state: &str) -> Result<Merkle> {
    Merkle::from_base32(state.as_bytes()).ok_or_else(|| Error::new(format!("bad state {state:?}")))
}

impl Engine {
    /// The position just after the change at which the channel had `state`
    /// (0 for the empty state), or `None` if it never had it.
    pub fn state_position(&self, state: &str) -> Result<Option<u64>> {
        if state == zero_state() {
            return Ok(Some(0));
        }
        let m = merkle(state)?;
        let (txn, channel) = self.read_txn()?;
        let t = txn.read();
        let ch = channel.read();
        let n = e!("state", t.channel_has_state(t.states(&ch), &m.into()))?;
        Ok(n.map(|n| u64::from(n) + 1))
    }

    /// Up to `limit` changes of the log from position `from`.
    pub fn log_page(&self, from: u64, limit: usize) -> Result<LogPage> {
        let (txn, channel) = self.read_txn()?;
        let t = txn.read();
        let ch = channel.read();
        let mut hashes = Vec::new();
        let mut next = from;
        let mut state = None;
        let mut done = true;
        for item in e!("log", t.log(&ch, from))? {
            let (n, (hash, m)) = e!("log", item)?;
            if hashes.len() == limit {
                done = false;
                break;
            }
            hashes.push(ChangeHash(Hash::from(hash)));
            next = n + 1;
            state = Some(Merkle::from(*m).to_base32());
        }
        let state = match state {
            Some(s) => s,
            None if from == 0 => zero_state(),
            None => {
                // An empty page: the state after the change before `from`.
                let mut it = e!("log", t.log(&ch, from - 1))?;
                match it.next() {
                    Some(item) => Merkle::from(*e!("log", item)?.1 .1).to_base32(),
                    None => e!("state", t.current_state(&ch))?.to_base32(),
                }
            }
        };
        Ok(LogPage {
            hashes,
            next,
            state,
            done,
        })
    }

    /// Those of `hashes` the channel does not hold, in the given order.
    pub fn lacks(&self, hashes: &[ChangeHash]) -> Result<Vec<ChangeHash>> {
        let (txn, channel) = self.read_txn()?;
        let t = txn.read();
        let mut out = Vec::new();
        for h in hashes {
            if e!("has", t.has_change(&channel, &h.0))?.is_none() {
                out.push(*h);
            }
        }
        Ok(out)
    }

    /// Check `bytes` against `hash` (header bounds, the hash of the hashed
    /// section, the contents hash, the names and paths it would write) and
    /// save them as that change's file. A saved change is not applied until
    /// [`Engine::apply_received`]. One change of [`Engine::receive_changes`].
    pub fn receive_change(&self, hash: ChangeHash, bytes: &[u8]) -> Result<Received> {
        let mut out = self.receive_changes(&[(hash, bytes)], Saving::Atomic)?;
        Ok(out.remove(0))
    }

    /// Check and save received change files, as [`Engine::receive_change`]
    /// does for one, with the per-call work (the incoming list, the damaged
    /// list, the channel lookup, directories) done once per call.
    ///
    /// A change file this store already has is kept (rn-esd review finding
    /// 3), so a peer cannot strip, replace or downgrade a signature by
    /// re-sending a change: the stored copy is replaced only when it is
    /// damaged (unreadable, truncated), or when it carries no valid
    /// signature by its first author's key and the new copy does. A valid
    /// first signature is never replaced.
    ///
    /// A new file is noted in this process's incoming list first, so that
    /// a batch that fails to apply (or a process that dies before applying)
    /// leaves no change file behind ([`Engine::discard_received`]).
    ///
    /// Nothing is saved unless every change of the call checks out.
    pub fn receive_changes(
        &self,
        changes: &[(ChangeHash, &[u8])],
        saving: Saving,
    ) -> Result<Vec<Received>> {
        let checked = self.check_received(changes)?;
        self.save_received(checked, saving)
    }

    /// The first half of [`Engine::receive_changes`]: parse each received
    /// change file with Runes' checked reader and check the change itself
    /// (hunk count, safe paths and names, vertices inside its contents).
    /// Nothing is written.
    pub(crate) fn check_received<'a>(
        &self,
        changes: &[(ChangeHash, &'a [u8])],
    ) -> Result<Vec<Checked<'a>>> {
        let mut checked = Vec::with_capacity(changes.len());
        for (hash, bytes) in changes {
            let change = crate::profile::time("receive.parse", || {
                let change = super::change_file::parse(bytes, &hash.0)
                    .map_err(|e| Error::new(format!("change {hash}: {e}")))?;
                check_change(&change).map_err(|e| Error::new(format!("change {hash}: {e}")))?;
                // An amended change is saved like any other: the apply
                // leaves it (and what depends on it) out of the batch, and
                // removes its file (rn-ghj, review M7).
                Ok::<_, Error>(change)
            })?;
            checked.push(Checked {
                hash: *hash,
                bytes,
                change: Arc::new(change),
            });
        }
        Ok(checked)
    }

    /// Judge checked received changes for a receive policy, writing
    /// nothing: their signatures, whether each is genuine bookkeeping (a
    /// resolution rebuilt from the store with the batch served from memory
    /// over it), held, or amended.
    pub(crate) fn judge_received(
        &self,
        checked: &[Checked<'_>],
    ) -> Result<Vec<crate::exchange::ReceivedChange>> {
        let epoch_year = self.store_id()?.epoch_year;
        let hashes: Vec<ChangeHash> = checked.iter().map(|c| c.hash).collect();
        let lacking: HashSet<ChangeHash> = self.lacks(&hashes)?.into_iter().collect();
        let overlay = self.raw.overlay(
            checked
                .iter()
                .map(|c| (c.hash.0, c.change.clone()))
                .collect(),
        );
        let none = super::KnownKeys::new();
        let mut out = Vec::with_capacity(checked.len());
        for c in checked {
            let bookkeeping =
                match super::signatures_verdict_on(&c.change, c.hash, &none, epoch_year) {
                    super::Verdict::Bookkeeping => true,
                    super::Verdict::Invalid(super::Invalid::NotBookkeeping) => {
                        crate::merge::genuine_resolution_on(self, &overlay, c.hash)
                    }
                    _ => false,
                };
            out.push(crate::exchange::ReceivedChange {
                hash: c.hash,
                authors: c
                    .change
                    .hashed
                    .header
                    .authors
                    .iter()
                    .map(Author::from_pijul)
                    .collect(),
                message: c.change.hashed.header.message.clone(),
                signature: super::signature_state(&c.change, &c.hash.0),
                bookkeeping,
                held: !lacking.contains(&c.hash),
                amended: crate::merge::refuse_if_amended(&c.change, &c.hash.0).is_err(),
                change: c.change.clone(),
                epoch_year,
            });
        }
        Ok(out)
    }

    /// The second half of [`Engine::receive_changes`]: save checked change
    /// files.
    pub(crate) fn save_received(
        &self,
        checked: Vec<Checked<'_>>,
        saving: Saving,
    ) -> Result<Vec<Received>> {
        let mut clock = crate::profile::clock();
        let hashes: Vec<ChangeHash> = checked.iter().map(|c| c.hash).collect();
        let lacking: HashSet<ChangeHash> = self.lacks(&hashes)?.into_iter().collect();
        let incoming = incoming_dir(&self.root);
        fs::create_dir_all(&incoming)?;
        // (hash, bytes, change, replace an existing file)
        let mut plan = Vec::with_capacity(checked.len());
        let mut claim = String::new();
        for Checked {
            hash,
            bytes,
            change,
        } in checked
        {
            let dest = self.changes.filename(&hash.0);
            let (exists, replace) = match fs::read(&dest) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (false, false),
                Err(e) => return Err(e.into()),
                Ok(old) => match super::change_file::parse(&old, &hash.0) {
                    // Damaged: the received copy repairs it.
                    Err(_) => (true, true),
                    Ok(old) => (
                        true,
                        !super::signatures::first_author_signed(&old, &hash.0)
                            && super::signatures::first_author_signed(&change, &hash.0),
                    ),
                },
            };
            if !replace && (!exists || lacking.contains(&hash)) {
                // Claimed by this process until applied: a sweep after a
                // dead process that saved it first leaves it alone.
                claim.push_str(&format!("{hash}\n"));
            }
            plan.push((hash, bytes, change, dest, exists, replace));
        }
        if !claim.is_empty() {
            let mut list = fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(incoming.join(pending_name()))?;
            list.write_all(claim.as_bytes())?;
        }
        clock.lap("receive.held");
        let mut dirs = HashSet::new();
        let mut out = Vec::with_capacity(plan.len());
        // New files written so far: removed again if a later one fails, so
        // a failed call leaves none (a replaced file stays replaced).
        let mut written = Vec::new();
        let saved = (|| -> Result<()> {
            for (hash, bytes, change, dest, exists, replace) in plan {
                let deps = change
                    .hashed
                    .dependencies
                    .iter()
                    .filter(|h| !matches!(h, Hash::None))
                    .map(|h| ChangeHash(*h))
                    .collect();
                if exists && !replace {
                    out.push(Received {
                        hash,
                        deps,
                        saved: false,
                    });
                    continue;
                }
                let dir = dest
                    .parent()
                    .ok_or_else(|| Error::new("change file has no directory"))?;
                if dirs.insert(dir.to_path_buf()) {
                    fs::create_dir_all(dir)?;
                }
                match saving {
                    // A store being built, that no other process uses and
                    // that is removed whole if the build fails: written in
                    // place.
                    Saving::Building if !exists => {
                        written.push(hash);
                        write_synced(&dest, bytes, true)?;
                    }
                    _ => {
                        let tmp = incoming.join(format!("{}-{hash}.tmp", std::process::id()));
                        let w = write_synced(&tmp, bytes, false)
                            .and_then(|()| Ok(fs::rename(&tmp, &dest)?));
                        if w.is_err() {
                            let _ = fs::remove_file(&tmp);
                        }
                        w?;
                        if !replace {
                            written.push(hash);
                        }
                    }
                }
                out.push(Received {
                    hash,
                    deps,
                    saved: !replace,
                });
            }
            Ok(())
        })();
        if let Err(e) = saved {
            for h in self.lacks(&written).unwrap_or_default() {
                self.remove_change_file(h);
            }
            return Err(e);
        }
        clock.lap("receive.write");
        self.forget_damaged(&hashes)?;
        Ok(out)
    }

    /// Remove the change files of `hashes` that this store saved but does
    /// not hold (a refused or failed batch), and this process's incoming
    /// list.
    pub fn discard_received(&self, _lock: &WriteLock, hashes: &[ChangeHash]) -> Result<()> {
        let unheld = self.lacks(hashes)?;
        for h in unheld {
            self.remove_change_file(h);
        }
        let _ = fs::remove_file(incoming_dir(&self.root).join(pending_name()));
        Ok(())
    }

    /// Remove an unapplied change file, and its directory if now empty.
    fn remove_change_file(&self, h: ChangeHash) {
        let file = self.changes.filename(&h.0);
        let _ = fs::remove_file(&file);
        if let Some(dir) = file.parent() {
            let _ = fs::remove_dir(dir);
        }
    }

    /// Clean up after processes that died while receiving: their incoming
    /// lists name change files saved but never applied, which are removed
    /// unless the channel holds them, and their temporary files.
    pub fn sweep_incoming(&self) -> Result<()> {
        let dir = incoming_dir(&self.root);
        let Ok(entries) = fs::read_dir(&dir) else {
            return Ok(());
        };
        let listed = |path: &Path| -> Vec<ChangeHash> {
            fs::read_to_string(path)
                .unwrap_or_default()
                .lines()
                .filter_map(ChangeHash::parse)
                .collect()
        };
        let mut dead = Vec::new();
        let mut claimed = HashSet::new();
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            let pid = name
                .split(['-', '.'])
                .next()
                .and_then(|p| p.parse::<i32>().ok());
            let alive = pid.is_none_or(process_alive);
            match (alive, name.ends_with(".pending")) {
                (true, true) => claimed.extend(listed(&entry.path())),
                (true, false) => {}
                (false, _) => dead.push((entry.path(), name.ends_with(".pending"))),
            }
        }
        for (path, pending) in dead {
            if pending {
                let gone: Vec<ChangeHash> = listed(&path)
                    .into_iter()
                    .filter(|h| !claimed.contains(h))
                    .collect();
                for h in self.lacks(&gone)? {
                    self.remove_change_file(h);
                }
            }
            let _ = fs::remove_file(path);
        }
        Ok(())
    }

    /// Changes whose file was found damaged (unreadable or truncated, as a
    /// crash can leave a file that was not on disk yet). The next pull
    /// fetches them again ([`crate::exchange::pull`]).
    pub fn damaged(&self) -> Result<Vec<ChangeHash>> {
        match fs::read_to_string(super::dot_dir(&self.root).join(DAMAGED)) {
            Ok(t) => Ok(t
                .lines()
                .filter_map(ChangeHash::parse)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(e.into()),
        }
    }

    /// Check the files of `hashes`, changes the channel holds, against the
    /// length their header gives (reads the 56-byte header only): those
    /// cut short, too long or missing are noted damaged, for
    /// [`crate::exchange::pull`] to fetch again, and returned. Changes the
    /// channel does not hold are skipped.
    pub fn check_lengths(&self, hashes: &[ChangeHash]) -> Result<Vec<ChangeHash>> {
        if hashes.is_empty() {
            return Ok(Vec::new());
        }
        let lacks: HashSet<ChangeHash> = self.lacks(hashes)?.into_iter().collect();
        let mut cut = Vec::new();
        for h in hashes.iter().filter(|h| !lacks.contains(h)) {
            if !whole_length(&self.changes.filename(&h.0)) {
                self.note_damaged(*h, "its length does not match its header");
                cut.push(*h);
            }
        }
        Ok(cut)
    }

    /// Record `hashes` as the changes a pull is about to fetch, replacing
    /// the last list, durably (`fsync`) and before any of their files is
    /// written: a crash that later loses or cuts one of those files leaves
    /// it named here for the next pull to check ([`Engine::last_fetched`]).
    pub fn note_fetched(&self, hashes: &[ChangeHash]) -> Result<()> {
        let path = super::dot_dir(&self.root).join(FETCHED);
        if hashes.is_empty() {
            return match fs::remove_file(&path) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.into()),
                _ => Ok(()),
            };
        }
        let text: String = hashes.iter().map(|h| format!("{h}\n")).collect();
        let tmp = path.with_extension(format!("tmp{}", std::process::id()));
        let mut file = fs::File::create(&tmp)?;
        file.write_all(text.as_bytes())?;
        file.sync_data()?;
        fs::rename(&tmp, &path)?;
        Ok(())
    }

    /// The changes the last pull fetched ([`Engine::note_fetched`]).
    pub fn last_fetched(&self) -> Result<Vec<ChangeHash>> {
        match fs::read_to_string(super::dot_dir(&self.root).join(FETCHED)) {
            Ok(t) => Ok(t.lines().filter_map(ChangeHash::parse).collect()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(e.into()),
        }
    }

    /// Check the file of change `hash` (e2e finding H4) and mend what can be
    /// mended. A sound file is left alone. A file whose change is sound (its
    /// hashed section and contents match the hash) but whose unhashed
    /// section (the signature, outside the hash) is not keeps its change:
    /// the unhashed section is replaced by a signature that says it was
    /// damaged, so the change reads again and shows `(invalid signature)`
    /// until a pull brings a validly signed copy. Anything else (missing,
    /// truncated, contents that do not match the hash) is noted damaged, so
    /// the next pull fetches it again, and is never trusted.
    pub fn heal_change(&self, hash: ChangeHash) -> ChangeHealth {
        let path = self.changes.filename(&hash.0);
        let bytes = match fs::read(&path) {
            Ok(b) => b,
            Err(e) => {
                let why = format!("cannot read it: {e}");
                self.note_damaged(hash, &why);
                return ChangeHealth::Damaged(why);
            }
        };
        if super::change_file::parse(&bytes, &hash.0).is_ok() {
            return ChangeHealth::Sound;
        }
        match super::change_file::parse_hashed(&bytes, &hash.0) {
            Ok(_) => {
                let placeholder = serde_json::json!({ "signature": DAMAGED_SIGNATURE });
                match self.changes.set_unhashed(&hash.0, Some(&placeholder)) {
                    Ok(()) if super::change_file::read(&path, &hash.0).is_ok_and(|r| r.is_ok()) => {
                        // The next pull fetches a copy, which replaces this
                        // one if it carries a valid signature.
                        self.note_damaged(hash, "its signature section was damaged");
                        ChangeHealth::SignatureReplaced
                    }
                    _ => {
                        let why = "its signature section is damaged and could not be replaced";
                        self.note_damaged(hash, why);
                        ChangeHealth::Damaged(why.into())
                    }
                }
            }
            Err(e) => {
                let why = e.to_string();
                self.note_damaged(hash, &why);
                ChangeHealth::Damaged(why)
            }
        }
    }

    /// [`Engine::heal_change`] on every change the channel holds: the ones
    /// that were not sound, with what was found (for `store doctor`).
    pub fn check_change_files(&self) -> Result<Vec<(ChangeHash, ChangeHealth)>> {
        Ok(self
            .change_set()?
            .into_iter()
            .map(|h| (h, self.heal_change(h)))
            .filter(|(_, health)| *health != ChangeHealth::Sound)
            .collect())
    }

    /// Note that the file of `hash` is damaged; returns the error to show.
    pub(crate) fn note_damaged(&self, hash: ChangeHash, why: &str) -> Error {
        note_damaged_at(&self.root, hash);
        Error::new(format!(
            "the file of change {hash} is damaged ({why}); `runes pull` fetches it \
             again from a replica that has it"
        ))
    }

    fn forget_damaged(&self, hashes: &[ChangeHash]) -> Result<()> {
        let mut all: BTreeSet<ChangeHash> = self.damaged()?.into_iter().collect();
        let before = all.len();
        for h in hashes {
            all.remove(h);
        }
        if all.len() != before {
            write_lines(&super::dot_dir(&self.root).join(DAMAGED), &all)?;
        }
        Ok(())
    }

    /// The bytes of the change file of `hash`, which the channel must hold,
    /// checked against its header (a damaged file is reported, and noted
    /// for the next pull to repair).
    pub fn change_bytes(&self, hash: ChangeHash) -> Result<Vec<u8>> {
        {
            let (txn, channel) = self.read_txn()?;
            if e!("has", txn.read().has_change(&channel, &hash.0))?.is_none() {
                return Err(Error::new(format!("change {hash} is not in this store")));
            }
        }
        let bytes = match fs::read(self.changes.filename(&hash.0)) {
            Ok(b) => b,
            Err(e) => return Err(self.note_damaged(hash, &e.to_string())),
        };
        if let Err(e) = super::change_file::check_header(&bytes) {
            return Err(self.note_damaged(hash, &e.to_string()));
        }
        Ok(bytes)
    }

    /// The size of the change file of `hash`, without reading it.
    pub fn change_size(&self, hash: ChangeHash) -> Result<u64> {
        Ok(fs::metadata(self.changes.filename(&hash.0))?.len())
    }

    /// Apply received changes (saved by [`Engine::receive_change`]) in one
    /// transaction: those already in the channel are skipped, the rest are
    /// ordered so each comes after its dependencies, and each dependency must
    /// be in the channel or in the batch, or nothing is applied.
    ///
    /// What the batch touches is read from the graph after applying, never
    /// from the paths a change's hunks claim (rn-esd review finding 2): the
    /// files whose content vertices, names or inodes the changes add or
    /// edit, at their path before (the tree) and after (the graph). Then,
    /// before anything is written or committed:
    ///
    /// - every path the batch would create must pass the store's allow-rule
    ///   ([`super::store_paths::allowed`]), or nothing is applied;
    /// - a touched file whose disk bytes differ from what the pristine
    ///   output before the batch (conflict markers included) holds an
    ///   unrecorded edit: it is left exactly as it is, and marked.
    ///
    /// The other touched files are written out, and checked afterwards:
    /// each must hold exactly what the pristine now outputs.
    pub fn apply_received(&self, lock: &WriteLock, hashes: &[ChangeHash]) -> Result<Applied> {
        let committed = std::cell::Cell::new(false);
        let result = self.apply_received_marked(lock, hashes, &committed);
        if result.is_err() && !committed.get() {
            // Refused or failed before the channel changed: nothing to
            // finish, and files already written go back (e2e H2).
            self.unwind_output()?;
            crate::merge::abandon_apply(self);
        }
        result
    }

    /// Before a batch's files are written out (which happens before its
    /// transaction commits): the log length and each file Runes may write,
    /// with a hash of what is on disk now (`-`: absent). A crash or an
    /// error before the commit leaves those files holding a state the
    /// channel never reached; the next write lock (or the failed apply)
    /// puts them back ([`Engine::unwind_output`]). Without this, the next
    /// pull took them for unrecorded edits and folded them, repeating the
    /// batch's comments (e2e finding H2).
    fn save_output_undo(&self, paths: &BTreeSet<String>) -> Result<()> {
        let mut text = format!("{}\n", self.channel_position()?.changes);
        for p in paths {
            let now = fs::read(self.root.join(p))
                .map(|b| blake3::hash(&b).to_hex().to_string())
                .unwrap_or_else(|_| "-".into());
            text.push_str(&format!("{now} {p}\n"));
        }
        crate::write_atomic(&super::dot_dir(&self.root).join(OUTPUT_UNDO), text)
    }

    /// Put back the files a batch wrote out if its transaction never
    /// committed (the log is still as long as before the batch): each file
    /// that changed since gets its recorded text again, or is removed if it
    /// was absent. A committed batch leaves its files alone. Run by the
    /// write lock before `merge::repair`, and by a failed apply.
    pub(crate) fn unwind_output(&self) -> Result<()> {
        let file = super::dot_dir(&self.root).join(OUTPUT_UNDO);
        let Ok(text) = fs::read_to_string(&file) else {
            return Ok(());
        };
        let mut lines = text.lines();
        let from = lines.next().and_then(|l| l.parse::<u64>().ok());
        if from == Some(self.channel_position()?.changes) && text.ends_with('\n') {
            for line in lines {
                let Some((before, p)) = line.split_once(' ') else {
                    continue;
                };
                let full = self.root.join(p);
                let now = fs::read(&full)
                    .map(|b| blake3::hash(&b).to_hex().to_string())
                    .unwrap_or_else(|_| "-".into());
                if now == before {
                    continue;
                }
                if before == "-" {
                    let _ = fs::remove_file(&full);
                } else if let Some(bytes) = self.recorded_bytes(Path::new(p))? {
                    if let Some(dir) = full.parent() {
                        fs::create_dir_all(dir)?;
                    }
                    crate::write_atomic(&full, bytes)?;
                }
            }
        }
        let _ = fs::remove_file(&file);
        Ok(())
    }

    fn apply_received_marked(
        &self,
        lock: &WriteLock,
        hashes: &[ChangeHash],
        committed: &std::cell::Cell<bool>,
    ) -> Result<Applied> {
        let mut clock = crate::profile::clock();
        self.sweep_incoming()?;
        // The pristine as it was before the batch, to tell unrecorded edits
        // from files Runes wrote.
        let (before, before_channel) = self.read_txn()?;
        let (txn, channel) = self.txn()?;
        let epoch = self.store_id()?.epoch_year;
        let mut pending: Vec<(Hash, Arc<Change>)> = Vec::new();
        let mut seen = HashSet::new();
        for h in hashes {
            if !seen.insert(h.0) || e!("has", txn.read().has_change(&channel, &h.0))?.is_some() {
                continue;
            }
            // Runes' own reader: header bounds and both hashes checked, so
            // the signatures can be judged on this parse afterwards.
            let change = match super::change_file::read(&self.changes.filename(&h.0), &h.0) {
                Ok(Ok(c)) => c,
                Ok(Err(e)) => return Err(self.note_damaged(*h, &e.to_string())),
                Err(e) => return Err(self.note_damaged(*h, &e.to_string())),
            };
            check_change(&change)?;
            pending.push((h.0, Arc::new(change)));
        }
        // Amended changes, and the changes of the batch that depend on one,
        // are left out; the rest applies (rn-ghj, review M7: as
        // `merge::apply_incoming` does).
        let mut refused: Vec<(ChangeHash, String)> = Vec::new();
        for (h, change) in &pending {
            if let Err(e) = crate::merge::refuse_if_amended(change, h) {
                refused.push((ChangeHash(*h), e.to_string()));
            }
        }
        loop {
            let before = refused.len();
            for (h, change) in &pending {
                if refused.iter().any(|(r, _)| r.0 == *h) {
                    continue;
                }
                if let Some(d) = change
                    .hashed
                    .dependencies
                    .iter()
                    .find(|d| refused.iter().any(|(r, _)| r.0 == **d))
                {
                    refused.push((
                        ChangeHash(*h),
                        format!("it depends on {}, which was not applied", d.to_base32()),
                    ));
                }
            }
            if refused.len() == before {
                break;
            }
        }
        pending.retain(|(h, _)| !refused.iter().any(|(r, _)| r.0 == *h));
        clock.lap("apply.load");
        let ordered = self.order_by_deps(&txn, &channel, pending)?;
        if !ordered.is_empty() {
            // From here until merge's post-apply step is done, a crash is
            // finished by the next write lock (`merge::repair`).
            crate::merge::begin_apply(self)?;
        }
        clock.lap("apply.order");
        // Every read below goes through the batch, parsed once, and its
        // remembered file names (rn-esd review finding 12).
        let changes = BatchStore::new(
            self.changes.clone(),
            ordered.iter().map(|(h, c)| (*h, c.clone())).collect(),
        );
        let mut applied = Vec::new();
        let mut ws = pc::ApplyWorkspace::new();
        for (hash, _) in &ordered {
            e!(
                format!("apply {}", hash.to_base32()),
                txn.write()
                    .apply_change_ws(&changes, &mut *channel.write(), hash, &mut ws)
            )?;
            applied.push(ChangeHash(*hash));
        }
        clock.lap("apply.apply");
        let touched = self.touched(&changes, &txn, &channel, &ordered)?;
        clock.lap("apply.touched");
        // The allow-rule, on every path the batch creates or moves to.
        for t in &touched {
            let Some(new) = &t.new else { continue };
            if !super::store_paths::allowed(new, epoch) {
                return Err(Error::new(format!(
                    "a received change would create {:?}, which a rune store may not hold; \
                     nothing was applied",
                    crate::authorship::escape(new)
                )));
            }
            if let (true, Some(old)) = (t.is_dir, &t.old) {
                if old != new {
                    for below in self.tree_below(&txn, old)? {
                        let moved = format!("{new}{}", &below[old.len()..]);
                        if !super::store_paths::allowed(&moved, epoch) {
                            return Err(Error::new(format!(
                                "a received change would move a file to {:?}, which a rune \
                                 store may not hold; nothing was applied",
                                crate::authorship::escape(&moved)
                            )));
                        }
                    }
                }
            }
        }
        clock.lap("apply.allow");
        // Unrecorded edits: disk bytes that are not what the pristine output
        // before the batch.
        let mut drafts: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        for t in touched.iter().filter(|t| !t.is_dir) {
            let at = t
                .old
                .as_ref()
                .or(t.new.as_ref())
                .expect("a touched file has a path");
            let full = self.root.join(at);
            if !full.is_file() {
                continue;
            }
            let disk = fs::read(&full)?;
            let recorded = match &t.old {
                Some(old) => match Self::file_vertex(&before, old)? {
                    Some(pos) => Some(render(&self.changes, &before, &before_channel, pos)?),
                    None => None,
                },
                None => None,
            };
            if recorded.as_deref() != Some(&disk[..]) {
                drafts.insert(at.clone(), disk);
            }
        }
        drop(before);
        clock.lap("apply.drafts");
        let is_draft = |t: &Touched| {
            t.old.as_ref().is_some_and(|p| drafts.contains_key(p))
                || t.new.as_ref().is_some_and(|p| drafts.contains_key(p))
        };
        // Output what changed: the touched files Runes may write, grouped
        // by directory where that is cheaper (see `output_prefixes`).
        let writable: HashSet<&str> = touched
            .iter()
            .filter(|t| !is_draft(t))
            .filter_map(|t| t.new.as_deref())
            .collect();
        let dirs: Vec<&str> = touched
            .iter()
            .filter(|t| t.is_dir)
            .filter_map(|t| t.new.as_deref())
            .collect();
        let files: Vec<(&str, bool)> = touched
            .iter()
            .filter(|t| !t.is_dir && !is_draft(t))
            .filter_map(|t| Some((t.new.as_deref()?, t.old.is_none())))
            .collect();
        let moved: HashSet<&str> = touched
            .iter()
            .filter(|t| t.old.is_some() && t.old != t.new)
            .filter_map(|t| t.new.as_deref())
            .collect();
        let new_dirs: Vec<&str> = touched
            .iter()
            .filter(|t| t.is_dir && t.old.is_none())
            .filter_map(|t| t.new.as_deref())
            .collect();
        let prefixes = self.output_prefixes(&txn, &channel, &dirs, &new_dirs, &files, &moved)?;
        clock.lap("apply.plan");
        let undo: BTreeSet<String> = touched
            .iter()
            .filter(|t| !t.is_dir && !is_draft(t))
            .flat_map(|t| t.old.iter().chain(t.new.iter()).cloned())
            .collect();
        self.save_output_undo(&undo)?;
        let mut conflicts = BTreeSet::new();
        let mut name_conflicts = BTreeSet::new();
        let writable = Arc::new(
            writable
                .iter()
                .map(|p| p.to_string())
                .collect::<HashSet<_>>(),
        );
        for prefix in &prefixes {
            // In the directory of several touched files, only those are
            // written (or even rendered): the others, and any unrecorded
            // edit among them, stay as they are.
            let wc = Guarded {
                wc: WorkingCopy::from_root(&self.root),
                only: prefix.group.then(|| writable.clone()),
            };
            let found = e!(
                "output",
                pc::output::output_repository_no_pending(
                    &wc,
                    &changes,
                    &txn,
                    &channel,
                    &prefix.path,
                    false,
                    None,
                    1,
                    0
                )
            )?;
            for c in found {
                let path = conflict_path(&c);
                if prefix.group && !writable.contains(path) && !under_any(path, &dirs) {
                    // A standing conflict of a file the batch did not touch.
                    continue;
                }
                if let pc::Conflict::Name { path, .. } = &c {
                    name_conflicts.insert(path.clone());
                }
                conflicts.insert(path.to_string());
            }
        }
        clock.lap("apply.output");
        if touched.iter().any(|t| t.new.is_none() && t.old.is_some()) {
            let wc = WorkingCopy::from_root(&self.root);
            e!(
                "output deletions",
                pc::output::output_deletions::<_, _, super::ChangeFiles>(&wc, &txn, &channel)
            )?;
            // A deleted file's draft stays on disk, now untracked.
            for (p, bytes) in &drafts {
                let full = self.root.join(p);
                if !full.exists() {
                    if let Some(dir) = full.parent() {
                        fs::create_dir_all(dir)?;
                    }
                    fs::write(&full, bytes)?;
                }
            }
        }
        clock.lap("apply.deletions");
        super::crash_point("exchange-after-output");
        // The post-apply check: every touched file Runes wrote holds what
        // the pristine outputs.
        for t in touched.iter().filter(|t| !t.is_dir && !is_draft(t)) {
            let Some(new) = &t.new else { continue };
            if name_conflicts.contains(new) {
                continue;
            }
            let pos = Self::file_vertex(&txn, new)?;
            let want = match pos {
                Some(pos) => capture(&changes, &txn, &channel, pos)?,
                None => {
                    return Err(Error::new(format!(
                        "after applying, {new} is not in the tree; nothing was applied"
                    )))
                }
            };
            if fs::read(self.root.join(new)).ok().as_deref() != Some(&want.text[..]) {
                return Err(Error::new(format!(
                    "after applying, {new} on disk differs from the pristine; nothing was applied"
                )));
            }
            if want.conflict {
                conflicts.insert(new.clone());
            }
        }
        let mut paths = BTreeSet::new();
        for t in &touched {
            paths.extend(t.old.iter().cloned());
            paths.extend(t.new.iter().cloned());
        }
        clock.lap("apply.check");
        e!("commit", txn.commit())?;
        committed.set(true);
        let _ = fs::remove_file(super::dot_dir(&self.root).join(OUTPUT_UNDO));
        clock.lap("apply.commit");
        super::crash_point("exchange-after-commit");
        // Merge's post-apply step, once per batch (rn-ghj, rn-zzo): Runes'
        // resolutions, drafts folded on top of the new state (they stay
        // unrecorded), new and moved files placed. It drops the marker
        // `begin_apply` wrote.
        let mut merge = crate::merge::after_apply(self, lock, &applied)?;
        merge.report.duplicate_ids =
            crate::merge::duplicate_ids(self, paths.iter().map(Path::new))?;
        // The refused changes' files go: the channel does not hold them.
        for (h, _) in &refused {
            self.remove_change_file(*h);
        }
        merge.refused = refused;
        clock.lap("apply.merge");
        // Drafts kept: folded, or left untracked where a change deleted
        // their file or a new file landed on it.
        let mut kept: BTreeSet<PathBuf> = merge.folded.iter().cloned().collect();
        kept.extend(merge.orphaned.iter().cloned());
        for p in drafts.keys() {
            let p = PathBuf::from(p);
            if self.root.join(&p).is_file() && !self.is_tracked(&p)? {
                kept.insert(p);
            }
        }
        // What stands in conflict after the resolutions.
        let mut candidates: BTreeSet<PathBuf> = conflicts
            .into_iter()
            .filter(|p| !p.is_empty())
            .map(PathBuf::from)
            .collect();
        candidates.extend(merge.report.conflicts.iter().map(|c| c.path.clone()));
        let candidates: Vec<PathBuf> = candidates.into_iter().collect();
        let conflicts = self.conflicted(Some(&candidates))?;
        self.note_conflicts(lock, &conflicts)?;
        let _ = fs::remove_file(incoming_dir(&self.root).join(pending_name()));
        clock.lap("apply.marks");
        Ok(Applied {
            parsed: ordered
                .iter()
                .map(|(h, c)| (ChangeHash(*h), c.clone()))
                .collect(),
            applied,
            outputs: prefixes
                .iter()
                .map(|p| (PathBuf::from(&p.path), p.group))
                .collect(),
            paths: paths.into_iter().map(PathBuf::from).collect(),
            drafts_kept: kept.into_iter().collect(),
            conflicts,
            merge,
        })
    }

    /// Every file and directory the tree has under `dir` (store-relative).
    fn tree_below(&self, txn: &super::Txn, dir: &str) -> Result<Vec<String>> {
        let t = txn.read();
        let Ok(inode) = pc::fs::find_inode(&*t, dir) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for item in pc::fs::iter_working_copy(&*t, inode) {
            let (_, name, _) = e!("tree", item)?;
            out.push(format!("{dir}/{name}"));
        }
        Ok(out)
    }

    /// Where to output a batch from. pijul-core lists every entry of each
    /// directory on a prefix's path (its output is O(directory) per
    /// prefix), so a batch of k files in one directory of n entries costs
    /// k × n output one by one. Several touched files in one directory are
    /// output as that directory instead, writing only them, when
    ///
    /// - every entry the graph has there is in the tree or new in this
    ///   batch (so no file outside the batch is created or forgotten; a
    ///   kept draft of a new file, in the graph but not the tree, makes the
    ///   directory output file by file),
    /// - none of them moved (a moved file is output on its own), and
    /// - the directory's whole subtree is no larger than k × n.
    ///
    /// Touched directories are output whole, as before; a prefix under
    /// another is left out.
    fn output_prefixes(
        &self,
        txn: &super::Txn,
        channel: &super::Channel,
        dirs: &[&str],
        new_dirs: &[&str],
        files: &[(&str, bool)],
        moved: &HashSet<&str>,
    ) -> Result<Vec<Prefix>> {
        let parent = |p: &str| p.rsplit_once('/').map_or("", |(d, _)| d).to_string();
        let mut out: Vec<Prefix> = dirs
            .iter()
            .map(|d| Prefix {
                path: d.to_string(),
                group: false,
            })
            .collect();
        let mut by_dir: BTreeMap<&str, Vec<(&str, bool)>> = BTreeMap::new();
        for &(f, new) in files {
            let dir = f.rsplit_once('/').map_or("", |(d, _)| d);
            if dir.is_empty() || moved.contains(f) {
                out.push(Prefix {
                    path: f.to_string(),
                    group: false,
                });
            } else {
                by_dir.entry(dir).or_default().push((f, new));
            }
        }
        for (dir, group) in by_dir {
            if group.len() > 1 && !under_any(dir, dirs) {
                let fresh = group.iter().filter(|(_, new)| *new).count()
                    + new_dirs.iter().filter(|d| parent(d) == dir).count();
                if self.group_output_fits(txn, channel, dir, group.len(), fresh)? {
                    out.push(Prefix {
                        path: dir.to_string(),
                        group: true,
                    });
                    continue;
                }
            }
            out.extend(group.into_iter().map(|(f, _)| Prefix {
                path: f.to_string(),
                group: false,
            }));
        }
        out.sort_by(|a, b| a.path.cmp(&b.path));
        out.dedup_by(|a, b| a.path == b.path);
        let mut kept: Vec<Prefix> = Vec::new();
        for p in out {
            let covered = kept.iter().any(|k| {
                !k.group
                    && p.path.len() > k.path.len()
                    && p.path.starts_with(&k.path)
                    && p.path.as_bytes()[k.path.len()] == b'/'
            });
            if !covered {
                kept.push(p);
            }
        }
        Ok(kept)
    }

    /// Whether directory `dir` may be output as a group of `touched` files,
    /// `fresh` of them new (see [`Engine::output_prefixes`]).
    fn group_output_fits(
        &self,
        txn: &super::Txn,
        channel: &super::Channel,
        dir: &str,
        touched: usize,
        fresh: usize,
    ) -> Result<bool> {
        let below = self.tree_below(txn, dir)?;
        let direct = below
            .iter()
            .filter(|p| !p[dir.len() + 1..].contains('/'))
            .count();
        let Some(pos) = Self::file_vertex(txn, dir)? else {
            return Ok(false);
        };
        let t = txn.read();
        let ch = channel.read();
        let graph = t.graph(&ch);
        let mut names = 0;
        for e in e!(
            "graph",
            pc::pristine::iter_adjacent(
                &*t,
                graph,
                pos.inode_vertex(),
                EdgeFlags::FOLDER,
                EdgeFlags::FOLDER | EdgeFlags::PSEUDO | EdgeFlags::BLOCK
            )
        )? {
            e!("graph", e)?;
            names += 1;
        }
        Ok(names == direct + fresh && below.len() + fresh <= touched * names)
    }

    /// The files and directories `changes` (just applied) touch, read from
    /// the graph: for each vertex a change adds and each edge it alters, the
    /// file whose content, name or inode that is.
    fn touched(
        &self,
        store: &BatchStore,
        txn: &super::Txn,
        channel: &super::Channel,
        changes: &[(Hash, Arc<Change>)],
    ) -> Result<Vec<Touched>> {
        let mut clock = crate::profile::clock();
        let t = txn.read();
        let ch = channel.read();
        let graph = t.graph(&ch);
        let mut inodes: BTreeSet<Position<ChangeId>> = BTreeSet::new();
        let mut owners = HashMap::new();
        for (hash, change) in changes {
            let cid = *e!("internal", t.get_internal(&hash.into()))?
                .ok_or_else(|| Error::new("an applied change has no id"))?;
            let id = |h: &Option<Hash>| -> Result<Option<ChangeId>> {
                match h {
                    None => Ok(Some(cid)),
                    Some(h) => Ok(e!("internal", t.get_internal(&h.into()))?.copied()),
                }
            };
            for atom in change.hashed.changes.iter().flat_map(|h| h.iter()) {
                match atom {
                    Atom::NewVertex(n) => {
                        let v = Vertex {
                            change: cid,
                            start: n.start,
                            end: n.end,
                        };
                        if !n.flag.contains(EdgeFlags::FOLDER) {
                            inodes.extend(owner(&*t, graph, v, &mut owners)?);
                        } else if n.start == n.end {
                            inodes.insert(v.start_pos());
                        } else {
                            inodes.extend(name_children(&*t, graph, v)?);
                        }
                    }
                    Atom::EdgeMap(m) => {
                        for edge in &m.edges {
                            let Some(change) = id(&edge.to.change)? else {
                                continue;
                            };
                            let to = Vertex {
                                change,
                                start: edge.to.start,
                                end: edge.to.end,
                            };
                            if !edge.flag.contains(EdgeFlags::FOLDER) {
                                inodes.extend(owner(&*t, graph, to, &mut owners)?);
                                if let Some(change) = id(&edge.from.change)? {
                                    let from = Position {
                                        change,
                                        pos: edge.from.pos,
                                    };
                                    if let Ok(v) = t.find_block_end(graph, from) {
                                        inodes.extend(owner(&*t, graph, *v, &mut owners)?);
                                    }
                                }
                            } else if to.start == to.end {
                                inodes.insert(to.start_pos());
                            } else {
                                inodes.extend(name_children(&*t, graph, to)?);
                            }
                        }
                    }
                }
            }
        }
        inodes.remove(&Position::ROOT);
        clock.lap("touched.graph");
        let mut out = Vec::new();
        for pos in inodes {
            let inode_vertex = pos.inode_vertex();
            let old = match e!("revinodes", t.get_revinodes(&pos, None))? {
                Some(inode) => e!("tree", pc::fs::inode_filename(&*t, *inode))?,
                None => None,
            };
            let alive = e!("graph", t.is_alive(&ch, &inode_vertex))?;
            clock.lap("touched.old");
            let new = if alive {
                let found = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    pc::fs::find_path(store, &*t, &*ch, true, pos)
                }))
                .map_err(|_| Error::new("a received change leaves a file with no path"))?;
                match e!("find path", found)? {
                    Some(found) if found.all_alive && !found.path.is_empty() => {
                        Some(found.path.join("/"))
                    }
                    _ => None,
                }
            } else {
                None
            };
            clock.lap("touched.find_path");
            if old.is_none() && new.is_none() {
                continue;
            }
            let is_dir = inode_meta(store, &*t, graph, pos)?;
            clock.lap("touched.meta");
            let Some(is_dir) = is_dir else { continue };
            out.push(Touched { old, new, is_dir });
        }
        Ok(out)
    }

    /// `pending` ordered so each change follows its dependencies; a
    /// dependency neither in the channel nor in `pending` is an error.
    fn order_by_deps(
        &self,
        txn: &super::Txn,
        channel: &super::Channel,
        pending: Vec<(Hash, Arc<Change>)>,
    ) -> Result<Vec<(Hash, Arc<Change>)>> {
        let in_batch: HashSet<Hash> = pending.iter().map(|(h, _)| *h).collect();
        for (hash, change) in &pending {
            for dep in &change.hashed.dependencies {
                if matches!(dep, Hash::None) || in_batch.contains(dep) {
                    continue;
                }
                if e!("has", txn.read().has_change(channel, dep))?.is_none() {
                    return Err(Error::new(format!(
                        "change {} depends on {}, which neither side sent nor holds",
                        hash.to_base32(),
                        dep.to_base32()
                    )));
                }
            }
        }
        let mut done: HashSet<Hash> = HashSet::new();
        let mut out = Vec::with_capacity(pending.len());
        let mut rest = pending;
        while !rest.is_empty() {
            let before = rest.len();
            let mut next = Vec::new();
            for (hash, change) in rest {
                let ready = change
                    .hashed
                    .dependencies
                    .iter()
                    .all(|d| !in_batch.contains(d) || done.contains(d));
                if ready {
                    done.insert(hash);
                    out.push((hash, change));
                } else {
                    next.push((hash, change));
                }
            }
            if next.len() == before {
                return Err(Error::new(
                    "the changes sent depend on each other in a cycle",
                ));
            }
            rest = next;
        }
        Ok(out)
    }

    fn has_conflict<T: pc::TxnTExt>(
        &self,
        txn: &pc::ArcTxn<T>,
        channel: &pc::ChannelRef<T>,
        path: &str,
    ) -> Result<bool> {
        let Some(pos) = Self::file_vertex(txn, path)? else {
            return Ok(false);
        };
        let mut out = ConflictProbe::default();
        e!(
            "output file",
            pc::output::output_file(&self.changes, txn, channel, pos, &mut out)
        )?;
        Ok(out.conflict)
    }

    /// Recorded files that hold a conflict: `paths`, or every tracked file.
    pub fn conflicted(&self, paths: Option<&[PathBuf]>) -> Result<Vec<PathBuf>> {
        let all;
        let paths = match paths {
            Some(p) => p,
            None => {
                all = self.tracked_files()?;
                &all
            }
        };
        // A plain read: a read transaction, which never blocks a writer.
        let (txn, channel) = self.read_txn()?;
        let mut out = Vec::new();
        for p in paths {
            if self.has_conflict(&txn, &channel, &internal(p)?)? {
                out.push(p.clone());
            }
        }
        drop(txn);
        Ok(out)
    }

    /// Every change of the channel, in log order.
    pub fn change_set(&self) -> Result<Vec<ChangeHash>> {
        Ok(self.log_page(0, usize::MAX)?.hashes)
    }
}

fn conflict_path(c: &pc::Conflict) -> &str {
    match c {
        pc::Conflict::Name { path, .. }
        | pc::Conflict::ZombieFile { path, .. }
        | pc::Conflict::MultipleNames { path, .. }
        | pc::Conflict::Zombie { path, .. }
        | pc::Conflict::Cyclic { path, .. }
        | pc::Conflict::Order { path, .. } => path,
    }
}

/// A vertex buffer that only notes whether the output has a conflict.
#[derive(Default)]
struct ConflictProbe {
    conflict: bool,
}

impl pc::vertex_buffer::VertexBuffer for ConflictProbe {
    fn output_line<E, F>(
        &mut self,
        _key: pc::Vertex<pc::ChangeId>,
        contents: F,
    ) -> std::result::Result<(), E>
    where
        E: From<std::io::Error>,
        F: FnOnce(&mut [u8]) -> std::result::Result<(), E>,
    {
        let _ = contents;
        Ok(())
    }

    fn output_conflict_marker<C: ChangeStore>(
        &mut self,
        _marker: &str,
        _id: usize,
        _sides: Option<(&C, &[&Hash])>,
    ) -> std::result::Result<(), std::io::Error> {
        self.conflict = true;
        Ok(())
    }
}

/// A file or directory a batch touched: where the tree had it before, and
/// where the graph has it after (`None`: not there / deleted).
struct Touched {
    old: Option<String>,
    new: Option<String>,
    is_dir: bool,
}

/// The inode of the file whose content `v` is: up its parent edges to the
/// vertex that hangs from a name. Memoised; bounded.
fn owner<T: GraphTxnT>(
    t: &T,
    graph: &T::Graph,
    v: Vertex<ChangeId>,
    memo: &mut HashMap<Vertex<ChangeId>, Option<Position<ChangeId>>>,
) -> Result<Option<Position<ChangeId>>> {
    if let Some(found) = memo.get(&v) {
        return Ok(*found);
    }
    let start = match t.find_block(graph, v.start_pos()) {
        Ok(b) => *b,
        Err(_) => v,
    };
    let mut stack = vec![start];
    let mut seen = HashSet::new();
    let mut found = None;
    'walk: while let Some(cur) = stack.pop() {
        if cur.is_root() || !seen.insert(cur) {
            continue;
        }
        if seen.len() > OWNER_STEPS {
            return Err(Error::new(
                "a received change edits a file too deep to follow",
            ));
        }
        for edge in e!(
            "graph",
            pc::pristine::iter_adjacent(t, graph, cur, EdgeFlags::PARENT, EdgeFlags::all())
        )? {
            let edge = e!("graph", edge)?;
            if !edge.flag().contains(EdgeFlags::PARENT) {
                continue;
            }
            if edge.flag().contains(EdgeFlags::FOLDER) {
                if cur.start == cur.end {
                    found = Some(cur.start_pos());
                }
                break 'walk;
            }
            if let Ok(p) = t.find_block_end(graph, edge.dest()) {
                stack.push(*p);
            }
        }
    }
    memo.insert(v, found);
    Ok(found)
}

/// Whether the inode at `pos` is a directory, from its name's metadata
/// (`None` for an inode with no name).
fn inode_meta<T: GraphTxnT>(
    store: &BatchStore,
    t: &T,
    graph: &T::Graph,
    pos: Position<ChangeId>,
) -> Result<Option<bool>> {
    for edge in e!(
        "graph",
        pc::pristine::iter_adjacent(
            t,
            graph,
            pos.inode_vertex(),
            EdgeFlags::FOLDER | EdgeFlags::PARENT,
            EdgeFlags::all()
        )
    )? {
        let edge = e!("graph", edge)?;
        if !edge.flag().contains(EdgeFlags::FOLDER | EdgeFlags::PARENT) {
            continue;
        }
        let Ok(name) = t.find_block_end(graph, edge.dest()) else {
            continue;
        };
        if name.start == name.end {
            return Ok(Some(true));
        }
        let mut buf = vec![0u8; name.end - name.start];
        let meta = e!(
            "file name",
            store.get_file_meta(
                |c| t.get_external(&c).ok().map(|h| h.into()),
                *name,
                &mut buf
            )
        )?;
        return Ok(Some(meta.metadata.is_dir()));
    }
    Ok(None)
}

/// The inodes a name vertex names.
fn name_children<T: GraphTxnT>(
    t: &T,
    graph: &T::Graph,
    v: Vertex<ChangeId>,
) -> Result<Vec<Position<ChangeId>>> {
    let v = match t.find_block(graph, v.start_pos()) {
        Ok(b) => *b,
        Err(_) => v,
    };
    let mut out = Vec::new();
    for edge in e!(
        "graph",
        pc::pristine::iter_adjacent(t, graph, v, EdgeFlags::FOLDER, EdgeFlags::all())
    )? {
        let edge = e!("graph", edge)?;
        if edge.flag().contains(EdgeFlags::FOLDER) && !edge.flag().contains(EdgeFlags::PARENT) {
            out.push(edge.dest());
        }
    }
    Ok(out)
}

/// The bytes pijul-core's working-copy output writes for the file whose
/// inode vertex is `pos` (see [`LineCapture`]).
fn render<T: TreeTxnT + ChannelTxnT, C: ChangeStore>(
    changes: &C,
    txn: &ArcTxn<T>,
    channel: &ChannelRef<T>,
    pos: Position<ChangeId>,
) -> Result<Vec<u8>> {
    let mut out = LineCapture::default();
    e!(
        "output file",
        pc::output::output_file(changes, txn, channel, pos, &mut out)
    )?;
    Ok(out.text)
}

/// A file's output, and whether it holds a conflict.
struct Captured {
    text: Vec<u8>,
    conflict: bool,
}

fn capture<T: TreeTxnT + ChannelTxnT, C: ChangeStore>(
    changes: &C,
    txn: &ArcTxn<T>,
    channel: &ChannelRef<T>,
    pos: Position<ChangeId>,
) -> Result<Captured> {
    let mut out = LineCapture::default();
    e!(
        "output file",
        pc::output::output_file(changes, txn, channel, pos, &mut out)
    )?;
    Ok(Captured {
        conflict: out.conflict,
        text: out.text,
    })
}

/// Whether `path` is one of `dirs` or under one.
fn under_any(path: &str, dirs: &[&str]) -> bool {
    dirs.iter().any(|d| {
        path == *d
            || (path.len() > d.len() && path.starts_with(d) && path.as_bytes()[d.len()] == b'/')
    })
}

/// One output of a batch: a touched file or directory, or (`group`) the
/// directory of several touched files.
#[derive(Debug, PartialEq, Eq)]
struct Prefix {
    path: String,
    group: bool,
}

/// The working copy an apply outputs into. With `only`, files outside it
/// are neither rendered nor written, nor have their permissions set.
#[derive(Clone)]
struct Guarded {
    wc: WorkingCopy,
    only: Option<Arc<HashSet<String>>>,
}

impl Guarded {
    fn allows(&self, path: &str) -> bool {
        self.only.as_ref().is_none_or(|o| o.contains(path))
    }
}

impl pc::working_copy::WorkingCopyRead for Guarded {
    type Error = std::io::Error;
    fn file_metadata(&self, file: &str) -> std::io::Result<pc::pristine::InodeMetadata> {
        self.wc.file_metadata(file)
    }
    fn read_file(&self, file: &str, buffer: &mut Vec<u8>) -> std::io::Result<()> {
        self.wc.read_file(file, buffer)
    }
    fn modified_time(&self, file: &str) -> std::io::Result<std::time::SystemTime> {
        self.wc.modified_time(file)
    }
    fn file_size(&self, file: &str) -> std::io::Result<u64> {
        self.wc.file_size(file)
    }
}

impl pc::working_copy::WorkingCopy for Guarded {
    fn is_writable(&self, path: &str) -> std::io::Result<bool> {
        Ok(self.allows(path) && self.wc.is_writable(path)?)
    }
    fn create_dir_all(&self, path: &str) -> std::io::Result<()> {
        self.wc.create_dir_all(path)
    }
    fn remove_path(&self, name: &str, rec: bool) -> std::io::Result<()> {
        self.wc.remove_path(name, rec)
    }
    fn rename(&self, former: &str, new: &str) -> std::io::Result<()> {
        self.wc.rename(former, new)
    }
    fn set_permissions(&self, name: &str, permissions: u16) -> std::io::Result<()> {
        if !self.allows(name) {
            return Ok(());
        }
        self.wc.set_permissions(name, permissions)
    }
    type Writer = <WorkingCopy as pc::working_copy::WorkingCopy>::Writer;
    fn write_file(&self, file: &str, inode: pc::Inode) -> std::io::Result<Self::Writer> {
        self.wc.write_file(file, inode)
    }
}

fn incoming_dir(root: &Path) -> PathBuf {
    super::dot_dir(root).join(INCOMING)
}

/// This process's (and thread's) list of change files saved, not applied.
fn pending_name() -> String {
    use std::hash::{Hash as _, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    std::thread::current().id().hash(&mut h);
    format!("{}-{:x}.pending", std::process::id(), h.finish())
}

/// Whether process `pid` is running (always true where that cannot be told).
pub fn process_alive(pid: i32) -> bool {
    #[cfg(unix)]
    {
        // SAFETY: signal 0 only checks that the process exists.
        let rc = unsafe { libc::kill(pid, 0) };
        rc == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        true
    }
}

fn write_lines<T: std::fmt::Display>(path: &Path, items: &BTreeSet<T>) -> Result<()> {
    if items.is_empty() {
        return match fs::remove_file(path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.into()),
            _ => Ok(()),
        };
    }
    let text: String = items.iter().map(|i| format!("{i}\n")).collect();
    let tmp = path.with_extension(format!("tmp{}", std::process::id()));
    fs::write(&tmp, text)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

impl Engine {
    /// Note files left in conflict by an apply, so that every later read
    /// reports them ([`Engine::standing_conflicts`]), not only the exchange
    /// that made them.
    /// Files listed before that no longer hold a conflict are dropped from
    /// the list here, under the write lock.
    fn note_conflicts(&self, _lock: &WriteLock, paths: &[PathBuf]) -> Result<()> {
        let file = super::dot_dir(&self.root).join(CONFLICTS);
        let listed: Vec<PathBuf> = fs::read_to_string(&file)
            .unwrap_or_default()
            .lines()
            .filter(|l| !l.is_empty())
            .map(PathBuf::from)
            .collect();
        if paths.is_empty() && listed.is_empty() {
            return Ok(());
        }
        let mut all: BTreeSet<String> = self
            .conflicted(Some(&listed))?
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        all.extend(paths.iter().map(|p| p.to_string_lossy().into_owned()));
        if all.is_empty() {
            let _ = fs::remove_file(&file);
            return Ok(());
        }
        write_lines(&file, &all)
    }

    /// Files that hold a conflict now, among those an apply left in
    /// conflict: each is checked again (a file resolved since, or moved,
    /// drops out), so the cost grows with the number of conflicts, not the
    /// store. Sorted.
    pub fn standing_conflicts(&self) -> Result<Vec<PathBuf>> {
        let file = super::dot_dir(&self.root).join(CONFLICTS);
        let listed: Vec<PathBuf> = match fs::read_to_string(&file) {
            Ok(t) => t
                .lines()
                .filter(|l| !l.is_empty())
                .map(PathBuf::from)
                .collect(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut out = self.conflicted(Some(&listed))?;
        out.sort();
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn safe_paths() {
        assert!(safe_rel_path("rn/20261113/abc--x.md"));
        for bad in [
            "",
            "../x",
            "a/../b",
            "/etc/passwd",
            "./a",
            ".pijul/pristine/db",
            ".pijul-runes/pristine/db",
            "a\\b",
            "a/./b",
        ] {
            assert!(!safe_rel_path(bad), "{bad}");
        }
    }

    #[test]
    fn header_checks_refuse_garbage() {
        assert!(crate::engine::change_file::check_header(b"short").is_err());
        assert!(crate::engine::change_file::check_header(&[0u8; 100]).is_err());
        let mut fake = vec![0u8; 56];
        fake[..8].copy_from_slice(&pc::change::VERSION.to_le_bytes());
        // unhashed_off before the header end.
        assert!(crate::engine::change_file::check_header(&fake).is_err());
    }
}
