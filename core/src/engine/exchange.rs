//! What the exchange (rn-esd, `crate::exchange`) needs from the engine: the
//! channel's log in order and by state, change files as bytes, received
//! bytes checked and saved, and a batch of received changes applied in one
//! transaction under the write lock, without touching unrecorded edits.
//!
//! Everything a peer sends is treated as hostile: lengths and offsets are
//! checked before pijul-core reads them, names a change would create on disk
//! are checked before it is applied, and a batch either applies whole or not
//! at all.

use super::{internal, ChangeHash, Engine, LineCapture, WriteLock};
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

/// Under `.pijul`: change files a process saved and has not applied yet,
/// and its temporary files.
const INCOMING: &str = "runes-incoming";
/// Under `.pijul`: changes whose file was found damaged.
const DAMAGED: &str = "runes-damaged";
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

/// A received change, checked against its hash and saved.
#[derive(Clone, Debug)]
pub struct Received {
    pub hash: ChangeHash,
    pub deps: Vec<ChangeHash>,
    /// Whether this call saved a new file (a refused batch removes it).
    pub saved: bool,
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
    /// Touched files that hold a conflict after the apply.
    pub conflicts: Vec<PathBuf>,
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
    /// [`Engine::apply_received`].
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
    pub fn receive_change(&self, hash: ChangeHash, bytes: &[u8]) -> Result<Received> {
        let change = super::change_file::parse(bytes, &hash.0)
            .map_err(|e| Error::new(format!("change {hash}: {e}")))?;
        check_change(&change).map_err(|e| Error::new(format!("change {hash}: {e}")))?;
        let deps = change
            .hashed
            .dependencies
            .iter()
            .filter(|h| !matches!(h, Hash::None))
            .map(|h| ChangeHash(*h))
            .collect();
        let dest = self.changes.filename(&hash.0);
        let replace = match fs::read(&dest) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
            Err(e) => return Err(e.into()),
            Ok(old) => match super::change_file::parse(&old, &hash.0) {
                // Damaged: the received copy repairs it.
                Err(_) => true,
                Ok(old) => {
                    !super::signatures::first_author_signed(&old, &hash.0)
                        && super::signatures::first_author_signed(&change, &hash.0)
                }
            },
        };
        let incoming = incoming_dir(&self.root);
        fs::create_dir_all(&incoming)?;
        if !replace && (!dest.exists() || !self.lacks(&[hash])?.is_empty()) {
            // Claimed by this process until applied: a sweep after a dead
            // process that saved it first leaves it alone.
            let mut list = fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(incoming.join(pending_name()))?;
            list.write_all(format!("{hash}\n").as_bytes())?;
        }
        if dest.exists() && !replace {
            self.forget_damaged(&[hash])?;
            return Ok(Received {
                hash,
                deps,
                saved: false,
            });
        }
        let dir = dest
            .parent()
            .ok_or_else(|| Error::new("change file has no directory"))?;
        fs::create_dir_all(dir)?;
        let tmp = incoming.join(format!("{}-{hash}.tmp", std::process::id()));
        {
            let mut f = fs::File::create(&tmp)?;
            f.write_all(bytes)?;
            // A plain fsync (not F_FULLFSYNC): the bytes reach the device
            // before the pristine that applies them commits, without a full
            // cache flush per change (rn-esd review finding 7; pull.100).
            #[cfg(unix)]
            {
                use std::os::unix::io::AsRawFd;
                // SAFETY: fsync on a descriptor this function owns.
                unsafe { libc::fsync(f.as_raw_fd()) };
            }
        }
        fs::rename(&tmp, &dest)?;
        self.forget_damaged(&[hash])?;
        Ok(Received {
            hash,
            deps,
            saved: !replace,
        })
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

    /// Note that the file of `hash` is damaged; returns the error to show.
    pub(crate) fn note_damaged(&self, hash: ChangeHash, why: &str) -> Error {
        let mut all: BTreeSet<ChangeHash> =
            self.damaged().unwrap_or_default().into_iter().collect();
        all.insert(hash);
        let _ = write_lines(&super::dot_dir(&self.root).join(DAMAGED), &all);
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
        self.sweep_incoming()?;
        // The pristine as it was before the batch, to tell unrecorded edits
        // from files Runes wrote.
        let (before, before_channel) = self.read_txn()?;
        let (txn, channel) = self.txn()?;
        let epoch = self.store_id()?.epoch_year;
        let mut pending: Vec<(Hash, Change)> = Vec::new();
        let mut seen = HashSet::new();
        for h in hashes {
            if !seen.insert(h.0) || e!("has", txn.read().has_change(&channel, &h.0))?.is_some() {
                continue;
            }
            let change = match self.changes.get_change(&h.0) {
                Ok(c) => c,
                Err(e) => return Err(self.note_damaged(*h, &e.to_string())),
            };
            check_change(&change)?;
            pending.push((h.0, change));
        }
        let ordered = self.order_by_deps(&txn, &channel, pending)?;
        let mut applied = Vec::new();
        let mut ws = pc::ApplyWorkspace::new();
        for (hash, _) in &ordered {
            e!(
                format!("apply {}", hash.to_base32()),
                txn.write()
                    .apply_change_ws(&self.changes, &mut *channel.write(), hash, &mut ws)
            )?;
            applied.push(ChangeHash(*hash));
        }
        let touched = self.touched(&txn, &channel, &ordered)?;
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
        let is_draft = |t: &Touched| {
            t.old.as_ref().is_some_and(|p| drafts.contains_key(p))
                || t.new.as_ref().is_some_and(|p| drafts.contains_key(p))
        };
        // Output what changed, once per subtree.
        let wc = WorkingCopy::from_root(&self.root);
        let mut conflicts = BTreeSet::new();
        let mut name_conflicts = BTreeSet::new();
        let mut prefixes: Vec<&str> = touched
            .iter()
            .filter(|t| !is_draft(t))
            .filter_map(|t| t.new.as_deref())
            .collect();
        prefixes.sort_unstable();
        prefixes.dedup();
        let mut done: Vec<&str> = Vec::new();
        for p in prefixes {
            if done
                .iter()
                .any(|d| p.len() > d.len() && p.starts_with(d) && p.as_bytes()[d.len()] == b'/')
            {
                continue;
            }
            done.push(p);
            let found = e!(
                "output",
                pc::output::output_repository_no_pending(
                    &wc,
                    &self.changes,
                    &txn,
                    &channel,
                    p,
                    false,
                    None,
                    1,
                    0
                )
            )?;
            for c in found {
                if let pc::Conflict::Name { path, .. } = &c {
                    name_conflicts.insert(path.clone());
                }
                conflicts.insert(conflict_path(&c).to_string());
            }
        }
        if touched.iter().any(|t| t.new.is_none() && t.old.is_some()) {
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
        // The post-apply check: every touched file Runes wrote holds what
        // the pristine outputs.
        for t in touched.iter().filter(|t| !t.is_dir && !is_draft(t)) {
            let Some(new) = &t.new else { continue };
            if name_conflicts.contains(new) {
                continue;
            }
            let pos = Self::file_vertex(&txn, new)?;
            let want = match pos {
                Some(pos) => render(&self.changes, &txn, &channel, pos)?,
                None => {
                    return Err(Error::new(format!(
                        "after applying, {new} is not in the tree; nothing was applied"
                    )))
                }
            };
            if fs::read(self.root.join(new)).ok().as_deref() != Some(&want[..]) {
                return Err(Error::new(format!(
                    "after applying, {new} on disk differs from the pristine; nothing was applied"
                )));
            }
            if self.has_conflict(&txn, &channel, new)? {
                conflicts.insert(new.clone());
            }
        }
        let mut paths = BTreeSet::new();
        for t in &touched {
            paths.extend(t.old.iter().cloned());
            paths.extend(t.new.iter().cloned());
        }
        e!("commit", txn.commit())?;
        let kept: Vec<PathBuf> = drafts.keys().map(PathBuf::from).collect();
        self.mark_drafts_behind(lock, &kept)?;
        let conflicts: Vec<PathBuf> = conflicts
            .into_iter()
            .filter(|p| !p.is_empty())
            .map(PathBuf::from)
            .collect();
        self.note_conflicts(lock, &conflicts)?;
        let _ = fs::remove_file(incoming_dir(&self.root).join(pending_name()));
        Ok(Applied {
            applied,
            paths: paths.into_iter().map(PathBuf::from).collect(),
            drafts_kept: kept,
            conflicts,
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

    /// The files and directories `changes` (just applied) touch, read from
    /// the graph: for each vertex a change adds and each edge it alters, the
    /// file whose content, name or inode that is.
    fn touched(
        &self,
        txn: &super::Txn,
        channel: &super::Channel,
        changes: &[(Hash, Change)],
    ) -> Result<Vec<Touched>> {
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
        let mut out = Vec::new();
        for pos in inodes {
            let inode_vertex = pos.inode_vertex();
            let old = match e!("revinodes", t.get_revinodes(&pos, None))? {
                Some(inode) => e!("tree", pc::fs::inode_filename(&*t, *inode))?,
                None => None,
            };
            let alive = e!("graph", t.is_alive(&ch, &inode_vertex))?;
            let new = if alive {
                let found = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    pc::fs::find_path(&self.changes, &*t, &*ch, true, pos)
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
            if old.is_none() && new.is_none() {
                continue;
            }
            let is_dir = match self.inode_meta(&*t, graph, pos)? {
                Some(dir) => dir,
                None => continue,
            };
            out.push(Touched { old, new, is_dir });
        }
        Ok(out)
    }

    /// Whether the inode at `pos` is a directory, from its name's metadata
    /// (`None` for an inode with no name).
    fn inode_meta<T: GraphTxnT>(
        &self,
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
                self.changes.get_file_meta(
                    |c| t.get_external(&c).ok().map(|h| h.into()),
                    *name,
                    &mut buf
                )
            )?;
            return Ok(Some(meta.metadata.is_dir()));
        }
        Ok(None)
    }

    /// `pending` ordered so each change follows its dependencies; a
    /// dependency neither in the channel nor in `pending` is an error.
    fn order_by_deps(
        &self,
        txn: &super::Txn,
        channel: &super::Channel,
        pending: Vec<(Hash, Change)>,
    ) -> Result<Vec<(Hash, Change)>> {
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
fn render<T: TreeTxnT + ChannelTxnT>(
    changes: &super::ChangeFiles,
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
    fn note_conflicts(&self, _lock: &WriteLock, paths: &[PathBuf]) -> Result<()> {
        if paths.is_empty() {
            return Ok(());
        }
        let file = super::dot_dir(&self.root).join(CONFLICTS);
        let mut all: BTreeSet<String> = fs::read_to_string(&file)
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect();
        all.extend(paths.iter().map(|p| p.to_string_lossy().into_owned()));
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
