//! What the exchange (rn-esd, `crate::exchange`) needs from the engine: the
//! channel's log in order and by state, change files as bytes, received
//! bytes checked and saved, and a batch of received changes applied in one
//! transaction under the write lock, without touching unrecorded edits.
//!
//! Everything a peer sends is treated as hostile: lengths and offsets are
//! checked before pijul-core reads them, names a change would create on disk
//! are checked before it is applied, and a batch either applies whole or not
//! at all.

use super::{change_paths, internal, ChangeHash, Engine, LineCapture, WriteLock};
use crate::{Error, Result};
use pc::change::{Atom, Change, ChangeError, Hunk};
use pc::changestore::{ChangeStore, FileMetadata};
use pc::pristine::Merkle;
use pc::working_copy::filesystem::FileSystem as WorkingCopy;
use pc::{Base32, ChannelTxnT, Hash, MutTxnTExt, TxnTExt};
use pijul_core as pc;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::io::Write;
use std::path::PathBuf;

macro_rules! e {
    ($what:expr, $x:expr) => {
        $x.map_err(|err| Error::new(format!("{}: {}", $what, err)))
    };
}

/// The largest change file Runes accepts from a peer. A rune change is a few
/// KB; a bulk import of 500 runes about 1 MB.
pub const MAX_CHANGE_BYTES: usize = 32 << 20;

/// The largest decompressed section a received change may claim.
const MAX_SECTION_BYTES: u64 = 256 << 20;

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

/// Read the 56-byte header of a change file without trusting it.
fn offsets(bytes: &[u8]) -> Result<[u64; 7]> {
    let size = Change::OFFSETS_SIZE as usize;
    if bytes.len() < size {
        return Err(Error::new("change file is shorter than its header"));
    }
    let mut out = [0u64; 7];
    for (i, slot) in out.iter_mut().enumerate() {
        let mut word = [0u8; 8];
        word.copy_from_slice(&bytes[i * 8..i * 8 + 8]);
        *slot = u64::from_le_bytes(word);
    }
    Ok(out)
}

/// Refuse a change file whose header would make pijul-core read out of
/// bounds or allocate without limit.
fn check_header(bytes: &[u8]) -> Result<()> {
    let [version, hashed_len, unhashed_off, unhashed_len, contents_off, contents_len, total] =
        offsets(bytes)?;
    let bad = |why: &str| Err(Error::new(format!("malformed change file: {why}")));
    if version != pc::change::VERSION {
        return bad(&format!("format version {version}"));
    }
    let size = Change::OFFSETS_SIZE;
    if !(size <= unhashed_off && unhashed_off <= contents_off && contents_off <= total) {
        return bad("section offsets out of order");
    }
    if total != bytes.len() as u64 {
        return bad("length does not match its header");
    }
    if [hashed_len, unhashed_len, contents_len]
        .iter()
        .any(|n| *n > MAX_SECTION_BYTES)
    {
        return bad("a section is too large");
    }
    Ok(())
}

/// Whether `name` may be a file or directory name in a store.
fn safe_basename(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && !name.contains(['/', '\\', '\0'])
        && !name.starts_with(".pijul")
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

    /// The bytes of the change file of `hash`, which the channel must hold.
    pub fn change_bytes(&self, hash: ChangeHash) -> Result<Vec<u8>> {
        {
            let (txn, channel) = self.read_txn()?;
            if e!("has", txn.read().has_change(&channel, &hash.0))?.is_none() {
                return Err(Error::new(format!("change {hash} is not in this store")));
            }
        }
        Ok(fs::read(self.changes.filename(&hash.0))?)
    }

    /// Check `bytes` against `hash` (header bounds, the hash of the hashed
    /// section, the contents hash, the names and paths it would write) and
    /// save them as that change's file. Saving is atomic and idempotent; a
    /// saved change is not applied until [`Engine::apply_received`].
    pub fn receive_change(&self, hash: ChangeHash, bytes: &[u8]) -> Result<Received> {
        if bytes.len() > MAX_CHANGE_BYTES {
            return Err(Error::new(format!("change {hash} is larger than allowed")));
        }
        check_header(bytes)?;
        match Change::check_from_buffer(bytes, &hash.0) {
            Ok(()) => {}
            Err(
                ChangeError::ChangeHashMismatch { .. } | ChangeError::ContentsHashMismatch { .. },
            ) => {
                return Err(Error::new(format!(
                    "change {hash}: its bytes do not match its hash"
                )))
            }
            Err(err) => return Err(Error::new(format!("change {hash}: {err}"))),
        }
        let dest = self.changes.filename(&hash.0);
        let dir = dest
            .parent()
            .ok_or_else(|| Error::new("change file has no directory"))?;
        fs::create_dir_all(dir)?;
        let tmp = dir.join(format!(".recv-{}-{}", std::process::id(), hash));
        {
            let mut f = fs::File::create(&tmp)?;
            f.write_all(bytes)?;
            f.sync_all()?;
        }
        let parsed = tmp
            .to_str()
            .ok_or_else(|| Error::new("non-UTF-8 change path"))
            .and_then(|p| e!("read change", Change::deserialize(p, Some(&hash.0))))
            .and_then(|change| check_change(&change).map(|()| change));
        let change = match parsed {
            Ok(change) => change,
            Err(err) => {
                let _ = fs::remove_file(&tmp);
                return Err(Error::new(format!("change {hash}: {err}")));
            }
        };
        fs::rename(&tmp, &dest)?;
        Ok(Received {
            hash,
            deps: change
                .hashed
                .dependencies
                .iter()
                .filter(|h| !matches!(h, Hash::None))
                .map(|h| ChangeHash(*h))
                .collect(),
        })
    }

    /// Apply received changes (saved by [`Engine::receive_change`]) in one
    /// transaction: those already in the channel are skipped, the rest are
    /// ordered so each comes after its dependencies, and each dependency must
    /// be in the channel or in the batch, or nothing is applied. Then the
    /// files they touch are written out, except files with an unrecorded
    /// edit, which are left exactly as they are.
    pub fn apply_received(&self, _lock: &WriteLock, hashes: &[ChangeHash]) -> Result<Applied> {
        let (txn, channel) = self.txn()?;
        let mut pending: Vec<(Hash, Change)> = Vec::new();
        let mut seen = HashSet::new();
        for h in hashes {
            if !seen.insert(h.0) || e!("has", txn.read().has_change(&channel, &h.0))?.is_some() {
                continue;
            }
            let change = e!("read change", self.changes.get_change(&h.0))?;
            check_change(&change)?;
            pending.push((h.0, change));
        }
        let ordered = self.order_by_deps(&txn, &channel, pending)?;
        // Paths touched, and which of them hold an unrecorded edit now.
        let mut paths = BTreeSet::new();
        let mut removes = false;
        for (_, change) in &ordered {
            for p in change_paths(change) {
                paths.insert(p);
            }
            removes |= change
                .hashed
                .changes
                .iter()
                .any(|h| matches!(h, Hunk::FileDel { .. } | Hunk::FileMove { .. }));
        }
        let mut drafts: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        for p in &paths {
            let full = self.root.join(p);
            if !full.is_file() {
                continue;
            }
            let disk = fs::read(&full)?;
            let recorded = match Self::file_vertex(&txn, p)? {
                Some(pos) => {
                    let mut out = LineCapture::default();
                    e!(
                        "output file",
                        pc::output::output_file(&self.changes, &txn, &channel, pos, &mut out)
                    )?;
                    Some(out.text)
                }
                None => None,
            };
            if recorded.as_deref() != Some(&disk[..]) {
                drafts.insert(p.clone(), disk);
            }
        }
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
        let wc = WorkingCopy::from_root(&self.root);
        let mut conflicts = BTreeSet::new();
        for p in &paths {
            if drafts.contains_key(p) || self.root.join(p).is_dir() {
                continue;
            }
            let found = e!(
                "output",
                pc::output::output_repository_no_pending(
                    &wc,
                    &self.changes,
                    &txn,
                    &channel,
                    p,
                    true,
                    None,
                    1,
                    0
                )
            )?;
            for c in found {
                conflicts.insert(conflict_path(&c).to_string());
            }
        }
        if removes {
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
        for p in &paths {
            if self.has_conflict(&txn, &channel, p)? {
                conflicts.insert(p.clone());
            }
        }
        e!("commit", txn.commit())?;
        Ok(Applied {
            applied,
            paths: paths.iter().map(PathBuf::from).collect(),
            drafts_kept: drafts.keys().map(PathBuf::from).collect(),
            conflicts: conflicts
                .into_iter()
                .filter(|p| !p.is_empty())
                .map(PathBuf::from)
                .collect(),
        })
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

    fn has_conflict(&self, txn: &super::Txn, channel: &super::Channel, path: &str) -> Result<bool> {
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
        let (txn, channel) = self.txn()?;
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
        assert!(check_header(b"short").is_err());
        assert!(check_header(&[0u8; 100]).is_err());
        let mut fake = vec![0u8; 56];
        fake[..8].copy_from_slice(&pc::change::VERSION.to_le_bytes());
        // unhashed_off before the header end.
        assert!(check_header(&fake).is_err());
    }
}
