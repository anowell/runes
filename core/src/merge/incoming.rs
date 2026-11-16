//! Changes from elsewhere meet the working copy (rn-ghj, rn-idn): direct
//! placement, the draft fold, and Runes' resolutions, at a cost that grows
//! with the changes, not with the store.
//!
//! [`apply_incoming`] applies changes to the channel and then does what
//! [`after_apply`] does. [`after_apply`] is the post-apply hook for an
//! exchange that applied the changes itself (rn-esd). For every file the
//! changes touch, found from their hunks and the touched-files table, never
//! from a scan:
//!
//! 1. Runes' resolutions are built and applied ([`super::resolve`]'s rules).
//! 2. The file's place is read from the graph (`fs::find_path`, which walks
//!    up from the file and does not scan siblings) and its text rendered.
//! 3. The file on disk is compared with what was recorded before the
//!    changes, after them, and after the resolutions. A file holding none of
//!    these holds a draft: it is folded (recorded as a temporary change made
//!    from the state before, applied on a fork on top of the new state,
//!    resolved there, and the result written), so it stays an unrecorded
//!    edit, now made from the new state. Nothing is overwritten or skipped.
//! 4. Every content is computed before anything is written. The plan (files
//!    to write and remove, tree entries to add, move and drop) is saved to
//!    `.pijul/runes-applying.plan`, then carried out, then removed.
//!
//! Crash safety: `.pijul/runes-applying` names the log position before the
//! changes; it is written before they are applied and removed last. The
//! next command that takes the store's write lock finds it and finishes the
//! work ([`repair`]): it carries out a saved plan again (every step can be
//! repeated), or plans from the start when none was saved (nothing was
//! written yet), or drops the marker when the changes never reached the
//! channel. The temporary change of a fold lives only on a fork in a
//! transaction that is never committed, so it is never on the channel.
//!
//! Not handled by direct placement (each is reported, never guessed): a
//! file with two names at once (a name conflict), a directory moved or
//! deleted by the changes, an untracked file in the way of a new one.

use super::graph::{e, View};
use super::save::{draft_meta, fork_back, preview, record_from, Base};
use super::{resolve_vertices, Conflict, Report};
use crate::engine::drafts::BeforeHashes;
use crate::engine::raw::{self, RawTxn};
use crate::engine::{ChangeHash, Engine, WriteLock};
use crate::{Error, Result};
use pc::change::{Atom, Hunk};
use pc::pristine::Position;
use pc::{Base32, ChangeId, ChannelTxnT, DepsTxnT, GraphTxnT, Hash, MutTxnTExt, TreeTxnT, TxnTExt};
use pijul_core as pc;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

const MARKER: &str = "runes-applying";
const PLAN: &str = "runes-applying.plan";
const PLAN_HEADER: &str = "runes-applying-plan 2";

/// What applying changes did to the working copy.
#[derive(Clone, Debug, Default)]
pub struct Incoming {
    /// Changes applied, in order (those already present are left out).
    pub applied: Vec<ChangeHash>,
    /// Files written, store-relative, at their new place.
    pub written: Vec<PathBuf>,
    /// Files removed (moved away or deleted).
    pub removed: Vec<PathBuf>,
    /// Files whose draft was folded on top of the new state; still
    /// unrecorded.
    pub folded: Vec<PathBuf>,
    /// Drafts of files the changes deleted: left on disk, untracked.
    pub orphaned: Vec<PathBuf>,
    /// Files not placed, with why (see the module's "Not handled").
    pub unplaced: Vec<(PathBuf, String)>,
    /// Changes of the batch not applied, with why: an amended change and
    /// every change of the batch that depends on one (review M7).
    pub refused: Vec<(ChangeHash, String)>,
    /// Resolutions built, conflicts left (the store's, then those a folded
    /// draft has in the working copy only).
    pub report: Report,
}

/// Apply `hashes` (saved change files, each after what it depends on) to
/// the store's channel, then bring the working copy up to it as
/// [`after_apply`] does. A change that amends others (`replaces`) is not
/// applied, nor is any change of the batch that depends on it; the rest
/// is (review M7: one amended change does not block every later pull), and
/// [`Incoming::refused`] lists what was left out (rn-ghj: Runes does not
/// honour amends, see `docs/merge-protocol.md`). The caller holds the
/// write lock.
pub fn apply_incoming(
    engine: &Engine,
    lock: &WriteLock,
    hashes: &[ChangeHash],
) -> Result<Incoming> {
    repair(engine, lock)?;
    let refused = amended_and_dependents(engine, hashes)?;
    let hashes: Vec<ChangeHash> = hashes
        .iter()
        .filter(|h| !refused.iter().any(|(r, _)| r == *h))
        .copied()
        .collect();
    let hashes = &hashes[..];
    let from = log_len(engine)?;
    write_marker(engine, from)?;
    raw::raw_crash_point("incoming-after-marker");
    let applied = {
        let (txn, channel) = engine.raw_txn()?;
        let mut applied = Vec::new();
        for h in hashes {
            let h = raw::pijul_hash(*h);
            if e!("has", txn.read().has_change(&channel, &h))?.is_some() {
                continue;
            }
            e!(
                "apply",
                txn.write()
                    .apply_change_rec(engine.raw_changes(), &mut *channel.write(), &h)
            )?;
            applied.push(raw::change_hash(h));
        }
        if !applied.is_empty() {
            e!("commit", txn.commit())?;
        }
        applied
    };
    raw::raw_crash_point("incoming-after-apply");
    if applied.is_empty() {
        remove_marker(engine);
        return Ok(Incoming {
            refused,
            ..Incoming::default()
        });
    }
    let mut out = output_from(engine, lock, from)?;
    out.applied = applied;
    out.refused = refused;
    Ok(out)
}

/// The changes of `hashes` that amend others, and those of `hashes` that
/// depend on one of them (directly or through another of `hashes`), each
/// with why.
fn amended_and_dependents(
    engine: &Engine,
    hashes: &[ChangeHash],
) -> Result<Vec<(ChangeHash, String)>> {
    use pc::changestore::ChangeStore;
    let mut out: Vec<(ChangeHash, String)> = Vec::new();
    let mut deps: BTreeMap<Hash, Vec<Hash>> = BTreeMap::new();
    for h in hashes {
        let ph = raw::pijul_hash(*h);
        let change = e!("read change", engine.raw_changes().get_change(&ph))?;
        if let Err(e) = refuse_if_amended(&change, &ph) {
            out.push((*h, e.to_string()));
        }
        deps.insert(ph, change.dependencies.clone());
    }
    // Dependents, until nothing more is refused.
    loop {
        let before = out.len();
        for h in hashes {
            if out.iter().any(|(r, _)| r == h) {
                continue;
            }
            let ph = raw::pijul_hash(*h);
            if let Some(d) = deps[&ph]
                .iter()
                .find(|d| out.iter().any(|(r, _)| raw::pijul_hash(*r) == **d))
            {
                out.push((
                    *h,
                    format!("it depends on {}, which was not applied", d.to_base32()),
                ));
            }
        }
        if out.len() == before {
            return Ok(out);
        }
    }
}

/// The post-apply hook (rn-esd's exchange calls it under the write lock,
/// right after committing the batch): bring the working copy up to the
/// channel for every file `applied` touches.
///
/// Contract: every change of `applied` is on the channel, and nothing was
/// recorded after the first of them. The working copy may hold, for each
/// touched file, the text recorded before the batch, the text after it (an
/// exchange that wrote what it could), or a draft; a moved file may still
/// be at its old name. The files are resolved (protocol v1), drafts folded,
/// new and moved files placed, deleted ones removed. Call it once per
/// batch: a second call would take a folded draft for a new one and fold it
/// again. Until it returns, the store carries a marker, so a crash is
/// finished by the next command that takes the write lock (which never
/// plans twice: a plan is saved before the first file is written).
pub fn after_apply(engine: &Engine, lock: &WriteLock, applied: &[ChangeHash]) -> Result<Incoming> {
    after_apply_with_hashes(engine, lock, applied, None)
}

pub(crate) fn after_apply_with_hashes(
    engine: &Engine,
    lock: &WriteLock,
    applied: &[ChangeHash],
    before: Option<&BeforeHashes>,
) -> Result<Incoming> {
    let Some(from) = first_position(engine, applied)? else {
        return Ok(Incoming::default());
    };
    if read_marker(engine)?.is_none() {
        write_marker(engine, from)?;
    }
    let mut out = output_from_with_hashes(engine, lock, from, before)?;
    out.applied = applied.to_vec();
    Ok(out)
}

/// Resolve touched files and validate their dependencies as the authority.
/// The apply marker makes resolution output recoverable after a crash.
pub fn settle_as_authority(
    engine: &Engine,
    lock: &WriteLock,
    paths: &[std::path::PathBuf],
) -> Result<(Report, Incoming)> {
    if paths.is_empty() {
        return Ok((Report::default(), Incoming::default()));
    }
    repair(engine, lock)?;
    let from = log_len(engine)?;
    write_marker(engine, from)?;
    let report = match super::resolve_as_authority(engine, lock, paths) {
        Ok(r) => r,
        Err(e) => {
            if log_len(engine)? == from {
                remove_marker(engine);
            }
            return Err(e);
        }
    };
    if log_len(engine)? == from {
        remove_marker(engine);
        return Ok((report, Incoming::default()));
    }
    let out = output_from(engine, lock, from)?;
    Ok((report, out))
}

/// Finish an interrupted apply, if the store carries one: carry out its
/// saved plan, or plan it now, or drop the marker when the changes never
/// reached the channel. `Engine::lock_write` calls this, so the next
/// command repairs before it does anything else.
pub fn repair(engine: &Engine, lock: &WriteLock) -> Result<Option<Incoming>> {
    let Some(from) = read_marker(engine)? else {
        return Ok(None);
    };
    let plan_path = engine.raw_dot_dir().join(PLAN);
    if let Ok(text) = std::fs::read(&plan_path) {
        if let Some(plan) = Plan::parse(&text) {
            let out = execute(engine, &plan)?;
            finish(engine, &plan)?;
            return Ok(Some(out));
        }
        // A plan cut short while being written: nothing was carried out.
        let _ = std::fs::remove_file(&plan_path);
    }
    if log_len(engine)? > from {
        return output_from(engine, lock, from).map(Some);
    }
    remove_marker(engine);
    Ok(None)
}

/// Refuse a change that amends others (beta.26 `ChangeMetadata.replaces`).
/// Honouring one would unrecord changes on arrival, which depends on what
/// the receiver holds (a change built on the amended one blocks it), so
/// replicas could end apart. [`apply_incoming`] and the exchange's apply
/// leave such a change (and its dependents) out of a batch, and apply the
/// rest.
pub(crate) fn refuse_if_amended(change: &pc::change::Change, h: &Hash) -> Result<()> {
    if change.hashed.replaces_chain().is_empty() {
        return Ok(());
    }
    Err(Error::new(format!(
        "change {} amends others (replaces); Runes does not apply amended changes",
        h.to_base32()
    )))
}

/// Before an exchange applies a batch itself: mark the store, at the log
/// position the batch starts at, so that a crash between the apply and
/// [`after_apply`] is finished by the next write lock ([`repair`]).
/// Returns the position.
pub(crate) fn begin_apply(engine: &Engine) -> Result<u64> {
    let from = log_len(engine)?;
    write_marker(engine, from)?;
    Ok(from)
}

/// The batch marked by [`begin_apply`] never reached the channel (it was
/// refused): drop the mark.
pub(crate) fn abandon_apply(engine: &Engine) {
    remove_marker(engine);
}

fn log_len(engine: &Engine) -> Result<u64> {
    Ok(engine.channel_position()?.changes)
}

/// The log position of the first of `applied` on the channel.
fn first_position(engine: &Engine, applied: &[ChangeHash]) -> Result<Option<u64>> {
    let (txn, channel) = engine.raw_txn()?;
    let t = txn.read();
    let ch = channel.read();
    let mut first = None;
    for h in applied {
        let h = raw::pijul_hash(*h);
        if let Some(n) = e!("has", t.has_change(&channel, &h))? {
            first = Some(first.map_or(n, |f: u64| f.min(n)));
        }
    }
    drop(ch);
    Ok(first)
}

fn write_marker(engine: &Engine, from: u64) -> Result<()> {
    crate::write_atomic(&engine.raw_dot_dir().join(MARKER), format!("{from}\n"))
}

fn read_marker(engine: &Engine) -> Result<Option<u64>> {
    match std::fs::read_to_string(engine.raw_dot_dir().join(MARKER)) {
        Ok(text) => Ok(text.trim().parse().ok()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

fn remove_marker(engine: &Engine) {
    let _ = std::fs::remove_file(engine.raw_dot_dir().join(MARKER));
}

thread_local! {
    pub(super) static FAIL_AT: std::cell::RefCell<Option<String>> =
        const { std::cell::RefCell::new(None) };
}

/// Test hook ([`super::testing::fail_at`]): fail at `step`.
fn fail_point(step: &str) -> Result<()> {
    if FAIL_AT.with(|f| f.borrow().as_deref() == Some(step)) {
        return Err(Error::new(format!("injected failure at {step}")));
    }
    Ok(())
}

type Vertices = BTreeSet<Position<ChangeId>>;

/// A file (or directory) the changes touch.
struct Target {
    v: Position<ChangeId>,
    /// Its path in the working copy's tree now (before placement).
    old: Option<String>,
    /// Its path in the graph now; `None` when deleted.
    new: Option<String>,
    dir: bool,
    /// Several alive names: a name conflict.
    name_conflict: bool,
}

/// The inode vertices the changes at log positions `from..` touch: files
/// whose content they edit (the touched-files table), files they add or
/// move (their `FileAdd`/`FileMove` hunks). Directories added are noted.
fn touched(view: &View, txn: &RawTxn, hashes: &[Hash]) -> Result<(Vertices, Vertices)> {
    let mut files = BTreeSet::new();
    let mut new_dirs = BTreeSet::new();
    let t = txn.read();
    for h in hashes {
        let Some(id) = view.internal(h)? else {
            continue;
        };
        for item in e!("rev touched", t.iter_rev_touched(&id))? {
            let (k, v) = e!("rev touched", item)?;
            if *k != id {
                break;
            }
            if !v.change.is_root() {
                files.insert(*v);
            }
        }
        let change = view.change(h)?;
        let internal = |p: Position<Option<Hash>>| -> Result<Option<Position<ChangeId>>> {
            let change = match p.change {
                Some(h) => view.internal(&h)?,
                None => Some(id),
            };
            Ok(change.map(|change| Position { change, pos: p.pos }))
        };
        for hunk in &change.hashed.changes {
            match hunk {
                Hunk::FileAdd {
                    add_name: Atom::NewVertex(name),
                    add_inode: Atom::NewVertex(inode),
                    ..
                } => {
                    let v = Position {
                        change: id,
                        pos: inode.start,
                    };
                    let meta = pc::changestore::FileMetadata::read(
                        &change.contents[name.start.0.as_usize()..name.end.0.as_usize()],
                    );
                    if meta.metadata.is_dir() {
                        new_dirs.insert(v);
                    }
                    files.insert(v);
                }
                Hunk::FileMove {
                    add: Atom::NewVertex(add),
                    ..
                } => {
                    for d in &add.down_context {
                        if let Some(v) = internal(*d)? {
                            files.insert(v);
                        }
                    }
                }
                _ => {}
            }
        }
    }
    Ok((files, new_dirs))
}

/// What the working copy's tree calls the inode of `v`, if anything.
fn tree_path(txn: &RawTxn, v: Position<ChangeId>) -> Result<Option<(String, bool)>> {
    let t = txn.read();
    let Some(inode) = e!("revinodes", t.get_revinodes(&v, None))?.copied() else {
        return Ok(None);
    };
    let Some(path) = e!("tree", pc::fs::inode_filename(&*t, inode))? else {
        return Ok(None);
    };
    let dir = e!("tree", pc::fs::is_directory(&*t, inode))?;
    Ok(Some((path, dir)))
}

/// Where the graph puts `v` now, and whether it has more than one name.
fn graph_path(
    engine: &Engine,
    txn: &RawTxn,
    channel: &raw::RawChannel,
    v: Position<ChangeId>,
) -> Result<Option<(String, bool)>> {
    if !raw::raw_is_alive(txn, channel, v)? {
        return Ok(None);
    }
    let t = txn.read();
    let ch = channel.read();
    let found = e!(
        "find path",
        pc::fs::find_path(engine.raw_changes(), &*t, &*ch, true, v)
    )?;
    let Some(found) = found else {
        return Ok(None);
    };
    // Alive names of the inode: more than one is a name conflict.
    let vertex = pc::Vertex {
        change: v.change,
        start: v.pos,
        end: v.pos,
    };
    let mut names = BTreeSet::new();
    for edge in e!(
        "graph",
        pc::pristine::iter_adjacent(
            &*t,
            t.graph(&*ch),
            vertex,
            pc::EdgeFlags::FOLDER | pc::EdgeFlags::PARENT,
            pc::EdgeFlags::all() - pc::EdgeFlags::DELETED
        )
    )? {
        let edge = e!("graph", edge)?;
        let flag = edge.flag();
        if flag.contains(pc::EdgeFlags::FOLDER | pc::EdgeFlags::PARENT)
            && !flag.intersects(pc::EdgeFlags::DELETED | pc::EdgeFlags::PSEUDO)
        {
            names.insert(edge.dest());
        }
    }
    // A name counts when it is itself alive (a move leaves the old name
    // vertex in place, cut from its directory).
    let mut alive_names = 0;
    for name in names {
        let block = e!("graph", t.find_block_end(t.graph(&*ch), name))?;
        if e!("graph", t.is_alive(&*ch, block))? {
            alive_names += 1;
        }
    }
    // Two alive names that say the same path (one rune moved to the same
    // project on two replicas) are one name: nothing to choose between.
    let conflict = alive_names > 1
        && e!(
            "find path",
            pc::fs::find_path(engine.raw_changes(), &*t, &*ch, false, v)
        )?
        .is_none_or(|oldest| oldest.path != found.path);
    Ok(Some((found.path.join("/"), conflict)))
}

/// The hashes at log positions `from..`, in log order.
fn log_from(txn: &RawTxn, channel: &raw::RawChannel, from: u64) -> Result<Vec<Hash>> {
    let t = txn.read();
    let mut out = Vec::new();
    for item in e!("log", t.log(&*channel.read(), from))? {
        let (_, (h, _)) = e!("log", item)?;
        out.push(Hash::from(h));
    }
    Ok(out)
}

/// Why [`execute`] left a file alone.
pub const CHANGED_SINCE_PLAN: &str =
    "it changed on disk after the working copy update was planned; kept as it is";

/// A stable fingerprint of a file's bytes (`-` for no file), saved in a
/// plan: FNV-1a 64 and the length.
fn fingerprint(bytes: Option<&[u8]>) -> String {
    let Some(b) = bytes else {
        return "-".into();
    };
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for x in b {
        h ^= u64::from(*x);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{h:016x}.{}", b.len())
}

/// One step of a plan.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Op {
    Mkdir(String),
    /// Write the bytes; the file must still hold what the plan saw
    /// (a [`fingerprint`]) or the bytes already.
    Write(String, Vec<u8>, String),
    /// Remove the file if it still holds what the plan saw; skipped when
    /// the write it follows (a move's, named here) was skipped.
    Remove(String, String, Option<String>),
    /// Add a tree entry for the inode vertex (change id, position).
    TreeAdd(String, u64, u64, bool),
    TreeMove(String, String),
    TreeDel(String),
}

#[derive(Debug, Default)]
struct Plan {
    ops: Vec<Op>,
    /// Temporary changes (drafts' and their fork-only resolutions): their
    /// files go once the plan is carried out.
    temporary: Vec<Hash>,
    out: Incoming,
}

impl Plan {
    fn render(&self) -> Vec<u8> {
        let mut out = format!("{PLAN_HEADER}\n").into_bytes();
        for h in &self.temporary {
            out.extend(format!("temp {}\n", h.to_base32()).bytes());
        }
        for op in &self.ops {
            match op {
                Op::Mkdir(p) => out.extend(format!("mkdir {p}\n").bytes()),
                Op::Write(p, bytes, expect) => {
                    out.extend(format!("write {} {expect} {p}\n", bytes.len()).bytes());
                    out.extend(bytes);
                    out.push(b'\n');
                }
                Op::Remove(p, expect, after) => out.extend(
                    format!("remove {expect}\t{}\t{p}\n", after.as_deref().unwrap_or("")).bytes(),
                ),
                Op::TreeAdd(p, c, pos, dir) => {
                    out.extend(format!("tree-add {c} {pos} {} {p}\n", u8::from(*dir)).bytes())
                }
                Op::TreeMove(a, b) => out.extend(format!("tree-move {a}\t{b}\n").bytes()),
                Op::TreeDel(p) => out.extend(format!("tree-del {p}\n").bytes()),
            }
        }
        out.extend(b"end\n");
        out
    }

    /// A complete plan, or `None` (cut short or not one).
    fn parse(mut text: &[u8]) -> Option<Plan> {
        fn line<'a>(text: &mut &'a [u8]) -> Option<&'a str> {
            let n = text.iter().position(|b| *b == b'\n')?;
            let l = std::str::from_utf8(&text[..n]).ok()?;
            *text = &text[n + 1..];
            Some(l)
        }
        if line(&mut text)? != PLAN_HEADER {
            return None;
        }
        let mut plan = Plan::default();
        loop {
            let l = line(&mut text)?;
            if l == "end" {
                return Some(plan);
            }
            let (word, rest) = l.split_once(' ')?;
            let op = match word {
                "temp" => {
                    plan.temporary.push(Hash::from_base32(rest.as_bytes())?);
                    continue;
                }
                "mkdir" => Op::Mkdir(rest.into()),
                "write" => {
                    let (len, rest) = rest.split_once(' ')?;
                    let (expect, p) = rest.split_once(' ')?;
                    let len: usize = len.parse().ok()?;
                    if text.len() < len + 1 {
                        return None;
                    }
                    let bytes = text[..len].to_vec();
                    text = &text[len + 1..];
                    Op::Write(p.into(), bytes, expect.into())
                }
                "remove" => {
                    let mut parts = rest.splitn(3, '\t');
                    let expect = parts.next()?;
                    let after = parts.next()?;
                    let p = parts.next()?;
                    Op::Remove(
                        p.into(),
                        expect.into(),
                        (!after.is_empty()).then(|| after.to_string()),
                    )
                }
                "tree-add" => {
                    let mut parts = rest.splitn(4, ' ');
                    let c = parts.next()?.parse().ok()?;
                    let pos = parts.next()?.parse().ok()?;
                    let dir = parts.next()? == "1";
                    Op::TreeAdd(parts.next()?.into(), c, pos, dir)
                }
                "tree-move" => {
                    let (a, b) = rest.split_once('\t')?;
                    Op::TreeMove(a.into(), b.into())
                }
                "tree-del" => Op::TreeDel(rest.into()),
                _ => return None,
            };
            plan.ops.push(op);
        }
    }
}

/// Bring the working copy up to the channel for the changes at log
/// positions `from..` (see the module doc), then drop the marker.
fn output_from(engine: &Engine, lock: &WriteLock, from: u64) -> Result<Incoming> {
    output_from_with_hashes(engine, lock, from, None)
}

fn output_from_with_hashes(
    engine: &Engine,
    lock: &WriteLock,
    from: u64,
    before: Option<&BeforeHashes>,
) -> Result<Incoming> {
    let plan = plan(engine, lock, from, before)?;
    fail_point("incoming-plan")?;
    crate::write_atomic(&engine.raw_dot_dir().join(PLAN), plan.render())?;
    raw::raw_crash_point("incoming-after-plan");
    let mut out = execute(engine, &plan)?;
    finish(engine, &plan)?;
    let mut kept = plan.out;
    kept.written = std::mem::take(&mut out.written);
    kept.removed = std::mem::take(&mut out.removed);
    kept.unplaced.append(&mut out.unplaced);
    Ok(kept)
}

/// After a plan is carried out: its temporary change files go, then the
/// marker, then the plan.
fn finish(engine: &Engine, plan: &Plan) -> Result<()> {
    super::save::drop_temporary(engine, &plan.temporary)?;
    // The marker first: a plan without a marker is never carried out, while
    // a marker without its plan would plan again and fold a folded draft a
    // second time (review M1).
    remove_marker(engine);
    raw::raw_crash_point("incoming-between-finish");
    let _ = std::fs::remove_file(engine.raw_dot_dir().join(PLAN));
    Ok(())
}

fn plan(
    engine: &Engine,
    lock: &WriteLock,
    from: u64,
    before: Option<&BeforeHashes>,
) -> Result<Plan> {
    // A proof from another batch or a rewritten prefix is never old-state evidence.
    let old_proof = before.filter(|proof| {
        proof.position.changes == from
            && engine.state_after(from).ok().as_ref() == Some(&proof.position.state)
    });
    // The touched files, where they are and where they go, and their text
    // after the changes (before Runes' resolutions).
    let mut targets = Vec::new();
    let mut mid: BTreeMap<Position<ChangeId>, String> = BTreeMap::new();
    let hashes;
    {
        let (txn, channel) = engine.raw_txn()?;
        hashes = log_from(&txn, &channel, from)?;
        let view = View::new(engine.raw_changes(), &txn, &channel);
        let (files, new_dirs) = touched(&view, &txn, &hashes)?;
        for v in files {
            let tree = tree_path(&txn, v)?;
            let graph = graph_path(engine, &txn, &channel, v)?;
            let dir = new_dirs.contains(&v) || tree.as_ref().is_some_and(|(_, d)| *d);
            let (new, name_conflict) = match graph {
                // The store's root directory (its inode is the store root
                // change's): touched by every top-level addition, never
                // written.
                Some((p, _)) if p.is_empty() => continue,
                Some((p, c)) => (Some(p), c),
                None => (None, false),
            };
            if !dir && new.is_some() {
                mid.insert(v, view.text(v)?);
            }
            targets.push(Target {
                v,
                old: tree.map(|(p, _)| p),
                new,
                dir,
                name_conflict,
            });
        }
    }
    // Runes' resolutions, on the channel.
    let mut plan = Plan::default();
    let files: Vec<(PathBuf, Position<ChangeId>)> = targets
        .iter()
        .filter(|t| !t.dir)
        .filter_map(|t| t.new.as_ref().map(|p| (PathBuf::from(p), t.v)))
        .collect();
    resolve_vertices(engine, &files, &mut plan.out.report, false)?;
    raw::raw_crash_point("incoming-after-resolve");
    let _ = lock;
    // The new texts.
    let mut new_text: BTreeMap<Position<ChangeId>, String> = BTreeMap::new();
    {
        let (txn, channel) = engine.raw_txn()?;
        let view = View::new(engine.raw_changes(), &txn, &channel);
        for t in targets.iter().filter(|t| !t.dir && t.new.is_some()) {
            new_text.insert(t.v, view.text(t.v)?);
        }
    }
    // What is on disk, and which files need the text recorded before.
    let mut disk: BTreeMap<Position<ChangeId>, Option<Vec<u8>>> = BTreeMap::new();
    let mut need_old = false;
    for t in targets.iter().filter(|t| !t.dir) {
        let Some(at) = t.old.as_ref().or(t.new.as_ref()) else {
            continue;
        };
        let bytes = std::fs::read(engine.root().join(at)).ok();
        let known = bytes.as_deref().is_some_and(|b| {
            mid.get(&t.v)
                .is_some_and(|m| super::same_rendering(m.as_bytes(), b))
                || new_text
                    .get(&t.v)
                    .is_some_and(|n| super::same_rendering(n.as_bytes(), b))
        });
        let known_before = bytes
            .as_deref()
            .is_some_and(|b| old_proof.is_some_and(|proof| proof.matches(t.v, at, b)));
        if !known && !known_before && bytes.is_some() {
            need_old = true;
        }
        disk.insert(t.v, bytes);
    }
    let mut old_text: BTreeMap<Position<ChangeId>, String> = BTreeMap::new();
    if need_old {
        let (txn, channel) = engine.raw_txn()?;
        let newer: Vec<Hash> = log_from(&txn, &channel, from)?.into_iter().rev().collect();
        let fork = fork_back(engine, &txn, &channel, &newer)?;
        let view = View::new(engine.raw_changes(), &txn, &fork);
        for t in targets.iter().filter(|t| !t.dir && t.old.is_some()) {
            let cached = disk.get(&t.v).and_then(|b| b.as_deref()).is_some_and(|b| {
                old_proof.is_some_and(|proof| proof.matches(t.v, t.old.as_deref().unwrap(), b))
            });
            if !cached && raw::raw_is_alive(&txn, &fork, t.v)? {
                old_text.insert(t.v, view.text(t.v)?);
            }
        }
        // Dropped uncommitted: the fork never existed.
    }
    // Directories first, parents before children.
    let mut dirs: Vec<&Target> = targets
        .iter()
        .filter(|t| t.dir && t.old.is_none())
        .collect();
    dirs.sort_by_key(|t| t.new.as_ref().map(|p| p.matches('/').count()));
    for t in dirs {
        let Some(new) = &t.new else { continue };
        plan.ops.push(Op::Mkdir(new.clone()));
        plan.ops.push(Op::TreeAdd(
            new.clone(),
            change_id_u64(t.v.change),
            t.v.pos.0.as_u64(),
            true,
        ));
    }
    let mut tree_ops = Vec::new();
    let mut file_ops = Vec::new();
    for t in targets.iter().filter(|t| !t.dir) {
        let bytes = disk.remove(&t.v).flatten();
        let before = old_text.get(&t.v);
        // A file that holds a recorded rendering, its conflict-marker
        // labels aside, is not a draft.
        // `before` is drawn on a fork with the batch undone, and Pijul can
        // draw a conflict there with its sides in another order than it
        // did before the batch: a file holding the same conflicted lines
        // is that state too (`same_conflicted_lines`).
        let is_known = |b: &[u8]| {
            old_proof.is_some_and(|proof| {
                t.old
                    .as_ref()
                    .or(t.new.as_ref())
                    .is_some_and(|at| proof.matches(t.v, at, b))
            }) || before.is_some_and(|o| {
                super::same_rendering(o.as_bytes(), b)
                    || super::same_conflicted_lines(o.as_bytes(), b)
            }) || mid
                .get(&t.v)
                .is_some_and(|m| super::same_rendering(m.as_bytes(), b))
                || new_text
                    .get(&t.v)
                    .is_some_and(|n| super::same_rendering(n.as_bytes(), b))
        };
        let draft = bytes.as_deref().filter(|b| !is_known(b));
        // A name conflict (two alive names) is not settled here: the file
        // stays under the name it has, but takes the new text there (or
        // its draft is folded there), so nothing later records the old
        // text back over the incoming edits (review H3).
        let new_path = if t.name_conflict {
            let Some(old) = &t.old else {
                plan.out.unplaced.push((
                    PathBuf::from(t.new.clone().unwrap_or_default()),
                    "a name conflict".into(),
                ));
                continue;
            };
            plan.out.unplaced.push((
                PathBuf::from(old),
                "a name conflict (its text is written under its current name)".into(),
            ));
            Some(old)
        } else {
            t.new.as_ref()
        };
        match (t.old.as_ref(), new_path) {
            (None, None) => {}
            (Some(old), None) => {
                // Deleted by the changes.
                tree_ops.push(Op::TreeDel(old.clone()));
                if draft.is_some() {
                    plan.out.orphaned.push(PathBuf::from(old));
                } else if bytes.is_some() {
                    file_ops.push(Op::Remove(old.clone(), fingerprint(bytes.as_deref()), None));
                }
            }
            (None, Some(new)) => {
                if draft.is_some() {
                    plan.out
                        .unplaced
                        .push((PathBuf::from(new), "an untracked file is in the way".into()));
                    continue;
                }
                let text = &new_text[&t.v];
                if bytes.as_deref() != Some(text.as_bytes()) {
                    file_ops.push(Op::Write(
                        new.clone(),
                        text.clone().into_bytes(),
                        fingerprint(bytes.as_deref()),
                    ));
                }
                tree_ops.push(Op::TreeAdd(
                    new.clone(),
                    change_id_u64(t.v.change),
                    t.v.pos.0.as_u64(),
                    false,
                ));
            }
            (Some(old), Some(new)) => {
                let text = match (draft, before) {
                    // The fold works on text: a draft that is not UTF-8
                    // stays byte for byte (review L8).
                    (Some(draft), _) if std::str::from_utf8(draft).is_err() => {
                        plan.out
                            .unplaced
                            .push((PathBuf::from(old), "the draft is not UTF-8 text".into()));
                        continue;
                    }
                    (Some(draft), Some(old_text)) => {
                        let folded = fold(engine, old, from, old_text, draft, &mut plan)?;
                        plan.out.folded.push(PathBuf::from(new));
                        folded
                    }
                    (Some(_), None) => {
                        plan.out
                            .unplaced
                            .push((PathBuf::from(old), "no recorded text before".into()));
                        continue;
                    }
                    (None, _) => new_text[&t.v].clone(),
                };
                // At a new name, the file there now (normally none) is what
                // the write may replace; an untracked file in the way is
                // never overwritten (review H2).
                let at_new = if old != new {
                    let there = std::fs::read(engine.root().join(new)).ok();
                    if there.as_deref().is_some_and(|b| b != text.as_bytes()) {
                        plan.out
                            .unplaced
                            .push((PathBuf::from(new), "an untracked file is in the way".into()));
                        continue;
                    }
                    there
                } else {
                    bytes.clone()
                };
                if old != new || bytes.as_deref() != Some(text.as_bytes()) {
                    file_ops.push(Op::Write(
                        new.clone(),
                        text.into_bytes(),
                        fingerprint(at_new.as_deref()),
                    ));
                }
                if old != new {
                    file_ops.push(Op::Remove(
                        old.clone(),
                        fingerprint(bytes.as_deref()),
                        Some(new.clone()),
                    ));
                    tree_ops.push(Op::TreeMove(old.clone(), new.clone()));
                }
            }
        }
    }
    plan.ops.extend(file_ops);
    plan.ops.extend(tree_ops);
    plan.out
        .report
        .conflicts
        .sort_by(|a, b| a.path.cmp(&b.path));
    Ok(plan)
}

fn change_id_u64(c: ChangeId) -> u64 {
    c.0.into()
}

/// Fold `draft` (the file at `old`, made from what was recorded before the
/// changes at `from..`) on top of the new state; returns the text.
fn fold(
    engine: &Engine,
    old: &str,
    from: u64,
    old_text: &str,
    draft: &[u8],
    plan: &mut Plan,
) -> Result<String> {
    let path = Path::new(old);
    let changes = engine
        .raw_history_at(path)?
        .into_iter()
        .filter(|(n, _)| *n < from)
        .map(|(_, h)| h)
        .collect();
    let base = Base {
        path: path.to_path_buf(),
        text: old_text.to_string(),
        changes,
    };
    let draft = String::from_utf8_lossy(draft);
    let name = raw::raw_internal(path)?;
    let h = record_from(engine, &base, path, &name, &draft, &draft_meta())?;
    let preview = preview(engine, path, &name, None, h)?;
    plan.temporary.extend(preview.temporary.iter().copied());
    let fold_conflicts: Vec<Conflict> = preview.fold_conflicts;
    plan.out.report.conflicts.extend(fold_conflicts);
    Ok(preview.file)
}

/// Carry out `plan`: files first, then the tree in one transaction. Every
/// step can be repeated.
fn execute(engine: &Engine, plan: &Plan) -> Result<Incoming> {
    let mut out = Incoming::default();
    let root = engine.root();
    let mut first_write = true;
    let mut skipped: Vec<&str> = Vec::new();
    for op in &plan.ops {
        match op {
            Op::Mkdir(p) => std::fs::create_dir_all(root.join(p))?,
            Op::Write(p, bytes, expect) => {
                let full = root.join(p);
                if let Some(dir) = full.parent() {
                    std::fs::create_dir_all(dir)?;
                }
                if first_write {
                    first_write = false;
                    crate::engine::pause_point("incoming-before-write");
                }
                // Compare, then write: a file edited since the plan (a
                // person's editor takes no lock; or between a crash and
                // this repair) is kept as it is and reported (review H2).
                let now = std::fs::read(&full).ok();
                if now.as_deref() != Some(&bytes[..]) {
                    if fingerprint(now.as_deref()) != *expect {
                        skipped.push(p);
                        out.unplaced
                            .push((PathBuf::from(p), CHANGED_SINCE_PLAN.into()));
                        continue;
                    }
                    crate::write_atomic(&full, bytes)?;
                }
                out.written.push(PathBuf::from(p));
                if out.written.len() == 1 {
                    raw::raw_crash_point("incoming-mid-write");
                }
            }
            Op::Remove(p, expect, after) => {
                if after.as_deref().is_some_and(|a| skipped.contains(&a)) {
                    continue;
                }
                let full = root.join(p);
                let now = std::fs::read(&full).ok();
                if now.is_some() && fingerprint(now.as_deref()) != *expect {
                    out.unplaced
                        .push((PathBuf::from(p), CHANGED_SINCE_PLAN.into()));
                    continue;
                }
                match std::fs::remove_file(&full) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
                out.removed.push(PathBuf::from(p));
            }
            _ => {}
        }
    }
    raw::raw_crash_point("incoming-after-write");
    let tree_ops = plan
        .ops
        .iter()
        .any(|op| matches!(op, Op::TreeAdd(..) | Op::TreeMove(..) | Op::TreeDel(_)));
    if !tree_ops {
        raw::raw_crash_point("incoming-after-tree");
        return Ok(out);
    }
    let (txn, _) = engine.raw_txn()?;
    for op in &plan.ops {
        match op {
            Op::TreeAdd(p, c, pos, dir) => {
                if e!("tracked", txn.read().is_tracked(p))? {
                    continue;
                }
                let v = Position {
                    change: ChangeId((*c).into()),
                    pos: pc::pristine::ChangePosition((*pos).into()),
                };
                let mut t = txn.write();
                let inode = e!("tree add", pc::fs::add_inode(&mut *t, None, p, *dir, 0))?;
                e!(
                    "tree inodes",
                    pc::pristine::put_inodes_with_rev(&mut *t, &inode, &v)
                )?;
            }
            Op::TreeMove(a, b) => {
                let (from_tracked, to_tracked) = {
                    let t = txn.read();
                    (
                        e!("tracked", t.is_tracked(a))?,
                        e!("tracked", t.is_tracked(b))?,
                    )
                };
                if from_tracked && !to_tracked {
                    e!("tree move", txn.write().move_file(a, b, 0))?;
                }
            }
            Op::TreeDel(p) if e!("tracked", txn.read().is_tracked(p))? => {
                e!("tree del", txn.write().remove_file(p))?;
            }
            _ => {}
        }
    }
    e!("commit", txn.commit())?;
    raw::raw_crash_point("incoming-after-tree");
    Ok(out)
}
