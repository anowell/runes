//! Test and benchmark support, not a stable API: move changes between
//! stores in a chosen order, and make concurrent edits inside one store.
//! rn-esd's exchange is the real way changes travel; this only stands in
//! for it in tests (it rewrites the whole working copy, drafts included).

use super::graph::{e, View};
use crate::engine::raw;
use crate::engine::{ChangeHash, ChangeMeta, Engine, WriteLock};
use crate::{Error, Result};
use pc::pristine::sanakirja::MutTxn0;
use pc::working_copy::filesystem::FileSystem as WorkingCopy;
use pc::{Hash, MutTxnTExt, TxnTExt};
use pijul_core as pc;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// Every change of the store's channel, in its order (bookkeeping too).
pub fn log(engine: &Engine) -> Result<Vec<ChangeHash>> {
    let (txn, channel) = engine.raw_txn()?;
    let t = txn.read();
    let mut out = Vec::new();
    for item in e!("log", t.log(&*channel.read(), 0))? {
        let (_, (h, _)) = e!("log", item)?;
        out.push(raw::change_hash(Hash::from(h)));
    }
    Ok(out)
}

/// The recorded text of every tracked file (with conflict markers).
pub fn texts(engine: &Engine) -> Result<BTreeMap<PathBuf, String>> {
    let mut out = BTreeMap::new();
    for path in engine.tracked_files()? {
        if let Some(text) = engine.recorded_text(&path)? {
            out.insert(path, text);
        }
    }
    Ok(out)
}

fn copy_change(to: &Engine, from: &Engine, h: Hash) -> Result<()> {
    let (src, dst) = (
        from.raw_changes().filename(&h),
        to.raw_changes().filename(&h),
    );
    if !dst.exists() {
        if let Some(parent) = dst.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::copy(&src, &dst)?;
    }
    Ok(())
}

fn output(
    engine: &Engine,
    txn: &pc::ArcTxn<MutTxn0>,
    channel: &pc::ChannelRef<MutTxn0>,
) -> Result<()> {
    let wc = WorkingCopy::from_root(engine.root());
    e!(
        "output",
        pc::output::output_repository_no_pending(
            &wc,
            engine.raw_changes(),
            txn,
            channel,
            "",
            true,
            None,
            1,
            0
        )
    )?;
    Ok(())
}

/// Copy the change files of `hashes` (and of what they depend on) from
/// `from` to `to`, as an exchange saves received changes.
pub fn copy_changes(to: &Engine, from: &Engine, hashes: &[ChangeHash]) -> Result<()> {
    let (txn, channel) = to.raw_txn()?;
    let mut stack: Vec<Hash> = hashes.iter().map(|h| raw::pijul_hash(*h)).collect();
    while let Some(x) = stack.pop() {
        if !to.raw_changes().filename(&x).exists() {
            copy_change(to, from, x)?;
            let view = View::new(to.raw_changes(), &txn, &channel);
            stack.extend(view.change(&x)?.dependencies.clone());
        }
    }
    Ok(())
}

/// The changes `from` holds and `to` lacks, in `from`'s order.
pub fn missing(to: &Engine, from: &Engine) -> Result<Vec<ChangeHash>> {
    let have: std::collections::HashSet<ChangeHash> = log(to)?.into_iter().collect();
    Ok(log(from)?
        .into_iter()
        .filter(|h| !have.contains(h))
        .collect())
}

/// Apply `hashes` (copied first) to `to`'s channel only, as an exchange
/// does before its post-apply hook: the working copy is not written.
pub fn apply_channel_only(
    to: &Engine,
    _lock: &WriteLock,
    from: &Engine,
    hashes: &[ChangeHash],
) -> Result<Vec<ChangeHash>> {
    copy_changes(to, from, hashes)?;
    let (txn, channel) = to.raw_txn()?;
    let mut applied = Vec::new();
    for h in hashes {
        let x = raw::pijul_hash(*h);
        if e!("has", txn.read().has_change(&channel, &x))?.is_some() {
            continue;
        }
        e!(
            "apply",
            txn.write()
                .apply_change_rec(to.raw_changes(), &mut *channel.write(), &x)
        )?;
        applied.push(*h);
    }
    e!("commit", txn.commit())?;
    Ok(applied)
}

/// Record `f(recorded text of path)` as a change that amends `h` (beta.26
/// `replaces`), as `pijul record --amend` would; saved, not applied.
pub fn amend(
    engine: &Engine,
    h: ChangeHash,
    f: impl Fn(&str) -> String,
    path: &str,
) -> Result<ChangeHash> {
    let text = f(&engine
        .recorded_text(Path::new(path))?
        .ok_or_else(|| Error::new("not tracked"))?);
    let (txn, channel) = engine.raw_txn()?;
    let meta = ChangeMeta::new("amend", crate::engine::Author::new("amender", "a@x"));
    let out = engine
        .raw_record_text_amending(
            &txn,
            &channel,
            path,
            text.as_bytes(),
            &meta,
            &[raw::pijul_hash(h)],
        )?
        .ok_or_else(|| Error::new("the amend changes nothing"))?;
    Ok(raw::change_hash(out))
}

/// A change made elsewhere, without a second replica: `text` recorded as
/// the file at `path` (added to the tree when it is new) against the
/// store's channel, in a transaction that is never committed. Its change
/// file is saved; it is on no channel, so applying it brings it in as if it
/// arrived from another replica (benchmarks of the incoming path).
pub fn foreign_change(
    engine: &Engine,
    path: &str,
    text: &str,
    meta: &ChangeMeta,
) -> Result<ChangeHash> {
    let (txn, channel) = engine.raw_txn()?;
    if !e!("tracked", txn.read().is_tracked(path))? {
        let mut prefix = String::new();
        let parts: Vec<&str> = path.split('/').collect();
        for (i, part) in parts.iter().enumerate() {
            if !prefix.is_empty() {
                prefix.push('/');
            }
            prefix.push_str(part);
            if !e!("tracked", txn.read().is_tracked(&prefix))? {
                e!("add", txn.write().add(&prefix, i + 1 < parts.len(), 0))?;
            }
        }
    }
    let h = engine
        .raw_record_text(&txn, &channel, path, text.as_bytes(), meta)?
        .ok_or_else(|| Error::new("the foreign change changes nothing"))?;
    // Dropped uncommitted: the tree entry never existed.
    Ok(raw::change_hash(h))
}

/// Make this thread's applies of incoming changes fail at `step` (see
/// `merge::incoming`), or not with `None`.
pub fn fail_at(step: Option<&str>) {
    super::incoming::FAIL_AT.with(|f| *f.borrow_mut() = step.map(str::to_string));
}

/// Apply `hashes` from `from`'s change files to `to`, in this order (each
/// after what it depends on), write the working copy, and return the
/// tracked paths whose recorded text changed.
pub fn apply(
    to: &Engine,
    _lock: &WriteLock,
    from: &Engine,
    hashes: &[ChangeHash],
) -> Result<Vec<PathBuf>> {
    let before = texts(to)?;
    {
        let (txn, channel) = to.raw_txn()?;
        for h in hashes {
            let h = raw::pijul_hash(*h);
            if txn
                .read()
                .has_change(&channel, &h)
                .map_err(|e| Error::new(format!("{e:?}")))?
                .is_some()
            {
                continue;
            }
            // Its dependencies' files too, so the recursive apply finds them.
            let mut stack = vec![h];
            while let Some(x) = stack.pop() {
                if !to.raw_changes().filename(&x).exists() {
                    copy_change(to, from, x)?;
                    let deps = {
                        let view = View::new(to.raw_changes(), &txn, &channel);
                        view.change(&x)?.dependencies.clone()
                    };
                    stack.extend(deps);
                }
            }
            e!(
                "apply",
                txn.write()
                    .apply_change_rec(to.raw_changes(), &mut *channel.write(), &h)
            )?;
        }
        output(to, &txn, &channel)?;
        e!("commit", txn.commit())?;
    }
    let after = texts(to)?;
    let mut touched: Vec<PathBuf> = after
        .iter()
        .filter(|(p, t)| before.get(*p) != Some(*t))
        .map(|(p, _)| p.clone())
        .collect();
    touched.extend(before.keys().filter(|p| !after.contains_key(*p)).cloned());
    touched.sort();
    touched.dedup();
    Ok(touched)
}

/// Pull every change `from` holds and `to` lacks, in the order `arrange`
/// leaves them, then return the touched paths (see [`apply`]).
pub fn pull(
    to: &Engine,
    lock: &WriteLock,
    from: &Engine,
    arrange: &mut dyn FnMut(&mut Vec<ChangeHash>),
) -> Result<Vec<PathBuf>> {
    let have: std::collections::HashSet<ChangeHash> = log(to)?.into_iter().collect();
    let mut todo: Vec<ChangeHash> = log(from)?
        .into_iter()
        .filter(|h| !have.contains(h))
        .collect();
    arrange(&mut todo);
    if todo.is_empty() {
        return Ok(Vec::new());
    }
    apply(to, lock, from, &todo)
}

/// Record each of `edits` (full new texts of `path`) as made from the
/// file's current recorded text, independently of each other, then apply
/// them all: the store ends with concurrent changes to one file, as if they
/// came from different replicas. Returns their hashes.
pub fn concurrent_edits(
    engine: &Engine,
    lock: &WriteLock,
    path: &Path,
    edits: &[(String, ChangeMeta)],
) -> Result<Vec<ChangeHash>> {
    let full = engine.root().join(path);
    let base = std::fs::read(&full)?;
    let mut out = Vec::new();
    for (text, meta) in edits {
        std::fs::write(&full, text)?;
        let h = engine
            .record(lock, &[path.to_path_buf()], meta)?
            .ok_or_else(|| Error::new("a concurrent edit changed nothing"))?;
        let (txn, channel) = engine.raw_txn()?;
        let mut touched = Default::default();
        e!(
            "unrecord",
            txn.write().unrecord(
                engine.raw_changes(),
                &channel,
                &raw::pijul_hash(h),
                0,
                &mut touched
            )
        )?;
        e!("commit", txn.commit())?;
        std::fs::write(&full, &base)?;
        out.push(h);
    }
    let (txn, channel) = engine.raw_txn()?;
    for h in &out {
        e!(
            "apply",
            txn.write().apply_change_rec(
                engine.raw_changes(),
                &mut *channel.write(),
                &raw::pijul_hash(*h)
            )
        )?;
    }
    output(engine, &txn, &channel)?;
    e!("commit", txn.commit())?;
    Ok(out)
}

/// Kinds of the conflicts in `path` as rendered: 0 order, 1 deletion
/// (zombie), 2 cycle.
pub fn conflict_kinds(engine: &Engine, path: &Path) -> Result<Vec<u8>> {
    let (txn, channel) = engine.raw_txn()?;
    let Some(v0) = Engine::raw_file_vertex(&txn, &raw::raw_internal(path)?)? else {
        return Ok(Vec::new());
    };
    if !raw::raw_is_alive(&txn, &channel, v0)? {
        return Ok(Vec::new());
    }
    let view = View::new(engine.raw_changes(), &txn, &channel);
    Ok(view
        .items(v0)?
        .into_iter()
        .filter_map(|it| match it {
            super::graph::Item::Begin(k) => Some(k),
            _ => None,
        })
        .collect())
}

/// The bytes of a change file (to tamper with one in a test).
pub fn change_file(engine: &Engine, h: ChangeHash) -> PathBuf {
    engine.raw_changes().filename(&raw::pijul_hash(h))
}

/// Run `f` with this thread's resolutions claiming protocol `version`, as a
/// newer Runes would build them.
pub fn as_protocol<T>(version: u32, f: impl FnOnce() -> T) -> T {
    super::build::CLAIMED.with(|c| c.set(version));
    let out = f();
    super::build::CLAIMED.with(|c| c.set(super::PROTOCOL_VERSION));
    out
}

/// A copy of change `h` with the inserted bytes altered (every `a` becomes
/// `b`; with none, the timestamp moved a second), saved under its new hash:
/// a tampered change.
pub fn tamper(engine: &Engine, h: ChangeHash) -> Result<ChangeHash> {
    use pc::changestore::ChangeStore;
    let mut c = engine
        .raw_changes()
        .get_change(&raw::pijul_hash(h))
        .map_err(|e| Error::new(format!("{e:?}")))?;
    let before = c.contents.clone();
    for b in c.contents.iter_mut() {
        if *b == b'a' {
            *b = b'b';
        }
    }
    if c.contents == before {
        // Nothing to alter in the bytes (an order resolution): move its
        // timestamp a second instead.
        c.hashed.header.timestamp =
            jiff::Timestamp::from_second(c.hashed.header.timestamp.as_second() + 1)
                .map_err(|e| Error::new(e.to_string()))?;
    }
    let mut hasher = pc::pristine::Hasher::default();
    hasher.update(&c.contents);
    c.hashed.contents_hash = hasher.finish();
    let saved = e!(
        "save",
        engine
            .raw_changes()
            .save_change(&mut c, |_, _| Ok::<_, pc::changestore::filesystem::Error>(
                ()
            ))
    )?;
    Ok(raw::change_hash(saved))
}

/// Change `h` in Pijul's text format (to read a minimised repro).
pub fn change_text(engine: &Engine, h: ChangeHash) -> Result<String> {
    use pc::changestore::ChangeStore;
    let hash = raw::pijul_hash(h);
    let c = engine
        .raw_changes()
        .get_change(&hash)
        .map_err(|e| Error::new(format!("{e:?}")))?;
    let mut out = Vec::new();
    c.write(engine.raw_changes(), Some(hash), true, &mut out)
        .map_err(|e| Error::new(format!("{e:?}")))?;
    Ok(String::from_utf8_lossy(&out).into_owned())
}

/// Every edge of the file's graph reachable from its inode, deleted edges
/// included, one per line in replica-independent terms
/// (`<change8>[start..end] -FLAGS-> <change8>[start..end] by <change8>`),
/// sorted: two replicas' graphs compare line by line.
pub fn graph_edges(engine: &Engine, path: &Path) -> Result<Vec<String>> {
    use pc::{ChannelTxnT, EdgeFlags, GraphTxnT, Vertex};
    let (txn, channel) = engine.raw_txn()?;
    let Some(v0) = Engine::raw_file_vertex(&txn, &raw::raw_internal(path)?)? else {
        return Ok(Vec::new());
    };
    let view = View::new(engine.raw_changes(), &txn, &channel);
    let name = |c: pc::ChangeId| -> Result<String> {
        Ok(match view.ext(c)? {
            Some(h) => super::graph::b32(&h)[..8].to_string(),
            None => "root".to_string(),
        })
    };
    let show = |v: Vertex<pc::ChangeId>| -> Result<String> {
        Ok(format!(
            "{}[{}..{}]",
            name(v.change)?,
            v.start.0.as_u64(),
            v.end.0.as_u64()
        ))
    };
    let t = txn.read();
    let ch = channel.read();
    let graph = t.graph(&*ch);
    let start = *e!("graph", t.find_block(graph, v0))?;
    let mut seen = std::collections::HashSet::new();
    let mut stack = vec![start];
    let mut out = Vec::new();
    while let Some(v) = stack.pop() {
        if !seen.insert(v) {
            continue;
        }
        for edge in e!(
            "graph",
            pc::pristine::iter_adjacent(&*t, graph, v, EdgeFlags::empty(), EdgeFlags::all())
        )? {
            let edge = e!("graph", edge)?;
            if edge.flag().contains(EdgeFlags::PARENT) {
                continue;
            }
            let dest = *e!("graph", t.find_block(graph, edge.dest()))?;
            out.push(format!(
                "{} -{:?}-> {} by {}",
                show(v)?,
                edge.flag(),
                show(dest)?,
                name(edge.introduced_by())?
            ));
            stack.push(dest);
        }
    }
    out.sort();
    out.dedup();
    Ok(out)
}

/// Test support (CLI fuzz 0xf6042, rn-c3w bug 3): `path` as drawn after
/// replaying `order` alone, one by one, on a fresh channel (never
/// committed).
pub fn text_replayed(engine: &Engine, path: &Path, order: &[ChangeHash]) -> Result<String> {
    let (txn, _main) = engine.raw_txn()?;
    let order: Vec<Hash> = order.iter().map(|h| raw::pijul_hash(*h)).collect();
    let scratch = super::replay::channel(engine.raw_changes(), &txn, "runes-probe", &order)?;
    let v0 = Engine::raw_file_vertex(&txn, &raw::raw_internal(path)?)?
        .ok_or_else(|| Error::new("not tracked"))?;
    View::new(engine.raw_changes(), &txn, &scratch).text(v0)
}

/// The text change `h` writes as new vertices, and the text of the
/// vertices it deletes (an edge made deleted that was alive), each split
/// in lines. Edges it makes alive again (resurrection) are neither.
pub fn written_and_deleted(engine: &Engine, h: ChangeHash) -> Result<(Vec<String>, Vec<String>)> {
    use pc::change::{Atom, Hunk};
    use pc::changestore::ChangeStore;
    use pc::EdgeFlags;
    let c = engine
        .raw_changes()
        .get_change(&raw::pijul_hash(h))
        .map_err(|e| Error::new(format!("{e:?}")))?;
    let lines = |b: &[u8]| -> Vec<String> {
        String::from_utf8_lossy(b)
            .lines()
            .map(str::to_string)
            .collect()
    };
    let (mut written, mut deleted) = (Vec::new(), Vec::new());
    for hunk in &c.changes {
        if matches!(hunk, Hunk::ResurrectZombies { .. }) {
            continue;
        }
        for a in hunk.iter() {
            match a {
                Atom::NewVertex(n) => {
                    let (s, e) = (n.start.0.as_u64() as usize, n.end.0.as_u64() as usize);
                    written.extend(lines(&c.contents[s.min(e)..e.min(c.contents.len())]));
                }
                Atom::EdgeMap(m) => {
                    for edge in &m.edges {
                        if !edge.flag.contains(EdgeFlags::DELETED)
                            || edge.previous.contains(EdgeFlags::DELETED)
                        {
                            continue;
                        }
                        let Some(owner) = edge.to.change else {
                            continue;
                        };
                        let other = engine
                            .raw_changes()
                            .get_change(&owner)
                            .map_err(|e| Error::new(format!("{e:?}")))?;
                        let (s, e) = (
                            edge.to.start.0.as_u64() as usize,
                            (edge.to.end.0.as_u64() as usize).min(other.contents.len()),
                        );
                        deleted.extend(lines(&other.contents[s.min(e)..e]));
                    }
                }
            }
        }
    }
    Ok((written, deleted))
}

/// Recorded rune reads used to update the authority's reference index on this thread.
pub fn domain_reads() -> usize {
    super::domain::reads()
}

/// Indexed target checks made by authority domain validation on this thread.
pub fn domain_reference_checks() -> usize {
    super::domain::checks()
}
