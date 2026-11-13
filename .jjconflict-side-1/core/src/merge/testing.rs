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
