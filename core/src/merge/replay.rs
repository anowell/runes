//! The canonical replay (merge protocol v1, `docs/merge-protocol.md`,
//! "The canonical replay"): a file's history applied, in an order every
//! replica computes alike, to a scratch channel that is never committed.
//!
//! Pijul draws a conflict by the order a replica applied its changes
//! (rn-c3w), so a resolution built from the replica's own drawing would
//! depend on that order. Runes builds, verifies and reports from this
//! replay instead: the drawing is then a function of the set of changes.

use super::graph::{b32, e, View};
use super::history::Key;
use crate::engine::raw::{RawChannel, RawTxn};
use crate::Result;
use pc::{ChannelTxnT, GraphTxnT, Hash, MutTxnT, MutTxnTExt};
use pijul_core as pc;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

/// The scratch channel the resolvers build on.
pub(crate) const BUILD_CHANNEL: &str = "runes-canonical";
/// The scratch channel [`super::rebuild`] verifies on.
pub(crate) const REBUILD_CHANNEL: &str = "runes-rebuild";
/// The scratch channel conflict reports are read from.
pub(crate) const REPORT_CHANNEL: &str = "runes-report";

/// The canonical order of `inputs` and every change they depend on,
/// transitively: a topological order of the dependency graph (a change
/// after everything it depends on), the earliest by the ladder first among
/// those ready (Kahn's algorithm; earlier timestamp first, and on equal
/// timestamps the higher base32 hash first, since the ladder makes the
/// lower hash the later). The file's history (`History`) is this order
/// restricted to the changes touching the file. It depends on the set
/// alone, never on the order a replica applied the changes in, and it is
/// the order replicas usually apply changes in (older first), so the
/// replica's own drawing is usually the replay's.
pub(crate) fn order(view: &View, inputs: impl IntoIterator<Item = Hash>) -> Result<Vec<Hash>> {
    let mut deps: BTreeMap<Hash, Vec<Hash>> = BTreeMap::new();
    let mut key: BTreeMap<Hash, Key> = BTreeMap::new();
    let mut stack: Vec<Hash> = inputs.into_iter().collect();
    while let Some(h) = stack.pop() {
        if deps.contains_key(&h) {
            continue;
        }
        let c = view.change(&h)?;
        stack.extend(c.dependencies.iter().copied());
        deps.insert(h, c.dependencies.clone());
        key.insert(h, (c.header.timestamp, Reverse(b32(&h))));
    }
    let mut indeg: BTreeMap<Hash, usize> = BTreeMap::new();
    let mut children: BTreeMap<Hash, Vec<Hash>> = BTreeMap::new();
    for (h, ds) in &deps {
        let ds: BTreeSet<&Hash> = ds.iter().collect();
        indeg.insert(*h, ds.len());
        for d in ds {
            children.entry(*d).or_default().push(*h);
        }
    }
    let mut ready: BTreeSet<(Key, Hash)> = indeg
        .iter()
        .filter(|(_, n)| **n == 0)
        .map(|(h, _)| (key[h].clone(), *h))
        .collect();
    let mut out = Vec::with_capacity(deps.len());
    while let Some((_, h)) = ready.pop_first() {
        out.push(h);
        for c in children.get(&h).into_iter().flatten() {
            let n = indeg.get_mut(c).expect("a child has a degree");
            *n -= 1;
            if *n == 0 {
                ready.insert((key[c].clone(), *c));
            }
        }
    }
    if out.len() != deps.len() {
        return Err(crate::Error::new("cycle in change dependencies"));
    }
    Ok(out)
}

/// Whether `view`'s channel applied the changes of `canonical` that touch
/// the file (`touching`) in the canonical order. Then its drawing of the
/// file is the replay's: the file's graph is changed only by the changes
/// touching it, so other changes applied in between draw nothing there.
pub(crate) fn applied_in_order(
    view: &View,
    canonical: &[Hash],
    touching: &BTreeSet<Hash>,
) -> Result<bool> {
    let t = view.txn.read();
    let ch = view.channel.read();
    let mut last = None;
    for h in canonical.iter().filter(|h| touching.contains(h)) {
        let Some(id) = e!("internal", t.get_internal(&h.into()))?.copied() else {
            return Ok(false);
        };
        let Some(at) = e!("changeset", t.get_changeset(t.changes(&*ch), &id))?.copied() else {
            return Ok(false);
        };
        let at: u64 = at.into();
        if last.is_some_and(|l| l >= at) {
            return Ok(false);
        }
        last = Some(at);
    }
    Ok(true)
}

/// A fresh scratch channel `name` in `txn` holding `order`, applied one by
/// one in that order. Pass it to [`drop`] before `txn` is committed.
pub(crate) fn channel(
    changes: &crate::engine::raw::RawChanges,
    txn: &RawTxn,
    name: &str,
    order: &[Hash],
) -> Result<RawChannel> {
    let name = pc::small_string::SmallString::from_str(name);
    e!("drop scratch", txn.write().drop_channel(&name))?;
    let scratch = e!("scratch channel", txn.write().open_or_create_channel(&name))?;
    for h in order {
        e!(
            "canonical replay",
            txn.write().apply_change(changes, &mut *scratch.write(), h)
        )?;
    }
    Ok(scratch)
}

/// Remove scratch channel `name`, so committing `txn` leaves no trace of
/// it. Every handle on the channel must be dropped first.
pub(crate) fn drop(txn: &RawTxn, name: &str, scratch: RawChannel) -> Result<()> {
    std::mem::drop(scratch);
    let name = pc::small_string::SmallString::from_str(name);
    e!("drop scratch", txn.write().drop_channel(&name))?;
    Ok(())
}
