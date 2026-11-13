//! The `.mailmap` resolver (docs/merge-protocol.md, "The mailmap").
//!
//! `.mailmap` is a set of lines whose order means nothing. Each replica's
//! first name for a person is an insert at the same place in the shared
//! empty file, so two people starting on two replicas make an order
//! conflict. This resolver settles it the way the field resolver settles a
//! frontmatter: one change built by hand that deletes every rendered line
//! and inserts one vertex holding the canonical text, so replicas that
//! resolve independently build the same change.
//!
//! Canonical text: every rendered line (both sides of any conflict), blank
//! lines dropped, the same line once, sorted by bytes. Lines naming the
//! same commit email with different names are a real disagreement; the
//! person change that inserted the winning line is the latest by the ladder
//! (frontier first), the others are dropped.

use super::build::{self, Built, Outcome};
use super::graph::{b32, cp, e, Item, View};
use super::history::{bit, FileRef, History};
use crate::identity::{mailmap_key, MAILMAP_FILE};
use crate::Result;
use pc::change::{Atom, EdgeMap, Hunk, Local, NewEdge, NewVertex};
use pc::{ChangeId, ChannelTxnT, EdgeFlags, Hash, Vertex};
use pijul_core as pc;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

pub(crate) const KIND: &str = "mailmap";

/// Whether `path` (store-relative) is the store's `.mailmap`.
pub(crate) fn is_mailmap(path: &Path) -> bool {
    path == Path::new(MAILMAP_FILE)
}

/// The canonical text for these rendered lines (without newlines).
fn canonical(hist: &History, lines: &[String]) -> String {
    let set: BTreeSet<&str> = lines
        .iter()
        .map(|l| l.trim_end_matches('\r'))
        .filter(|l| !l.trim().is_empty())
        .collect();
    // Commit email -> the distinct lines naming it.
    let mut by_key: BTreeMap<String, Vec<&str>> = BTreeMap::new();
    for l in &set {
        if let Some(key) = mailmap_key(l) {
            by_key.entry(key).or_default().push(l);
        }
    }
    let mut drop: BTreeSet<&str> = BTreeSet::new();
    for cands in by_key.values().filter(|c| c.len() > 1) {
        let keep = winner(hist, cands);
        drop.extend(cands.iter().copied().filter(|c| *c != keep));
    }
    let mut out = String::new();
    for l in set.into_iter().filter(|l| !drop.contains(l)) {
        out.push_str(l);
        out.push('\n');
    }
    out
}

/// Of lines naming one email, the one a person inserted latest: among the
/// person changes inserting any of them, the frontier (no other depends on
/// it), then the ladder. A line no person inserted loses to one a person
/// did; with none, the greatest line wins.
fn winner<'a>(hist: &History, cands: &[&'a str]) -> &'a str {
    let mut inserters: Vec<(usize, &'a str)> = Vec::new();
    for (i, n) in hist.nodes.iter().enumerate().filter(|(_, n)| !n.runes) {
        for (_, _, text) in &n.ins {
            let text = text.trim_end_matches('\n').trim_end_matches('\r');
            if let Some(c) = cands.iter().find(|c| **c == text) {
                inserters.push((i, c));
            }
        }
    }
    let frontier: Vec<usize> = inserters
        .iter()
        .map(|(i, _)| *i)
        .filter(|&i| {
            !inserters
                .iter()
                .any(|(j, _)| *j != i && bit(&hist.closure[*j], i))
        })
        .collect();
    match hist.latest(&frontier) {
        Some(i) => inserters
            .iter()
            .filter(|(j, _)| *j == i)
            .map(|(_, c)| *c)
            .max()
            .expect("an inserter"),
        None => cands.iter().copied().max().expect("candidates"),
    }
}

/// Build the mailmap resolution, if one is needed: the file is in a
/// conflict, or holds a line twice, or two names for one email.
pub(crate) fn build(
    view: &View,
    file: &FileRef,
    hist: &History,
    items: &[Item],
) -> Result<Outcome> {
    let lines: Vec<String> = items
        .iter()
        .filter_map(Item::line)
        .map(|l| l.text.trim_end_matches('\n').to_string())
        .collect();
    let conflicted = items.iter().any(|it| !matches!(it, Item::Line(_)));
    let want = canonical(hist, &lines);
    if !conflicted {
        let present: Vec<&str> = lines
            .iter()
            .map(|l| l.trim_end_matches('\r'))
            .filter(|l| !l.trim().is_empty())
            .collect();
        let distinct: BTreeSet<&str> = present.iter().copied().collect();
        let keys: BTreeSet<String> = distinct.iter().filter_map(|l| mailmap_key(l)).collect();
        let keyed = distinct.iter().filter(|l| mailmap_key(l).is_some()).count();
        if distinct.len() == present.len() && keys.len() == keyed {
            return Ok(Outcome::Nothing);
        }
    }
    let ts = hist
        .nodes
        .iter()
        .filter(|n| !n.runes)
        .map(|n| n.ts)
        .max()
        .or_else(|| hist.nodes.iter().map(|n| n.ts).max());
    let Some(ts) = ts else {
        return Ok(Outcome::Nothing);
    };
    // Delete every rendered vertex (as the field resolver does for its
    // region: parent edges already deleted are skipped, their presence
    // depends on apply order).
    let mut ranges: Vec<(Vertex<ChangeId>, Vertex<ChangeId>)> = Vec::new();
    for l in items.iter().filter_map(Item::line) {
        if l.v.change == file.v0.change && l.v.start == file.v0.pos {
            // The file's own inode vertex.
            continue;
        }
        match ranges.last_mut() {
            Some((gv, del)) if *gv == l.v && del.end == l.start => del.end = l.end,
            _ => ranges.push((
                l.v,
                Vertex {
                    change: l.v.change,
                    start: l.start,
                    end: l.end,
                },
            )),
        }
    }
    let mut edges: Vec<NewEdge<Option<Hash>>> = Vec::new();
    {
        let t = view.txn.read();
        let chr = view.channel.read();
        let graph = t.graph(&*chr);
        for (gv, del) in &ranges {
            for edge in e!(
                "graph",
                pc::pristine::iter_adjacent(&*t, graph, *gv, EdgeFlags::PARENT, EdgeFlags::all())
            )? {
                let edge = e!("graph", edge)?;
                if !edge.flag().contains(EdgeFlags::PARENT)
                    || edge.flag().contains(EdgeFlags::PSEUDO)
                    || edge.flag().contains(EdgeFlags::DELETED)
                {
                    continue;
                }
                let previous = edge.flag() - EdgeFlags::PARENT;
                if gv.start != del.start
                    && !gv.is_empty()
                    && !edge.flag().contains(EdgeFlags::BLOCK)
                {
                    continue;
                }
                let from = if gv.start == del.start {
                    edge.dest()
                } else {
                    del.start_pos()
                };
                edges.push(NewEdge {
                    previous,
                    flag: previous | EdgeFlags::DELETED,
                    from: view.ext_pos(from)?,
                    to: Vertex {
                        change: view.ext(del.change)?,
                        start: del.start,
                        end: del.end,
                    },
                    introduced_by: view.ext(edge.introduced_by())?,
                });
            }
        }
    }
    let key = |e: &NewEdge<Option<Hash>>| {
        (
            e.to.change.map(|h| b32(&h)),
            e.to.start.0.as_u64(),
            e.from.change.map(|h| b32(&h)),
            e.from.pos.0.as_u64(),
            e.introduced_by.map(|h| b32(&h)),
            e.previous.bits(),
        )
    };
    edges.sort_by_key(key);
    edges.dedup_by(|a, b| key(a) == key(b));
    if edges.is_empty() && want.is_empty() {
        return Ok(Outcome::Nothing);
    }
    let local = Local {
        path: file.added_path.clone(),
        line: 0,
    };
    let mut contents = vec![0u8];
    let start = cp(contents.len() as u64);
    contents.extend_from_slice(want.as_bytes());
    let end = cp(contents.len() as u64);
    contents.push(0);
    let nv = (!want.is_empty()).then(|| {
        Atom::NewVertex(NewVertex {
            up_context: vec![file.inode],
            down_context: Vec::new(),
            flag: EdgeFlags::BLOCK,
            start,
            end,
            inode: file.inode,
        })
    });
    let em = (!edges.is_empty()).then(|| {
        Atom::EdgeMap(EdgeMap {
            edges,
            inode: file.inode,
        })
    });
    let hunk = match (em, nv) {
        (Some(change), Some(replacement)) => Hunk::Replacement {
            change,
            replacement,
            local,
            encoding: file.encoding.clone(),
        },
        (Some(change), None) | (None, Some(change)) => Hunk::Edit {
            change,
            local,
            encoding: file.encoding.clone(),
        },
        (None, None) => return Ok(Outcome::Nothing),
    };
    let hunks = vec![hunk];
    let (deps, _) = e!(
        "dependencies",
        pc::change::dependencies(&*view.txn.read(), &*view.channel.read(), hunks.iter())
    )?;
    let extra: Vec<Hash> = hist
        .nodes
        .iter()
        .map(|n| n.hash)
        .filter(|h| !deps.contains(h))
        .collect();
    let built: Built = build::resolution(KIND, ts, deps, extra, hunks, contents)?;
    Ok(Outcome::built(built, None))
}
