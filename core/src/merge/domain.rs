//! Domain checks of the authority (docs/merge-protocol.md, "Authority
//! resolutions"): what clean merges of single files can still break across
//! runes.
//!
//! - **Dependency cycles.** Two runes made to depend on each other on two
//!   replicas merge cleanly, file by file. The authority drops the later
//!   edge: of every `dep` edge in a cycle, the one whose adding change comes
//!   last in the canonical order of the cycle's histories. The drop is one
//!   change deleting that `dep` line, built by hand from the canonical
//!   replay of every change touching the cycle's runes (message
//!   `runes: resolve dep-cycle v1`), so any replica can rebuild it.
//! - **Dangling references.** A `dep` naming a rune that is deleted
//!   (tombstone) or not in the store is kept, and reported.

use super::build::{self, Built};
use super::fields::{self, Field};
use super::graph::{b32, e, Item, Line, View};
use super::history::{FileRef, History};
use super::replay;
use crate::engine::raw::{self, RawChannel, RawTxn};
use crate::engine::Engine;
use crate::Result;
use pc::change::{Atom, EdgeMap, Hunk, Local};
use pc::changestore::ChangeStore;
use pc::pristine::Position;
use pc::{Hash, MutTxnTExt};
use pijul_core as pc;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

pub(crate) const KIND: &str = "dep-cycle";

/// The scratch channel cycles are built on.
const CHANNEL: &str = "runes-dep-cycle";

/// What a rune's rendered frontmatter declares.
struct Decl {
    id: String,
    deps: Vec<String>,
    deleted: bool,
}

/// The id, `dep` targets and tombstone of a rune's text (frontmatter lines
/// outside conflicts only).
fn declared(text: &str) -> Option<Decl> {
    let mut lines = text.lines();
    if lines.next()? != "---" {
        return None;
    }
    let (_, id) = fields::parse_root(lines.next()?)?;
    let mut deps = Vec::new();
    let mut deleted = false;
    for l in lines {
        if l == "}" || l.starts_with(">>>>>>>") {
            break;
        }
        match fields::parse(l) {
            Some(Field::Elems("dep", v)) => {
                deps.extend(v.into_iter().map(|d| d.trim_matches('"').to_string()))
            }
            Some(Field::Single(k, v)) if k == "deleted" && v == "#true" => deleted = true,
            _ => {}
        }
    }
    Some(Decl { id, deps, deleted })
}

/// The edges of `graph` that lie on a cycle (both ends in one strongly
/// connected component of two or more runes, or a rune depending on
/// itself), sorted.
fn cycle_edges(graph: &BTreeMap<String, Vec<String>>) -> Vec<(String, String)> {
    // Tarjan's algorithm, iteratively over sorted ids, so the result is a
    // function of the graph.
    let ids: Vec<&String> = graph.keys().collect();
    let at: BTreeMap<&String, usize> = ids.iter().enumerate().map(|(i, k)| (*k, i)).collect();
    let n = ids.len();
    let (mut index, mut low, mut on) = (vec![usize::MAX; n], vec![0; n], vec![false; n]);
    let mut comp = vec![usize::MAX; n];
    let (mut next, mut ncomp) = (0, 0);
    let mut stack: Vec<usize> = Vec::new();
    let succ = |v: usize| -> Vec<usize> {
        graph[ids[v]]
            .iter()
            .filter_map(|d| at.get(d).copied())
            .collect()
    };
    for root in 0..n {
        if index[root] != usize::MAX {
            continue;
        }
        let mut work: Vec<(usize, usize)> = vec![(root, 0)];
        index[root] = next;
        low[root] = next;
        next += 1;
        stack.push(root);
        on[root] = true;
        while let Some(&(v, i)) = work.last() {
            let s = succ(v);
            if i < s.len() {
                work.last_mut().expect("a frame").1 += 1;
                let w = s[i];
                if index[w] == usize::MAX {
                    index[w] = next;
                    low[w] = next;
                    next += 1;
                    stack.push(w);
                    on[w] = true;
                    work.push((w, 0));
                } else if on[w] {
                    low[v] = low[v].min(index[w]);
                }
                continue;
            }
            work.pop();
            if let Some(&(u, _)) = work.last() {
                low[u] = low[u].min(low[v]);
            }
            if low[v] == index[v] {
                while let Some(w) = stack.pop() {
                    on[w] = false;
                    comp[w] = ncomp;
                    if w == v {
                        break;
                    }
                }
                ncomp += 1;
            }
        }
    }
    let mut size = vec![0usize; ncomp];
    for c in &comp {
        size[*c] += 1;
    }
    let mut out = Vec::new();
    for (v, id) in ids.iter().enumerate() {
        for d in &graph[*id] {
            if let Some(&w) = at.get(d) {
                if comp[v] == comp[w] && (size[comp[v]] > 1 || v == w) {
                    out.push(((*id).clone(), d.clone()));
                }
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

/// One rune file on a view: its file, rendered items and declaration.
struct RuneFile {
    file: FileRef,
    items: Vec<Item>,
    decl: Decl,
}

/// Build the drop of the later edge of a dependency cycle among `files`
/// (rune files on the canonical replay `view` of `order`), if any.
fn build(view: &View, order: &[Hash], files: &[FileRef]) -> Result<Option<Built>> {
    let mut runes: BTreeMap<String, RuneFile> = BTreeMap::new();
    for f in files {
        if !raw::raw_is_alive(view.txn, view.channel, f.v0)? {
            continue;
        }
        let items = view.items(f.v0)?;
        let text: String = items
            .iter()
            .filter_map(Item::line)
            .map(|l| l.text.as_str())
            .collect();
        let Some(decl) = declared(&text) else {
            continue;
        };
        if decl.deleted {
            continue;
        }
        runes.entry(decl.id.clone()).or_insert(RuneFile {
            file: f.clone(),
            items,
            decl,
        });
    }
    let graph: BTreeMap<String, Vec<String>> = runes
        .iter()
        .map(|(id, r)| (id.clone(), r.decl.deps.clone()))
        .collect();
    let edges = cycle_edges(&graph);
    if edges.is_empty() {
        return Ok(None);
    }
    let rank: BTreeMap<Hash, usize> = order.iter().enumerate().map(|(i, h)| (*h, i)).collect();
    // The later edge: its adding change last in the canonical order.
    let mut best: Option<(usize, &(String, String), &Line)> = None;
    for edge in &edges {
        let r = &runes[&edge.0];
        let hist = History::read(view, &r.file)?;
        let adder = hist
            .nodes
            .iter()
            .filter(|n| {
                n.ins.iter().any(|(_, _, t)| {
                    matches!(fields::parse(t), Some(Field::Elems("dep", v)) if v.iter().any(|d| d.trim_matches('"') == edge.1))
                })
            })
            .filter_map(|n| rank.get(&n.hash).copied())
            .max()
            .unwrap_or(0);
        // The rendered line holding exactly this dep.
        let want = format!("  dep \"{}\"\n", edge.1);
        let Some(line) = r
            .items
            .iter()
            .filter_map(Item::line)
            .find(|l| l.depth == 0 && l.text == want)
        else {
            continue;
        };
        if best.is_none_or(|(a, e, _)| (adder, edge) > (a, e)) {
            best = Some((adder, edge, line));
        }
    }
    let Some((_, edge, line)) = best else {
        return Ok(None);
    };
    let r = &runes[&edge.0];
    let edges = super::authority::delete_edges(view, &[line])?;
    if edges.is_empty() {
        return Ok(None);
    }
    let hunks = vec![Hunk::Edit {
        change: Atom::EdgeMap(EdgeMap {
            edges,
            inode: r.file.inode,
        }),
        local: Local {
            path: r.file.added_path.clone(),
            line: 0,
        },
        encoding: r.file.encoding.clone(),
    }];
    let (deps, _) = e!(
        "dependencies",
        pc::change::dependencies(&*view.txn.read(), &*view.channel.read(), hunks.iter())
    )?;
    // Every change touching the cycle's runes: what a rebuild replays.
    let mut touching: BTreeSet<Hash> = BTreeSet::new();
    let mut ts = None;
    for f in runes.values() {
        let hist = History::read(view, &f.file)?;
        for n in &hist.nodes {
            touching.insert(n.hash);
            if !n.runes {
                ts = ts.max(Some(n.ts));
            }
        }
    }
    let Some(ts) = ts else { return Ok(None) };
    let extra: Vec<Hash> = touching.into_iter().filter(|h| !deps.contains(h)).collect();
    Ok(Some(build::resolution(
        KIND,
        ts,
        deps,
        extra,
        hunks,
        Vec::new(),
    )?))
}

/// The rune files the changes of `order` touch, on `view`.
fn files_of(view: &View, order: &[Hash]) -> Result<Vec<FileRef>> {
    let mut inodes: BTreeSet<(String, u64)> = BTreeSet::new();
    let mut out = Vec::new();
    for h in order {
        let c = view.change(h)?;
        for hunk in &c.changes {
            for a in hunk.iter() {
                let ino = match a {
                    Atom::NewVertex(v) => v.inode,
                    Atom::EdgeMap(m) => m.inode,
                };
                let owner = ino.change.unwrap_or(*h);
                if !inodes.insert((b32(&owner), ino.pos.0.as_u64())) {
                    continue;
                }
                let Some(id) = view.internal(&owner)? else {
                    continue;
                };
                let v0 = Position {
                    change: id,
                    pos: ino.pos,
                };
                if v0.change.is_root() {
                    continue;
                }
                out.push(FileRef::new(view, v0)?);
            }
        }
    }
    Ok(out)
}

/// Rebuild a dep-cycle drop from its declared inputs, replayed in the
/// canonical order on `view`'s scratch channel.
pub(crate) fn rebuild(view: &View, order: &[Hash]) -> Result<Option<Hash>> {
    let files = files_of(view, order)?;
    Ok(build(view, order, &files)?.map(|b| b.hash))
}

/// What the authority found across runes after a push.
#[derive(Default)]
pub(crate) struct Found {
    /// Dep-cycle drops built and applied, with the file each touched.
    pub drops: Vec<(PathBuf, Hash)>,
    /// (rune id, dep target) for deps naming a deleted or missing rune.
    pub dangling: Vec<(String, String)>,
}

/// Check the runes at `paths` and what they depend on, transitively: drop
/// the later edge of each dependency cycle through them, report dangling
/// references. Applies the drops to the channel.
pub(crate) fn settle(engine: &Engine, paths: &[PathBuf]) -> Result<Found> {
    let mut found = Found::default();
    let root = engine.root().to_path_buf();
    let path_of = |id: &str| -> Result<Option<PathBuf>> {
        let Ok(found) = crate::layout::resolve(&root, id) else {
            return Ok(None);
        };
        Ok(found.into_iter().next())
    };
    // The dependency graph reachable from the touched runes.
    let mut graph: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut at: BTreeMap<String, PathBuf> = BTreeMap::new();
    let mut deleted: BTreeSet<String> = BTreeSet::new();
    let mut todo: Vec<(String, Option<PathBuf>)> = paths
        .iter()
        .filter_map(|p| crate::layout::path_id(p).map(|id| (id, Some(p.clone()))))
        .collect();
    let touched: BTreeSet<String> = todo.iter().map(|(id, _)| id.clone()).collect();
    while let Some((id, path)) = todo.pop() {
        if graph.contains_key(&id) || deleted.contains(&id) {
            continue;
        }
        let path = match path {
            Some(p) => Some(p),
            None => path_of(&id)?,
        };
        let text = match &path {
            Some(p) => engine.recorded_text(p)?,
            None => None,
        };
        let Some(decl) = text.as_deref().and_then(declared) else {
            graph.insert(id, Vec::new());
            continue;
        };
        if decl.deleted {
            deleted.insert(id);
            continue;
        }
        for d in &decl.deps {
            todo.push((d.clone(), None));
        }
        at.insert(id.clone(), path.expect("a rune read has a path"));
        graph.insert(id, decl.deps);
    }
    for id in &touched {
        for d in graph.get(id).into_iter().flatten() {
            let missing = deleted.contains(d) || !at.contains_key(d);
            if missing {
                found.dangling.push((id.clone(), d.clone()));
            }
        }
    }
    found.dangling.sort();
    found.dangling.dedup();
    let edges = cycle_edges(&graph);
    if edges.is_empty() {
        return Ok(found);
    }
    let members: BTreeSet<&String> = edges.iter().flat_map(|(a, b)| [a, b]).collect();
    let (txn, channel): (RawTxn, RawChannel) = engine.raw_txn()?;
    let mut touching: BTreeSet<Hash> = BTreeSet::new();
    let mut files = Vec::new();
    {
        let view = View::new(engine.raw_changes(), &txn, &channel);
        for id in &members {
            let p = &at[*id];
            touching.extend(engine.raw_history(p)?);
            if let Some(v0) = Engine::raw_file_vertex(&txn, &raw::raw_internal(p)?)? {
                files.push((p.clone(), FileRef::new(&view, v0)?));
            }
        }
    }
    let order = {
        let view = View::new(engine.raw_changes(), &txn, &channel);
        replay::order(&view, touching.iter().copied())?
    };
    let scratch = replay::channel(engine.raw_changes(), &txn, CHANNEL, &order)?;
    let built = {
        let view = View::new(engine.raw_changes(), &txn, &scratch);
        let refs: Vec<FileRef> = files.iter().map(|(_, f)| f.clone()).collect();
        build(&view, &order, &refs)?
    };
    replay::drop(&txn, CHANNEL, scratch)?;
    let Some(mut built) = built else {
        return Ok(found);
    };
    let hash = e!(
        "save resolution",
        engine
            .raw_changes()
            .save_change(&mut built.change, |_, _| Ok::<
                _,
                pc::changestore::filesystem::Error,
            >(()))
    )?;
    e!(
        "apply resolution",
        txn.write()
            .apply_change_rec(engine.raw_changes(), &mut *channel.write(), &hash)
    )?;
    e!("commit", txn.commit())?;
    let inode = built.change.changes.first().map(|h| match h.iter().next() {
        Some(Atom::EdgeMap(m)) => m.inode,
        Some(Atom::NewVertex(v)) => v.inode,
        None => Position {
            change: None,
            pos: pc::pristine::ChangePosition(0u64.into()),
        },
    });
    let path = files
        .iter()
        .find(|(_, f)| Some(f.inode) == inode)
        .map(|(p, _)| p.clone())
        .unwrap_or_default();
    found.drops.push((path, hash));
    Ok(found)
}
