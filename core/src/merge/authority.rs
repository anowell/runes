//! Authority resolutions preserve original comment vertices and settle pure title
//! conflicts by the history ladder. Concurrent prose stays for a person to resolve.

use super::build::{self, Built, Outcome};
use super::comments::{Regions, HEADING};
use super::fields;
use super::graph::{b32, cp, e, Item, Line, View, ZOMBIE};
use super::history::{FileRef, History};
use crate::Result;
use pc::change::{Atom, EdgeMap, Hunk, Local, NewEdge, NewVertex};
use pc::pristine::Position;
use pc::{ChangeId, ChannelTxnT, EdgeFlags, GraphTxnT, Hash, Vertex};
use pijul_core as pc;
use std::cmp::Ordering;

pub(crate) const KIND: &str = "authority";

/// Text removed by an authority resolution: the change that wrote it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Superseded {
    /// The change whose lines were deleted.
    pub change: crate::engine::ChangeHash,
    /// Those lines.
    pub text: String,
}

/// A new vertex: up context, down context, text (empty: an order join).
type Insert = (
    Position<Option<Hash>>,
    Option<Position<Option<Hash>>>,
    String,
);

/// What to do to the drawn file.
#[derive(Default)]
struct Plan<'a> {
    regions: Regions,
    separators: std::collections::HashMap<(Vertex<ChangeId>, pc::pristine::ChangePosition), String>,
    delete: Vec<&'a Line>,
    /// Lines deleted by some change and kept: their deleted edges are
    /// made alive again (Pijul's own resurrection), so each line keeps its
    /// vertex and its author.
    resurrect: Vec<&'a Line>,
    /// New vertices: up context, down context, text.
    insert: Vec<Insert>,
}

/// Top-level conflict spans: (begin index, end index).
fn spans(items: &[Item]) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let (mut depth, mut begin) = (0, 0);
    for (i, it) in items.iter().enumerate() {
        match it {
            Item::Begin(_) => {
                if depth == 0 {
                    begin = i;
                }
                depth += 1;
            }
            Item::End => {
                depth -= 1;
                if depth == 0 {
                    out.push((begin, i));
                }
            }
            _ => {}
        }
    }
    out
}

/// The sides of the conflict `items[b..=e]` (a `Begin` .. `End`): item
/// index ranges, exclusive of the separators.
fn sides(items: &[Item], b: usize, e: usize) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let mut depth = 0;
    let mut start = b + 1;
    for (i, it) in items.iter().enumerate().take(e).skip(b + 1) {
        match it {
            Item::Begin(_) => depth += 1,
            Item::End => depth -= 1,
            Item::Next if depth == 0 => {
                out.push((start, i));
                start = i + 1;
            }
            _ => {}
        }
    }
    out.push((start, e));
    out
}

/// The ladder between two changes of the file: a change that depends on
/// the other is later; else the later timestamp; else the lower hash.
fn later(view: &View, hist: &History, a: &Hash, b: &Hash) -> Result<Ordering> {
    if a == b {
        return Ok(Ordering::Equal);
    }
    if let (Some(&i), Some(&j)) = (hist.index.get(a), hist.index.get(b)) {
        if super::history::bit(&hist.closure[i], j) {
            return Ok(Ordering::Greater);
        }
        if super::history::bit(&hist.closure[j], i) {
            return Ok(Ordering::Less);
        }
        return Ok(hist.nodes[i].key().cmp(&hist.nodes[j].key()));
    }
    let key = |h: &Hash| -> Result<_> {
        Ok((view.change(h)?.header.timestamp, std::cmp::Reverse(b32(h))))
    };
    Ok(key(a)?.cmp(&key(b)?))
}

/// The latest of `hs` by [`later`].
fn latest(view: &View, hist: &History, hs: &[Hash]) -> Result<Option<Hash>> {
    let mut best: Option<Hash> = None;
    for h in hs {
        best = match best {
            Some(b) if later(view, hist, &b, h)? != Ordering::Less => Some(b),
            _ => Some(*h),
        };
    }
    Ok(best)
}

/// Owners of the lines with text in `items[s..e]`, nested conflicts
/// included.
fn owners(view: &View, items: &[Item], s: usize, e: usize) -> Result<Vec<Hash>> {
    let mut out = Vec::new();
    for l in items[s..e].iter().filter_map(Item::line) {
        if l.text.is_empty() {
            continue;
        }
        if let Some(h) = view.ext(l.v.change)? {
            if !out.contains(&h) {
                out.push(h);
            }
        }
    }
    Ok(out)
}

/// For a line drawn in a deletion conflict: the changes that deleted an
/// edge into its vertex, and those whose edges into it are alive.
pub(super) fn deleters_and_keepers(
    view: &View,
    v: Vertex<ChangeId>,
) -> Result<(Vec<Hash>, Vec<Hash>)> {
    let (mut del, mut keep) = (Vec::new(), Vec::new());
    let t = view.txn.read();
    let ch = view.channel.read();
    let graph = t.graph(&*ch);
    for edge in e!(
        "graph",
        pc::pristine::iter_adjacent(&*t, graph, v, EdgeFlags::PARENT, EdgeFlags::all())
    )? {
        let edge = e!("graph", edge)?;
        if !edge.flag().contains(EdgeFlags::PARENT) || edge.flag().contains(EdgeFlags::PSEUDO) {
            continue;
        }
        let Some(h) = view.ext(edge.introduced_by())? else {
            continue;
        };
        let to = if edge.flag().contains(EdgeFlags::DELETED) {
            &mut del
        } else {
            &mut keep
        };
        if !to.contains(&h) {
            to.push(h);
        }
    }
    Ok((del, keep))
}

/// Every line of `items[s..e]` (nested conflicts included) to `plan.delete`.
fn delete_all<'a>(items: &'a [Item], s: usize, e: usize, plan: &mut Plan<'a>) {
    plan.delete.extend(
        items[s..e]
            .iter()
            .filter_map(Item::line)
            .filter(|l| !l.v.change.is_root()),
    );
}

/// What stays of a conflict.
#[derive(Default)]
struct Settled<'a> {
    /// The lines that stay, as drawn (joins are made between them).
    lines: Vec<&'a Line>,
}

/// Settle the conflict `items[b..=e]`: deletions and joins into `plan`.
fn settle<'a>(
    view: &View,
    hist: &History,
    items: &'a [Item],
    b: usize,
    e: usize,
    plan: &mut Plan<'a>,
) -> Result<Settled<'a>> {
    let Item::Begin(kind) = items[b] else {
        unreachable!("a span starts with Begin")
    };
    let sides = sides(items, b, e);
    if kind != ZOMBIE && sides.len() >= 2 {
        return order_conflict(view, hist, items, &sides, plan);
    }
    let mut out = Settled::default();
    for (s, t) in sides {
        walk(view, hist, items, s, t, kind == ZOMBIE, plan, &mut out)?;
    }
    Ok(out)
}

/// The lines of `items[s..t]` (one side): nested conflicts settled, and in
/// a deletion conflict each deleted line decided.
#[allow(clippy::too_many_arguments)]
fn walk<'a>(
    view: &View,
    hist: &History,
    items: &'a [Item],
    s: usize,
    t: usize,
    zombie: bool,
    plan: &mut Plan<'a>,
    out: &mut Settled<'a>,
) -> Result<()> {
    let mut i = s;
    while i < t {
        match &items[i] {
            Item::Begin(_) => {
                let end = matching_end(items, i);
                let inner = settle(view, hist, items, i, end, plan)?;
                out.lines.extend(inner.lines);
                i = end + 1;
                continue;
            }
            Item::Line(l) if zombie => {
                plan.resurrect.push(l);
                out.lines.push(l);
            }
            Item::Line(l) => {
                out.lines.push(l);
            }
            _ => {}
        }
        i += 1;
    }
    Ok(())
}

fn matching_end(items: &[Item], b: usize) -> usize {
    let mut depth = 0;
    for (i, it) in items.iter().enumerate().skip(b) {
        match it {
            Item::Begin(_) => depth += 1,
            Item::End => {
                depth -= 1;
                if depth == 0 {
                    return i;
                }
            }
            _ => {}
        }
    }
    items.len() - 1
}

fn end_pos(view: &View, l: &Line) -> Result<Position<Option<Hash>>> {
    view.ext_pos(Position {
        change: l.v.change,
        pos: l.end,
    })
}

fn start_pos(view: &View, l: &Line) -> Result<Position<Option<Hash>>> {
    view.ext_pos(Position {
        change: l.v.change,
        pos: l.start,
    })
}

/// What a side of an order conflict is.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Role {
    /// Text: the latest such side stays, the others are deleted.
    Text,
    /// Holds the comment heading (a first comment): stays.
    Headed,
    /// Comments after the heading: stays.
    Comment,
}

/// Keep the winning title or every comment, preserving original vertices.
fn order_conflict<'a>(
    view: &View,
    hist: &History,
    items: &'a [Item],
    sides: &[(usize, usize)],
    plan: &mut Plan<'a>,
) -> Result<Settled<'a>> {
    let heading_at = |s: usize, t: usize| {
        (s..t).find(|&i| matches!(&items[i], Item::Line(l) if plan.regions.headings.contains(&(l.v, l.start))))
    };
    let first_text = |s: usize, t: usize| {
        items[s..t]
            .iter()
            .filter_map(Item::line)
            .find(|l| !l.text.trim().is_empty())
    };
    // (role, history position, side index, heading index)
    let mut kept: Vec<(Role, usize, usize, Option<usize>)> = Vec::new();
    let mut best: Option<(usize, Option<Hash>)> = None;
    for (n, &(s, t)) in sides.iter().enumerate() {
        let owners = owners(view, items, s, t)?;
        let pos = owners
            .iter()
            .filter_map(|o| hist.index.get(o).copied())
            .min()
            .unwrap_or(usize::MAX);
        if let Some(h) = heading_at(s, t) {
            kept.push((Role::Headed, pos, n, Some(h)));
            continue;
        }
        if let Some(l) = first_text(s, t) {
            if plan.regions.comments.contains(&(l.v, l.start)) {
                kept.push((Role::Comment, pos, n, None));
                continue;
            }
        }
        let mine = latest(view, hist, &owners)?;
        best = match best {
            Some((bn, Some(bh))) => match mine {
                Some(m) if later(view, hist, &m, &bh)? == Ordering::Greater => Some((n, Some(m))),
                _ => Some((bn, Some(bh))),
            },
            Some((_, None)) | None => Some((n, mine)),
        };
    }
    if let Some((n, _)) = best {
        kept.push((Role::Text, 0, n, None));
    }
    kept.sort();
    for (n, &(s, t)) in sides.iter().enumerate() {
        if !kept.iter().any(|k| k.2 == n) {
            delete_all(items, s, t, plan);
        }
    }
    // Each kept piece: its item range and the text before it.
    let mut pieces: Vec<(usize, usize, &str)> = Vec::new();
    let prefix = kept.iter().find_map(|&(_, _, n, heading)| {
        let heading = heading?;
        let (start, _) = sides[n];
        items[start..heading]
            .iter()
            .filter_map(Item::line)
            .any(|l| !l.text.trim().is_empty())
            .then_some((n, start, heading))
    });
    if let Some((_, start, heading)) = prefix {
        pieces.push((start, heading, ""));
    }
    let mut headed = 0;
    for &(role, _, n, h) in &kept {
        let (mut s, t) = sides[n];
        if let Some((owner, _, heading)) = prefix {
            if owner == n {
                s = heading;
            }
        }
        match (role, h) {
            (Role::Headed, Some(h)) if headed > 0 => {
                plan.delete
                    .extend(items[s..=h].iter().filter_map(Item::line));
                pieces.push((h + 1, t, "\n---\n"));
            }
            _ => pieces.push((s, t, "")),
        }
        headed += usize::from(role == Role::Headed);
    }
    let mut lines = Vec::new();
    for &(s, t, sep) in &pieces {
        let mut piece = Settled::default();
        walk(view, hist, items, s, t, false, plan, &mut piece)?;
        if let Some(first) = piece.lines.iter().find(|l| !l.v.change.is_root()) {
            if !sep.is_empty() {
                plan.separators
                    .insert((first.v, first.start), sep.to_string());
            }
        }
        lines.extend(piece.lines.into_iter().filter(|l| !l.v.change.is_root()));
    }
    Ok(Settled { lines })
}

fn join_lines(view: &View, lines: Vec<&Line>, plan: &mut Plan) -> Result<bool> {
    let Some((lines, children)) = causal_lines(view, lines)? else {
        return Ok(false);
    };
    let deleted: std::collections::HashSet<_> = plan.delete.iter().map(|l| l.v).collect();
    let mut prev: Option<&Line> = None;
    for line in lines {
        let sep = plan
            .separators
            .get(&(line.v, line.start))
            .map(String::as_str)
            .unwrap_or("");
        if let Some(p) = prev {
            let connected = if p.v == line.v {
                p.end == line.start
            } else {
                reaches(&children, p.v, line.v, &deleted)
            };
            if !sep.is_empty() || !connected {
                plan.insert.push((
                    end_pos(view, p)?,
                    Some(start_pos(view, line)?),
                    sep.to_string(),
                ));
            }
        }
        prev = Some(line);
    }
    Ok(true)
}

type Children = std::collections::HashMap<Vertex<ChangeId>, Vec<Vertex<ChangeId>>>;

fn reaches(
    children: &Children,
    from: Vertex<ChangeId>,
    to: Vertex<ChangeId>,
    deleted: &std::collections::HashSet<Vertex<ChangeId>>,
) -> bool {
    let mut seen = std::collections::HashSet::new();
    let mut stack = vec![from];
    while let Some(v) = stack.pop() {
        if deleted.contains(&v) {
            continue;
        }
        if v == to {
            return true;
        }
        if seen.insert(v) {
            stack.extend(children.get(&v).into_iter().flatten().copied());
        }
    }
    false
}

// Rendered sides can overlap causally: an append after seeing both first
// comments may be drawn in only one side. Joining whole sides would form a cycle.
fn causal_lines<'a>(
    view: &View,
    lines: Vec<&'a Line>,
) -> Result<Option<(Vec<&'a Line>, Children)>> {
    use std::collections::{BTreeSet, HashMap, HashSet};
    let mut vertices = Vec::new();
    let mut grouped: HashMap<_, Vec<&Line>> = HashMap::new();
    for line in lines {
        if !grouped.contains_key(&line.v) {
            vertices.push(line.v);
        }
        grouped.entry(line.v).or_default().push(line);
    }
    let positions: HashMap<_, _> = vertices.iter().enumerate().map(|(i, v)| (*v, i)).collect();
    let mut children = Children::new();
    {
        let t = view.txn.read();
        let ch = view.channel.read();
        let graph = t.graph(&*ch);
        let mut stack = vertices.clone();
        while let Some(v) = stack.pop() {
            if children.contains_key(&v) {
                continue;
            }
            let mut next = Vec::new();
            for edge in e!(
                "graph",
                pc::pristine::iter_adjacent(&*t, graph, v, EdgeFlags::empty(), EdgeFlags::all())
            )? {
                let edge = e!("graph", edge)?;
                if edge
                    .flag()
                    .intersects(EdgeFlags::PARENT | EdgeFlags::DELETED)
                {
                    continue;
                }
                let dest = *e!("graph", t.find_block(graph, edge.dest()))?;
                if !dest.change.is_root() {
                    next.push(dest);
                    stack.push(dest);
                }
            }
            children.insert(v, next);
        }
    }
    let mut edges = vec![BTreeSet::new(); vertices.len()];
    let mut incoming = vec![0; vertices.len()];
    for (i, v) in vertices.iter().enumerate() {
        let mut seen = HashSet::new();
        let mut stack = children[v].clone();
        while let Some(next) = stack.pop() {
            if !seen.insert(next) {
                continue;
            }
            if let Some(&j) = positions.get(&next) {
                if edges[i].insert(j) {
                    incoming[j] += 1;
                }
            } else {
                stack.extend(children.get(&next).into_iter().flatten().copied());
            }
        }
    }
    let mut ready: BTreeSet<_> = incoming
        .iter()
        .enumerate()
        .filter_map(|(i, n)| (*n == 0).then_some(i))
        .collect();
    let mut out = Vec::new();
    while let Some(i) = ready.pop_first() {
        let mut block = grouped
            .remove(&vertices[i])
            .expect("each vertex visited once");
        block.sort_by_key(|l| l.start);
        block.dedup_by_key(|l| l.start);
        out.extend(block);
        for &j in &edges[i] {
            incoming[j] -= 1;
            if incoming[j] == 0 {
                ready.insert(j);
            }
        }
    }
    if !grouped.is_empty() {
        return Ok(None);
    }
    Ok(Some((out, children)))
}

fn pure_title(items: &[Item], fence: usize, b: usize, end: usize) -> bool {
    if !matches!(items[b], Item::Begin(super::graph::ORDER))
        || items[fence + 1..b]
            .iter()
            .any(|it| matches!(it, Item::Line(l) if !l.text.trim().is_empty()))
    {
        return false;
    }
    let sides = sides(items, b, end);
    sides.len() >= 2
        && sides.iter().all(|&(s, t)| {
            let mut lines = items[s..t]
                .iter()
                .filter_map(Item::line)
                .filter(|l| !l.text.trim().is_empty());
            let title = lines.next().is_some_and(|l| l.text.starts_with("# "));
            title
                && lines.next().is_none()
                && !items[s..t].iter().any(|it| matches!(it, Item::Begin(_)))
        })
}

fn only_comments(regions: &Regions, items: &[Item]) -> bool {
    let lines: Vec<_> = items.iter().filter_map(Item::line).collect();
    lines
        .iter()
        .any(|line| regions.comments.contains(&(line.v, line.start)))
        && lines
            .iter()
            .all(|line| line.text.is_empty() || regions.comments.contains(&(line.v, line.start)))
}

// A comment append can keep the old paragraph anchor alive without editing prose.
// Every change outside the prefix's causal history must be only visible comment insertions.
fn noncompeting_prefix(
    view: &View,
    hist: &History,
    items: &[Item],
    b: usize,
    end: usize,
    regions: &Regions,
) -> Result<bool> {
    let mut prefix = None;
    for (start, stop) in sides(items, b, end) {
        let Some(heading) = (start..stop).find(
            |&i| matches!(&items[i], Item::Line(l) if regions.headings.contains(&(l.v, l.start))),
        ) else {
            return Ok(false);
        };
        if !only_comments(regions, &items[heading..stop]) {
            return Ok(false);
        }
        if items[start..heading]
            .iter()
            .filter_map(Item::line)
            .any(|l| !l.text.trim().is_empty())
        {
            if prefix.is_some()
                || items[start..heading]
                    .iter()
                    .any(|it| matches!(it, Item::Begin(_) | Item::Next))
            {
                return Ok(false);
            }
            prefix = Some((start, heading));
        }
    }
    let Some((start, stop)) = prefix else {
        return Ok(false);
    };
    let owners = owners(view, items, start, stop)?;
    let Some(last) = latest(view, hist, &owners)?.and_then(|h| hist.index.get(&h).copied()) else {
        return Ok(false);
    };
    if owners.iter().any(|h| {
        hist.index
            .get(h)
            .is_none_or(|&i| i != last && !super::history::bit(&hist.closure[last], i))
    }) {
        return Ok(false);
    }
    let mut comments = std::collections::HashSet::new();
    for line in items.iter().filter_map(Item::line) {
        if regions.comments.contains(&(line.v, line.start)) {
            if let Some(owner) = view.ext(line.v.change)? {
                comments.insert((owner, line.start.0.as_u64()));
            }
        }
    }
    Ok(hist.nodes.iter().enumerate().all(|(i, node)| {
        node.runes
            || i == last
            || super::history::bit(&hist.closure[last], i)
            || (node.del.is_empty()
                && node.ins.iter().all(|(owner, pos, text)| {
                    text.is_empty() || comments.contains(&(*owner, *pos))
                }))
    }))
}

/// Build the authority resolution of the file, if it has a conflict
/// outside the frontmatter. The deterministic resolvers have run first
/// (they found nothing to build); a frontmatter they escalate is left
/// alone.
pub(crate) fn build(
    view: &View,
    file: &FileRef,
    hist: &History,
    items: &[Item],
) -> Result<Outcome> {
    let spans = spans(items);
    if spans.is_empty() {
        return Ok(Outcome::Nothing);
    }
    let fence = match fields::Frame::find(view, items)? {
        Ok(f) => f.fence,
        Err(why) => return Ok(Outcome::Escalate(why)),
    };
    let mut plan = Plan {
        regions: Regions::read(&items[fence + 1..]),
        ..Plan::default()
    };
    let mut kept = vec![Vec::new()];
    for (b, e) in spans {
        if b < fence {
            continue;
        }
        // Mixed title/body or comment-heading/prose spans must retain every prose side.
        if pure_title(items, fence, b, e)
            || only_comments(&plan.regions, &items[b..=e])
            || noncompeting_prefix(view, hist, items, b, e, &plan.regions)?
        {
            kept.last_mut()
                .expect("a region")
                .extend(settle(view, hist, items, b, e, &mut plan)?.lines);
        } else if !kept.last().expect("a region").is_empty() {
            // Never join across an unresolved prose span.
            kept.push(Vec::new());
        }
    }
    // Nested choices share one order within each region, without crossing prose conflicts.
    for region in kept {
        if !join_lines(view, region, &mut plan)? {
            return Ok(Outcome::Escalate("the kept comment vertices already form a cycle; their content and authorship were preserved".into()));
        }
    }
    if plan.delete.is_empty() && plan.insert.is_empty() && plan.resurrect.is_empty() {
        return Ok(Outcome::Nothing);
    }
    let Some(ts) = hist
        .nodes
        .iter()
        .filter(|n| !n.runes)
        .map(|n| n.ts)
        .max()
        .or_else(|| hist.nodes.iter().map(|n| n.ts).max())
    else {
        return Ok(Outcome::Nothing);
    };
    let edges = delete_edges(view, &plan.delete)?;
    let local = || Local {
        path: file.added_path.clone(),
        line: 0,
    };
    let mut hunks = Vec::new();
    if !edges.is_empty() {
        hunks.push(Hunk::Edit {
            change: Atom::EdgeMap(EdgeMap {
                edges,
                inode: file.inode,
            }),
            local: local(),
            encoding: file.encoding.clone(),
        });
    }
    let alive = resurrect_edges(view, &plan.resurrect)?;
    if !alive.is_empty() {
        hunks.push(Hunk::ResurrectZombies {
            change: Atom::EdgeMap(EdgeMap {
                edges: alive,
                inode: file.inode,
            }),
            local: local(),
            encoding: file.encoding.clone(),
        });
    }
    let mut contents = vec![0u8];
    let mut inserts = plan.insert;
    let key = |p: &Position<Option<Hash>>| (p.change.map(|h| b32(&h)), p.pos.0.as_u64());
    inserts.sort_by_key(|(u, d, t)| (key(u), d.as_ref().map(key), t.clone()));
    inserts.dedup();
    for (up, down, text) in inserts {
        if text.is_empty() {
            // A join: an empty vertex ordering two kept lines.
            let at = cp(contents.len() as u64);
            contents.push(0);
            hunks.push(Hunk::SolveOrderConflict {
                change: Atom::NewVertex(NewVertex {
                    up_context: vec![up],
                    down_context: down.into_iter().collect(),
                    flag: EdgeFlags::empty(),
                    start: at,
                    end: at,
                    inode: file.inode,
                }),
                local: local(),
            });
            continue;
        }
        let start = cp(contents.len() as u64);
        contents.extend_from_slice(text.as_bytes());
        let end = cp(contents.len() as u64);
        contents.push(0);
        hunks.push(Hunk::Edit {
            change: Atom::NewVertex(NewVertex {
                up_context: vec![up],
                down_context: down.into_iter().collect(),
                flag: EdgeFlags::BLOCK,
                start,
                end,
                inode: file.inode,
            }),
            local: local(),
            encoding: file.encoding.clone(),
        });
    }
    let (deps, _) = e!(
        "dependencies",
        pc::change::dependencies(&*view.txn.read(), &*view.channel.read(), hunks.iter())
    )?;
    // Every change of the file's history is a dependency, not only known
    // (`extra_known`): applied before a change it knew about, a deletion
    // makes that change's lines next to the deleted ones a deletion
    // conflict in some apply orders and not others (soak trials
    // 0xa07504eb, 0xa0c00079). As a dependency it is always applied after.
    let mut deps = deps;
    for n in &hist.nodes {
        if !deps.contains(&n.hash) {
            deps.push(n.hash);
        }
    }
    let built: Built = build::resolution(KIND, ts, deps, Vec::new(), hunks, contents)?;
    Ok(Outcome::built(built, None))
}

/// Edges deleting every alive vertex range of `lines` (parent edges
/// already deleted are skipped, as in the field resolver), sorted.
pub(crate) fn delete_edges(view: &View, lines: &[&Line]) -> Result<Vec<NewEdge<Option<Hash>>>> {
    flip_edges(view, lines, false)
}

/// Edges making alive again every deleted parent edge of `lines` (what
/// Pijul records when a person keeps a line drawn in a deletion conflict:
/// the line keeps its vertex, and so its author), sorted.
fn resurrect_edges(view: &View, lines: &[&Line]) -> Result<Vec<NewEdge<Option<Hash>>>> {
    flip_edges(view, lines, true)
}

/// [`delete_edges`] (alive parent edges deleted) or [`resurrect_edges`]
/// (deleted parent edges made alive).
fn flip_edges(view: &View, lines: &[&Line], resurrect: bool) -> Result<Vec<NewEdge<Option<Hash>>>> {
    let mut lines: Vec<&Line> = lines.to_vec();
    lines.sort_by_key(|l| (l.v.change, l.v.start, l.start));
    lines.dedup_by_key(|l| (l.v, l.start));
    let mut ranges: Vec<(Vertex<ChangeId>, Vertex<ChangeId>)> = Vec::new();
    for l in lines {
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
                || edge.flag().contains(EdgeFlags::DELETED) != resurrect
            {
                continue;
            }
            let previous = edge.flag() - EdgeFlags::PARENT;
            if gv.start != del.start && !gv.is_empty() && !edge.flag().contains(EdgeFlags::BLOCK) {
                continue;
            }
            let from = if gv.start == del.start {
                edge.dest()
            } else {
                del.start_pos()
            };
            edges.push(NewEdge {
                previous,
                flag: if resurrect {
                    previous - EdgeFlags::DELETED
                } else {
                    previous | EdgeFlags::DELETED
                },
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
    Ok(edges)
}

/// The text an authority resolution `c` removed, by the change that wrote
/// it: every line it deleted that it did not write again. Read from the
/// change alone (its deleted vertices name their changes), so any replica
/// holding it finds the same record.
pub(crate) fn superseded(view: &View, c: &pc::change::Change) -> Result<Vec<Superseded>> {
    let written = String::from_utf8_lossy(&c.contents).into_owned();
    let rewritten: std::collections::HashSet<&str> = written
        .split('\0')
        .flat_map(|t| t.split_inclusive('\n'))
        .collect();
    let mut by: Vec<(Hash, String)> = Vec::new();
    for hunk in &c.changes {
        for a in hunk.iter() {
            let Atom::EdgeMap(m) = a else { continue };
            let mut seen = std::collections::BTreeSet::new();
            for edge in &m.edges {
                let Some(owner) = edge.to.change else {
                    continue;
                };
                if !edge.flag.contains(EdgeFlags::DELETED)
                    || !seen.insert((b32(&owner), edge.to.start.0.as_u64()))
                {
                    continue;
                }
                let other = view.change(&owner)?;
                let (s, e) = (
                    edge.to.start.0.as_u64() as usize,
                    (edge.to.end.0.as_u64() as usize).min(other.contents.len()),
                );
                let text: String = String::from_utf8_lossy(&other.contents[s.min(e)..e])
                    .split_inclusive('\n')
                    .filter(|l| !rewritten.contains(l) && *l != HEADING)
                    .collect();
                if text.trim().is_empty() {
                    continue;
                }
                match by.iter_mut().find(|(h, _)| *h == owner) {
                    Some((_, t)) => t.push_str(&text),
                    None => by.push((owner, text)),
                }
            }
        }
    }
    by.sort_by_key(|(h, _)| b32(h));
    Ok(by
        .into_iter()
        .map(|(h, text)| Superseded {
            change: crate::engine::raw::change_hash(h),
            text,
        })
        .collect())
}
