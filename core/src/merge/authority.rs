//! Authority resolutions (merge protocol v1, `docs/merge-protocol.md`,
//! "Authority resolutions").
//!
//! The deterministic resolvers (fields, comments, mailmap) run on every
//! replica. What they leave (two edits to one prose block, a retitle on
//! two replicas, two first comments, an edit against a deletion) is
//! settled here, by one designated replica, the authority (the hub). Its
//! resolutions are ordinary Runes changes, built by hand like the others
//! from the canonical replay, so any replica can rebuild and verify them;
//! only the authority builds them.
//!
//! Rules, per conflict outside the frontmatter (the field resolver's):
//! - **Order conflict in the text** (two edits to one block, two titles):
//!   the side whose latest change is later by the ladder stays; every line
//!   of the other sides is deleted. The deleted text stays in its change
//!   and is listed as superseded.
//! - **Two first comments** (two sides each holding a `## Comments`
//!   heading): every side's comments stay, in history order. The first
//!   side stays whole; each next side loses the lines up to and including
//!   its heading and is joined to the previous side by a `---` rule.
//!   Sides without the heading are deleted.
//! - **Deletion conflict** (a line deleted by one change and kept alive by
//!   another): per line, the later of its deleters (people only) and its
//!   keepers wins. A line whose deleter wins is deleted; a kept line has
//!   its deleted edges made alive again (`ResurrectZombies`, what Pijul
//!   records when a person keeps it), so it keeps its vertex and author.
//!   A comment line is never deleted.
//! - **Any conflict in the comment section** (the comment resolver
//!   escalated it): the same rules, so nothing there is dropped or written
//!   again; every comment line keeps its author (rn-52k).
//!
//! Nested conflicts follow the same rules inside the side that stays.

use super::build::{self, Built, Outcome};
use super::comments::HEADING;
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
fn deleters_and_keepers(view: &View, v: Vertex<ChangeId>) -> Result<(Vec<Hash>, Vec<Hash>)> {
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

/// The line drawn before item `i`, and the one after item `j` (none at
/// the end of the file: Pijul's end-of-file vertex is no context).
fn around(items: &[Item], i: usize, j: usize) -> (Option<&Line>, Option<&Line>) {
    let real = |l: &&Line| !l.v.change.is_root();
    (
        items[..i].iter().rev().filter_map(Item::line).find(real),
        items[j + 1..].iter().filter_map(Item::line).find(real),
    )
}

/// Delete every line of the span and write `text` in its place (outside
/// the comment section only, see [`build`]).
fn rewrite<'a>(
    view: &View,
    file: &FileRef,
    items: &'a [Item],
    b: usize,
    e: usize,
    text: String,
    plan: &mut Plan<'a>,
) -> Result<()> {
    delete_all(items, b, e, plan);
    if text.is_empty() {
        return Ok(());
    }
    let (before, after) = around(items, b, e);
    let up = match before {
        Some(l) => end_pos(view, l)?,
        None => file.inode,
    };
    let down = after.map(|l| start_pos(view, l)).transpose()?;
    plan.insert.push((up, down, text));
    Ok(())
}

/// Whether an authority resolution already settled this file from every
/// person's change it now holds (they are all among its dependencies or
/// the changes it knew) and a conflict still stands: settling in place
/// did not take, so a span outside the comments is written again.
fn in_place_failed(view: &View, hist: &History) -> Result<bool> {
    for (i, n) in hist.nodes.iter().enumerate() {
        if !n.runes || !n.message.starts_with("runes: resolve authority ") {
            continue;
        }
        let known = &view.change(&n.hash)?.extra_known;
        let all = hist.nodes.iter().enumerate().all(|(j, m)| {
            m.runes || super::history::bit(&hist.closure[i], j) || known.contains(&m.hash)
        });
        if all {
            return Ok(true);
        }
    }
    Ok(false)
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

/// Whether change `h` is one of Runes' own (a resolution).
fn is_runes(view: &View, hist: &History, h: &Hash) -> Result<bool> {
    Ok(match hist.index.get(h) {
        Some(&i) => hist.nodes[i].runes,
        None => super::history::is_runes_author(&*view.change(h)?),
    })
}

/// Whether `bytes` hold the comment heading as a line.
fn has_heading(bytes: &[u8]) -> bool {
    let h = HEADING.as_bytes();
    bytes.starts_with(h)
        || bytes
            .windows(h.len() + 1)
            .any(|w| w[0] == b'\n' && &w[1..] == h)
}

/// Whether line `l` is (or was) in the comment section: its vertex holds
/// the heading before it, or a vertex it descends from (through deleted
/// edges too) holds the heading. Pijul can draw a comment inside a
/// conflict that starts in the prose; a comment is never dropped.
fn in_comments(view: &View, l: &Line) -> Result<bool> {
    let contents = |v: Vertex<ChangeId>| -> Result<Vec<u8>> {
        let Some(h) = view.ext(v.change)? else {
            return Ok(Vec::new());
        };
        let c = view.change(&h)?;
        let (s, e) = (
            v.start.0.as_u64() as usize,
            (v.end.0.as_u64() as usize).min(c.contents.len()),
        );
        Ok(c.contents[s.min(e)..e].to_vec())
    };
    let own = Vertex {
        change: l.v.change,
        start: l.v.start,
        end: l.start,
    };
    if l.text == HEADING || has_heading(&contents(own)?) {
        return Ok(true);
    }
    let mut seen = std::collections::HashSet::new();
    let mut stack = vec![l.v];
    while let Some(v) = stack.pop() {
        let parents: Vec<Vertex<ChangeId>> = {
            let t = view.txn.read();
            let ch = view.channel.read();
            let graph = t.graph(&*ch);
            let mut out = Vec::new();
            for edge in e!(
                "graph",
                pc::pristine::iter_adjacent(&*t, graph, v, EdgeFlags::PARENT, EdgeFlags::all())
            )? {
                let edge = e!("graph", edge)?;
                if !edge.flag().contains(EdgeFlags::PARENT)
                    || edge.flag().contains(EdgeFlags::FOLDER)
                {
                    continue;
                }
                let p = *e!("graph", t.find_block_end(graph, edge.dest()))?;
                if !p.change.is_root() {
                    out.push(p);
                }
            }
            out
        };
        for p in parents {
            if seen.insert(p) {
                if has_heading(&contents(p)?) {
                    return Ok(true);
                }
                stack.push(p);
            }
        }
    }
    Ok(false)
}

/// What stays of a conflict.
#[derive(Default)]
struct Settled<'a> {
    /// The text that stays, in order.
    kept: String,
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
                out.kept.push_str(&inner.kept);
                out.lines.extend(inner.lines);
                i = end + 1;
                continue;
            }
            Item::Line(l) if zombie => {
                let (del, keep) = deleters_and_keepers(view, l.v)?;
                if del.is_empty() {
                    out.kept.push_str(&l.text);
                    out.lines.push(l);
                } else {
                    // Only a person's deletion counts: a Runes resolution
                    // deleting a line it wrote again elsewhere (or a side it
                    // superseded) did not see the edit keeping it.
                    let mut people = Vec::new();
                    for h in del {
                        if !is_runes(view, hist, &h)? {
                            people.push(h);
                        }
                    }
                    let mut keepers = keep;
                    if let Some(o) = view.ext(l.v.change)? {
                        keepers.push(o);
                    }
                    let d = latest(view, hist, &people)?;
                    let k = latest(view, hist, &keepers)?;
                    let deleted = match (d, k) {
                        (Some(d), Some(k)) => later(view, hist, &d, &k)? == Ordering::Greater,
                        (Some(_), None) => true,
                        (None, _) => false,
                    };
                    if deleted && !in_comments(view, l)? {
                        plan.delete.push(l);
                    } else {
                        plan.resurrect.push(l);
                        out.kept.push_str(&l.text);
                        out.lines.push(l);
                    }
                }
            }
            Item::Line(l) => {
                out.kept.push_str(&l.text);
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

/// An order (or cycle) conflict. Of the text sides, the latest by the
/// ladder stays and the others are deleted. Sides holding the comment
/// heading (first comments made concurrently) and sides holding comments
/// all stay, after the text, in history order; each headed side after the
/// first loses its lines up to and including the heading and is joined to
/// the previous side by a `---` rule. Sides are joined in place by empty
/// vertices; when a kept side holds a conflict itself (a line deleted
/// concurrently, where Pijul refuses a join) the whole conflict is written
/// again instead.
fn order_conflict<'a>(
    view: &View,
    hist: &History,
    items: &'a [Item],
    sides: &[(usize, usize)],
    plan: &mut Plan<'a>,
) -> Result<Settled<'a>> {
    let heading_at = |s: usize, t: usize| {
        (s..t).find(|&i| matches!(&items[i], Item::Line(l) if l.text == HEADING))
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
            if in_comments(view, l)? {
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
    let mut headed = 0;
    for &(role, _, n, h) in &kept {
        let (s, t) = sides[n];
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
    // Each piece settled in place (nested conflicts by the same rules),
    // then joined to the previous one by an empty vertex, or by the rule
    // between two first comments, from the last line kept to the first.
    let mut out = Settled::default();
    let mut prev: Option<&Line> = None;
    for &(s, t, sep) in &pieces {
        let mut piece = Settled::default();
        walk(view, hist, items, s, t, false, plan, &mut piece)?;
        out.kept.push_str(sep);
        out.kept.push_str(&piece.kept);
        let real = |l: &&&Line| !l.v.change.is_root();
        let first = piece.lines.iter().find(real).copied();
        let last = piece.lines.iter().rev().find(real).copied();
        out.lines.extend(piece.lines);
        let Some(first) = first else { continue };
        if let Some(p) = prev {
            plan.insert.push((
                end_pos(view, p)?,
                Some(start_pos(view, first)?),
                sep.to_string(),
            ));
        }
        prev = last;
    }
    Ok(out)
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
    let heading = super::comments::heading(items);
    let fallback = in_place_failed(view, hist)?;
    let mut plan = Plan::default();
    for (b, e) in spans {
        if b < fence {
            continue;
        }
        // In the comment section too (the comment resolver escalated it):
        // a comment line is never deleted (`in_comments`), so its sides are
        // joined and its deleted lines made alive again; never written
        // again (rn-52k: a comment keeps its author).
        let in_comment_section = heading.is_some_and(|h| b > h);
        if fallback && !in_comment_section {
            let mut scratch = Plan::default();
            let settled = settle(view, hist, items, b, e, &mut scratch)?;
            rewrite(view, file, items, b, e, settled.kept, &mut plan)?;
            continue;
        }
        settle(view, hist, items, b, e, &mut plan)?;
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
    let extra: Vec<Hash> = hist
        .nodes
        .iter()
        .map(|n| n.hash)
        .filter(|h| !deps.contains(h))
        .collect();
    let built: Built = build::resolution(KIND, ts, deps, extra, hunks, contents)?;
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
