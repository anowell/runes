//! The comment-order resolver (rn-52k, protocol v1): the tree rule of the
//! WP0.5 spike (`rga_order`).
//!
//! Every vertex after the `## Comments` heading hangs under its origin: the
//! vertex its up context ends, or for a split piece the piece before it.
//! Siblings are ordered empty (order-resolution) vertices first by id, then
//! inserted text by its change's position in the history order, then the
//! parent's own continuation. The target order is the preorder of that
//! tree; it only grows as changes arrive. One empty `SolveOrderConflict`
//! vertex joins each consecutive pair the graph does not already order. If
//! an existing edge disagrees with the target order, the conflict escalates.
//!
//! Consequence (accepted): one side's concurrent comments can interleave
//! with another side's.

use super::build::{self, Outcome};
use super::graph::{b32, cp, e, Item, View, CYCLIC, ZOMBIE};
use super::history::{FileRef, History};
use crate::Result;
use pc::change::{Atom, Hunk, Local, NewVertex};
use pc::pristine::Position;
use pc::{ChangeId, ChannelTxnT, EdgeFlags, GraphTxnT, Hash, Vertex};
use pijul_core as pc;
use std::collections::{BTreeSet, HashMap, HashSet};

pub(crate) const KIND: &str = "comments";
pub(crate) const HEADING: &str = "## Comments\n";

/// Where the comment section starts in `lines`: the first line that is
/// exactly `## Comments` (a level-2 heading; never the `#` title, another
/// level, or another case) outside a fenced code block. `runes comment` and
/// the resolver both find the section with this (e2e retest N2).
pub fn comments_heading<'a>(lines: impl IntoIterator<Item = &'a str>) -> Option<usize> {
    let mut section = Section::default();
    lines.into_iter().position(|line| section.push(line))
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Section {
    fence: Option<&'static str>,
    pub started: bool,
}

impl Section {
    pub fn push(&mut self, line: &str) -> bool {
        if self.started {
            return false;
        }
        let trimmed = line.trim_start();
        let marker = ["```", "~~~"].into_iter().find(|m| trimmed.starts_with(m));
        match (self.fence, marker) {
            (None, Some(m)) => self.fence = Some(m),
            (Some(open), Some(m)) if open == m => self.fence = None,
            (None, None) if line.trim_end() == HEADING.trim_end() => {
                self.started = true;
                return true;
            }
            _ => {}
        }
        false
    }
}

type LineKey = (Vertex<ChangeId>, pc::pristine::ChangePosition);

#[derive(Default)]
pub(crate) struct Regions {
    pub comments: std::collections::HashSet<LineKey>,
    pub headings: std::collections::HashSet<LineKey>,
}

impl Regions {
    pub fn read(items: &[Item]) -> Self {
        let mut states = vec![Section::default()];
        let mut stack: Vec<(Vec<Section>, Vec<Section>)> = Vec::new();
        let mut lines = std::collections::HashMap::<LineKey, (bool, bool)>::new();
        for item in items {
            match item {
                Item::Begin(kind) => {
                    // A deletion conflict may omit its fence or heading entirely.
                    let absent = if *kind == ZOMBIE {
                        states.clone()
                    } else {
                        Vec::new()
                    };
                    stack.push((states.clone(), absent));
                }
                Item::Next => {
                    if let Some((before, ends)) = stack.last_mut() {
                        ends.extend(states.iter().copied());
                        states = before.clone();
                    }
                }
                Item::End => {
                    if let Some((_, mut ends)) = stack.pop() {
                        ends.extend(states);
                        states = Vec::new();
                        for end in ends {
                            if !states.contains(&end) {
                                states.push(end);
                            }
                        }
                    }
                }
                Item::Line(line) => {
                    let mut heading = true;
                    for state in &mut states {
                        heading &= state.push(&line.text);
                    }
                    let comment = states.iter().all(|s| s.started);
                    let entry = lines.entry((line.v, line.start)).or_insert((true, true));
                    entry.0 &= comment;
                    entry.1 &= heading;
                }
            }
        }
        let mut regions = Self::default();
        for (key, (comment, heading)) in lines {
            if comment {
                regions.comments.insert(key);
            }
            if heading {
                regions.headings.insert(key);
            }
        }
        // Only blanks contiguous with a real heading in its original vertex are separators.
        for (at, item) in items.iter().enumerate() {
            let Item::Line(heading) = item else {
                continue;
            };
            if !regions.headings.contains(&(heading.v, heading.start)) {
                continue;
            }
            let mut start = heading.start;
            for item in items[..at].iter().rev() {
                let Item::Line(line) = item else {
                    break;
                };
                if line.v != heading.v || line.end != start || !line.text.trim().is_empty() {
                    break;
                }
                regions.comments.insert((line.v, line.start));
                start = line.start;
            }
        }
        regions
    }
}

/// A shared heading must be outside code fences in every possible preceding side.
pub(crate) fn heading(items: &[Item]) -> Option<usize> {
    let regions = Regions::read(items);
    items.iter().enumerate().find_map(|(i, item)| match item {
        Item::Line(line) if line.depth == 0 && regions.headings.contains(&(line.v, line.start)) => {
            Some(i)
        }
        _ => None,
    })
}

type V = Vertex<ChangeId>;

pub(crate) fn build(
    view: &View,
    file: &FileRef,
    hist: &History,
    items: &[Item],
) -> Result<Outcome> {
    let Some(h) = heading(items) else {
        return Ok(Outcome::Nothing);
    };
    if !items[h..].iter().any(|it| matches!(it, Item::Begin(_))) {
        return Ok(Outcome::Nothing);
    }
    if items[h..]
        .iter()
        .any(|it| matches!(it, Item::Begin(k) if *k == ZOMBIE || *k == CYCLIC))
    {
        return Ok(Outcome::Escalate(
            "a deletion or cycle conflict in the comments (a comment was edited or removed concurrently)".into(),
        ));
    }
    let order: HashMap<Hash, usize> = hist
        .nodes
        .iter()
        .enumerate()
        .map(|(i, n)| (n.hash, i))
        .collect();
    let mut verts: Vec<V> = Vec::new();
    for l in items[h..].iter().filter_map(|it| it.line()) {
        if !l.v.change.is_root() && !verts.contains(&l.v) {
            verts.push(l.v);
        }
    }
    let mut all_children: HashMap<V, Vec<V>> = HashMap::new();
    {
        let t = view.txn.read();
        let chr = view.channel.read();
        let graph = t.graph(&*chr);
        let mut stack: Vec<V> = verts.clone();
        while let Some(v) = stack.pop() {
            if all_children.contains_key(&v) {
                continue;
            }
            let mut cs = Vec::new();
            for edge in e!(
                "graph",
                pc::pristine::iter_adjacent(&*t, graph, v, EdgeFlags::empty(), EdgeFlags::all())
            )? {
                let edge = e!("graph", edge)?;
                if edge.flag().contains(EdgeFlags::PARENT)
                    || edge.flag().contains(EdgeFlags::DELETED)
                {
                    continue;
                }
                let c = *e!("graph", t.find_block(graph, edge.dest()))?;
                if !c.change.is_root() {
                    cs.push(c);
                    stack.push(c);
                }
            }
            all_children.insert(v, cs);
        }
    }
    // Alive vertices reachable from the region that the output did not
    // render are part of the order too: a path through them constrains it.
    let mut extra: Vec<V> = all_children
        .keys()
        .filter(|v| !verts.contains(v))
        .copied()
        .collect();
    let mut keyed = Vec::new();
    for v in extra.drain(..) {
        keyed.push((
            (view.ext(v.change)?.map(|h| b32(&h)), v.start.0.as_u64()),
            v,
        ));
    }
    keyed.sort();
    verts.extend(keyed.into_iter().map(|(_, v)| v));
    let set: HashSet<V> = verts.iter().copied().collect();
    let children: HashMap<V, Vec<V>> = verts
        .iter()
        .map(|v| {
            (
                *v,
                all_children[v]
                    .iter()
                    .filter(|c| set.contains(c))
                    .copied()
                    .collect(),
            )
        })
        .collect();
    let reach = |a: V, b: V| -> bool {
        let mut seen = HashSet::new();
        let mut st = vec![a];
        while let Some(x) = st.pop() {
            if x == b {
                return true;
            }
            if seen.insert(x) {
                st.extend(all_children.get(&x).into_iter().flatten().copied());
            }
        }
        false
    };
    let lin = match tree_order(view, file, &verts, &order, &children)? {
        Ok(lin) => lin,
        Err(why) => return Ok(Outcome::Escalate(why)),
    };
    let mut hunks = Vec::new();
    let mut contents = vec![0u8];
    let mut deps = BTreeSet::new();
    for p in lin.windows(2) {
        if reach(p[0], p[1]) {
            continue;
        }
        let up = view.ext_pos(Position {
            change: p[0].change,
            pos: p[0].end,
        })?;
        let down = view.ext_pos(Position {
            change: p[1].change,
            pos: p[1].start,
        })?;
        deps.extend(up.change);
        deps.extend(down.change);
        let at = cp(contents.len() as u64);
        contents.push(0);
        hunks.push(Hunk::SolveOrderConflict {
            change: Atom::NewVertex(NewVertex {
                up_context: vec![up],
                down_context: vec![down],
                flag: EdgeFlags::empty(),
                start: at,
                end: at,
                inode: file.inode,
            }),
            local: Local {
                path: file.added_path.clone(),
                line: 0,
            },
        });
    }
    if hunks.is_empty() {
        return Ok(Outcome::Escalate(
            "a comment conflict is rendered but the graph already orders every pair".into(),
        ));
    }
    // The timestamp is the latest of the changes the joins connect.
    let mut ts = None;
    for d in &deps {
        let n = hist.index.get(d).map(|&i| hist.nodes[i].ts);
        let t = match n {
            Some(t) => t,
            None => view.change(d)?.header.timestamp,
        };
        ts = ts.max(Some(t));
    }
    let ts = ts.expect("a join has endpoints");
    // As for fields: extra_known is every change touching the file that is
    // not a dependency, so a rebuild sees the history this order came from.
    let extra: Vec<Hash> = hist
        .nodes
        .iter()
        .map(|n| n.hash)
        .filter(|h| !deps.contains(h))
        .collect();
    let built = build::resolution(KIND, ts, deps.into_iter().collect(), extra, hunks, contents)?;
    Ok(Outcome::built(built, None))
}

/// The tree rule's target order (`rga_order` in the spike).
fn tree_order(
    view: &View,
    file: &FileRef,
    verts: &[V],
    order: &HashMap<Hash, usize>,
    children: &HashMap<V, Vec<V>>,
) -> Result<std::result::Result<Vec<V>, String>> {
    let set: HashSet<V> = verts.iter().copied().collect();
    type K = (u8, usize, String, u64);
    let mut kids: HashMap<Option<V>, Vec<(K, V)>> = HashMap::new();
    for v in verts {
        let Some(h) = view.ext(v.change)? else {
            continue;
        };
        let c = view.change(&h)?;
        let mut nv = None;
        for hunk in &c.changes {
            for a in hunk.iter() {
                if let Atom::NewVertex(n) = a {
                    let ino = Position {
                        change: n.inode.change.or(Some(h)),
                        pos: n.inode.pos,
                    };
                    let inside = if n.start == n.end {
                        v.start == n.start
                    } else {
                        n.start <= v.start && v.start < n.end
                    };
                    if ino == file.inode && inside {
                        nv = Some(n.clone());
                    }
                }
            }
        }
        let Some(nv) = nv else {
            return Ok(Err(format!(
                "vertex {}[{}] not found in its change",
                b32(&h),
                v.start.0.as_u64()
            )));
        };
        let t = view.txn.read();
        let chr = view.channel.read();
        let graph = t.graph(&*chr);
        let (class, origin_pos) = if v.start == nv.start {
            let Some(up) = nv.up_context.first() else {
                return Ok(Err("a comment vertex has no up context".into()));
            };
            let uc = match up.change {
                None => v.change,
                Some(x) => match view.internal(&x)? {
                    Some(id) => id,
                    None => return Ok(Err("an up context's change is missing".into())),
                },
            };
            (
                if v.start == v.end { 0 } else { 1 },
                Position {
                    change: uc,
                    pos: up.pos,
                },
            )
        } else {
            (
                2,
                Position {
                    change: v.change,
                    pos: v.start,
                },
            )
        };
        let origin = *e!("graph", t.find_block_end(graph, origin_pos))?;
        let key: K = match class {
            0 => (0, 0, b32(&h), v.start.0.as_u64()),
            1 => match order.get(&h) {
                Some(&i) => (1, i, b32(&h), v.start.0.as_u64()),
                None => {
                    return Ok(Err(format!(
                        "change {} is not in the file's history",
                        b32(&h)
                    )))
                }
            },
            _ => (2, 0, String::new(), 0),
        };
        let parent = if set.contains(&origin) {
            Some(origin)
        } else {
            None
        };
        kids.entry(parent).or_default().push((key, *v));
    }
    for k in kids.values_mut() {
        k.sort();
    }
    let roots = kids.get(&None).cloned().unwrap_or_default();
    let mut out = Vec::new();
    let mut stack: Vec<V> = roots.iter().rev().map(|x| x.1).collect();
    while let Some(v) = stack.pop() {
        out.push(v);
        if let Some(ks) = kids.get(&Some(v)) {
            stack.extend(ks.iter().rev().map(|x| x.1));
        }
    }
    if out.len() != verts.len() {
        return Ok(Err("the comment vertices do not form a tree".into()));
    }
    let pos: HashMap<V, usize> = out.iter().enumerate().map(|(i, v)| (*v, i)).collect();
    let bad = verts
        .iter()
        .flat_map(|v| children[v].iter().map(move |c| (v, c)))
        .filter(|(v, c)| pos[*v] >= pos[*c])
        .count();
    if bad > 0 {
        return Ok(Err(format!(
            "{bad} graph edges disagree with the comment order"
        )));
    }
    Ok(Ok(out))
}
