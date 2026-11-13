//! The frontmatter field resolver (rn-52k, protocol v1).
//!
//! Semantics, read from each change's own hunks (never by replaying
//! history):
//! - `status` and `assignee` are one pair: among the changes that set
//!   either, the frontier (those no other such change depends on) is taken
//!   and the latest by the ladder wins the whole pair; a component it did not
//!   set comes from the pair as that change saw it.
//! - `labels`, `dep` and `relations` entries merge per element: every
//!   change's additions and removals apply, in the history's order.
//! - Any other single value (`milestone`, `archived`, ...) is last writer
//!   wins by the same frontier rule, per key.
//!
//! Construction (Shown by the WP0.5 spike, each rule by a failing variant):
//! delete every alive vertex of the field region and insert one vertex
//! holding the canonical block; skip parent edges already deleted;
//! `extra_known` is every change touching the file that is not a
//! dependency; dependencies and `extra_known` sorted by base32 hash; author
//! `runes`, timestamp the latest input change, fixed message, `line = 0`.

use super::build::{self, Built, Outcome};
use super::graph::{b32, cp, e, Item, Line, View};
use super::history::{bit, Bits, FileRef, History};
use crate::Result;
use pc::change::{Atom, EdgeMap, Hunk, Local, NewEdge, NewVertex};
use pc::pristine::Position;
use pc::{ChangeId, ChannelTxnT, EdgeFlags, GraphTxnT, Hash, Vertex};
use pijul_core as pc;
use std::collections::{BTreeSet, HashMap, HashSet};

pub(crate) const KIND: &str = "fields";

/// One frontmatter line, as the field semantics read it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Field {
    /// `  <key> <raw value>`: a single value.
    Single(String, String),
    /// `labels`/`label`, `dep`/`deps`: elements (raw quoted tokens).
    Elems(&'static str, Vec<String>),
    /// An entry of the `relations { }` block: `<kind> "<id>"`.
    Relation(String),
    /// `  relations {` or `  }`.
    Structural,
}

fn valid_values(rest: &str) -> bool {
    let mut chars = rest.chars().peekable();
    loop {
        while chars.peek() == Some(&' ') {
            chars.next();
        }
        match chars.peek() {
            None => return true,
            Some('"') => {
                chars.next();
                let mut closed = false;
                while let Some(c) = chars.next() {
                    if c == '\\' {
                        chars.next();
                    } else if c == '"' {
                        closed = true;
                        break;
                    }
                }
                if !closed || chars.peek().is_some_and(|c| *c != ' ') {
                    return false;
                }
            }
            Some(c) if *c == '#' || *c == '-' || c.is_ascii_digit() => {
                while chars.peek().is_some_and(|c| *c != ' ') {
                    let c = chars.next().unwrap_or(' ');
                    if !(c.is_ascii_alphanumeric() || "#-_.+".contains(c)) {
                        return false;
                    }
                }
            }
            Some(_) => return false,
        }
    }
}

fn quoted(rest: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut inside = false;
    let mut escaped = false;
    for c in rest.chars() {
        if inside {
            cur.push(c);
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                inside = false;
                out.push(std::mem::take(&mut cur));
            }
        } else if c == '"' {
            inside = true;
            cur.push(c);
        }
    }
    out
}

fn ident(s: &str) -> bool {
    s.chars().next().is_some_and(|c| c.is_ascii_alphabetic())
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// The kind and id of a root node line, `<kind> "<id>" {`, if it is one
/// in that plain shape.
pub(crate) fn parse_root(line: &str) -> Option<(String, String)> {
    let line = line.strip_suffix('\n').unwrap_or(line);
    let rest = line.strip_suffix(" {")?;
    let (kind, id) = rest.split_once(' ')?;
    let id = id.strip_prefix('"')?.strip_suffix('"')?;
    if !ident(kind) || id.is_empty() || id.contains(['"', '\\']) {
        return None;
    }
    Some((kind.to_string(), id.to_string()))
}

/// The key the root line's kind goes by among the single values (not a
/// field name: `@` is not an identifier character).
const KIND_KEY: &str = "@kind";

/// The field a frontmatter line holds, if it is one.
pub(crate) fn parse(line: &str) -> Option<Field> {
    let line = line.strip_suffix('\n').unwrap_or(line);
    if line == "  relations {" || line == "  }" {
        return Some(Field::Structural);
    }
    if let Some(t) = line.strip_prefix("    ") {
        let (kind, rest) = t.split_once(' ')?;
        if ident(kind) && rest.starts_with('"') && valid_values(rest) && quoted(rest).len() == 1 {
            return Some(Field::Relation(format!("{kind} {rest}")));
        }
        return None;
    }
    let t = line.strip_prefix("  ")?;
    let (key, rest) = t.split_once(' ').unwrap_or((t, ""));
    if !ident(key) || !valid_values(rest) {
        return None;
    }
    match key {
        "labels" | "label" => Some(Field::Elems("labels", quoted(rest))),
        "dep" | "deps" => Some(Field::Elems("dep", quoted(rest))),
        _ => Some(Field::Single(key.to_string(), rest.to_string())),
    }
}

/// A change's field lines: inserted and deleted.
#[derive(Default, Debug)]
struct Delta {
    ins: Vec<Field>,
    del: Vec<Field>,
    /// Kinds of root lines inserted and deleted.
    root_ins: Vec<String>,
    root_del: Vec<String>,
}

impl Delta {
    fn touches(&self) -> bool {
        !self.ins.is_empty() || !self.del.is_empty()
    }

    fn singles(lines: &[Field], key: &str) -> Vec<String> {
        let mut v: Vec<String> = Vec::new();
        for l in lines {
            if let Field::Single(k, raw) = l {
                if k == key && !v.contains(raw) {
                    v.push(raw.clone());
                }
            }
        }
        v
    }

    /// `Some(value)` when the change sets `key` (`Some(None)`: removes it).
    /// [`KIND_KEY`]: the kind of the root line it writes.
    fn sets(&self, key: &str) -> Option<Option<String>> {
        if key == KIND_KEY {
            let dedup = |v: &[String]| {
                let mut out: Vec<String> = Vec::new();
                for x in v {
                    if !out.contains(x) {
                        out.push(x.clone());
                    }
                }
                out
            };
            let (i, d) = (dedup(&self.root_ins), dedup(&self.root_del));
            if i == d {
                return None;
            }
            return Some(i.into_iter().next());
        }
        let (i, d) = (Self::singles(&self.ins, key), Self::singles(&self.del, key));
        if i == d {
            return None;
        }
        Some(i.into_iter().next())
    }

    fn elems(lines: &[Field], key: &str) -> Vec<String> {
        let mut v: Vec<String> = Vec::new();
        for l in lines {
            let xs = match (l, key) {
                (Field::Elems(k, xs), _) if *k == key => xs.clone(),
                (Field::Relation(r), "relations") => vec![r.clone()],
                _ => continue,
            };
            for x in xs {
                if !v.contains(&x) {
                    v.push(x);
                }
            }
        }
        v
    }

    /// (additions, removals) of a per-element key.
    fn elem_delta(&self, key: &str) -> (Vec<String>, Vec<String>) {
        let (i, d) = (Self::elems(&self.ins, key), Self::elems(&self.del, key));
        (
            i.iter().filter(|x| !d.contains(x)).cloned().collect(),
            d.iter().filter(|x| !i.contains(x)).cloned().collect(),
        )
    }
}

/// Where the frontmatter is in the rendered file.
pub(crate) struct Frame {
    /// Index of the opening `---` fence.
    pub start: usize,
    /// Index of the root node line (`task "rn-x" {`).
    pub open: usize,
    /// Whether the root line is drawn inside a conflict.
    pub root_conflict: bool,
    /// Index of the closing `}` line.
    pub close: usize,
    /// Index of the closing `---` fence.
    pub fence: usize,
    /// Graph vertices before the closing fence's vertex.
    before_fence: HashSet<Vertex<ChangeId>>,
    fence_vertex: Vertex<ChangeId>,
    fence_start: u64,
}

fn is_open(l: &str) -> bool {
    let l = l.trim_end();
    !l.starts_with(' ') && l.ends_with(" {") && l.contains('"')
}

impl Frame {
    /// Find the frontmatter, or say why it cannot be resolved.
    pub fn find(view: &View, items: &[Item]) -> Result<std::result::Result<Self, String>> {
        let line = |i: usize| items[i].line();
        let Some(first) = (0..items.len()).find(|&i| line(i).is_some_and(|l| !l.text.is_empty()))
        else {
            return Ok(Err("the file is empty".into()));
        };
        if line(first).is_some_and(|l| l.text != "---\n" || l.depth != 0) {
            return Ok(Err(
                "the opening `---` fence is missing or in a conflict".into()
            ));
        }
        let Some(open) =
            (first + 1..items.len()).find(|&i| line(i).is_some_and(|l| is_open(&l.text)))
        else {
            return Ok(Err("no root node line".into()));
        };
        // A root line inside a conflict is resolved with the fields
        // (review M4): its kind is a single value, its id must agree.
        let root_conflict = line(open).is_some_and(|l| l.depth != 0)
            || items[first + 1..open]
                .iter()
                .any(|it| !matches!(it, Item::Line(_)));
        let Some(close) =
            (open..items.len()).find(|&i| line(i).is_some_and(|l| l.text.trim_end() == "}"))
        else {
            return Ok(Err("no closing `}` line".into()));
        };
        // The fence may sit inside a conflict: a field line inserted next
        // to lines a resolution replaced has no alive path to the `}` line,
        // and Pijul renders it as a side running to the end of the file.
        // Removing that line (it is a field line) clears the conflict.
        let Some(fence) =
            (close..items.len()).find(|&i| line(i).is_some_and(|l| l.text == "---\n"))
        else {
            return Ok(Err(
                "the closing `---` fence is missing or in a conflict".into()
            ));
        };
        let f = line(fence).expect("fence line");
        let fence_vertex = f.v;
        // Every vertex that ever preceded the fence: its ancestors, through
        // deleted edges too. Lines inserted or deleted there were fields.
        let mut before = HashSet::new();
        {
            let t = view.txn.read();
            let ch = view.channel.read();
            let graph = t.graph(&*ch);
            let mut stack = vec![fence_vertex];
            while let Some(v) = stack.pop() {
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
                    if p.change.is_root() {
                        continue;
                    }
                    if before.insert(p) {
                        stack.push(p);
                    }
                }
            }
        }
        Ok(Ok(Self {
            start: first,
            open,
            root_conflict,
            close,
            fence,
            before_fence: before,
            fence_vertex,
            fence_start: f.start.0.as_u64(),
        }))
    }

    /// Whether the line at `(owner, pos)` sits (or sat) in the frontmatter.
    fn holds(&self, view: &View, owner: Hash, pos: u64) -> Result<bool> {
        let Some(v) = view.block(owner, pos)? else {
            return Ok(false);
        };
        if v == self.fence_vertex {
            return Ok(pos < self.fence_start);
        }
        Ok(self.before_fence.contains(&v))
    }
}

fn deltas(view: &View, hist: &History, frame: &Frame) -> Result<Vec<Delta>> {
    let mut out = Vec::with_capacity(hist.nodes.len());
    for n in &hist.nodes {
        let mut d = Delta::default();
        for (owner, pos, text) in &n.ins {
            if let Some(f) = parse(text) {
                if frame.holds(view, *owner, *pos)? {
                    d.ins.push(f);
                }
            } else if let Some((kind, _)) = parse_root(text) {
                if frame.holds(view, *owner, *pos)? {
                    d.root_ins.push(kind);
                }
            }
        }
        for (owner, pos, text) in &n.del {
            if let Some(f) = parse(text) {
                if frame.holds(view, *owner, *pos)? {
                    d.del.push(f);
                }
            } else if let Some((kind, _)) = parse_root(text) {
                if frame.holds(view, *owner, *pos)? {
                    d.root_del.push(kind);
                }
            }
        }
        out.push(d);
    }
    Ok(out)
}

/// Keys of a last-writer-wins group: the pair, or one other key.
type Group = Vec<String>;

struct Semantics<'a> {
    hist: &'a History,
    deltas: &'a [Delta],
    memo: HashMap<(usize, usize), Vec<Option<String>>>,
    groups: Vec<Group>,
}

impl Semantics<'_> {
    fn user(&self, i: usize) -> bool {
        !self.hist.nodes[i].runes
    }

    fn touches_group(&self, g: usize, i: usize) -> bool {
        self.user(i)
            && self.groups[g]
                .iter()
                .any(|k| self.deltas[i].sets(k).is_some())
    }

    /// The group's values over the nodes in `within` (all when `None`),
    /// excluding `skip`.
    fn resolve(
        &mut self,
        g: usize,
        within: Option<&Bits>,
        skip: Option<usize>,
    ) -> Vec<Option<String>> {
        let n = self.hist.nodes.len();
        let mut cands = Vec::new();
        for i in 0..n {
            if Some(i) == skip || within.is_some_and(|b| !bit(b, i)) {
                continue;
            }
            if self.touches_group(g, i) {
                cands.push(i);
            }
        }
        let frontier = frontier(self.hist, &cands);
        match self.hist.latest(&frontier) {
            None => vec![None; self.groups[g].len()],
            Some(w) => self.post(g, w),
        }
    }

    /// The group's values just after node `w`, as `w` saw them.
    fn post(&mut self, g: usize, w: usize) -> Vec<Option<String>> {
        if let Some(v) = self.memo.get(&(g, w)) {
            return v.clone();
        }
        let sets: Vec<Option<Option<String>>> = self.groups[g]
            .iter()
            .map(|k| self.deltas[w].sets(k))
            .collect();
        let out: Vec<Option<String>> = if sets.iter().all(Option::is_some) {
            sets.into_iter().map(|s| s.flatten()).collect()
        } else {
            let closure = self.hist.closure[w].clone();
            let before = self.resolve(g, Some(&closure), Some(w));
            sets.into_iter()
                .zip(before)
                .map(|(s, b)| match s {
                    Some(v) => v,
                    None => b,
                })
                .collect()
        };
        self.memo.insert((g, w), out.clone());
        out
    }
}

/// Maximal elements of `cands` (given in history order): scanned from the
/// latest, each one not reached by a later candidate is in the frontier.
fn frontier(hist: &History, cands: &[usize]) -> Vec<usize> {
    let words = hist.closure.first().map(Vec::len).unwrap_or(1);
    let mut covered = vec![0u64; words];
    let mut out = Vec::new();
    for &c in cands.iter().rev() {
        if bit(&covered, c) {
            continue;
        }
        out.push(c);
        for (w, x) in covered.iter_mut().zip(&hist.closure[c]) {
            *w |= x;
        }
    }
    out
}

/// The canonical field block, the latest input's timestamp, and whether a
/// resolution may be needed at all: two or more user changes to the fields
/// that neither depends on the other.
pub(crate) struct Desired {
    pub block: String,
    /// The kind by last writer wins (rn-52k), if any person set one.
    pub kind: Option<String>,
    pub ts: Option<jiff::Timestamp>,
    pub concurrent: bool,
}

fn desired(hist: &History, deltas: &[Delta]) -> Desired {
    let n = hist.nodes.len();
    let user: Vec<usize> = (0..n).filter(|&i| !hist.nodes[i].runes).collect();
    // Concurrent: two or more changes to the fields, people's or a field
    // resolution's, that neither depends on the other. A resolution that
    // depends on every person's field change before it settles them, so it
    // is counted too (otherwise a merged rune stays "concurrent" until a
    // person's field change supersedes every side).
    let field_changes: Vec<usize> = (0..n).filter(|&i| deltas[i].touches()).collect();
    let concurrent = frontier(hist, &field_changes).len() >= 2;
    let mut keys = BTreeSet::new();
    for &i in &user {
        for f in deltas[i].ins.iter().chain(&deltas[i].del) {
            if let Field::Single(k, _) = f {
                keys.insert(k.clone());
            }
        }
    }
    let mut groups: Vec<Group> = vec![
        vec!["status".into(), "assignee".into()],
        vec![KIND_KEY.into()],
    ];
    for k in keys {
        if k != "status" && k != "assignee" {
            groups.push(vec![k]);
        }
    }
    let mut sem = Semantics {
        hist,
        deltas,
        memo: HashMap::new(),
        groups: groups.clone(),
    };
    let mut values: HashMap<String, Option<String>> = HashMap::new();
    for (g, keys) in groups.iter().enumerate() {
        for (k, v) in keys.iter().zip(sem.resolve(g, None, None)) {
            values.insert(k.clone(), v);
        }
    }
    // The authority's drop of a dependency-cycle edge is a dep removal like
    // a person's (docs/merge-protocol.md, "Authority resolutions"); without
    // it the next field merge would add the edge back.
    let elem_sources: Vec<usize> = (0..n)
        .filter(|&i| {
            !hist.nodes[i].runes
                || super::build::parse_message(&hist.nodes[i].message)
                    .is_some_and(|(k, _)| k == super::domain::KIND)
        })
        .collect();
    let mut elems: HashMap<&str, Vec<String>> = HashMap::new();
    for key in ["labels", "dep", "relations"] {
        let mut v: Vec<String> = Vec::new();
        for &i in &elem_sources {
            let (add, rm) = deltas[i].elem_delta(key);
            v.retain(|x| !rm.contains(x));
            for x in add {
                if !v.contains(&x) {
                    v.push(x);
                }
            }
        }
        elems.insert(key, v);
    }
    let kind = values.remove(KIND_KEY).flatten();
    let mut out = String::new();
    let single = |out: &mut String, values: &mut HashMap<String, Option<String>>, k: &str| {
        if let Some(Some(raw)) = values.remove(k) {
            if raw.is_empty() {
                out.push_str(&format!("  {k}\n"));
            } else {
                out.push_str(&format!("  {k} {raw}\n"));
            }
        }
    };
    single(&mut out, &mut values, "status");
    single(&mut out, &mut values, "assignee");
    if !elems["labels"].is_empty() {
        out.push_str(&format!("  labels {}\n", elems["labels"].join(" ")));
    }
    single(&mut out, &mut values, "milestone");
    if !elems["relations"].is_empty() {
        out.push_str("  relations {\n");
        for r in &elems["relations"] {
            out.push_str(&format!("    {r}\n"));
        }
        out.push_str("  }\n");
    }
    for d in &elems["dep"] {
        out.push_str(&format!("  dep {d}\n"));
    }
    single(&mut out, &mut values, "archived");
    let mut rest: Vec<String> = values.keys().cloned().collect();
    rest.sort();
    for k in rest {
        single(&mut out, &mut values, &k);
    }
    Desired {
        block: out,
        kind,
        ts: user.iter().map(|&i| hist.nodes[i].ts).max(),
        concurrent,
    }
}

/// Build the field resolution for the file, if one is needed.
pub(crate) fn build(
    view: &View,
    file: &FileRef,
    hist: &History,
    items: &[Item],
) -> Result<Outcome> {
    let frame = match Frame::find(view, items)? {
        Ok(f) => f,
        // Not a rune (no frontmatter), and nothing to resolve.
        Err(_) if !items.iter().any(|it| matches!(it, Item::Begin(_))) => {
            return Ok(Outcome::Nothing)
        }
        Err(why) => return Ok(Outcome::Escalate(why)),
    };
    let line = |i: usize| items[i].line();
    // The root line joins the region only when it is drawn in a conflict
    // (review M4); otherwise the bytes are those of the field block alone.
    let root_mode = frame.root_conflict;
    let region_start = if root_mode {
        frame.start + 1
    } else {
        frame.open + 1
    };
    let mut region: Vec<&Item> = items[region_start..frame.close].iter().collect();
    let mut stray = 0;
    // Field lines a conflict renders after the closing brace belong to the
    // region too, wherever they land, if they sat in the frontmatter. So do
    // lines this resolver does not read (it escalates them below): left
    // out, a resolution was built around one and drew a conflict with it
    // (CLI full fuzz, review second pass).
    for it in &items[frame.close + 1..] {
        if let Item::Line(l) = it {
            if l.depth > 0 && !l.text.trim().is_empty() {
                let owner = view.ext(l.v.change)?;
                if let Some(owner) = owner {
                    if frame.holds(view, owner, l.start.0.as_u64())? {
                        region.push(it);
                        stray += 1;
                    }
                }
            }
        }
    }
    let conflicted = root_mode
        || region.iter().any(|it| !matches!(it, Item::Line(_)))
        || stray > 0
        || line(frame.close).is_some_and(|l| l.depth != 0);
    let deltas = deltas(view, hist, &frame)?;
    let want = desired(hist, &deltas);
    // Lines this resolver does not read (a KDL bare identifier, a
    // property, a comment, a child block): never deleted by a resolution.
    let unparsed: Vec<&str> = region
        .iter()
        .filter_map(|it| it.line())
        .map(|l| l.text.as_str())
        .filter(|t| parse(t).is_none() && !(root_mode && parse_root(t).is_some()))
        .collect();
    let current: String = region
        .iter()
        .filter_map(|it| it.line())
        .map(|l| l.text.as_str())
        .filter(|t| parse(t).is_some())
        .collect();
    if !conflicted && (!want.concurrent || current == want.block) {
        return Ok(Outcome::Nothing);
    }
    if let Some(l) = unparsed.first() {
        return Ok(Outcome::Escalate(format!(
            "the frontmatter line {:?} is not a field this resolver reads",
            l.trim_end()
        )));
    }
    for l in want.block.lines() {
        if parse(l).is_none() {
            return Ok(Outcome::Escalate(format!(
                "the merged field line {l:?} is not valid"
            )));
        }
    }
    let Some(ts) = want.ts else {
        return Ok(Outcome::Escalate(
            "no change by a person set these fields".into(),
        ));
    };
    // The root line: kept as it is, or (in a conflict) rebuilt from the
    // one id every side agrees on and the kind by last writer wins.
    let root_text = if root_mode {
        let roots: Vec<(String, String)> = region
            .iter()
            .filter_map(|it| it.line())
            .filter_map(|l| parse_root(&l.text))
            .collect();
        let ids: BTreeSet<&String> = roots.iter().map(|(_, id)| id).collect();
        let Some(id) = ids.first().copied() else {
            return Ok(Outcome::Escalate(
                "the root node line (kind and id) is in a conflict".into(),
            ));
        };
        if ids.len() > 1 {
            return Ok(Outcome::Escalate(format!(
                "the root node line is in a conflict between ids {}; an id is never merged",
                ids.iter()
                    .map(|i| format!("{i:?}"))
                    .collect::<Vec<_>>()
                    .join(" and ")
            )));
        }
        let kinds: BTreeSet<&String> = roots.iter().map(|(k, _)| k).collect();
        let kind = match &want.kind {
            Some(k) => k.clone(),
            None if kinds.len() == 1 => kinds.first().map(|k| k.to_string()).unwrap_or_default(),
            None => {
                return Ok(Outcome::Escalate(
                    "the root node line is in a conflict between kinds no change set".into(),
                ))
            }
        };
        // rn-52k tier 3: the merged kind must accept the merged status
        // (built-in states only, so every replica judges alike).
        let status = want
            .block
            .lines()
            .find_map(|l| l.strip_prefix("  status "))
            .map(|v| v.trim_matches('"').to_string());
        if let Some(status) = status {
            let (core, sub) = crate::state::split(&status);
            let judged = sub.is_some() && crate::state::CORE_STATES.contains(&core);
            let verdict = crate::state::StateConfig::default().validate(&kind, &status);
            if let (true, Err(e)) = (judged, verdict) {
                return Ok(Outcome::Escalate(format!(
                    "the merged status {status:?} is not a state of kind {kind:?}: {e}"
                )));
            }
        }
        format!("{kind} \"{id}\" {{\n")
    } else {
        line(frame.open).map(|l| l.text.clone()).unwrap_or_default()
    };
    // Delete every alive vertex in the region.
    let mut ranges: Vec<(Vertex<ChangeId>, Vertex<ChangeId>)> = Vec::new();
    for l in region.iter().filter_map(|it| it.line()) {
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
                {
                    continue;
                }
                // Rule 1: parent edges already deleted are skipped (their
                // presence depends on apply order).
                if edge.flag().contains(EdgeFlags::DELETED) {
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
    let (o, c): (&Line, &Line) = (
        line(if root_mode { frame.start } else { frame.open }).expect("open"),
        line(frame.close).expect("close"),
    );
    let up = view.ext_pos(Position {
        change: o.v.change,
        pos: o.end,
    })?;
    let down = view.ext_pos(Position {
        change: c.v.change,
        pos: c.start,
    })?;
    let mut contents = vec![0u8];
    let start = cp(contents.len() as u64);
    if root_mode {
        contents.extend_from_slice(root_text.as_bytes());
    }
    contents.extend_from_slice(want.block.as_bytes());
    let end = cp(contents.len() as u64);
    contents.push(0);
    let nv = Atom::NewVertex(NewVertex {
        up_context: vec![up],
        down_context: vec![down],
        flag: EdgeFlags::BLOCK,
        start,
        end,
        inode: file.inode,
    });
    let local = Local {
        path: file.added_path.clone(),
        line: 0,
    };
    let hunks = if edges.is_empty() {
        vec![Hunk::Edit {
            change: nv,
            local,
            encoding: file.encoding.clone(),
        }]
    } else {
        vec![Hunk::Replacement {
            change: Atom::EdgeMap(EdgeMap {
                edges,
                inode: file.inode,
            }),
            replacement: nv,
            local,
            encoding: file.encoding.clone(),
        }]
    };
    let (deps, _graph_extra) = e!(
        "dependencies",
        pc::change::dependencies(&*view.txn.read(), &*view.channel.read(), hunks.iter())
    )?;
    // Rule 2: extra_known is every change touching the file that is not a
    // dependency, never what the graph suggests.
    let extra: Vec<Hash> = hist
        .nodes
        .iter()
        .map(|n| n.hash)
        .filter(|h| !deps.contains(h))
        .collect();
    let built: Built = build::resolution(KIND, ts, deps, extra, hunks, contents)?;
    Ok(Outcome::built(built, Some(root_text + &want.block)))
}
