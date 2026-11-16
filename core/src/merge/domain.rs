//! Authority domain validation preserves dependency edges and reports cycles
//! and missing same-store targets, including after a clean textual merge.

use super::fields::{self, Field};
use crate::engine::Engine;
use crate::Result;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

mod cache;

struct Decl {
    id: String,
    refs: Vec<(String, String)>,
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
    let mut refs = Vec::new();
    let mut deleted = false;
    for l in lines {
        if l == "}" || l.starts_with(">>>>>>>") {
            break;
        }
        match fields::parse(l) {
            Some(Field::Elems("dep", v)) => refs.extend(
                v.into_iter()
                    .map(|d| d.trim_matches('"').to_string())
                    .filter(|d| !crate::refs::is_foreign(d))
                    .map(|d| ("dep".into(), d)),
            ),
            Some(Field::Single(k, v)) if k == "milestone" => {
                if let Some(target) = v.strip_prefix('"').and_then(|v| v.strip_suffix('"')) {
                    if !crate::refs::is_foreign(target) {
                        refs.push((k, target.into()));
                    }
                }
            }
            Some(Field::Single(k, v)) if k == "deleted" && v == "#true" => deleted = true,
            _ => {}
        }
    }
    Some(Decl { id, refs, deleted })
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

/// A missing or deleted same-store target of a structural reference.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct MissingReference {
    pub id: String,
    pub kind: String,
    pub target: String,
}

#[derive(Default)]
pub(crate) struct Found {
    pub cycles: Vec<(String, String)>,
    pub dangling: Vec<(String, String)>,
    pub missing_references: Vec<MissingReference>,
}

fn parent(path: &Path) -> Option<String> {
    let mut dir = path.parent()?;
    if path.file_name()? == crate::layout::MILESTONE_FILE {
        dir = dir.parent()?;
    }
    crate::layout::path_id(&dir.join(crate::layout::MILESTONE_FILE))
}

pub(crate) fn check(engine: &Engine, paths: &[PathBuf]) -> Result<Found> {
    cache::check(engine, paths)
}

pub(crate) fn standing(engine: &Engine) -> Result<Found> {
    check(engine, &[])
}

pub(crate) fn reads() -> usize {
    cache::reads()
}

pub(crate) fn checks() -> usize {
    cache::checks()
}
