//! Authority domain validation preserves dependency edges and reports cycles
//! and missing same-store targets, including after a clean textual merge.

use super::fields::{self, Field};
use crate::engine::Engine;
use crate::Result;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

struct Decl {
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
    fields::parse_root(lines.next()?)?;
    let mut deps = Vec::new();
    let mut deleted = false;
    for l in lines {
        if l == "}" || l.starts_with(">>>>>>>") {
            break;
        }
        match fields::parse(l) {
            Some(Field::Elems("dep", v)) => deps.extend(
                v.into_iter()
                    .map(|d| d.trim_matches('"').to_string())
                    .filter(|d| !crate::refs::is_foreign(d)),
            ),
            Some(Field::Single(k, v)) if k == "deleted" && v == "#true" => deleted = true,
            _ => {}
        }
    }
    Some(Decl { deps, deleted })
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

#[derive(Default)]
pub(crate) struct Found {
    pub cycles: Vec<(String, String)>,
    pub dangling: Vec<(String, String)>,
}

pub(crate) fn check(engine: &Engine, paths: &[PathBuf]) -> Result<Found> {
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
    found.cycles = cycle_edges(&graph);
    Ok(found)
}

#[derive(Default)]
struct Checkpoint {
    changes: u64,
    state: String,
    pending: BTreeSet<String>,
}

pub(crate) fn standing(engine: &Engine) -> Result<Found> {
    let path = engine
        .root()
        .join(crate::engine::DOT_DIR)
        .join("runes-domain.json");
    let previous = std::fs::read(&path).ok();
    let mut saved = previous
        .as_deref()
        .and_then(|bytes| {
            let v: serde_json::Value = serde_json::from_slice(bytes).ok()?;
            Some(Checkpoint {
                changes: v.get("changes")?.as_u64()?,
                state: v.get("state")?.as_str()?.to_string(),
                pending: serde_json::from_value(v.get("pending")?.clone()).ok()?,
            })
        })
        .unwrap_or_default();
    if saved.changes > 0 && !engine.has_state_at(&saved.state, saved.changes - 1)? {
        saved = Checkpoint::default();
    }
    let feed = engine.changes_since(saved.changes)?;
    let keys: BTreeSet<_> = feed.changes.iter().flat_map(|c| &c.files).collect();
    let mut paths = BTreeSet::new();
    for key in keys {
        if let Some(path) = engine.path_of_key(key)? {
            paths.insert(PathBuf::from(path));
        }
    }
    for id in saved.pending {
        paths.extend(crate::layout::resolve(engine.root(), &id)?);
    }
    let found = check(engine, &paths.into_iter().collect::<Vec<_>>())?;
    let saved = Checkpoint {
        changes: feed.position.changes,
        state: feed.position.state,
        pending: found
            .dangling
            .iter()
            .chain(&found.cycles)
            .map(|(id, _)| id.clone())
            .collect(),
    };
    let encoded = serde_json::json!({"changes": saved.changes, "state": saved.state, "pending": saved.pending}).to_string();
    if previous.as_deref() != Some(encoded.as_bytes()) {
        crate::write_atomic(&path, encoded)?;
    }
    Ok(found)
}
