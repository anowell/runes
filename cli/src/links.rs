//! References between runes as the CLI checks, shows and rewrites them
//! (rn-eg2): `dep`, `milestone` and typed relations, outgoing and incoming.

use runes_core::cache;
use runes_core::config::Store;
use runes_core::model::RuneDoc;
use runes_core::refs;
use runes_core::{Error, Result};

/// Check the references `after` adds over `before` (all of them for a new
/// rune): relation kinds must be known, and bare targets must be runes of
/// `store` (any project). References `before` already held are left alone,
/// so a rune whose old target was deleted can still be edited.
pub fn check_added(store: &Store, before: Option<&RuneDoc>, after: &RuneDoc) -> Result<()> {
    let own = |what: &str, target: &str| -> Result<()> {
        if !after.id.is_empty() && target == after.id {
            return Err(Error::new(format!(
                "{what} '{target}': a rune cannot point at itself"
            )));
        }
        Ok(())
    };
    for (kind, target) in &after.relations {
        let known =
            before.is_some_and(|b| b.relations.iter().any(|(k, t)| k == kind && t == target));
        if known {
            continue;
        }
        refs::check_relation_kind(kind)?;
        own(&format!("relation {kind}"), target)?;
        refs::check_target(store, &format!("relation {kind}"), target)?;
    }
    for dep in &after.deps {
        if before.is_some_and(|b| b.deps.contains(dep)) {
            continue;
        }
        own("dep", dep)?;
        refs::check_target(store, "dep", dep)?;
        if let Some(chain) = dep_chain(store, dep, &after.id) {
            return Err(Error::new(format!(
                "dep '{dep}' would make a cycle ({} -> {}), and no rune in a cycle is ever ready; \
                 remove one of those deps instead (`runes edit <id> --remove-dep <dep>`)",
                after.id,
                chain.join(" -> ")
            )));
        }
    }
    if let Some(milestone) = &after.milestone {
        if before.and_then(|b| b.milestone.as_ref()) != Some(milestone) {
            own("milestone", milestone)?;
            refs::check_target(store, "milestone", milestone)?;
        }
    }
    Ok(())
}

/// The chain of deps leading from `from` to `to` in this store, read from
/// the rune files (the dep cycle check). `None` when there is none; gives up
/// after 10,000 runes.
fn dep_chain(store: &Store, from: &str, to: &str) -> Option<Vec<String>> {
    if to.is_empty() || refs::is_foreign(from) {
        return None;
    }
    let mut seen = std::collections::HashSet::new();
    let mut queue = std::collections::VecDeque::from([vec![from.to_string()]]);
    while let Some(chain) = queue.pop_front() {
        let id = chain.last().expect("chains are never empty").clone();
        if seen.len() > 10_000 || !seen.insert(id.clone()) {
            continue;
        }
        let Some(rel) = cache::lookup_path(store, &id).ok().flatten() else {
            continue;
        };
        let Ok(doc) = runes_core::model::parse_doc(&store.path.join(rel)) else {
            continue;
        };
        for dep in doc.deps.iter().filter(|d| !refs::is_foreign(d)) {
            let mut next = chain.clone();
            next.push(dep.clone());
            if dep == to {
                return Some(next);
            }
            queue.push_back(next);
        }
    }
    None
}

/// References as written: relation aliases (`related`) become their kind,
/// and a target qualified with this store's own name (`proj:rn-abc`) is
/// written bare, so it resolves, shows and follows moves like any other.
pub fn normalize_refs(store: &Store, doc: &mut RuneDoc) {
    let own = format!("{}:", store.name);
    let bare = |target: &mut String| {
        if let Some(id) = target.strip_prefix(&own) {
            *target = id.to_string();
        }
    };
    for (kind, target) in doc.relations.iter_mut() {
        *kind = refs::normalize_relation_kind(kind).to_string();
        bare(target);
    }
    doc.deps.iter_mut().for_each(bare);
    if let Some(milestone) = doc.milestone.as_mut() {
        bare(milestone);
    }
    let mut seen = Vec::new();
    doc.relations.retain(|r| {
        let fresh = !seen.contains(r);
        seen.push(r.clone());
        fresh
    });
    let mut seen = Vec::new();
    doc.deps.retain(|d| {
        let fresh = !seen.contains(d);
        seen.push(d.clone());
        fresh
    });
}

pub use runes_core::view::{incoming, target_deleted, target_status};

/// `show`'s trailer for incoming references: one `<name>:` block per kind,
/// each entry `  <id> (<status>)`.
pub fn print_incoming(store: &Store, incoming: &[(String, String)]) {
    let mut kinds: Vec<&str> = incoming.iter().map(|(k, _)| k.as_str()).collect();
    kinds.dedup();
    for kind in kinds {
        println!("{kind}:");
        for (_, id) in incoming.iter().filter(|(k, _)| k == kind) {
            let status = target_status(store, id).unwrap_or_else(|| "unknown".into());
            let deleted = if target_deleted(store, id) {
                ", deleted"
            } else {
                ""
            };
            println!("  {id} ({status}{deleted})");
        }
    }
}

/// The headers [`print_incoming`] can print, for stripping `show`'s
/// trailers back out of a round-tripped doc.
pub fn is_incoming_header(line: &str) -> bool {
    let Some(name) = line.strip_suffix(':') else {
        return false;
    };
    matches!(name, "required-by" | "contains")
        || refs::RELATION_KINDS
            .iter()
            .any(|(_, incoming)| *incoming == name)
}
