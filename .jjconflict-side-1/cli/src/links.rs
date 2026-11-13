//! References between runes as the CLI checks, shows and rewrites them
//! (rn-eg2): `dep`, `milestone` and typed relations, outgoing and incoming.

use runes_core::cache;
use runes_core::config::Store;
use runes_core::model::RuneDoc;
use runes_core::refs;
use runes_core::Result;
use serde_json::{json, Value};

/// Check the references `after` adds over `before` (all of them for a new
/// rune): relation kinds must be known, and bare targets must be runes of
/// `store` (any project). References `before` already held are left alone,
/// so a rune whose old target was deleted can still be edited.
pub fn check_added(store: &Store, before: Option<&RuneDoc>, after: &RuneDoc) -> Result<()> {
    for (kind, target) in &after.relations {
        let known =
            before.is_some_and(|b| b.relations.iter().any(|(k, t)| k == kind && t == target));
        if known {
            continue;
        }
        refs::check_relation_kind(kind)?;
        refs::check_target(store, &format!("relation {kind}"), target)?;
    }
    for dep in &after.deps {
        if before.is_some_and(|b| b.deps.contains(dep)) {
            continue;
        }
        refs::check_target(store, "dep", dep)?;
    }
    if let Some(milestone) = &after.milestone {
        if before.and_then(|b| b.milestone.as_ref()) != Some(milestone) {
            refs::check_target(store, "milestone", milestone)?;
        }
    }
    Ok(())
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

/// The current status of a referenced rune, when it is in this store.
fn target_status(store: &Store, id: &str) -> Option<String> {
    if refs::is_foreign(id) {
        return None;
    }
    cache::lookup_status(store, id).ok().flatten()
}

/// One reference as JSON: `{kind, id, status}` (status null when the
/// target is unknown or in another store).
fn reference(store: &Store, kind: &str, id: &str) -> Value {
    json!({
        "kind": kind,
        "id": id,
        "status": target_status(store, id).map(|s| crate::output::status(&s)),
    })
}

/// The outgoing references of `doc`: deps, then the milestone, then
/// relations, as JSON.
pub fn outgoing_json(store: &Store, doc: &RuneDoc) -> (Value, Value) {
    let deps: Vec<Value> = doc
        .deps
        .iter()
        .map(|id| {
            json!({
                "id": id,
                "status": target_status(store, id).map(|s| crate::output::status(&s)),
            })
        })
        .collect();
    let relations: Vec<Value> = doc
        .relations
        .iter()
        .map(|(kind, id)| reference(store, kind, id))
        .collect();
    (Value::Array(deps), Value::Array(relations))
}

/// What points at `id` from the store's other runes, as `(incoming name,
/// referrer id)`: `required-by` (a dep), `contains` (a milestone),
/// `superseded-by`, `informed-by`, `blocked-by`, `relates` ...
pub fn incoming(store: &Store, id: &str) -> Result<Vec<(String, String)>> {
    let mut out: Vec<(String, String)> = cache::referrers(store, id)?
        .into_iter()
        .filter(|r| r.id != id)
        .map(|r| {
            let name = refs::incoming_name(&r.kind)
                .map(str::to_string)
                .unwrap_or_else(|| format!("{}-of", r.kind));
            (name, r.id)
        })
        .collect();
    out.sort();
    out.dedup();
    Ok(out)
}

pub fn incoming_json(store: &Store, incoming: &[(String, String)]) -> Value {
    Value::Array(
        incoming
            .iter()
            .map(|(kind, id)| reference(store, kind, id))
            .collect(),
    )
}

/// `show`'s trailer for incoming references: one `<name>:` block per kind,
/// each entry `  <id> (<status>)`.
pub fn print_incoming(store: &Store, incoming: &[(String, String)]) {
    let mut kinds: Vec<&str> = incoming.iter().map(|(k, _)| k.as_str()).collect();
    kinds.dedup();
    for kind in kinds {
        println!("{kind}:");
        for (_, id) in incoming.iter().filter(|(k, _)| k == kind) {
            let status = target_status(store, id).unwrap_or_else(|| "unknown".into());
            println!("  {id} ({status})");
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
