//! References between runes (rn-eg2, rn-7up): the typed relation kinds,
//! where a reference resolves, and rewriting references when a rune's id
//! changes.
//!
//! A reference is a frontmatter `dep`, `milestone` or relation target. A
//! bare id (`rn-abc12`) names a rune of the same store, in any project, and
//! is checked when written; `store:id` names a rune of another store and is
//! free text that nothing checks (the store is the access boundary).

use crate::config::Store;
use crate::{index, layout, write_atomic, Error, Result};
use std::path::PathBuf;

/// The relation kinds a `relations { ... }` block may hold, each with the
/// name of its incoming side (what the target's `show` lists). The list is
/// fixed: an unknown kind is rejected where a relation is written.
pub const RELATION_KINDS: &[(&str, &str)] = &[
    ("blocks", "blocked-by"),
    ("supersedes", "superseded-by"),
    ("informs", "informed-by"),
    ("relates", "relates"),
];

/// Accepted on input for a kind of [`RELATION_KINDS`] and written as that
/// kind; stores written before the list was fixed hold `related`.
const RELATION_ALIASES: &[(&str, &str)] = &[("related", "relates")];

/// The kind a relation is written as: aliases map to their kind, anything
/// else is returned unchanged (and [`check_relation_kind`] rejects it).
pub fn normalize_relation_kind(kind: &str) -> &str {
    RELATION_ALIASES
        .iter()
        .find(|(alias, _)| *alias == kind)
        .map(|(_, k)| *k)
        .unwrap_or(kind)
}

/// The incoming name of a reference kind: a relation's (`superseded-by`
/// ...), `required-by` for a `dep`, `contains` for a `milestone`.
pub fn incoming_name(kind: &str) -> Option<&'static str> {
    let kind = normalize_relation_kind(kind);
    match kind {
        "dep" => Some("required-by"),
        "milestone" => Some("contains"),
        _ => RELATION_KINDS
            .iter()
            .find(|(k, _)| *k == kind)
            .map(|(_, incoming)| *incoming),
    }
}

/// `Ok` for a relation kind of [`RELATION_KINDS`].
pub fn check_relation_kind(kind: &str) -> Result<()> {
    if RELATION_KINDS.iter().any(|(k, _)| *k == kind) {
        return Ok(());
    }
    let known: Vec<&str> = RELATION_KINDS.iter().map(|(k, _)| *k).collect();
    Err(Error::new(format!(
        "unknown relation kind '{kind}' (known: {})",
        known.join(", ")
    )))
}

/// Whether `target` names a rune of another store (`store:id`): free text,
/// never checked or rewritten.
pub fn is_foreign(target: &str) -> bool {
    target.contains(':')
}

/// `Ok` when `target` is a reference the store can hold: another store's
/// `store:id`, or an id that resolves in this store (any project). `what`
/// names the field for the error.
pub fn check_target(store: &Store, what: &str, target: &str) -> Result<()> {
    if is_foreign(target) {
        return Ok(());
    }
    if crate::model::parse_full_id(target).is_err() {
        return Err(Error::new(format!(
            "{what} '{target}' is not a rune id (<project>-<id>, or <store>:<project>-<id> for another store)"
        )));
    }
    let found = match index::lookup_path(store, target)?
        .filter(|rel| layout::path_matches(rel, target) && store.path.join(rel).is_file())
    {
        Some(rel) => Some(rel),
        None => {
            let paths = layout::resolve(&store.path, target)?;
            if paths.len() > 1 {
                return Err(Error::new(format!(
                    "{what} '{target}': ambiguous id held by {}; reconcile the IDs before adding a reference",
                    paths.iter().map(|p| p.display().to_string()).collect::<Vec<_>>().join(", ")
                )));
            }
            paths.into_iter().next()
        }
    };
    if let Some(rel) = found {
        // A deleted rune's tombstone keeps its id taken, but nothing new may
        // point at it (rn-zzo).
        if crate::model::parse_doc(&store.path.join(&rel)).is_ok_and(|d| d.deleted) {
            return Err(Error::new(format!(
                "{what} '{target}': that rune was deleted"
            )));
        }
        return Ok(());
    }
    Err(Error::new(format!(
        "{what} '{target}': no rune with that id in store '{}' (a rune of another store is written <store>:<id>)",
        store.name
    )))
}

/// Rewrite every reference to `old_id` in the frontmatter of the store's
/// other runes (`dep`, `milestone`, relation targets) to `new_ref`: the new
/// id, or `store:id` when the rune left the store. Bodies are not touched.
///
/// Candidates come from the index ([`index::referrers`]); each file is
/// re-read and only lines that name `old_id` exactly change, so the rest of
/// the file keeps its bytes. Writes the files; recording them is the
/// caller's (`move` records them in the move's change). Returns the
/// store-relative paths it changed, sorted.
pub fn rewrite(store: &Store, old_id: &str, new_ref: &str) -> Result<Vec<PathBuf>> {
    let mut paths: Vec<String> = index::referrers(store, old_id)?
        .into_iter()
        .map(|r| r.path)
        .collect();
    paths.sort();
    paths.dedup();
    let mut changed = Vec::new();
    for rel in paths {
        let path = store.path.join(&rel);
        let Ok(text) = std::fs::read_to_string(&path) else {
            continue;
        };
        if let Some(updated) = rewrite_text(&text, old_id, new_ref) {
            write_atomic(&path, updated)?;
            changed.push(PathBuf::from(rel));
        }
    }
    Ok(changed)
}

/// `text` with the frontmatter references to `old_id` replaced, or `None`
/// when it has none. Only reference lines inside the frontmatter are
/// considered: `dep`, `deps`, `milestone`, and the lines of a `relations`
/// block; a value matches when it is exactly `"old_id"`.
pub fn rewrite_text(text: &str, old_id: &str, new_ref: &str) -> Option<String> {
    let quoted_old = format!("\"{old_id}\"");
    let quoted_new = format!("\"{new_ref}\"");
    let mut out = String::with_capacity(text.len() + 16);
    let mut fences = 0;
    let mut in_relations = false;
    let mut changed = false;
    for line in text.split_inclusive('\n') {
        let trimmed = line.trim();
        if fences < 2 && trimmed == "---" {
            fences += 1;
            out.push_str(line);
            continue;
        }
        let in_frontmatter = fences == 1;
        let is_ref = in_frontmatter
            && (in_relations
                || trimmed.starts_with("dep ")
                || trimmed.starts_with("deps ")
                || trimmed.starts_with("milestone "));
        if in_frontmatter && trimmed == "relations {" {
            in_relations = true;
        } else if in_relations && trimmed == "}" {
            in_relations = false;
        }
        if is_ref && line.contains(&quoted_old) {
            out.push_str(&line.replace(&quoted_old, &quoted_new));
            changed = true;
        } else {
            out.push_str(line);
        }
    }
    changed.then_some(out)
}

/// A rune's own text when the rune is given a new id: every whole-token
/// occurrence of `old_id` (its frontmatter node, its references, mentions
/// in its body) becomes `new_id`. An occurrence counts when the characters
/// around it cannot be part of an id, so `rn-abc` is not found inside
/// `rn-abcd` or `xrn-abc`. Other runes' references to it are
/// [`rewrite_text`]'s. `None` when nothing changed. Used for the jj
/// migration's duplicate ids (rn-uf6); with the ids swapped it undoes
/// itself when `new_id` did not occur before.
pub fn reid_text(text: &str, old_id: &str, new_id: &str) -> Option<String> {
    fn id_char(c: char) -> bool {
        c.is_ascii_alphanumeric() || c == '-' || c == '_'
    }
    if old_id.is_empty() || !text.contains(old_id) {
        return None;
    }
    let mut out = String::with_capacity(text.len() + 8);
    let mut changed = false;
    let mut rest = text;
    let mut prev: Option<char> = None;
    while !rest.is_empty() {
        if rest.starts_with(old_id)
            && !prev.is_some_and(id_char)
            && !rest[old_id.len()..].chars().next().is_some_and(id_char)
        {
            out.push_str(new_id);
            prev = old_id.chars().last();
            rest = &rest[old_id.len()..];
            changed = true;
        } else {
            let c = rest.chars().next().expect("not empty");
            out.push(c);
            prev = Some(c);
            rest = &rest[c.len_utf8()..];
        }
    }
    changed.then_some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    const DOC: &str = "---\ntask \"rn-aaaaa\" {\n  status \"todo\"\n  milestone \"rn-old11\"\n  relations {\n    supersedes \"rn-old11\"\n    informs \"rn-other\"\n  }\n  dep \"rn-old11\"\n  deps \"rn-x\" \"rn-old11\"\n  notes \"rn-old11\"\n}\n---\n\n# T\n\nSee \"rn-old11\" and dep \"rn-old11\".\n";

    #[test]
    fn rewrite_text_touches_reference_lines_only() {
        let out = rewrite_text(DOC, "rn-old11", "ops-new22").unwrap();
        assert_eq!(out.matches("\"ops-new22\"").count(), 4, "{out}");
        // A custom field and the body keep the old id.
        assert!(out.contains("notes \"rn-old11\""));
        assert!(out.contains("See \"rn-old11\" and dep \"rn-old11\"."));
        assert!(out.contains("informs \"rn-other\""));
        assert!(out.contains("deps \"rn-x\" \"ops-new22\""));
    }

    #[test]
    fn reid_text_renames_whole_tokens_only() {
        let rw =
            |t: &str, from: &str, to: &str| reid_text(t, from, to).unwrap_or_else(|| t.to_string());
        assert_eq!(
            rw("dep \"rn-abc\"\n", "rn-abc", "rn-xyzzy"),
            "dep \"rn-xyzzy\"\n"
        );
        assert_eq!(
            rw("rn-abc, rn-abcd, xrn-abc", "rn-abc", "rn-q"),
            "rn-q, rn-abcd, xrn-abc"
        );
        assert_eq!(rw("see rn-abc.", "rn-abc", "rn-q"), "see rn-q.");
        assert_eq!(rw("rn-abc_x", "rn-abc", "rn-q"), "rn-abc_x");
        assert_eq!(
            rw("überrn-abc é rn-abc", "rn-abc", "rn-q"),
            "überrn-abc é rn-q"
        );
        assert!(reid_text("", "rn-abc", "rn-q").is_none());
        let doc = "---\ntask \"rn-abc\" {\n}\n---\n\nI am rn-abc\n";
        let there = reid_text(doc, "rn-abc", "rn-new01").unwrap();
        assert_eq!(reid_text(&there, "rn-new01", "rn-abc").unwrap(), doc);
    }

    #[test]
    fn rewrite_text_ignores_prefixes_and_absent_ids() {
        assert!(rewrite_text(DOC, "rn-old1", "x-y").is_none());
        assert!(rewrite_text(DOC, "rn-zzzzz", "x-y").is_none());
    }

    #[test]
    fn relation_kinds_are_fixed() {
        for (kind, _) in RELATION_KINDS {
            assert!(check_relation_kind(kind).is_ok());
        }
        let err = check_relation_kind("parent-of").unwrap_err().to_string();
        assert!(err.contains("unknown relation kind 'parent-of'"), "{err}");
        assert_eq!(normalize_relation_kind("related"), "relates");
        assert_eq!(incoming_name("related"), Some("relates"));
        assert_eq!(incoming_name("supersedes"), Some("superseded-by"));
        assert_eq!(incoming_name("dep"), Some("required-by"));
        assert_eq!(incoming_name("nope"), None);
    }
}
