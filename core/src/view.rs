//! How runes are shown to programs: the JSON shapes of `runes … --json`
//! (schema 1, rn-eg2), built here once so the CLI and an embedder (a hub)
//! give identical JSON. `docs/schema.md`, "JSON output", is the contract;
//! `cli/tests/docs.rs` and `cli/tests/json_ux.rs` hold the code to it.
//!
//! Every builder takes what it shows (an index row, a parsed rune, a change
//! with its attribution) and returns a `serde_json::Value`; none prints.
//! [`Paths::Absolute`] adds `path` (the file's absolute path on this
//! machine), as the CLI shows it; a server that must not reveal its layout
//! passes [`Paths::Omit`], which leaves `path` out and keeps `relPath`.

use crate::authorship::{self, Attribution};
use crate::config::Store;
use crate::engine::{self, ChangeHash, Engine, Invalid, KnownKeys, Verdict};
use crate::index::{self, CacheRow, Index};
use crate::model::{self, RuneDoc};
use crate::refs;
use crate::Result;
use serde_json::{json, Map, Value};
use std::path::{Path, PathBuf};

/// The version of every JSON shape.
pub const SCHEMA: u64 = 1;

/// Whether shapes carry `path`, the absolute path of the file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Paths {
    Absolute,
    Omit,
}

/// A status as `{state, substate}` (`wip:review` → `{"wip", "review"}`).
pub fn status(status: &str) -> Value {
    match status.split_once(':') {
        Some((state, sub)) => json!({ "state": state, "substate": sub }),
        None => json!({ "state": status, "substate": null }),
    }
}

/// An epoch second as RFC 3339 UTC, or null.
pub fn time(epoch_secs: Option<i64>) -> Value {
    epoch_secs
        .and_then(|s| jiff::Timestamp::from_second(s).ok())
        .map(|ts| Value::String(ts.strftime("%Y-%m-%dT%H:%M:%SZ").to_string()))
        .unwrap_or(Value::Null)
}

/// What a conflicted row is: null, `markers`, `unparsable` or `fragment`.
pub fn conflict(code: i64) -> Value {
    match code {
        0 => Value::Null,
        1 => json!("markers"),
        3 => json!("fragment"),
        _ => json!("unparsable"),
    }
}

/// The `RuneSummary` of an index row: what `list` and `search` items are,
/// and what `show` starts from.
pub fn summary(store: &Store, row: &CacheRow, paths: Paths) -> Value {
    // An unparsable file has no status of its own.
    let status_value = if row.conflict >= 2 {
        Value::Null
    } else {
        status(&row.status)
    };
    let mut out = Map::new();
    let mut put = |k: &str, v: Value| {
        out.insert(k.to_string(), v);
    };
    put("id", json!(row.id));
    put(
        "kind",
        if row.kind.is_empty() {
            Value::Null
        } else {
            json!(row.kind)
        },
    );
    put("status", status_value);
    put("title", json!(row.title));
    put(
        "assignee",
        json!(if row.assignee.is_empty() {
            None
        } else {
            Some(&row.assignee)
        }),
    );
    put("labels", json!(row.labels));
    put("store", json!(store.name));
    put("project", json!(row.project));
    if paths == Paths::Absolute {
        put(
            "path",
            json!(store.path.join(&row.path).display().to_string()),
        );
    }
    put("relPath", json!(row.path));
    put("created", time(row.created));
    put("updated", time(row.updated));
    put("draft", json!(row.draft));
    put("modified", json!(row.modified));
    put("archived", json!(row.archived));
    put("deleted", json!(row.deleted));
    put("blocked", json!(row.blocked));
    put("conflict", conflict(row.conflict));
    Value::Object(out)
}

/// `authors` of a change: the attributed person `{name, email}`, then
/// `{name, role: "agent"}` when an agent acted for them.
pub fn authors(who: &Attribution) -> Value {
    let mut out = vec![json!({ "name": who.name, "email": who.email })];
    if let Some(agent) = &who.agent {
        out.push(json!({ "name": agent, "role": "agent" }));
    }
    Value::Array(out)
}

/// What a change's signature shows, as `log` and `show` report it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verification {
    Unsigned,
    /// Signed by the first author's key, which the trusted keys give to
    /// `person`.
    Signed {
        person: String,
    },
    Invalid(String),
    /// Runes' own change (fixed content, or a genuine resolution).
    Bookkeeping,
    /// The change file is missing or does not match its hash: the change is
    /// not trusted until a pull fetches it again (e2e finding H4).
    Unreadable(String),
}

impl Verification {
    /// The verification of a verdict ([`Engine::verify`]). A verdict that
    /// says the file itself is bad (`Tampered`, or no verdict at all) is
    /// `Unreadable` only when the caller has found the file damaged;
    /// otherwise it shows as `Invalid`.
    pub fn of(verdict: Result<Verdict>) -> Self {
        match verdict {
            Ok(Verdict::Unsigned) => Self::Unsigned,
            Ok(Verdict::Bookkeeping) => Self::Bookkeeping,
            Ok(Verdict::Signed { person, .. }) => Self::Signed { person },
            Ok(Verdict::Invalid(why)) => Self::Invalid(why.to_string()),
            Err(e) => Self::Invalid(format!("unreadable: {e}")),
        }
    }

    /// Whether `verdict` puts the change file itself in doubt (a damaged
    /// file, or a damaged signature section): worth a check of the file.
    pub fn in_doubt(verdict: &Result<Verdict>) -> bool {
        match verdict {
            Err(_) | Ok(Verdict::Invalid(Invalid::Tampered)) => true,
            Ok(Verdict::Invalid(Invalid::Malformed(why))) => why.starts_with("change file"),
            _ => false,
        }
    }

    /// Verify change `hash` of `engine` against `known`, without repairing
    /// anything: a change whose file is in doubt ([`Self::in_doubt`]: cut,
    /// damaged, or not matching its hash) is `Unreadable`. (The CLI also
    /// mends a damaged signature section first; see
    /// [`crate::authorship::trust::Trust::verify_mending`].)
    pub fn check(engine: &Engine, hash: ChangeHash, known: &KnownKeys) -> Self {
        let verdict = engine.verify(hash, known);
        if Self::in_doubt(&verdict) {
            let why = match &verdict {
                Err(e) => e.to_string(),
                Ok(Verdict::Invalid(why)) => why.to_string(),
                Ok(_) => String::new(),
            };
            return Self::Unreadable(format!(
                "{why}; `runes pull` fetches it again from a replica that has it"
            ));
        }
        Self::of(verdict)
    }

    /// What follows the author in text output: nothing for an unsigned
    /// change, so only a signed one reads as verified.
    pub fn marker(&self) -> &'static str {
        match self {
            Self::Signed { .. } => " (signed)",
            Self::Invalid(_) => " (invalid signature)",
            Self::Unreadable(_) => " (change file unreadable)",
            Self::Unsigned | Self::Bookkeeping => "",
        }
    }

    /// `verification`: `{state}`, one of `signed` (with `person`),
    /// `unsigned`, `invalid` (with `reason`), `unreadable` (with
    /// `reason`), `bookkeeping`.
    pub fn json(&self) -> Value {
        match self {
            Self::Unsigned => json!({"state": "unsigned"}),
            Self::Bookkeeping => json!({"state": "bookkeeping"}),
            Self::Signed { person } => json!({"state": "signed", "person": person}),
            Self::Invalid(why) => json!({"state": "invalid", "reason": why}),
            Self::Unreadable(why) => json!({"state": "unreadable", "reason": why}),
        }
    }
}

/// A change as `show` names it (`createdBy`, `updatedBy`): `{revision,
/// time, authors, verification}`.
pub fn change(
    revision: &str,
    timestamp: i64,
    who: &Attribution,
    verification: &Verification,
) -> Value {
    json!({
        "revision": revision,
        "time": time(Some(timestamp)),
        "authors": authors(who),
        "verification": verification.json(),
    })
}

/// A `log` item: [`change`] + `message` (trailing whitespace trimmed) and
/// `runes` (the ids of the runes it touched).
pub fn log_entry(
    revision: &str,
    timestamp: i64,
    who: &Attribution,
    verification: &Verification,
    message: &str,
    runes: &[String],
) -> Value {
    let mut out = change(revision, timestamp, who, verification);
    out["message"] = json!(message.trim_end());
    out["runes"] = json!(runes);
    out
}

/// Text an authority resolution removed (`log --json`'s and `show
/// --json`'s `superseded`): `{resolution, revision, text}`, `revision`
/// being the change that wrote `text` (docs/merge-protocol.md, Authority
/// resolutions).
pub fn superseded(resolution: &str, items: &[crate::merge::Superseded]) -> Vec<Value> {
    items
        .iter()
        .map(|s| {
            json!({
                "resolution": resolution,
                "revision": s.change.to_string(),
                "text": s.text,
            })
        })
        .collect()
}

/// Whether `message` names an authority resolution: the changes whose
/// [`crate::merge::superseded`] record can be non-empty. A cheap filter;
/// the record itself also checks the author.
pub fn is_authority_resolution(message: &str) -> bool {
    message.starts_with("runes: resolve authority ")
}

/// Where the shapes read other runes and changes from: a [`Store`] (the
/// [`index`] module's functions, which keep one index per store per thread:
/// the CLI), or an [`Index`] the caller owns (a server's threads).
pub trait Lookup {
    /// The store's root directory.
    fn root(&self) -> &Path;
    /// The status of rune `id`, if the index holds it.
    fn status(&self, id: &str) -> Option<String>;
    /// Where rune `id` is, store-relative, if the index holds it.
    fn path(&self, id: &str) -> Option<PathBuf>;
    fn referrers(&self, id: &str) -> Result<Vec<index::Referrer>>;
    fn change(&self, hash: &str) -> Result<Option<index::HistoryEntry>>;
    /// The text the store's channel holds for `rel` (store-relative), not
    /// the working file: `None` when it is not recorded or cannot be read.
    fn recorded_text(&self, rel: &Path) -> Option<String> {
        engine::shared(self.root())
            .ok()?
            .recorded_text(rel)
            .ok()
            .flatten()
    }
}

impl Lookup for Store {
    fn root(&self) -> &Path {
        &self.path
    }
    fn status(&self, id: &str) -> Option<String> {
        index::lookup_status(self, id).ok().flatten()
    }
    fn path(&self, id: &str) -> Option<PathBuf> {
        index::lookup_path(self, id).ok().flatten()
    }
    fn referrers(&self, id: &str) -> Result<Vec<index::Referrer>> {
        index::referrers(self, id)
    }
    fn change(&self, hash: &str) -> Result<Option<index::HistoryEntry>> {
        index::change(self, hash)
    }
}

impl Lookup for Index {
    fn root(&self) -> &Path {
        self.engine().root()
    }
    fn status(&self, id: &str) -> Option<String> {
        self.lookup_status(id).ok().flatten()
    }
    fn path(&self, id: &str) -> Option<PathBuf> {
        self.lookup_path(id).ok().flatten()
    }
    fn referrers(&self, id: &str) -> Result<Vec<index::Referrer>> {
        Index::referrers(self, id)
    }
    fn change(&self, hash: &str) -> Result<Option<index::HistoryEntry>> {
        Index::change(self, hash)
    }
    fn recorded_text(&self, rel: &Path) -> Option<String> {
        self.engine().recorded_text(rel).ok().flatten()
    }
}

/// The current status of a referenced rune, when it is in this store.
pub fn target_status(lookup: &(impl Lookup + ?Sized), id: &str) -> Option<String> {
    if refs::is_foreign(id) {
        return None;
    }
    lookup.status(id)
}

/// Whether a referenced rune of this store was deleted (its tombstone
/// still holds the last status it had), as recorded: the working file,
/// which may hold an edit not recorded yet, is not read.
pub fn target_deleted(lookup: &(impl Lookup + ?Sized), id: &str) -> bool {
    if refs::is_foreign(id) {
        return false;
    }
    lookup
        .path(id)
        .and_then(|rel| {
            let text = lookup.recorded_text(&rel)?;
            model::parse_doc_text(&text, &rel).ok()
        })
        .is_some_and(|doc| doc.deleted)
}

/// One reference: `{kind, id, status, deleted}` (`kind` left out for a
/// dep; `status` null when the target is unknown or in another store).
pub fn reference(lookup: &(impl Lookup + ?Sized), kind: Option<&str>, id: &str) -> Value {
    let mut out = Map::new();
    if let Some(kind) = kind {
        out.insert("kind".into(), json!(kind));
    }
    out.insert("id".into(), json!(id));
    out.insert(
        "status".into(),
        json!(target_status(lookup, id).map(|s| status(&s))),
    );
    out.insert("deleted".into(), json!(target_deleted(lookup, id)));
    Value::Object(out)
}

/// The outgoing references of `doc`: `deps` (`[{id, status, deleted}]`)
/// and `relations` (`[{kind, id, status, deleted}]`).
pub fn outgoing(lookup: &(impl Lookup + ?Sized), doc: &RuneDoc) -> (Value, Value) {
    let deps = doc
        .deps
        .iter()
        .map(|id| reference(lookup, None, id))
        .collect();
    let relations = doc
        .relations
        .iter()
        .map(|(kind, id)| reference(lookup, Some(kind), id))
        .collect();
    (Value::Array(deps), Value::Array(relations))
}

/// What points at `id` from the store's other runes, as `(incoming name,
/// referrer id)`, sorted: `required-by` (a dep), `contains` (a milestone),
/// `superseded-by`, `informed-by`, `blocked-by`, `relates` ...
pub fn incoming(lookup: &(impl Lookup + ?Sized), id: &str) -> Result<Vec<(String, String)>> {
    let mut out: Vec<(String, String)> = lookup
        .referrers(id)?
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

/// `incoming` of `show`: `[{kind, id, status, deleted}]`.
pub fn incoming_json(lookup: &(impl Lookup + ?Sized), incoming: &[(String, String)]) -> Value {
    Value::Array(
        incoming
            .iter()
            .map(|(kind, id)| reference(lookup, Some(kind), id))
            .collect(),
    )
}

/// One comment of a rune as `show` gives it: its text, and the change that
/// last wrote it, when it was recorded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Comment {
    pub text: String,
    /// The latest recorded change among the comment's lines; `None` for a
    /// comment not recorded as it reads now.
    pub change: Option<CommentChange>,
}

/// Who wrote a comment, from the change history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommentChange {
    pub revision: String,
    pub timestamp: i64,
    pub authors: Vec<engine::Author>,
}

/// The comments of the rune at `rel` whose body (as shown) is `body`, each
/// credited, where its text is as recorded, to the latest change that
/// wrote one of its lines (as `runes show` credits them).
pub fn comments(
    lookup: &(impl Lookup + ?Sized),
    engine: &Engine,
    rel: &Path,
    body: &str,
) -> Result<Vec<Comment>> {
    let shown = model::comments(body);
    let recorded = match engine.annotate(rel, None) {
        Ok(Some(a)) => Some(a),
        _ => None,
    };
    let recorded_comments = recorded
        .as_ref()
        .map(|a| model::comments(&a.text))
        .unwrap_or_default();
    let mut out = Vec::with_capacity(shown.len());
    for (i, c) in shown.into_iter().enumerate() {
        let credited = match (&recorded, recorded_comments.get(i)) {
            (Some(a), Some(r)) if r.text == c.text => a
                .credits
                .iter()
                .filter(|cr| cr.lines.clone().any(|l| r.lines.contains(&l)))
                .max_by_key(|cr| cr.position)
                .map(|cr| cr.change),
            _ => None,
        };
        let change = match credited {
            Some(hash) => lookup.change(&hash.to_string())?.map(|e| CommentChange {
                revision: e.hash,
                timestamp: e.timestamp,
                authors: e.authors,
            }),
            None => None,
        };
        out.push(Comment {
            text: c.text,
            change,
        });
    }
    Ok(out)
}

/// `comments` of `show`: `[{text, revision, time, authors}]` (the last
/// three null for a comment not recorded as it reads).
pub fn comments_json(
    comments: &[Comment],
    person_of_key: &dyn Fn(&str) -> Option<String>,
) -> Value {
    Value::Array(
        comments
            .iter()
            .map(|c| match &c.change {
                Some(ch) => json!({
                    "text": c.text,
                    "revision": ch.revision,
                    "time": time(Some(ch.timestamp)),
                    "authors": authors(&authorship::attribute(&ch.authors, person_of_key)),
                }),
                None => json!({
                    "text": c.text,
                    "revision": null,
                    "time": null,
                    "authors": null,
                }),
            })
            .collect(),
    )
}

/// What `show --json` adds to a rune's summary.
pub struct ShowParts<'a> {
    pub store: &'a Store,
    /// Where references are read ([`Lookup`]; the store itself, or an
    /// [`Index`] the caller owns).
    pub lookup: &'a dyn Lookup,
    pub rel: &'a Path,
    pub doc: &'a RuneDoc,
    /// The revision shown (`--revision`), else `None`.
    pub revision: Option<String>,
    /// [`change`] of the rune's first and last change, `None` for a draft.
    pub created_by: Option<Value>,
    pub updated_by: Option<Value>,
    /// [`comments_json`].
    pub comments: Value,
    pub paths: Paths,
}

/// `show --json`: the summary (`summary`, from the index; may be empty),
/// then the rune's frontmatter fields, references, comments and body.
pub fn show(summary: Option<Value>, parts: ShowParts<'_>) -> Result<Value> {
    let ShowParts {
        store,
        lookup,
        rel,
        doc,
        revision,
        created_by,
        updated_by,
        comments,
        paths,
    } = parts;
    let mut out = match summary {
        Some(Value::Object(m)) => m,
        _ => Map::new(),
    };
    let (deps, relations) = outgoing(lookup, doc);
    let incoming = incoming(lookup, &doc.id)?;
    let mut put = |k: &str, v: Value| {
        out.insert(k.to_string(), v);
    };
    put("id", json!(doc.id));
    put("kind", json!(doc.kind));
    put("status", status(&doc.status));
    put("title", json!(doc.title));
    put("assignee", json!(doc.assignee));
    put("labels", json!(doc.labels));
    put("store", json!(store.name));
    if paths == Paths::Absolute {
        put("path", json!(store.path.join(rel).display().to_string()));
    }
    put("relPath", json!(rel.display().to_string()));
    put("archived", json!(doc.archived));
    put("deleted", json!(doc.deleted));
    put("milestone", json!(doc.milestone));
    put("deps", deps);
    put("relations", relations);
    put("incoming", incoming_json(lookup, &incoming));
    put("fields", json!(doc.frontmatter_extra));
    put("revision", json!(revision));
    put("createdBy", created_by.unwrap_or(Value::Null));
    put("updatedBy", updated_by.unwrap_or(Value::Null));
    put("comments", comments);
    put("body", json!(doc.body.trim_start_matches('\n')));
    Ok(Value::Object(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_splits_state_and_substate() {
        assert_eq!(
            status("wip:review"),
            json!({"state": "wip", "substate": "review"})
        );
        assert_eq!(status("todo"), json!({"state": "todo", "substate": null}));
    }

    #[test]
    fn times_are_rfc3339_utc() {
        assert_eq!(time(Some(0)), json!("1970-01-01T00:00:00Z"));
        assert_eq!(time(Some(1_763_000_352)), json!("2025-11-13T02:19:12Z"));
        assert_eq!(time(None), Value::Null);
    }
}
