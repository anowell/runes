//! `--json` output, schema 1 (rn-eg2; the shapes are documented in
//! docs/schema.md, "JSON output").
//!
//! Every `--json` run prints exactly one JSON object on stdout and nothing
//! else there:
//! - a collection: `{"schema": 1, "items": [...], "total", "offset", "limit"}`;
//! - one result: its fields next to `"schema": 1`;
//! - a failure: `{"schema": 1, "error": {"code", "message"}}`, with a
//!   non-zero exit (2 for a usage error, 1 otherwise); the message is
//!   also written to stderr as text.
//!
//! Times are RFC 3339 in UTC (`2026-11-13T02:19:12Z`); human output shows
//! them in the local time zone ([`local_time`]).

use runes_core::cache::{self, CacheRow};
use runes_core::config::Store;
use serde_json::{json, Map, Value};
use std::sync::atomic::{AtomicBool, Ordering};

/// The version of every JSON shape this build prints.
pub const SCHEMA: u64 = 1;

static JSON: AtomicBool = AtomicBool::new(false);

/// Switch the process to JSON output (the global `--json` flag).
pub fn set_json(on: bool) {
    JSON.store(on, Ordering::Relaxed);
}

/// Whether this run prints JSON.
pub fn json() -> bool {
    JSON.load(Ordering::Relaxed)
}

/// Whether the raw arguments ask for JSON, for errors raised before they
/// are parsed (a usage error).
pub fn args_want_json() -> bool {
    std::env::args().skip(1).any(|arg| arg == "--json")
}

fn print(value: &Value) {
    println!(
        "{}",
        serde_json::to_string_pretty(value).expect("JSON values serialize")
    );
}

/// Print one result: `fields` (an object) with `"schema": 1` first.
pub fn object(fields: Value) {
    let mut out = Map::new();
    out.insert("schema".into(), json!(SCHEMA));
    if let Value::Object(map) = fields {
        out.extend(map);
    }
    print(&Value::Object(out));
}

/// Print a collection page.
pub fn items(items: Vec<Value>, total: usize, offset: usize, limit: Option<usize>) {
    print(&json!({
        "schema": SCHEMA,
        "items": items,
        "total": total,
        "offset": offset,
        "limit": limit,
    }));
}

/// Print a whole collection (no paging: `total` is its length).
pub fn all_items(list: Vec<Value>) {
    let total = list.len();
    items(list, total, 0, None);
}

/// Print a failure. `code` is `usage` for arguments clap rejected, `error`
/// otherwise.
pub fn error(code: &str, message: &str) {
    print(&json!({
        "schema": SCHEMA,
        "error": { "code": code, "message": message },
    }));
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

/// An epoch second in the local time zone, `2026-11-12 22:04`: how every
/// human-facing table and log line shows a time.
pub fn local_time(epoch_secs: i64) -> String {
    jiff::Timestamp::from_second(epoch_secs)
        .map(|ts| {
            ts.to_zoned(jiff::tz::TimeZone::system())
                .strftime("%Y-%m-%d %H:%M")
                .to_string()
        })
        .unwrap_or_default()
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
pub fn summary(store: &Store, row: &CacheRow) -> Value {
    // An unparsable file has no status of its own.
    let status_value = if row.conflict >= 2 {
        Value::Null
    } else {
        status(&row.status)
    };
    json!({
        "id": row.id,
        "kind": if row.kind.is_empty() { Value::Null } else { json!(row.kind) },
        "status": status_value,
        "title": row.title,
        "assignee": if row.assignee.is_empty() { None } else { Some(&row.assignee) },
        "labels": row.labels,
        "store": store.name,
        "project": row.project,
        "path": store.path.join(&row.path).display().to_string(),
        "relPath": row.path,
        "created": time(row.created),
        "updated": time(row.updated),
        "draft": row.draft,
        "modified": row.modified,
        "archived": row.archived,
        "deleted": row.deleted,
        "blocked": row.blocked,
        "conflict": conflict(row.conflict),
    })
}

/// The summary of the rune at store-relative `rel`, from its (settled)
/// index row; `None` when the index has no row for it.
pub fn summary_at(store: &Store, rel: &std::path::Path) -> runes_core::Result<Option<Value>> {
    Ok(cache::settle_path(store, rel)?.map(|row| summary(store, &row)))
}

/// What a command that wrote one rune prints: its summary plus whether
/// the write was recorded.
pub fn written(
    store: &Store,
    rel: &std::path::Path,
    committed: bool,
    extra: Value,
) -> runes_core::Result<()> {
    let mut fields = match summary_at(store, rel)? {
        Some(Value::Object(map)) => map,
        _ => {
            let mut map = Map::new();
            map.insert(
                "path".into(),
                json!(store.path.join(rel).display().to_string()),
            );
            map.insert("relPath".into(), json!(rel.display().to_string()));
            map
        }
    };
    fields.insert("committed".into(), json!(committed));
    if let Value::Object(more) = extra {
        fields.extend(more);
    }
    object(Value::Object(fields));
    Ok(())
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
