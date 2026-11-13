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
pub use runes_core::view::SCHEMA;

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

pub use runes_core::view::{status, time};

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

/// The `RuneSummary` of an index row: what `list` and `search` items are,
/// and what `show` starts from (`runes_core::view::summary`, with `path`).
pub fn summary(store: &Store, row: &CacheRow) -> Value {
    runes_core::view::summary(store, row, runes_core::view::Paths::Absolute)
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
