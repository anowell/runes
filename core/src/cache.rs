use crate::config::Store;
use crate::model::{discover_project_docs, parse_doc};
use crate::state;
use crate::{Error, Result};
use rusqlite::{params, Connection};
use std::collections::HashMap;
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchivedMode {
    Exclude,
    Only,
    Include,
}

#[derive(Debug, Clone, Default)]
pub struct CacheFilter {
    pub project: Option<String>,
    pub statuses: Vec<String>,
    pub kind: Option<String>,
    pub assignee: Option<String>,
    pub labels: Vec<String>,
    pub archived: Option<ArchivedMode>,
    /// Filter to runes that have at least one unresolved dep.
    pub blocked: Option<bool>,
    /// Filter to runes that depend on this specific ID.
    pub blocked_by: Option<String>,
    /// Filter to runes that are a dependency OF this specific ID (reverse lookup).
    pub blocks: Option<String>,
}

pub fn cache_path(store: &Store) -> Result<PathBuf> {
    let root = crate::paths::runes_home()?.join("cache");
    std::fs::create_dir_all(&root)?;
    Ok(root.join(format!("{}.sqlite", store.name)))
}

/// Bumped when the table layout changes; an older cache is rebuilt. v2: the
/// search index shares `runes.rowid`, so one rune's rows update in place.
/// v3: `archived` is a column (a frontmatter flag, rn-6at), and paths are
/// bucketed. v4: paths and short ids are indexed (resolving an id, and
/// refreshing a rune, no longer scan the table).
const SCHEMA_VERSION: i64 = 4;

/// Whether a rune counts as archived: its frontmatter says so, or it sits
/// under a pre-bucket `_archive/` directory.
fn is_archived(doc: &crate::model::RuneDoc, rel_path: &str) -> bool {
    doc.archived || rel_path.contains("/_archive/")
}

fn open_db(store: &Store) -> Result<Connection> {
    let db_path = cache_path(store)?;
    let conn = Connection::open(&db_path)?;
    // Concurrent runes processes share the cache: wait for another writer
    // rather than fail with "database is locked".
    conn.busy_timeout(std::time::Duration::from_secs(10))?;
    conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")?;
    Ok(conn)
}

pub fn rebuild_cache(store: &Store) -> Result<()> {
    let conn = open_db(store)?;

    conn.execute_batch(
        "DROP TABLE IF EXISTS runes;
         DROP TABLE IF EXISTS rune_deps;
         DROP TABLE IF EXISTS rune_fts;
         CREATE TABLE runes (
           id TEXT PRIMARY KEY,
           short_id TEXT NOT NULL,
           project TEXT NOT NULL,
           kind TEXT NOT NULL,
           status TEXT NOT NULL,
           assignee TEXT,
           title TEXT NOT NULL,
           path TEXT NOT NULL,
           labels TEXT NOT NULL,
           updated INTEGER,
           blocked INTEGER NOT NULL DEFAULT 0,
           archived INTEGER NOT NULL DEFAULT 0
         );
         CREATE TABLE rune_deps (
           rune_id TEXT NOT NULL,
           dep_id TEXT NOT NULL,
           PRIMARY KEY (rune_id, dep_id)
         );
         CREATE INDEX idx_runes_project ON runes(project);
         CREATE INDEX idx_runes_status ON runes(status);
         CREATE INDEX idx_runes_kind ON runes(kind);
         CREATE INDEX idx_runes_assignee ON runes(assignee);
         CREATE INDEX idx_runes_blocked ON runes(blocked);
         CREATE INDEX idx_runes_short ON runes(short_id);
         CREATE INDEX idx_runes_path ON runes(path);
         CREATE INDEX idx_rune_deps_rune ON rune_deps(rune_id);
         CREATE INDEX idx_rune_deps_dep ON rune_deps(dep_id);
         CREATE VIRTUAL TABLE rune_fts USING fts5(id UNINDEXED, title, body);",
    )?;

    // Collect all docs with their deps for a two-pass approach:
    // 1. Insert all runes
    // 2. Insert deps and compute the blocked flag
    struct DocInfo {
        id: String,
        deps: Vec<String>,
    }
    let mut all_docs: Vec<DocInfo> = Vec::new();

    // Use a transaction for bulk inserts - much faster than autocommit per row.
    // unchecked_transaction is fine here: we just created the tables above on this
    // same connection, so there's no existing transaction to nest into.
    let tx = conn.unchecked_transaction()?;
    {
        let mut stmt = tx.prepare(
            "INSERT OR REPLACE INTO runes (id, short_id, project, kind, status, assignee, title, path, labels, archived)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        )?;
        let mut dep_stmt =
            tx.prepare("INSERT OR IGNORE INTO rune_deps (rune_id, dep_id) VALUES (?1, ?2)")?;
        let mut fts_stmt = tx.prepare(
            "INSERT OR REPLACE INTO rune_fts (rowid, id, title, body) VALUES (?1, ?2, ?3, ?4)",
        )?;

        for entry in std::fs::read_dir(&store.path)? {
            let entry = entry?;
            let project_root = entry.path();
            if !project_root.is_dir() {
                continue;
            }
            let name = entry.file_name().to_string_lossy().to_string();
            if name.starts_with('.') || name.starts_with('_') {
                continue;
            }
            let docs = discover_project_docs(&project_root)?;
            for doc_path in docs {
                let doc = match parse_doc(&doc_path) {
                    Ok(d) => d,
                    Err(_) => continue,
                };
                let short_id = doc.id.split('-').nth(1).unwrap_or("").to_string();
                let project = doc.id.split('-').next().unwrap_or("").to_string();
                let rel_path = doc_path
                    .strip_prefix(&store.path)
                    .map_err(|e| Error::new(e.to_string()))?
                    .display()
                    .to_string();
                let labels = doc.labels.join(",");
                let assignee = doc.assignee.as_deref().unwrap_or("");
                let archived = is_archived(&doc, &rel_path);
                stmt.execute(params![
                    doc.id, short_id, project, doc.kind, doc.status, assignee, doc.title, rel_path,
                    labels, archived,
                ])?;
                // Comments live in the body, so indexing it covers them too.
                let rowid = tx.last_insert_rowid();
                fts_stmt.execute(params![rowid, doc.id, doc.title, doc.body])?;
                for dep in &doc.deps {
                    dep_stmt.execute(params![doc.id, dep])?;
                }
                if !doc.deps.is_empty() {
                    all_docs.push(DocInfo {
                        id: doc.id.clone(),
                        deps: doc.deps.clone(),
                    });
                }
            }
        }
    }
    tx.commit()?;

    // Populate updated timestamps from the store's log
    let entries = crate::engine::shared(&store.path).and_then(|engine| engine.log(10000, true));
    if let Ok(entries) = entries {
        let mut ts_map: HashMap<String, i64> = HashMap::new();
        for entry in &entries {
            for file in &entry.paths {
                ts_map.entry(file.clone()).or_insert(entry.timestamp);
            }
        }
        let mut stmt = conn.prepare("UPDATE runes SET updated = ?1 WHERE path = ?2")?;
        for (path, ts) in &ts_map {
            stmt.execute(params![ts, path])?;
        }
    }
    conn.pragma_update(None, "user_version", SCHEMA_VERSION)?;

    // A rune is blocked if any of its deps is not closed.
    let mut status_map: HashMap<String, String> = HashMap::new();
    {
        let mut stmt = conn.prepare("SELECT id, status FROM runes")?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        for row in rows {
            let (id, status) = row?;
            status_map.insert(id, status);
        }
    }

    let mut update_stmt = conn.prepare("UPDATE runes SET blocked = 1 WHERE id = ?1")?;
    for doc_info in &all_docs {
        let mut is_blocked = false;
        for dep_id in &doc_info.deps {
            if let Some(dep_status) = status_map.get(dep_id) {
                if !state::is_terminal(dep_status) {
                    is_blocked = true;
                    break;
                }
            } else {
                // Dep references an unknown rune — treat as blocked (unresolved dep)
                is_blocked = true;
                break;
            }
        }
        if is_blocked {
            update_stmt.execute(params![doc_info.id])?;
        }
    }

    Ok(())
}

/// Bring the cache up to date for these store-relative paths only: each one
/// that exists is (re)indexed, each one that is gone is dropped. `updated`
/// is the time of the change that recorded them (`None` for a draft, which
/// keeps any earlier time). Falls back to a full rebuild when there is no
/// usable cache.
pub fn refresh(store: &Store, paths: &[PathBuf], updated: Option<i64>) -> Result<()> {
    if !is_current(store)? {
        return rebuild_cache(store);
    }
    let mut conn = open_db(store)?;
    let tx = conn.transaction()?;
    let mut touched_ids = Vec::new();
    for rel in paths {
        let rel_str = rel.display().to_string();
        // Rows at this path, and the row of the doc's id wherever it was.
        let doc = parse_doc(&store.path.join(rel)).ok();
        let mut stale: Vec<(i64, String)> = Vec::new();
        {
            let mut by_path = tx.prepare("SELECT rowid, id FROM runes WHERE path = ?1")?;
            for row in by_path.query_map(params![rel_str], |r| Ok((r.get(0)?, r.get(1)?)))? {
                stale.push(row?);
            }
            if let Some(doc) = &doc {
                let mut by_id = tx.prepare("SELECT rowid, id FROM runes WHERE id = ?1")?;
                for row in by_id.query_map(params![doc.id], |r| Ok((r.get(0)?, r.get(1)?)))? {
                    stale.push(row?);
                }
            }
        }
        // A rune that has not moved is found by both lookups.
        stale.sort();
        stale.dedup();
        let mut previous_updated: Option<i64> = None;
        for (rowid, id) in &stale {
            let old: Option<i64> = tx.query_row(
                "SELECT updated FROM runes WHERE rowid = ?1",
                params![rowid],
                |r| r.get(0),
            )?;
            previous_updated = previous_updated.or(old);
            tx.execute("DELETE FROM rune_fts WHERE rowid = ?1", params![rowid])?;
            tx.execute("DELETE FROM runes WHERE rowid = ?1", params![rowid])?;
            tx.execute("DELETE FROM rune_deps WHERE rune_id = ?1", params![id])?;
            touched_ids.push(id.clone());
        }
        let Some(doc) = doc else { continue };
        let short_id = doc.id.split('-').nth(1).unwrap_or("").to_string();
        let project = doc.id.split('-').next().unwrap_or("").to_string();
        tx.execute(
            "INSERT INTO runes (id, short_id, project, kind, status, assignee, title, path, labels, updated, archived)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                doc.id,
                short_id,
                project,
                doc.kind,
                doc.status,
                doc.assignee.as_deref().unwrap_or(""),
                doc.title,
                rel_str,
                doc.labels.join(","),
                updated.or(previous_updated),
                is_archived(&doc, &rel_str),
            ],
        )?;
        let rowid = tx.last_insert_rowid();
        tx.execute(
            "INSERT INTO rune_fts (rowid, id, title, body) VALUES (?1, ?2, ?3, ?4)",
            params![rowid, doc.id, doc.title, doc.body],
        )?;
        for dep in &doc.deps {
            tx.execute(
                "INSERT OR IGNORE INTO rune_deps (rune_id, dep_id) VALUES (?1, ?2)",
                params![doc.id, dep],
            )?;
        }
        touched_ids.push(doc.id.clone());
    }
    // The blocked flag of each touched rune and of every rune depending on one.
    let mut ids: Vec<String> = touched_ids.clone();
    for id in &touched_ids {
        let mut stmt = tx.prepare("SELECT rune_id FROM rune_deps WHERE dep_id = ?1")?;
        for row in stmt.query_map(params![id], |r| r.get::<_, String>(0))? {
            ids.push(row?);
        }
    }
    ids.sort();
    ids.dedup();
    for id in &ids {
        update_blocked(&tx, id)?;
    }
    tx.commit()?;
    Ok(())
}

/// A rune is blocked when one of its deps is unknown or not closed.
fn update_blocked(conn: &Connection, id: &str) -> Result<()> {
    let mut stmt = conn.prepare(
        "SELECT r.status FROM rune_deps d LEFT JOIN runes r ON r.id = d.dep_id WHERE d.rune_id = ?1",
    )?;
    let mut blocked = false;
    for status in stmt.query_map(params![id], |r| r.get::<_, Option<String>>(0))? {
        if !status?.is_some_and(|s| state::is_terminal(&s)) {
            blocked = true;
            break;
        }
    }
    conn.execute(
        "UPDATE runes SET blocked = ?1 WHERE id = ?2",
        params![blocked as i32, id],
    )?;
    Ok(())
}

/// Whether a cache exists in this binary's layout, with all its tables.
fn is_current(store: &Store) -> Result<bool> {
    Ok(open_current(store)?.is_some())
}

/// The cache, when it exists in this binary's layout: one connection for
/// the check and the lookup that follows.
fn open_current(store: &Store) -> Result<Option<Connection>> {
    if !cache_path(store)?.exists() {
        return Ok(None);
    }
    let conn = open_db(store)?;
    if is_current_conn(&conn)? {
        Ok(Some(conn))
    } else {
        Ok(None)
    }
}

fn is_current_conn(conn: &Connection) -> Result<bool> {
    let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    let tables: i64 = conn.query_row(
        "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name IN ('runes', 'rune_fts', 'rune_deps')",
        [],
        |r| r.get(0),
    )?;
    Ok(version == SCHEMA_VERSION && tables == 3)
}

#[derive(Debug, Clone)]
pub struct CacheRow {
    pub id: String,
    pub project: String,
    pub kind: String,
    pub status: String,
    pub assignee: String,
    pub title: String,
    pub path: String,
    pub labels: Vec<String>,
    pub updated: Option<i64>,
    pub blocked: bool,
    pub archived: bool,
}

/// SQL fragments for a `CacheFilter`. Bindings are positional, so `params` must
/// follow any param appearing earlier in the composed statement.
struct FilterSql {
    joins: Vec<String>,
    conditions: Vec<String>,
    params: Vec<Box<dyn rusqlite::types::ToSql>>,
}

/// Escape LIKE wildcards so a filter value matches literally (`ESCAPE '\'`).
fn escape_like(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

fn filter_sql(filter: &CacheFilter) -> FilterSql {
    let mut conditions = Vec::new();
    let mut param_values: Vec<Box<dyn rusqlite::types::ToSql>> = Vec::new();
    let mut joins = Vec::new();

    if let Some(ref project) = filter.project {
        conditions.push("runes.project = ?".to_string());
        param_values.push(Box::new(project.clone()));
    }

    if !filter.statuses.is_empty() {
        // A bare core state also matches its substates: `closed` covers `closed:canceled`.
        let clauses: Vec<String> = filter
            .statuses
            .iter()
            .map(|status| {
                param_values.push(Box::new(status.clone()));
                if status.contains(':') {
                    "runes.status = ?".to_string()
                } else {
                    param_values.push(Box::new(format!("{}:%", escape_like(status))));
                    "(runes.status = ? OR runes.status LIKE ? ESCAPE '\\')".to_string()
                }
            })
            .collect();
        conditions.push(format!("({})", clauses.join(" OR ")));
    }

    if let Some(ref kind) = filter.kind {
        conditions.push("runes.kind = ?".to_string());
        param_values.push(Box::new(kind.clone()));
    }

    if let Some(ref assignee) = filter.assignee {
        conditions.push("runes.assignee = ?".to_string());
        param_values.push(Box::new(assignee.clone()));
    }

    // Label matching: comma-separated field, check exact or boundary matches
    for label in &filter.labels {
        conditions.push("(',' || runes.labels || ',') LIKE ? ESCAPE '\\'".to_string());
        param_values.push(Box::new(format!("%,{},%", escape_like(label))));
    }

    match filter.archived {
        Some(ArchivedMode::Exclude) => {
            conditions.push("runes.archived = 0".to_string());
        }
        Some(ArchivedMode::Only) => {
            conditions.push("runes.archived = 1".to_string());
        }
        Some(ArchivedMode::Include) | None => {}
    }

    // Blocked/ready filter
    if let Some(blocked) = filter.blocked {
        conditions.push(format!("runes.blocked = {}", if blocked { 1 } else { 0 }));
    }

    // --blocked-by X: runes that depend on X
    if let Some(ref blocked_by_id) = filter.blocked_by {
        joins.push("JOIN rune_deps bd ON bd.rune_id = runes.id".to_string());
        conditions.push("bd.dep_id = ?".to_string());
        param_values.push(Box::new(blocked_by_id.clone()));
    }

    // --blocks X: runes that are a dep OF X (i.e. X depends on this rune)
    if let Some(ref blocks_id) = filter.blocks {
        joins.push("JOIN rune_deps bl ON bl.dep_id = runes.id".to_string());
        conditions.push("bl.rune_id = ?".to_string());
        param_values.push(Box::new(blocks_id.clone()));
    }

    FilterSql {
        joins,
        conditions,
        params: param_values,
    }
}

const ROW_COLUMNS: &str = "runes.id, runes.project, runes.kind, runes.status, runes.assignee, runes.title, runes.path, runes.labels, runes.updated, runes.blocked, runes.archived";

fn map_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<CacheRow> {
    let labels_str: String = row.get(7)?;
    let labels = if labels_str.is_empty() {
        Vec::new()
    } else {
        labels_str.split(',').map(|s| s.to_string()).collect()
    };
    Ok(CacheRow {
        id: row.get(0)?,
        project: row.get(1)?,
        kind: row.get(2)?,
        status: row.get(3)?,
        assignee: row.get::<_, Option<String>>(4)?.unwrap_or_default(),
        title: row.get(5)?,
        path: row.get(6)?,
        labels,
        updated: row.get(8)?,
        blocked: row.get::<_, i32>(9)? != 0,
        archived: row.get::<_, i32>(10)? != 0,
    })
}

fn collect_rows(
    conn: &Connection,
    sql: &str,
    params: &[Box<dyn rusqlite::types::ToSql>],
) -> Result<Vec<CacheRow>> {
    let param_refs: Vec<&dyn rusqlite::types::ToSql> = params.iter().map(|p| p.as_ref()).collect();
    let mut stmt = conn.prepare(sql)?;
    let rows = stmt.query_map(param_refs.as_slice(), map_row)?;
    let mut result = Vec::new();
    for row in rows {
        result.push(row?);
    }
    Ok(result)
}

fn where_clause(conditions: &[String]) -> String {
    if conditions.is_empty() {
        "1=1".to_string()
    } else {
        conditions.join(" AND ")
    }
}

pub fn query_cache(store: &Store, filter: &CacheFilter) -> Result<Vec<CacheRow>> {
    if !is_current(store)? {
        rebuild_cache(store)?;
    }
    let conn = open_db(store)?;

    let parts = filter_sql(filter);
    let sql = format!(
        "SELECT {} FROM runes {} WHERE {} ORDER BY runes.updated DESC NULLS LAST, runes.id",
        ROW_COLUMNS,
        parts.joins.join(" "),
        where_clause(&parts.conditions)
    );
    collect_rows(&conn, &sql, &parts.params)
}

/// Build an FTS5 MATCH expression from a user term. Each token becomes a quoted
/// prefix phrase so punctuation and FTS operators are matched literally rather
/// than changing the query. `None` when the term has no searchable token.
fn fts_match_expr(term: &str) -> Option<String> {
    let tokens: Vec<String> = term
        .split_whitespace()
        .filter(|token| token.chars().any(|c| c.is_alphanumeric()))
        .map(|token| format!("\"{}\"*", token.replace('"', "\"\"")))
        .collect();
    if tokens.is_empty() {
        return None;
    }
    Some(tokens.join(" AND "))
}

/// Full-text search over rune titles and bodies, ranked with title matches first.
/// Every status is searched — closed runes match unless the caller narrows `filter`.
pub fn search_cache(store: &Store, term: &str, filter: &CacheFilter) -> Result<Vec<CacheRow>> {
    let Some(match_expr) = fts_match_expr(term) else {
        return Ok(Vec::new());
    };
    ensure_search_index(store)?;
    let conn = open_db(store)?;

    let parts = filter_sql(filter);
    // Title hits sort above body-only hits; bm25 (lower is better) breaks ties.
    let sql = format!(
        "SELECT {} FROM rune_fts \
         JOIN runes ON runes.id = rune_fts.id \
         LEFT JOIN (SELECT id FROM rune_fts WHERE rune_fts MATCH ?) title_hit ON title_hit.id = runes.id {} \
         WHERE rune_fts MATCH ? AND {} \
         ORDER BY title_hit.id IS NULL, bm25(rune_fts), runes.updated DESC NULLS LAST, runes.id",
        ROW_COLUMNS,
        parts.joins.join(" "),
        where_clause(&parts.conditions)
    );

    let mut params: Vec<Box<dyn rusqlite::types::ToSql>> = vec![
        Box::new(format!("title : ({match_expr})")),
        Box::new(match_expr),
    ];
    params.extend(parts.params);
    collect_rows(&conn, &sql, &params)
}

/// Rebuild caches that are missing or predate this layout (built by an
/// older binary).
fn ensure_search_index(store: &Store) -> Result<()> {
    if !is_current(store)? {
        rebuild_cache(store)?;
    }
    Ok(())
}

/// Where the cache last saw rune `id`, store-relative. Never rebuilds: no
/// usable cache is `None`, and the caller checks the file still holds `id`.
pub fn lookup_path(store: &Store, id: &str) -> Result<Option<PathBuf>> {
    let Some(conn) = open_current(store)? else {
        return Ok(None);
    };
    let result = conn.query_row(
        "SELECT path FROM runes WHERE id = ?1 LIMIT 1",
        params![id],
        |row| row.get::<_, String>(0),
    );
    match result {
        Ok(path) => Ok(Some(PathBuf::from(path))),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Every (id, path) the cache holds for a bare short id, across projects.
/// Never rebuilds: no usable cache is `None`.
pub fn lookup_short(store: &Store, short: &str) -> Result<Option<Vec<(String, PathBuf)>>> {
    let Some(conn) = open_current(store)? else {
        return Ok(None);
    };
    let mut stmt = conn.prepare("SELECT id, path FROM runes WHERE short_id = ?1")?;
    let rows = stmt.query_map(params![short], |r| {
        Ok((
            r.get::<_, String>(0)?,
            PathBuf::from(r.get::<_, String>(1)?),
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        out.push(row?);
    }
    Ok(Some(out))
}

/// How many runes the cache holds for `project`. Never rebuilds: no usable
/// cache is `None`.
pub fn project_count(store: &Store, project: &str) -> Result<Option<usize>> {
    let Some(conn) = open_current(store)? else {
        return Ok(None);
    };
    let n: i64 = conn.query_row(
        "SELECT count(*) FROM runes WHERE project = ?1",
        params![project],
        |r| r.get(0),
    )?;
    Ok(Some(n as usize))
}

pub fn lookup_status(store: &Store, id: &str) -> Result<Option<String>> {
    if !is_current(store)? {
        rebuild_cache(store)?;
    }
    let conn = open_db(store)?;

    let mut stmt = conn.prepare("SELECT status FROM runes WHERE id = ?1 LIMIT 1")?;
    let result = stmt.query_row(params![id], |row| row.get::<_, String>(0));
    match result {
        Ok(status) => Ok(Some(status)),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_filter_matches_substates_of_a_core_state() {
        let filter = CacheFilter {
            statuses: vec!["closed".to_string(), "wip:review".to_string()],
            ..CacheFilter::default()
        };
        let parts = filter_sql(&filter);
        assert_eq!(
            parts.conditions,
            vec![
                "((runes.status = ? OR runes.status LIKE ? ESCAPE '\\') OR runes.status = ?)"
                    .to_string()
            ]
        );
        // `closed` binds both the exact value and the `closed:%` prefix
        assert_eq!(parts.params.len(), 3);
    }

    #[test]
    fn fts_expr_quotes_and_ands_tokens() {
        assert_eq!(fts_match_expr("login"), Some("\"login\"*".to_string()));
        assert_eq!(
            fts_match_expr("login  flow"),
            Some("\"login\"* AND \"flow\"*".to_string())
        );
    }

    #[test]
    fn fts_expr_neutralizes_operators() {
        // Operators and punctuation are matched literally, not interpreted.
        assert_eq!(
            fts_match_expr("OR rn-bpp"),
            Some("\"OR\"* AND \"rn-bpp\"*".to_string())
        );
        assert_eq!(
            fts_match_expr("say \"hi\""),
            Some("\"say\"* AND \"\"\"hi\"\"\"*".to_string())
        );
        assert_eq!(fts_match_expr("  -- "), None);
    }
}
