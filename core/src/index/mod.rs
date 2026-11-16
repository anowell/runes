//! The index: a per-store sqlite file (WAL) that is the read path of
//! `list`, `search`, `show`, `log <id>` and id lookups (rn-xzr, rn-uc6).
//!
//! It is derived data: deleting it at any time is safe, and a missing,
//! corrupt, older- or newer-schema file is rebuilt from the store.
//!
//! Freshness contract (also in docs/schema.md):
//! - Channel: the index keeps a checkpoint (log position and state). Every
//!   open compares it with [`Engine::channel_position`] and ingests only the
//!   changes since; an unrecorded checkpoint means a cold rebuild.
//! - Drift: each row keeps the ingested size, mtime (ns) and content hash. A
//!   read stats the rows it returns, hashes a file only when size or mtime
//!   differ, re-ingests it when the hash differs (or updates the stat alone
//!   when it does not), and queries again until nothing it returns drifted,
//!   so a returned row never shows stale fields. `fresh` reads (`--fresh`,
//!   `list --all`) stat every file of the scope first, picking up files
//!   created, moved or deleted outside Runes. An edit that keeps both size
//!   and mtime is not seen (docs/schema.md).
//! - Without `fresh`, filters and full-text search match the last-ingested
//!   content: a file edited outside Runes can be missed by a filtered read,
//!   or still match it, until something re-ingests it.
//! - A row is `modified` when its content differs from its graph-derived
//!   recorded hash. Unreadable recorded content leaves that hash unknown;
//!   draft detection cannot treat the file on disk as recorded instead.
//! - A sqlite "corrupt" error from any statement drops the file and runs the
//!   call again on a rebuilt index ([`healing`]).
//! - Writers (ingest) take a sidecar file lock, then `BEGIN IMMEDIATE`
//!   (busy timeout 5 s), and re-read the checkpoint inside the transaction,
//!   so concurrent readers ingest each change once.

mod recorded;
pub(crate) mod scan;
pub use recorded::recorded_hash_source;

pub use scan::{conflict_label, has_conflict_markers};

use crate::config::Store;
use crate::engine::{self, Engine, FedChange};
use crate::layout;
use crate::{Error, Result};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use scan::{Entry, Scanned};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

/// Bumped when the layout changes; any other version is rebuilt. v5: the
/// index of rn-xzr (checkpoint, drift columns, history, identities,
/// conflict rows). v6: `rune_links` (relations and milestone targets, for
/// backlinks and reference rewrites, rn-eg2). v7 had two forms, one per
/// line of work; v8 joined them: `changes.authors` keeps every field of each
/// author entry (key, agent role, session; rn-zoy), and `archived = 2` marks
/// a deleted rune's tombstone (rn-zzo). v9: v8 with no row left with its
/// recorded content unknown (`'?'`; rn-xzr); a rebuild drops the rows that
/// were. v10: content hashes count a conflict-marker line by its marker
/// alone, not its label (`scan::hash`), so a rebuild rehashes conflicted
/// files. v11: `history(seq)` indexed, for the store's recent activity
/// ([`Index::recent`]). v12 retires hashes previously guessed from disk;
/// recorded hashes now come only from the graph.
pub const SCHEMA_VERSION: i64 = 12;

const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// `runes.archived`: 0 live, 1 archived, 2 a deleted rune's tombstone.
const ARCHIVED_DELETED: i32 = 2;

fn archived_code(e: &Entry) -> i32 {
    if e.deleted {
        ARCHIVED_DELETED
    } else {
        i32::from(e.archived)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchivedMode {
    /// Live runes only.
    Exclude,
    /// Archived runes only (tombstones excluded).
    Only,
    /// Live and archived runes (tombstones excluded).
    Include,
    /// Everything, tombstones of deleted runes included (`--with-deleted`).
    IncludeDeleted,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortKey {
    Updated,
    Created,
    Id,
    Title,
    Status,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sort {
    pub key: SortKey,
    pub desc: bool,
}

impl Default for Sort {
    fn default() -> Self {
        Sort {
            key: SortKey::Updated,
            desc: true,
        }
    }
}

impl Sort {
    /// `updated|created|id|title|status[:asc|:desc]`; the direction
    /// defaults to descending for times and ascending otherwise.
    pub fn parse(text: &str) -> Result<Sort> {
        let (key, dir) = match text.split_once(':') {
            Some((k, d)) => (k, Some(d)),
            None => (text, None),
        };
        let key = match key {
            "updated" => SortKey::Updated,
            "created" => SortKey::Created,
            "id" => SortKey::Id,
            "title" => SortKey::Title,
            "status" => SortKey::Status,
            other => {
                return Err(Error::new(format!(
                    "unknown sort key '{other}' (updated, created, id, title, status)"
                )))
            }
        };
        let desc = match dir {
            None => matches!(key, SortKey::Updated | SortKey::Created),
            Some("desc") => true,
            Some("asc") => false,
            Some(other) => {
                return Err(Error::new(format!(
                    "unknown sort direction '{other}' (asc, desc)"
                )))
            }
        };
        Ok(Sort { key, desc })
    }

    fn order_sql(&self) -> String {
        let col = match self.key {
            SortKey::Updated => "runes.touched",
            SortKey::Created => "coalesce(runes.created, runes.touched)",
            SortKey::Id => "runes.id",
            SortKey::Title => "runes.title COLLATE NOCASE",
            SortKey::Status => "runes.status",
        };
        let dir = if self.desc { "DESC" } else { "ASC" };
        format!("{col} {dir}, runes.id ASC, runes.path ASC")
    }
}

/// Which rows of a listing to return.
#[derive(Debug, Clone, Default)]
pub struct Page {
    pub offset: usize,
    /// `None`: every row.
    pub limit: Option<usize>,
    /// `None`: the default order (`updated:desc` for lists, relevance for
    /// search).
    pub sort: Option<Sort>,
    /// Stat every file of the scope before querying.
    pub fresh: bool,
}

#[derive(Debug, Clone)]
pub struct Listing {
    pub rows: Vec<CacheRow>,
    /// Rows matching the filter, before offset and limit.
    pub total: usize,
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
    /// Time of the last recorded change to the rune (none for a draft).
    pub updated: Option<i64>,
    /// Time of the change that created it.
    pub created: Option<i64>,
    pub blocked: bool,
    pub archived: bool,
    /// A tombstone of a deleted rune (also `archived`).
    pub deleted: bool,
    /// Never recorded.
    pub draft: bool,
    /// Its file differs from what was last recorded.
    pub modified: bool,
    /// See [`conflict_label`].
    pub conflict: i64,
}

impl CacheRow {
    /// A draft or a rune with unrecorded edits.
    pub fn uncommitted(&self) -> bool {
        self.draft || self.modified
    }
}

/// A change as the history index keeps it.
#[derive(Debug, Clone)]
pub struct HistoryEntry {
    pub hash: String,
    pub timestamp: i64,
    pub authors: Vec<engine::Author>,
    pub message: String,
    pub batch: Option<String>,
}

/// The store's index file: [`Store::index`] when the caller set it, else
/// `<runes home>/cache/<store>.index.sqlite`. Not `<store>.sqlite`: that
/// name is the jj-era binary's cache, which it rewrites in its own schema
/// whenever it runs (e2e-migration H2), so the two never share a file.
pub fn cache_path(store: &Store) -> Result<PathBuf> {
    if let Some(path) = &store.index {
        if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir)?;
        }
        return Ok(path.clone());
    }
    let root = crate::paths::runes_home()?.join("cache");
    std::fs::create_dir_all(&root)?;
    Ok(root.join(format!("{}.index.sqlite", store.name)))
}

/// An open index of one store: a sqlite connection to its index file and
/// the store's engine.
///
/// Thread-safety: an `Index` is `Send` and not `Sync`, so it is used by one
/// thread at a time and may move between threads (a server keeps a pool,
/// or opens one per request with [`Index::open`]). Any number of `Index`es,
/// in any threads and processes, may share one index file: sqlite (WAL)
/// serves concurrent readers, and writers (a catch-up, a settle) are
/// serialised by the file's lock (`<index>.lock`). Each method first brings
/// the index up to the store's channel.
///
/// The module's free functions (`list`, `search`, ...) are the CLI's
/// convenience: they keep one `Index` per store per thread, sharing the
/// thread's engine ([`engine::shared`]); a multi-threaded server should
/// own `Index`es instead.
pub struct Index {
    conn: Connection,
    db_path: PathBuf,
    root: PathBuf,
    engine: Arc<Engine>,
}

thread_local! {
    static OPEN: RefCell<HashMap<PathBuf, Rc<Index>>> = RefCell::new(HashMap::new());
}

/// The key of a store's index in this thread's cache: its index file when
/// the caller named one, else the store's root.
fn open_key(store: &Store) -> PathBuf {
    store.index.clone().unwrap_or_else(|| store.path.clone())
}

/// Exclusive lock on `<index>.lock`, serializing index writers across
/// processes (sqlite's busy timeout stays the backstop).
struct WriteGuard(#[allow(dead_code)] std::fs::File);

fn write_guard(db_path: &Path) -> Result<WriteGuard> {
    let mut lock = db_path.as_os_str().to_owned();
    lock.push(".lock");
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(PathBuf::from(lock))?;
    file.lock()?;
    Ok(WriteGuard(file))
}

fn connect(db_path: &Path) -> Result<Connection> {
    let conn = Connection::open(db_path)?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")?;
    Ok(conn)
}

fn remove_db_files(db_path: &Path) {
    for suffix in ["", "-wal", "-shm"] {
        let mut p = db_path.as_os_str().to_owned();
        p.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(p));
    }
}

/// Why an existing file cannot be used as is.
#[derive(Debug, PartialEq)]
enum Validity {
    Current,
    /// Readable but another version, another store or half-built.
    Stale,
    /// Not a database we can read.
    Corrupt,
}

fn validity(conn: &Connection, root: &Path) -> Validity {
    let check = || -> rusqlite::Result<Validity> {
        let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if version != SCHEMA_VERSION {
            return Ok(Validity::Stale);
        }
        let tables: i64 = conn.query_row(
            "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name IN
             ('meta', 'runes', 'rune_deps', 'rune_links', 'rune_fts', 'changes', 'history', 'identities')",
            [],
            |r| r.get(0),
        )?;
        if tables != 8 {
            return Ok(Validity::Stale);
        }
        // Tables another program rewrote under the same version (the
        // jj-era binary recreates `runes` in its own schema, e2e-migration
        // H2) lack the columns this build reads: the probe fails, Stale.
        conn.prepare(&format!(
            "SELECT {ROW_COLUMNS}, runes.touched, runes.hash, runes.state FROM runes LIMIT 0"
        ))?;
        let stored: Option<String> = conn
            .query_row("SELECT value FROM meta WHERE key = 'root'", [], |r| {
                r.get(0)
            })
            .optional()?;
        Ok(if stored.as_deref() == Some(&root.to_string_lossy()) {
            Validity::Current
        } else {
            Validity::Stale
        })
    };
    match check() {
        Ok(v) => v,
        Err(rusqlite::Error::SqliteFailure(e, _))
            if matches!(
                e.code,
                rusqlite::ErrorCode::NotADatabase | rusqlite::ErrorCode::DatabaseCorrupt
            ) =>
        {
            Validity::Corrupt
        }
        // A missing table: an older layout.
        Err(_) => Validity::Stale,
    }
}

impl Index {
    /// Open the index of `store` (its file at [`cache_path`]), rebuilding
    /// it when it cannot be used, with an engine of its own: the handle
    /// shares nothing with other threads. An error on a later call for
    /// which [`Error::is_corrupt_db`] is true means sqlite found the file
    /// damaged: drop the handle and call [`rebuild_cache`], then open
    /// again.
    pub fn open(store: &Store) -> Result<Index> {
        let index = Self::open_with(store, Arc::new(Engine::open(&store.path)?))?;
        index.catch_up()?;
        Ok(index)
    }

    /// Open the store's index with `engine`, rebuilding it when it cannot
    /// be used.
    fn open_with(store: &Store, engine: Arc<Engine>) -> Result<Index> {
        let db_path = cache_path(store)?;
        let root = store.path.clone();
        if db_path.exists() {
            if let Ok(conn) = connect(&db_path) {
                if validity(&conn, &root) == Validity::Current {
                    return Ok(Index {
                        conn,
                        db_path,
                        root,
                        engine,
                    });
                }
            }
        }
        let guard = write_guard(&db_path)?;
        if !db_path.exists() {
            // A WAL left by a deleted index must not replay into a new one.
            remove_db_files(&db_path);
        }
        let mut conn = match connect(&db_path) {
            Ok(conn) => conn,
            Err(_) => {
                remove_db_files(&db_path);
                connect(&db_path)?
            }
        };
        match validity(&conn, &root) {
            Validity::Current => {}
            Validity::Corrupt => {
                drop(conn);
                remove_db_files(&db_path);
                conn = connect(&db_path)?;
                rebuild(&conn, &engine, &root)?;
            }
            Validity::Stale => {
                if rebuild(&conn, &engine, &root).is_err() {
                    drop(conn);
                    remove_db_files(&db_path);
                    conn = connect(&db_path)?;
                    rebuild(&conn, &engine, &root)?;
                }
            }
        }
        drop(guard);
        Ok(Index {
            conn,
            db_path,
            root,
            engine,
        })
    }

    fn checkpoint(&self, conn: &Connection) -> Result<(u64, String)> {
        let get = |key: &str| -> Result<String> {
            Ok(conn.query_row("SELECT value FROM meta WHERE key = ?1", [key], |r| r.get(0))?)
        };
        let changes: u64 = get("changes")?.parse().unwrap_or(0);
        Ok((changes, get("state")?))
    }

    /// Ingest the changes the channel has beyond the checkpoint.
    fn catch_up(&self) -> Result<()> {
        self.catch_up_paths().map(drop)
    }

    /// [`Index::catch_up`], returning the paths it ingested whose file holds
    /// what the channel now outputs for it (none after a rebuild).
    fn catch_up_paths(&self) -> Result<BTreeSet<String>> {
        let position = self.engine.channel_position()?;
        let (changes, state) = self.checkpoint(&self.conn)?;
        if position.changes == changes && position.state == state {
            return Ok(BTreeSet::new());
        }
        let _guard = write_guard(&self.db_path)?;
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        // Another process may have ingested while this one waited.
        let (changes, state) = self.checkpoint(&tx)?;
        let position = self.engine.channel_position()?;
        if position.changes == changes && position.state == state {
            tx.commit()?;
            return Ok(BTreeSet::new());
        }
        let intact = changes > 0 && self.engine.has_state_at(&state, changes - 1)?;
        if !intact {
            rebuild(&tx, &self.engine, &self.root)?;
            tx.commit()?;
            return Ok(BTreeSet::new());
        }
        let laps = Laps::new("catch-up");
        let feed = self.engine.changes_since(changes)?;
        laps.lap(&format!("{} changes read", feed.changes.len()));
        INGESTS.with(|n| n.set(n.get() + 1));
        let ingested = ingest_feed(&tx, &self.engine, &self.root, &feed.changes)?;
        set_checkpoint(&tx, &feed.position)?;
        tx.commit()?;
        laps.lap("ingested");
        Ok(ingested)
    }

    fn write<R>(&self, f: impl FnOnce(&Transaction<'_>) -> Result<R>) -> Result<R> {
        let _guard = write_guard(&self.db_path)?;
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        let out = f(&tx)?;
        tx.commit()?;
        Ok(out)
    }
}

thread_local! {
    static INGESTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How many channel ingests this process ran (test hook).
pub fn ingests() -> usize {
    INGESTS.with(|n| n.get())
}

static RECORDED_READS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// How many files' recorded contents the index read in this process (test
/// hook: a read after a rebuild reads none).
pub fn recorded_reads() -> usize {
    RECORDED_READS.load(std::sync::atomic::Ordering::Relaxed)
}

static FILE_INGESTS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Rune files ingested from disk in this process (test hook).
pub fn file_ingests() -> usize {
    FILE_INGESTS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Unknown graph content must never certify a draft's bytes as recorded.
fn read_recorded(reader: &engine::RecordedReader<'_>, rel: &str) -> Result<Option<String>> {
    RECORDED_READS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    match reader.bytes(Path::new(rel)) {
        Ok(b) => Ok(b.map(|b| scan::hash(&b))),
        Err(e) if e.to_string().starts_with(engine::UNREADABLE) => Ok(None),
        Err(e) => Err(e),
    }
}

/// The store's index, opened once per process and caught up on each call.
fn get(store: &Store) -> Result<Rc<Index>> {
    get_caught_up(store).map(|(index, _)| index)
}

/// [`get`], with the paths its catch-up ingested.
fn get_caught_up(store: &Store) -> Result<(Rc<Index>, BTreeSet<String>)> {
    let key = open_key(store);
    if let Some(index) = OPEN.with(|m| m.borrow().get(&key).cloned()) {
        let ingested = index.catch_up_paths()?;
        return Ok((index, ingested));
    }
    let index = Rc::new(Index::open_with(store, engine::shared(&store.path)?)?);
    let ingested = index.catch_up_paths()?;
    OPEN.with(|m| m.borrow_mut().insert(key, index.clone()));
    Ok((index, ingested))
}

/// The index only when one is already open or current on disk: no
/// rebuild, no catch-up (id lookups verify what they get).
fn peek(store: &Store) -> Option<Rc<Index>> {
    if let Some(index) = OPEN.with(|m| m.borrow().get(&open_key(store)).cloned()) {
        return Some(index);
    }
    let db_path = cache_path(store).ok()?;
    if !db_path.exists() {
        return None;
    }
    let conn = connect(&db_path).ok()?;
    if validity(&conn, &store.path) != Validity::Current {
        return None;
    }
    let engine = engine::shared(&store.path).ok()?;
    let index = Rc::new(Index {
        conn,
        db_path,
        root: store.path.clone(),
        engine,
    });
    OPEN.with(|m| m.borrow_mut().insert(open_key(store), index.clone()));
    Some(index)
}

const SCHEMA: &str = "
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE runes (
  rowid INTEGER PRIMARY KEY,
  path TEXT NOT NULL UNIQUE,
  id TEXT NOT NULL,
  short_id TEXT NOT NULL,
  project TEXT NOT NULL,
  kind TEXT NOT NULL,
  status TEXT NOT NULL,
  state TEXT NOT NULL,
  assignee TEXT NOT NULL,
  title TEXT NOT NULL,
  labels TEXT NOT NULL,
  archived INTEGER NOT NULL,
  blocked INTEGER NOT NULL DEFAULT 0,
  conflict INTEGER NOT NULL,
  vertex TEXT,
  created INTEGER,
  updated INTEGER,
  touched INTEGER NOT NULL,
  size INTEGER NOT NULL,
  mtime_ns INTEGER NOT NULL,
  hash TEXT NOT NULL,
  recorded TEXT
);
CREATE TABLE rune_deps (rune INTEGER NOT NULL, dep_id TEXT NOT NULL, PRIMARY KEY (rune, dep_id)) WITHOUT ROWID;
CREATE TABLE rune_links (rune INTEGER NOT NULL, kind TEXT NOT NULL, target TEXT NOT NULL, PRIMARY KEY (rune, kind, target)) WITHOUT ROWID;
CREATE VIRTUAL TABLE rune_fts USING fts5(title, body);
CREATE TABLE changes (
  seq INTEGER PRIMARY KEY,
  hash TEXT NOT NULL,
  timestamp INTEGER NOT NULL,
  authors TEXT NOT NULL,
  message TEXT NOT NULL,
  batch TEXT
);
CREATE INDEX idx_changes_hash ON changes(hash);
CREATE TABLE history (vertex TEXT NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY (vertex, seq)) WITHOUT ROWID;
CREATE TABLE identities (old_id TEXT PRIMARY KEY, new_id TEXT NOT NULL);
";

/// Secondary indexes, created after a cold rebuild's bulk insert.
const INDEXES: &str = "
CREATE INDEX idx_runes_id ON runes(id);
CREATE INDEX idx_runes_short ON runes(short_id);
CREATE INDEX idx_runes_vertex ON runes(vertex);
CREATE INDEX idx_runes_touched ON runes(touched DESC, id, path);
CREATE INDEX idx_runes_scope ON runes(project, archived, state, conflict);
CREATE INDEX idx_runes_assignee ON runes(assignee);
CREATE INDEX idx_rune_deps_dep ON rune_deps(dep_id);
CREATE INDEX idx_rune_links_target ON rune_links(target);
CREATE INDEX idx_history_seq ON history(seq);
";

const DROP: &str = "
DROP TABLE IF EXISTS meta;
DROP TABLE IF EXISTS runes;
DROP TABLE IF EXISTS rune_deps;
DROP TABLE IF EXISTS rune_links;
DROP TABLE IF EXISTS rune_fts;
DROP TABLE IF EXISTS changes;
DROP TABLE IF EXISTS history;
DROP TABLE IF EXISTS identities;
";

fn set_checkpoint(conn: &Connection, position: &engine::LogPosition) -> Result<()> {
    conn.execute(
        "INSERT OR REPLACE INTO meta (key, value) VALUES ('changes', ?1), ('state', ?2)",
        params![position.changes.to_string(), position.state],
    )?;
    Ok(())
}

/// Every field of every author entry (a person's key, an agent's role and
/// session), so attribution and signature checks read from the index see
/// what the change says.
fn authors_text(authors: &[engine::Author]) -> String {
    let entries: Vec<serde_json::Value> = authors
        .iter()
        .map(|a| {
            let mut map = serde_json::Map::new();
            for (k, v) in &a.extra {
                map.insert(k.clone(), v.clone().into());
            }
            map.insert("name".into(), a.name.clone().into());
            map.insert("email".into(), a.email.clone().into());
            map.insert("key".into(), a.key.clone().into());
            serde_json::Value::Object(map)
        })
        .collect();
    serde_json::Value::Array(entries).to_string()
}

fn authors_from(text: &str) -> Vec<engine::Author> {
    let Ok(serde_json::Value::Array(entries)) = serde_json::from_str(text) else {
        return Vec::new();
    };
    entries
        .into_iter()
        .filter_map(|entry| match entry {
            serde_json::Value::Object(map) => Some(map),
            _ => None,
        })
        .map(|map| {
            let mut author = engine::Author::default();
            for (k, v) in map {
                let v = v.as_str().unwrap_or_default().to_string();
                match k.as_str() {
                    "name" => author.name = v,
                    "email" => author.email = v,
                    "key" => author.key = v,
                    _ => {
                        author.extra.insert(k, v);
                    }
                }
            }
            author
        })
        .collect()
}

fn insert_changes(conn: &Connection, changes: &[FedChange]) -> Result<()> {
    let mut change_stmt = conn.prepare(
        "INSERT OR REPLACE INTO changes (seq, hash, timestamp, authors, message, batch) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
    )?;
    let mut hist_stmt =
        conn.prepare("INSERT OR IGNORE INTO history (vertex, seq) VALUES (?1, ?2)")?;
    for c in changes {
        change_stmt.execute(params![
            c.seq as i64,
            c.hash.to_string(),
            c.timestamp,
            authors_text(&c.authors),
            c.message,
            c.batch
        ])?;
        for key in &c.files {
            hist_stmt.execute(params![key, c.seq as i64])?;
        }
    }
    Ok(())
}

/// Cold rebuild, inside the caller's transaction (or autocommit on a
/// fresh connection, where it opens its own).
fn rebuild(conn: &Connection, engine: &Engine, root: &Path) -> Result<()> {
    if std::io::IsTerminal::is_terminal(&std::io::stderr()) {
        eprintln!("Building the index of {} ...", root.display());
    }
    let own_tx = conn.is_autocommit();
    if own_tx {
        conn.execute_batch("BEGIN IMMEDIATE")?;
    }
    let result = rebuild_in(conn, engine, root);
    if own_tx {
        if result.is_ok() {
            conn.execute_batch("COMMIT")?;
        } else {
            let _ = conn.execute_batch("ROLLBACK");
        }
    }
    result
}

/// Phase times of one index operation on stderr, when `RUNES_INDEX_TIMING`
/// is set (a profiling aid; nothing reads it).
struct Laps {
    what: &'static str,
    clock: Option<std::time::Instant>,
}

impl Laps {
    fn new(what: &'static str) -> Laps {
        Laps {
            what,
            clock: std::env::var_os("RUNES_INDEX_TIMING").map(|_| std::time::Instant::now()),
        }
    }

    fn lap(&self, step: &str) {
        if let Some(clock) = self.clock {
            eprintln!("index {}: {step} at {:?}", self.what, clock.elapsed());
        }
    }
}

fn rebuild_in(conn: &Connection, engine: &Engine, root: &Path) -> Result<()> {
    let laps = Laps::new("rebuild");
    let lap = |step: &str| laps.lap(step);
    // Old names are not derivable from the files: carry them over from
    // the index being replaced, when it is readable.
    let identities: Vec<(String, String)> = conn
        .prepare("SELECT old_id, new_id FROM identities")
        .and_then(|mut stmt| {
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap_or_default();
    conn.execute_batch(DROP)?;
    conn.execute_batch(SCHEMA)?;
    {
        let mut stmt =
            conn.prepare("INSERT OR REPLACE INTO identities (old_id, new_id) VALUES (?1, ?2)")?;
        for (old, new) in &identities {
            stmt.execute([old, new])?;
        }
    }
    // One big transaction: keep its pages in memory rather than spilling.
    conn.execute_batch("PRAGMA cache_size = -262144")?;
    let feed = engine.changes_since(0)?;
    lap("feed read");
    let keys: HashMap<String, String> = engine.file_keys()?.into_iter().collect();
    // Reading files alongside the feed was slower (I/O contention, measured).
    let rels = scan::walk(root, None);
    lap("files listed");
    insert_changes(conn, &feed.changes)?;
    lap("history inserted");
    // Created/updated per file key: the earliest and the latest change
    // time, as [`key_times`] computes them.
    let mut times: HashMap<&str, (i64, i64)> = HashMap::new();
    for c in &feed.changes {
        for key in &c.files {
            times
                .entry(key.as_str())
                .and_modify(|t| {
                    t.0 = t.0.min(c.timestamp);
                    t.1 = t.1.max(c.timestamp);
                })
                .or_insert((c.timestamp, c.timestamp));
        }
    }
    // Reading the graph avoids trusting copied files' timestamps or contents.
    let snapshot = engine.recorded_snapshot()?;
    {
        let mut ins = Inserter::new(conn, None)?;
        scan::scan_stream(
            root,
            &rels,
            || snapshot.reader(),
            |reader, s| {
                if !keys.contains_key(&s.rel) {
                    return Ok(None);
                }
                read_recorded(reader, &s.rel)
            },
            |batch| {
                for (s, recorded) in batch {
                    let vertex = keys.get(&s.rel).map(String::as_str);
                    let (created, updated) = vertex
                        .and_then(|k| times.get(k))
                        .map(|(c, u)| (Some(*c), Some(*u)))
                        .unwrap_or((None, None));
                    ins.insert(&s, vertex, created, updated, recorded.as_deref())?;
                }
                Ok(())
            },
        )?;
    }
    drop(snapshot);
    lap("files read and rows inserted");
    conn.execute_batch(INDEXES)?;
    lap("indexes built");
    conn.execute_batch(
        "UPDATE runes SET blocked = EXISTS (
           SELECT 1 FROM rune_deps d LEFT JOIN runes r ON r.id = d.dep_id
           WHERE d.rune = runes.rowid AND ((r.state != 'closed' AND r.archived != 2) OR (r.state IS NULL AND instr(d.dep_id, ':') = 0)))",
    )?;
    conn.execute(
        "INSERT OR REPLACE INTO meta (key, value) VALUES ('root', ?1)",
        [root.to_string_lossy()],
    )?;
    set_checkpoint(conn, &feed.position)?;
    // Statistics, so a page in `touched` order walks that index instead of
    // sorting the store.
    conn.execute_batch("ANALYZE")?;
    lap("analyzed");
    conn.execute_batch("PRAGMA cache_size = -2000")?;
    conn.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    Ok(())
}

const TOUCHED: &str = "CASE
  WHEN vertex IS NULL OR recorded IS NOT hash
    THEN max(coalesce(updated, 0), mtime_ns / 1000000000)
  ELSE coalesce(updated, mtime_ns / 1000000000) END";

/// The sort time of a row, as [`TOUCHED`] computes it: the file's
/// mtime when it holds unrecorded content, else its last change.
fn touched(
    tracked: bool,
    recorded: Option<&str>,
    hash: &str,
    updated: Option<i64>,
    mtime_ns: i64,
) -> i64 {
    let mtime = mtime_ns / 1_000_000_000;
    let unrecorded = !tracked || recorded != Some(hash);
    if unrecorded {
        updated.unwrap_or(0).max(mtime)
    } else {
        updated.unwrap_or(mtime)
    }
}

/// Search rows deferred within an ingest transaction. SQLite flushes its
/// pending FTS index whenever rowids go backwards; alternating an old row's
/// deletion and a newly allocated row's insertion would flush for every file.
#[derive(Default)]
struct FtsBatch(BTreeMap<i64, Option<(String, String)>>);

impl FtsBatch {
    fn flush(self, conn: &Connection) -> Result<()> {
        let mut delete = conn.prepare_cached("DELETE FROM rune_fts WHERE rowid = ?1")?;
        let mut insert =
            conn.prepare_cached("INSERT INTO rune_fts (rowid, title, body) VALUES (?1, ?2, ?3)")?;
        // FTS stores its own old content: it is still available even when the
        // main row has gone. Clear every touched row before inserting its final
        // value, including rowids reused or removed again during this ingest.
        for rowid in self.0.keys() {
            delete.execute([rowid])?;
        }
        for (rowid, text) in self.0 {
            if let Some((title, body)) = text {
                insert.execute(params![rowid, title, body])?;
            }
        }
        Ok(())
    }
}

struct Inserter<'c> {
    conn: &'c Connection,
    row: rusqlite::CachedStatement<'c>,
    fts: rusqlite::CachedStatement<'c>,
    dep: rusqlite::CachedStatement<'c>,
    link: rusqlite::CachedStatement<'c>,
    pending_fts: Option<&'c mut FtsBatch>,
}

impl<'c> Inserter<'c> {
    fn new(conn: &'c Connection, pending_fts: Option<&'c mut FtsBatch>) -> Result<Self> {
        Ok(Inserter {
            conn,
            row: conn.prepare_cached(
                "INSERT INTO runes (path, id, short_id, project, kind, status, state, assignee, title, labels, archived, conflict, vertex, created, updated, size, mtime_ns, hash, recorded, touched)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20)"
            )?,
            fts: conn.prepare_cached("INSERT INTO rune_fts (rowid, title, body) VALUES (?1, ?2, ?3)")?,
            dep: conn.prepare_cached("INSERT OR IGNORE INTO rune_deps (rune, dep_id) VALUES (?1, ?2)")?,
            link: conn.prepare_cached(
                "INSERT OR IGNORE INTO rune_links (rune, kind, target) VALUES (?1, ?2, ?3)",
            )?,
            pending_fts,
        })
    }

    fn insert(
        &mut self,
        s: &Scanned,
        vertex: Option<&str>,
        created: Option<i64>,
        updated: Option<i64>,
        recorded: Option<&str>,
    ) -> Result<i64> {
        let e = &s.entry;
        self.row.execute(params![
            s.rel,
            e.id,
            e.short_id(),
            e.project(),
            e.kind,
            e.status,
            e.state(),
            e.assignee,
            e.title,
            e.labels.join(","),
            archived_code(e),
            e.conflict,
            vertex,
            created,
            updated,
            s.stat.size,
            s.stat.mtime_ns,
            s.hash,
            recorded,
            touched(
                vertex.is_some(),
                recorded,
                &s.hash,
                updated,
                s.stat.mtime_ns
            )
        ])?;
        let rowid = self.conn.last_insert_rowid();
        // An unparsable file's title comes from its name: search sees only
        // its text.
        let fts_title = if e.conflict >= scan::UNPARSABLE {
            ""
        } else {
            e.title.as_str()
        };
        if let Some(pending) = &mut self.pending_fts {
            pending
                .0
                .insert(rowid, Some((fts_title.to_string(), e.body.clone())));
        } else {
            self.fts.execute(params![rowid, fts_title, e.body])?;
        }
        for dep in &e.deps {
            self.dep.execute(params![rowid, dep])?;
        }
        for (kind, target) in &e.relations {
            self.link.execute(params![rowid, kind, target])?;
        }
        if let Some(milestone) = &e.milestone {
            self.link.execute(params![rowid, "milestone", milestone])?;
        }
        Ok(rowid)
    }
}

/// How a re-ingested row learns what was last recorded.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Recorded<'a> {
    /// The hash of the recorded content, read from the channel by the
    /// caller; unknown when recorded content is unreadable.
    Read(Option<&'a str>),
    /// Unchanged: the row's earlier value (an edit made outside Runes, or a
    /// draft save); read from the channel when there is no earlier row.
    Keep,
}

struct OldRow {
    rowid: i64,
    id: String,
    path: String,
    vertex: Option<String>,
    recorded: Option<String>,
}

fn old_rows(conn: &Connection, sql: &str, arg: &str) -> Result<Vec<OldRow>> {
    let mut stmt = conn.prepare_cached(sql)?;
    let rows = stmt.query_map([arg], |r| {
        Ok(OldRow {
            rowid: r.get(0)?,
            id: r.get(1)?,
            path: r.get(2)?,
            vertex: r.get(3)?,
            recorded: r.get(4)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

const OLD_COLS: &str = "SELECT rowid, id, path, vertex, recorded FROM runes";

fn delete_row(conn: &Connection, rowid: i64, pending_fts: Option<&mut FtsBatch>) -> Result<()> {
    if let Some(pending) = pending_fts {
        pending.0.insert(rowid, None);
    } else {
        conn.prepare_cached("DELETE FROM rune_fts WHERE rowid = ?1")?
            .execute([rowid])?;
    }
    for sql in [
        "DELETE FROM rune_deps WHERE rune = ?1",
        "DELETE FROM rune_links WHERE rune = ?1",
        "DELETE FROM runes WHERE rowid = ?1",
    ] {
        conn.prepare_cached(sql)?.execute([rowid])?;
    }
    Ok(())
}

/// Created and updated times of a file key, from the history index.
fn key_times(conn: &Connection, key: &str) -> Result<(Option<i64>, Option<i64>)> {
    Ok(conn
        .prepare_cached(
            "SELECT min(c.timestamp), max(c.timestamp) FROM history h JOIN changes c ON c.seq = h.seq WHERE h.vertex = ?1",
        )?
        .query_row([key], |r| Ok((r.get(0)?, r.get(1)?)))?)
}

/// Bring the row(s) of store-relative `rel` in line with the file on disk:
/// insert, update or delete. Returns the ids touched (old and new).
fn ingest_path(
    conn: &Connection,
    engine: &Engine,
    root: &Path,
    rel: &str,
    rule: Recorded,
) -> Result<Vec<String>> {
    ingest_scanned(conn, engine, root, rel, scan::scan(root, rel), rule, None)
}

/// [`ingest_path`] of a file already read (`None`: it is gone).
fn ingest_scanned(
    conn: &Connection,
    engine: &Engine,
    root: &Path,
    rel: &str,
    scanned: Option<Scanned>,
    rule: Recorded,
    mut pending_fts: Option<&mut FtsBatch>,
) -> Result<Vec<String>> {
    let mut touched = Vec::new();
    let at_path = old_rows(conn, &format!("{OLD_COLS} WHERE path = ?1"), rel)?;
    if scanned.is_some() {
        FILE_INGESTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    let Some(s) = scanned else {
        for old in at_path {
            delete_row(conn, old.rowid, pending_fts.as_deref_mut())?;
            touched.push(old.id);
        }
        return Ok(touched);
    };
    let vertex = engine.file_key(Path::new(rel))?;
    // The rune's earlier row elsewhere: same file key (a move), or same id
    // with its file gone (a shell `mv` not recorded yet).
    let mut previous: Vec<OldRow> = at_path;
    if let Some(key) = &vertex {
        for old in old_rows(conn, &format!("{OLD_COLS} WHERE vertex = ?1"), key)? {
            if !previous.iter().any(|p| p.rowid == old.rowid) {
                previous.push(old);
            }
        }
    }
    for old in old_rows(conn, &format!("{OLD_COLS} WHERE id = ?1"), &s.entry.id)? {
        if old.path != rel
            && !root.join(&old.path).is_file()
            && !previous.iter().any(|p| p.rowid == old.rowid)
        {
            previous.push(old);
        }
    }
    let carried = previous.iter().find(|p| p.path == rel).or(previous.first());
    let vertex = vertex.or_else(|| {
        // An unrecorded `mv` keeps the file's identity until it is recorded.
        carried
            .filter(|p| p.path != rel)
            .and_then(|p| p.vertex.clone())
    });
    let (created, updated) = match &vertex {
        Some(k) => key_times(conn, k)?,
        None => (None, None),
    };
    let recorded = match (rule, carried, &vertex) {
        (_, _, None) => None,
        (Recorded::Read(hash), _, _) => hash.map(str::to_string),
        (Recorded::Keep, Some(p), _) => p.recorded.clone(),
        (Recorded::Keep, None, Some(_)) => recorded_hashes(engine, &[rel])?.pop().flatten(),
    };
    for old in &previous {
        if old.id != s.entry.id && old.vertex.is_some() && old.vertex == vertex {
            conn.execute(
                "INSERT OR REPLACE INTO identities (old_id, new_id) VALUES (?1, ?2)",
                params![old.id, s.entry.id],
            )?;
        }
        delete_row(conn, old.rowid, pending_fts.as_deref_mut())?;
        touched.push(old.id.clone());
    }
    // An id that comes back is no longer an old name.
    conn.prepare_cached("DELETE FROM identities WHERE old_id = ?1")?
        .execute([&s.entry.id])?;
    Inserter::new(conn, pending_fts)?.insert(
        &s,
        vertex.as_deref(),
        created,
        updated,
        recorded.as_deref(),
    )?;
    touched.push(s.entry.id.clone());
    Ok(touched)
}

/// Recompute the blocked flag of `ids` and of every rune depending on one.
fn update_blocked(conn: &Connection, ids: &[String]) -> Result<()> {
    let mut stmt = conn.prepare_cached(
        "UPDATE runes SET blocked = EXISTS (
           SELECT 1 FROM rune_deps d LEFT JOIN runes r ON r.id = d.dep_id
           WHERE d.rune = runes.rowid AND ((r.state != 'closed' AND r.archived != 2) OR (r.state IS NULL AND instr(d.dep_id, ':') = 0)))
         WHERE id = ?1 OR rowid IN (SELECT rune FROM rune_deps WHERE dep_id = ?1)",
    )?;
    let unique: BTreeSet<&String> = ids.iter().collect();
    for id in unique {
        stmt.execute([id])?;
    }
    Ok(())
}

fn ingest_feed(
    conn: &Connection,
    engine: &Engine,
    root: &Path,
    changes: &[FedChange],
) -> Result<BTreeSet<String>> {
    let laps = Laps::new("ingest");
    insert_changes(conn, changes)?;
    laps.lap("history inserted");
    let keys: BTreeSet<&String> = changes.iter().flat_map(|c| c.files.iter()).collect();
    let mut paths: BTreeSet<String> = BTreeSet::new();
    for key in keys {
        if let Some(path) = engine.path_of_key(key)? {
            if path.ends_with(".md") {
                paths.insert(path);
            }
        }
        let mut stmt = conn.prepare_cached("SELECT path FROM runes WHERE vertex = ?1")?;
        for p in stmt.query_map([key], |r| r.get::<_, String>(0))? {
            paths.insert(p?);
        }
    }
    // Files that exist first: a moved file's new path must find its old
    // row (to record the old id) before the old path's row is dropped.
    let (present, gone): (Vec<&str>, Vec<&str>) = paths
        .iter()
        .map(String::as_str)
        .partition(|rel| root.join(rel).is_file());
    laps.lap(&format!("{} paths found", paths.len()));
    // Each reader keeps an independent change cache while rendering the graph.
    let present: Vec<String> = present.into_iter().map(str::to_string).collect();
    let snapshot = engine.recorded_snapshot()?;
    let mut read: HashMap<String, (Scanned, Option<String>)> = HashMap::new();
    scan::scan_stream(
        root,
        &present,
        || snapshot.reader(),
        |reader, s| read_recorded(reader, &s.rel),
        |batch| {
            read.extend(batch.into_iter().map(|(s, h)| (s.rel.clone(), (s, h))));
            Ok(())
        },
    )?;
    drop(snapshot);
    laps.lap("files and recorded read");
    let mut ids = Vec::new();
    let mut settled = BTreeSet::new();
    let mut fts = FtsBatch::default();
    for rel in &present {
        ids.extend(match read.remove(rel) {
            Some((s, hash)) => {
                if hash.as_ref() == Some(&s.hash) {
                    settled.insert(rel.clone());
                }
                ingest_scanned(
                    conn,
                    engine,
                    root,
                    rel,
                    Some(s),
                    Recorded::Read(hash.as_deref()),
                    Some(&mut fts),
                )?
            }
            // Gone since: drop its row.
            None => ingest_scanned(
                conn,
                engine,
                root,
                rel,
                scan::scan(root, rel),
                Recorded::Keep,
                Some(&mut fts),
            )?,
        });
    }
    for rel in gone {
        ids.extend(ingest_scanned(
            conn,
            engine,
            root,
            rel,
            scan::scan(root, rel),
            Recorded::Keep,
            Some(&mut fts),
        )?);
    }
    fts.flush(conn)?;
    laps.lap("rows written");
    update_blocked(conn, &ids)?;
    laps.lap("blocked updated");
    Ok(settled)
}

fn rel_string(rel: &Path) -> String {
    rel.to_string_lossy().replace('\\', "/")
}

/// Re-ingest paths after a write, retaining their graph-derived recorded hashes.
/// The timestamp argument remains accepted for existing callers.
///
/// Catch-up already refreshed files matching the channel; only other paths
/// need a second ingest (including conflicts rendered differently on disk).
pub fn refresh(store: &Store, paths: &[PathBuf], _updated: Option<i64>) -> Result<()> {
    healing(store, || {
        let (index, ingested) = get_caught_up(store)?;
        let paths: Vec<&Path> = paths
            .iter()
            .map(PathBuf::as_path)
            .filter(|rel| !ingested.contains(&rel_string(rel)))
            .collect();
        refresh_on(&index, &paths)
    })
}

fn refresh_on(index: &Index, paths: &[&Path]) -> Result<()> {
    if paths.is_empty() {
        return Ok(());
    }
    index.write(|tx| {
        let mut ids = Vec::new();
        for rel in paths {
            ids.extend(ingest_path(
                tx,
                &index.engine,
                &index.root,
                &rel_string(rel),
                Recorded::Keep,
            )?);
        }
        update_blocked(tx, &ids)
    })
}

/// Re-ingest one rune file if it drifted (what `show`, `diff` and `commit`
/// of it do). Returns its row.
pub fn settle_path(store: &Store, rel: &Path) -> Result<Option<CacheRow>> {
    healing(store, || settle_path_on(&*get(store)?, rel))
}

/// Compare bytes with the channel's cached content hash, ignoring marker labels.
/// Reads the bytes supplied by the caller, so preserved mtimes cannot hide a draft.
pub fn matches_recorded(store: &Store, rel: &Path, bytes: &[u8]) -> Result<bool> {
    healing(store, || {
        let index = get(store)?;
        let recorded: Option<String> = index
            .conn
            .prepare_cached("SELECT recorded FROM runes WHERE path = ?1")?
            .query_row([rel_string(rel)], |row| row.get(0))
            .optional()?
            .flatten();
        Ok(recorded.is_some_and(|hash| hash == scan::hash(bytes)))
    })
}

fn settle_path_on(index: &Index, rel: &Path) -> Result<Option<CacheRow>> {
    let rel = rel_string(rel);
    let rows = query(
        &index.conn,
        &format!("SELECT {ROW_COLUMNS} FROM runes WHERE path = ?1"),
        &[&rel as &dyn rusqlite::types::ToSql],
    )?;
    let missing = rows.is_empty() && index.root.join(&rel).is_file();
    if missing {
        index.write(|tx| {
            let ids = ingest_path(tx, &index.engine, &index.root, &rel, Recorded::Keep)?;
            update_blocked(tx, &ids)
        })?;
    } else if !settle(index, &rows)? {
        return Ok(rows.into_iter().next().map(|r| r.row));
    }
    Ok(query(
        &index.conn,
        &format!("SELECT {ROW_COLUMNS} FROM runes WHERE path = ?1"),
        &[&rel as &dyn rusqlite::types::ToSql],
    )?
    .into_iter()
    .next()
    .map(|r| r.row))
}

/// Recorded hashes from one graph snapshot, unknown for missing/unreadable text.
fn recorded_hashes(engine: &Engine, rels: &[&str]) -> Result<Vec<Option<String>>> {
    let snapshot = engine.recorded_snapshot()?;
    let read = |part: &[&str]| -> Result<Vec<Option<String>>> {
        let reader = snapshot.reader();
        part.iter().map(|rel| read_recorded(&reader, rel)).collect()
    };
    let threads = scan::read_threads(rels.len());
    if threads == 1 {
        return read(rels);
    }
    let chunk = rels.len().div_ceil(threads);
    std::thread::scope(|s| {
        let handles: Vec<_> = rels
            .chunks(chunk)
            .map(|p| s.spawn(move || read(p)))
            .collect();
        let mut out = Vec::with_capacity(rels.len());
        for h in handles {
            out.extend(
                h.join()
                    .map_err(|_| Error::new("reading recorded files panicked"))??,
            );
        }
        Ok(out)
    })
}

/// Stat the rows a read is about to return and re-ingest the ones that
/// drifted. True when anything changed (the caller queries again).
fn settle(index: &Index, rows: &[RawRow]) -> Result<bool> {
    let drifted: Vec<&RawRow> = rows
        .iter()
        .filter(|row| {
            !scan::stat(&index.root.join(&row.row.path))
                .is_some_and(|st| st.size == row.size && st.mtime_ns == row.mtime_ns)
        })
        .collect();
    if drifted.is_empty() {
        return Ok(false);
    }
    let laps = Laps::new("settle");
    // The files are read before the write transaction, on several threads.
    let drifted_paths: Vec<&str> = drifted.iter().map(|r| r.row.path.as_str()).collect();
    let on_disk = scan::stat_hash_all(&index.root, &drifted_paths);
    laps.lap(&format!("{} drifted, read", drifted.len()));
    index.write(|tx| {
        let mut ids = Vec::new();
        for (row, disk) in drifted.iter().zip(&on_disk) {
            let path = &row.row.path;
            if restat(tx, path, disk.as_ref())? {
                continue;
            }
            if index.root.join(path).is_file() {
                ids.extend(ingest_path(
                    tx,
                    &index.engine,
                    &index.root,
                    path,
                    Recorded::Keep,
                )?);
                continue;
            }
            // Gone: moved by hand (found by its id's file name) or deleted.
            let moved = if crate::model::parse_full_id(&row.row.id).is_ok() {
                layout::resolve(&index.root, &row.row.id).unwrap_or_default()
            } else {
                Vec::new()
            };
            for new in &moved {
                ids.extend(ingest_path(
                    tx,
                    &index.engine,
                    &index.root,
                    &rel_string(new),
                    Recorded::Keep,
                )?);
            }
            ids.extend(ingest_path(
                tx,
                &index.engine,
                &index.root,
                path,
                Recorded::Keep,
            )?);
        }
        update_blocked(tx, &ids)
    })?;
    laps.lap("written");
    Ok(true)
}

/// A file whose stat changed but whose content did not (a touch, a copy, a
/// restore): update its stat, and its sort time when that follows the
/// mtime. `disk` is the file's stat and hash, read before the transaction
/// (stat before read: a write racing the read leaves a stale stat, which
/// the next read heals). True when that was all.
fn restat(conn: &Connection, rel: &str, disk: Option<&(scan::Stat, String)>) -> Result<bool> {
    let Some((st, hash)) = disk else {
        return Ok(false);
    };
    let updated = conn
        .prepare_cached("UPDATE runes SET size = ?1, mtime_ns = ?2 WHERE path = ?3 AND hash = ?4")?
        .execute(params![st.size, st.mtime_ns, rel, hash])?;
    if updated == 0 {
        return Ok(false);
    }
    // Most rows sort by their last change, not their mtime: leave those
    // (and the index on `touched`) alone.
    conn.prepare_cached(&format!(
        "UPDATE runes SET touched = {TOUCHED} WHERE path = ?1 AND touched IS NOT {TOUCHED}"
    ))?
    .execute([rel])?;
    Ok(true)
}

/// Stat every file of the scope (one project or the store) and re-ingest
/// what was created, changed, moved or deleted outside Runes.
fn fresh_scan(index: &Index, project: Option<&str>) -> Result<()> {
    let on_disk = scan::walk_stat(&index.root, project);
    let mut known: HashMap<String, (i64, i64)> = HashMap::new();
    {
        let (sql, arg) = match project {
            Some(p) => (
                "SELECT path, size, mtime_ns FROM runes WHERE project = ?1",
                p.to_string(),
            ),
            None => (
                "SELECT path, size, mtime_ns FROM runes WHERE ?1 = ?1",
                String::new(),
            ),
        };
        let mut stmt = index.conn.prepare(sql)?;
        for row in stmt.query_map([arg], |r| {
            Ok((r.get::<_, String>(0)?, (r.get(1)?, r.get(2)?)))
        })? {
            let (path, st) = row?;
            known.insert(path, st);
        }
    }
    let mut changed: Vec<String> = Vec::new();
    for (rel, st) in on_disk {
        match known.remove(&rel) {
            Some((size, mtime)) if st.size == size && st.mtime_ns == mtime => {}
            _ => changed.push(rel),
        }
    }
    // Rows whose file is gone (new paths of moved files come first, so
    // their row is found by id while the old file is missing).
    let gone: Vec<String> = known.into_keys().collect();
    if changed.is_empty() && gone.is_empty() {
        return Ok(());
    }
    let laps = Laps::new("fresh scan");
    let changed_paths: Vec<&str> = changed.iter().map(String::as_str).collect();
    let on_disk = scan::stat_hash_all(&index.root, &changed_paths);
    laps.lap(&format!(
        "{} changed, {} gone, read",
        changed.len(),
        gone.len()
    ));
    index.write(|tx| {
        let mut ids = Vec::new();
        let disk = on_disk
            .iter()
            .map(Option::as_ref)
            .chain(gone.iter().map(|_| None));
        for (rel, disk) in changed.iter().chain(gone.iter()).zip(disk) {
            if restat(tx, rel, disk)? {
                continue;
            }
            ids.extend(ingest_path(
                tx,
                &index.engine,
                &index.root,
                rel,
                Recorded::Keep,
            )?);
        }
        update_blocked(tx, &ids)
    })?;
    laps.lap("written");
    Ok(())
}

/// Run a read or write of the index; when sqlite finds the file damaged
/// (a bad page that the open-time check cannot see), drop the file and run
/// it once more against a rebuilt index.
fn healing<R>(store: &Store, f: impl Fn() -> Result<R>) -> Result<R> {
    match f() {
        Err(e) if e.is_corrupt_db() => {
            OPEN.with(|m| m.borrow_mut().remove(&open_key(store)));
            let db_path = cache_path(store)?;
            {
                let _guard = write_guard(&db_path)?;
                remove_db_files(&db_path);
            }
            f()
        }
        other => other,
    }
}

/// A cold rebuild, now (what `store doctor` does).
pub fn rebuild_cache(store: &Store) -> Result<()> {
    let db_path = cache_path(store)?;
    OPEN.with(|m| m.borrow_mut().remove(&open_key(store)));
    let _guard = write_guard(&db_path)?;
    let engine = engine::shared(&store.path)?;
    let conn = match connect(&db_path) {
        Ok(conn) => conn,
        Err(_) => {
            remove_db_files(&db_path);
            connect(&db_path)?
        }
    };
    if rebuild(&conn, &engine, &store.path).is_err() {
        drop(conn);
        remove_db_files(&db_path);
        let conn = connect(&db_path)?;
        rebuild(&conn, &engine, &store.path)?;
    }
    Ok(())
}

/// Benchmark support: move the index file's checkpoint `n` changes back,
/// forgetting their history, so the next read ingests them again.
#[doc(hidden)]
pub fn rewind_checkpoint(db_path: &Path, store_root: &Path, n: u64) -> Result<()> {
    let engine = Engine::open(store_root)?;
    let conn = connect(db_path)?;
    let changes: u64 = conn
        .query_row("SELECT value FROM meta WHERE key = 'changes'", [], |r| {
            r.get::<_, String>(0)
        })?
        .parse()
        .unwrap_or(0);
    let target = changes.saturating_sub(n).max(1);
    let state = engine.state_after(target)?;
    conn.execute("DELETE FROM history WHERE seq >= ?1", [target as i64])?;
    conn.execute("DELETE FROM changes WHERE seq >= ?1", [target as i64])?;
    set_checkpoint(
        &conn,
        &engine::LogPosition {
            changes: target,
            state,
        },
    )?;
    Ok(())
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

    // A conflicted row matches any status and kind: it stays visible
    // (rn-2ki).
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
                    "runes.state = ?".to_string()
                }
            })
            .collect();
        conditions.push(format!("({} OR runes.conflict != 0)", clauses.join(" OR ")));
    }

    if let Some(ref kind) = filter.kind {
        conditions.push("(runes.kind = ? OR runes.conflict != 0)".to_string());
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
        Some(ArchivedMode::Exclude) => conditions.push("runes.archived = 0".to_string()),
        Some(ArchivedMode::Only) => conditions.push("runes.archived = 1".to_string()),
        Some(ArchivedMode::Include) => conditions.push("runes.archived <= 1".to_string()),
        Some(ArchivedMode::IncludeDeleted) | None => {}
    }

    if let Some(blocked) = filter.blocked {
        conditions.push(format!("runes.blocked = {}", if blocked { 1 } else { 0 }));
    }

    // --blocked-by X: runes that depend on X
    if let Some(ref blocked_by_id) = filter.blocked_by {
        joins.push("JOIN rune_deps bd ON bd.rune = runes.rowid".to_string());
        conditions.push("bd.dep_id = ?".to_string());
        param_values.push(Box::new(blocked_by_id.clone()));
    }

    // --blocks X: runes that are a dep OF X (i.e. X depends on this rune)
    if let Some(ref blocks_id) = filter.blocks {
        joins.push(
            "JOIN rune_deps bl ON bl.dep_id = runes.id JOIN runes bx ON bx.rowid = bl.rune"
                .to_string(),
        );
        conditions.push("bx.id = ?".to_string());
        param_values.push(Box::new(blocks_id.clone()));
    }

    FilterSql {
        joins,
        conditions,
        params: param_values,
    }
}

const ROW_COLUMNS: &str = "runes.id, runes.project, runes.kind, runes.status, runes.assignee, runes.title, runes.path, runes.labels, runes.updated, runes.blocked, runes.archived, runes.created, runes.vertex IS NULL, (runes.vertex IS NOT NULL AND runes.recorded IS NOT runes.hash), runes.conflict, runes.size, runes.mtime_ns";

/// A row with what drift checks need.
struct RawRow {
    row: CacheRow,
    size: i64,
    mtime_ns: i64,
}

fn map_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawRow> {
    let labels_str: String = row.get(7)?;
    let labels = if labels_str.is_empty() {
        Vec::new()
    } else {
        labels_str.split(',').map(|s| s.to_string()).collect()
    };
    Ok(RawRow {
        row: CacheRow {
            id: row.get(0)?,
            project: row.get(1)?,
            kind: row.get(2)?,
            status: row.get(3)?,
            assignee: row.get(4)?,
            title: row.get(5)?,
            path: row.get(6)?,
            labels,
            updated: row.get(8)?,
            blocked: row.get::<_, i32>(9)? != 0,
            archived: row.get::<_, i32>(10)? != 0,
            deleted: row.get::<_, i32>(10)? == ARCHIVED_DELETED,
            created: row.get(11)?,
            draft: row.get(12)?,
            modified: row.get(13)?,
            conflict: row.get(14)?,
        },
        size: row.get(15)?,
        mtime_ns: row.get(16)?,
    })
}

fn query(
    conn: &Connection,
    sql: &str,
    params: &[&dyn rusqlite::types::ToSql],
) -> Result<Vec<RawRow>> {
    let mut stmt = conn.prepare_cached(sql)?;
    let rows = stmt.query_map(params, map_row)?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

fn where_clause(conditions: &[String]) -> String {
    if conditions.is_empty() {
        "1=1".to_string()
    } else {
        conditions.join(" AND ")
    }
}

fn limit_sql(page: &Page) -> String {
    match page.limit {
        Some(n) => format!(" LIMIT {n} OFFSET {}", page.offset),
        None if page.offset > 0 => format!(" LIMIT -1 OFFSET {}", page.offset),
        None => String::new(),
    }
}

/// Rounds of page-by-page settling before the whole scope is scanned.
const SETTLE_ROUNDS: usize = 4;
/// Rounds after which a read gives up: files kept changing under it.
const SETTLE_LIMIT: usize = 1000;

/// Run a listing query until no row it returns has drifted, so a returned
/// row never shows stale fields. Each round re-ingests the rows the last
/// one returned; when drifted rows keep replacing each other (a bulk edit
/// moving rows out of the filter), the scope is scanned once instead.
fn settled_rows(
    index: &Index,
    sql: &str,
    params: &[Box<dyn rusqlite::types::ToSql>],
    check_stat: bool,
    project: Option<&str>,
) -> Result<Vec<CacheRow>> {
    let refs: Vec<&dyn rusqlite::types::ToSql> = params.iter().map(|p| p.as_ref()).collect();
    let mut rows = query(&index.conn, sql, &refs)?;
    for round in 1.. {
        if round > SETTLE_LIMIT {
            return Err(Error::new(
                "the store kept changing during the read; run it again",
            ));
        }
        if !check_stat || !settle(index, &rows)? {
            break;
        }
        if round == SETTLE_ROUNDS {
            fresh_scan(index, project)?;
        }
        rows = query(&index.conn, sql, &refs)?;
    }
    Ok(rows.into_iter().map(|r| r.row).collect())
}

/// One page of runes matching `filter`.
pub fn list(store: &Store, filter: &CacheFilter, page: &Page) -> Result<Listing> {
    healing(store, || list_on(&*get(store)?, filter, page))
}

fn list_on(index: &Index, filter: &CacheFilter, page: &Page) -> Result<Listing> {
    let fresh = page.fresh || page.limit.is_none();
    if fresh {
        fresh_scan(index, filter.project.as_deref())?;
    }
    let parts = filter_sql(filter);
    let from = format!(
        "FROM runes {} WHERE {}",
        parts.joins.join(" "),
        where_clause(&parts.conditions)
    );
    let sort = page.sort.unwrap_or_default();
    // The page walks `idx_runes_touched` in order: the scope terms (rarely
    // selective) must not steer it to a scan and a sort of every row.
    let page_from = from
        .replace("runes.project = ?", "+runes.project = ?")
        .replace("runes.state = ?", "+runes.state = ?")
        .replace("runes.archived = ", "+runes.archived = ")
        .replace("runes.archived <= ", "+runes.archived <= ");
    let sql = format!(
        "SELECT {ROW_COLUMNS} {page_from} ORDER BY {}{}",
        sort.order_sql(),
        limit_sql(page)
    );
    let rows = settled_rows(
        index,
        &sql,
        &parts.params,
        !fresh,
        filter.project.as_deref(),
    )?;
    let short_page = page.limit.is_some_and(|l| rows.len() < l);
    let total = if (page.limit.is_none() && page.offset == 0) || (short_page && !rows.is_empty()) {
        page.offset + rows.len()
    } else {
        count(
            &index.conn,
            &format!("SELECT count(*) {from}"),
            &parts.params,
        )?
    };
    Ok(Listing { rows, total })
}

fn count(
    conn: &Connection,
    sql: &str,
    params: &[Box<dyn rusqlite::types::ToSql>],
) -> Result<usize> {
    let refs: Vec<&dyn rusqlite::types::ToSql> = params.iter().map(|p| p.as_ref()).collect();
    let n: i64 = conn
        .prepare_cached(sql)?
        .query_row(refs.as_slice(), |r| r.get(0))?;
    Ok(n as usize)
}

/// Every rune matching `filter`, newest first (no page, no fresh scan).
pub fn query_cache(store: &Store, filter: &CacheFilter) -> Result<Vec<CacheRow>> {
    Ok(list(
        store,
        filter,
        &Page {
            limit: Some(usize::MAX >> 2),
            ..Page::default()
        },
    )?
    .rows)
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

/// Full-text search over titles and bodies (comments included). Every
/// status is searched unless `filter` narrows it. The default order is
/// relevance, title matches weighted above body matches.
pub fn search(store: &Store, term: &str, filter: &CacheFilter, page: &Page) -> Result<Listing> {
    healing(store, || search_on(&*get(store)?, term, filter, page))
}

fn search_on(index: &Index, term: &str, filter: &CacheFilter, page: &Page) -> Result<Listing> {
    let Some(match_expr) = fts_match_expr(term) else {
        return Ok(Listing {
            rows: Vec::new(),
            total: 0,
        });
    };
    let fresh = page.fresh || page.limit.is_none();
    if fresh {
        fresh_scan(index, filter.project.as_deref())?;
    }
    let parts = filter_sql(filter);
    let from = format!(
        "FROM rune_fts CROSS JOIN runes ON runes.rowid = rune_fts.rowid {} WHERE rune_fts MATCH ? AND {}",
        parts.joins.join(" "),
        where_clause(&parts.conditions)
    );
    let order = match page.sort {
        Some(sort) => sort.order_sql(),
        None => "bm25(rune_fts, 10.0, 1.0), runes.touched DESC, runes.id ASC".to_string(),
    };
    let sql = format!(
        "SELECT {ROW_COLUMNS} {from} ORDER BY {order}{}",
        limit_sql(page)
    );
    let mut params: Vec<Box<dyn rusqlite::types::ToSql>> = vec![Box::new(match_expr)];
    params.extend(parts.params);
    let rows = settled_rows(index, &sql, &params, !fresh, filter.project.as_deref())?;
    let total = if page.limit.is_none() && page.offset == 0 {
        rows.len()
    } else {
        count(&index.conn, &format!("SELECT count(*) {from}"), &params)?
    };
    Ok(Listing { rows, total })
}

/// Full-text search, every match (kept for callers without paging).
pub fn search_cache(store: &Store, term: &str, filter: &CacheFilter) -> Result<Vec<CacheRow>> {
    Ok(search(
        store,
        term,
        filter,
        &Page {
            limit: Some(usize::MAX >> 2),
            ..Page::default()
        },
    )?
    .rows)
}

/// The unique indexed path of rune `id`, after catching up an existing index.
/// No usable index or an ambiguous id is `None`; callers can resolve all paths.
pub fn lookup_path(store: &Store, id: &str) -> Result<Option<PathBuf>> {
    healing(store, || lookup_path_in(store, id))
}

fn lookup_path_in(store: &Store, id: &str) -> Result<Option<PathBuf>> {
    let Some(index) = peek(store) else {
        return Ok(None);
    };
    index.catch_up()?;
    let path = unique_value(
        &index.conn,
        "SELECT path FROM runes WHERE id = ?1 LIMIT 2",
        id,
    )?;
    Ok(path.map(PathBuf::from))
}

/// A duplicate id has no single path or status, even when its rows agree.
fn unique_value(conn: &Connection, sql: &str, id: &str) -> Result<Option<String>> {
    let mut stmt = conn.prepare_cached(sql)?;
    let mut rows = stmt.query([id])?;
    let first = rows.next()?.map(|row| row.get(0)).transpose()?;
    Ok(if rows.next()?.is_none() { first } else { None })
}

/// Every path the index holds for rune `id`, after catching it up with the
/// channel, so every recorded rune is in it (rn-ghj: a draft's id taken by
/// a rune that arrived meanwhile). `None` when the store has no index yet:
/// the caller lists the buckets instead.
pub fn paths_of(store: &Store, id: &str) -> Result<Option<Vec<PathBuf>>> {
    if !cache_path(store)?.exists() {
        return Ok(None);
    }
    healing(store, || {
        let index = get(store)?;
        let mut stmt = index
            .conn
            .prepare_cached("SELECT path FROM runes WHERE id = ?1 ORDER BY path")?;
        let rows = stmt.query_map([id], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(PathBuf::from(row?));
        }
        Ok(Some(out))
    })
}

/// Every (id, path) the index holds for a bare short id, across projects.
/// Never rebuilds: no usable index is `None`.
pub fn lookup_short(store: &Store, short: &str) -> Result<Option<Vec<(String, PathBuf)>>> {
    healing(store, || lookup_short_in(store, short))
}

fn lookup_short_in(store: &Store, short: &str) -> Result<Option<Vec<(String, PathBuf)>>> {
    let Some(index) = peek(store) else {
        return Ok(None);
    };
    let mut stmt = index
        .conn
        .prepare_cached("SELECT id, path FROM runes WHERE short_id = ?1")?;
    let rows = stmt.query_map([short], |r| {
        Ok((
            r.get::<_, String>(0)?,
            PathBuf::from(r.get::<_, String>(1)?),
        ))
    })?;
    Ok(Some(rows.collect::<rusqlite::Result<Vec<_>>>()?))
}

/// How many runes the index holds for `project`. Never rebuilds: no
/// usable index is `None`.
pub fn project_count(store: &Store, project: &str) -> Result<Option<usize>> {
    healing(store, || project_count_in(store, project))
}

fn project_count_in(store: &Store, project: &str) -> Result<Option<usize>> {
    let Some(index) = peek(store) else {
        return Ok(None);
    };
    let n: i64 = index.conn.query_row(
        "SELECT count(*) FROM runes WHERE project = ?1",
        [project],
        |r| r.get(0),
    )?;
    Ok(Some(n as usize))
}

pub fn lookup_status(store: &Store, id: &str) -> Result<Option<String>> {
    healing(store, || lookup_status_on(&*get(store)?, id))
}

fn lookup_status_on(index: &Index, id: &str) -> Result<Option<String>> {
    unique_value(
        &index.conn,
        "SELECT status FROM runes WHERE id = ?1 LIMIT 2",
        id,
    )
}

/// What an old id is now called, and where: from the identity table
/// (renames and project moves the index has ingested).
pub fn renamed(store: &Store, old_id: &str) -> Result<Option<(String, PathBuf)>> {
    healing(store, || renamed_on(&*get(store)?, old_id))
}

fn renamed_on(index: &Index, old_id: &str) -> Result<Option<(String, PathBuf)>> {
    let mut id = old_id.to_string();
    let mut seen = HashSet::new();
    while let Some(next) = index
        .conn
        .prepare_cached("SELECT new_id FROM identities WHERE old_id = ?1")?
        .query_row([&id], |r| r.get::<_, String>(0))
        .optional()?
    {
        if !seen.insert(next.clone()) {
            break;
        }
        id = next;
    }
    if id == old_id {
        return Ok(None);
    }
    let path: Option<String> = index
        .conn
        .prepare_cached("SELECT path FROM runes WHERE id = ?1 LIMIT 1")?
        .query_row([&id], |r| r.get(0))
        .optional()?;
    Ok(path.map(|p| (id, PathBuf::from(p))))
}

/// One entry of a store's recent activity: a commit (the changes of one
/// multi-rune commit share a batch tag and read as one, as in `runes log`).
#[derive(Debug, Clone)]
pub struct Activity {
    /// The commit's first change (newest first): its hash, time, authors
    /// and message.
    pub change: HistoryEntry,
    /// Every change of the commit, newest first.
    pub hashes: Vec<String>,
    /// The runes it touched that the index holds, in the order touched.
    pub runes: Vec<ActivityRune>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivityRune {
    pub id: String,
    pub title: String,
    /// Store-relative path.
    pub path: String,
}

/// The store's latest `limit` commits, newest first, with the runes each
/// touched (from the history index: no walk of the change log).
pub fn recent(store: &Store, limit: usize) -> Result<Vec<Activity>> {
    healing(store, || recent_on(&*get(store)?, limit))
}

fn recent_on(index: &Index, limit: usize) -> Result<Vec<Activity>> {
    let mut walk = limit.max(1);
    loop {
        let mut stmt = index.conn.prepare_cached(
            "SELECT seq, hash, timestamp, authors, message, batch FROM changes
             ORDER BY seq DESC LIMIT ?1",
        )?;
        let rows = stmt
            .query_map([walk.min(i64::MAX as usize) as i64], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    HistoryEntry {
                        hash: r.get(1)?,
                        timestamp: r.get(2)?,
                        authors: authors_from(&r.get::<_, String>(3)?),
                        message: r.get(4)?,
                        batch: r.get(5)?,
                    },
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let exhausted = rows.len() < walk;
        let mut groups: Vec<(Vec<i64>, Activity)> = Vec::new();
        for (seq, entry) in rows {
            match groups.last_mut() {
                Some((seqs, a)) if a.change.batch.is_some() && a.change.batch == entry.batch => {
                    seqs.push(seq);
                    a.hashes.push(entry.hash);
                }
                _ => groups.push((
                    vec![seq],
                    Activity {
                        hashes: vec![entry.hash.clone()],
                        change: entry,
                        runes: Vec::new(),
                    },
                )),
            }
        }
        // The last group may go on past the walk, unless the log ended or
        // it is beyond the limit.
        if exhausted || groups.len() > limit {
            groups.truncate(limit);
            let mut touched = index.conn.prepare_cached(
                "SELECT r.id, r.title, r.path FROM history h JOIN runes r ON r.vertex = h.vertex
                 WHERE h.seq = ?1 ORDER BY r.path",
            )?;
            let mut out = Vec::with_capacity(groups.len());
            for (seqs, mut a) in groups {
                for seq in seqs {
                    let runes = touched
                        .query_map([seq], |r| {
                            Ok(ActivityRune {
                                id: r.get(0)?,
                                title: r.get(1)?,
                                path: r.get(2)?,
                            })
                        })?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    for r in runes {
                        if !a.runes.contains(&r) {
                            a.runes.push(r);
                        }
                    }
                }
                out.push(a);
            }
            return Ok(out);
        }
        walk = walk.saturating_mul(2);
    }
}

/// The store's projects with their number of runes that are not archived,
/// by name (from the index).
pub fn projects(store: &Store) -> Result<Vec<(String, usize)>> {
    healing(store, || projects_on(&*get(store)?))
}

fn projects_on(index: &Index) -> Result<Vec<(String, usize)>> {
    let mut stmt = index.conn.prepare_cached(
        "SELECT project, sum(archived = 0) FROM runes GROUP BY project ORDER BY project",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)? as usize))
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

/// What a caller that owns an [`Index`] asks of it; each call first brings
/// the index up to the store's channel. The same queries as the module's
/// functions of the same names.
impl Index {
    pub fn list(&self, filter: &CacheFilter, page: &Page) -> Result<Listing> {
        self.catch_up()?;
        list_on(self, filter, page)
    }

    pub fn search(&self, term: &str, filter: &CacheFilter, page: &Page) -> Result<Listing> {
        self.catch_up()?;
        search_on(self, term, filter, page)
    }

    /// The row of the rune file at `rel`, re-ingested if it drifted.
    pub fn settle_path(&self, rel: &Path) -> Result<Option<CacheRow>> {
        self.catch_up()?;
        settle_path_on(self, rel)
    }

    /// Where rune `id` is, store-relative.
    pub fn lookup_path(&self, id: &str) -> Result<Option<PathBuf>> {
        self.catch_up()?;
        Ok(unique_value(
            &self.conn,
            "SELECT path FROM runes WHERE id = ?1 LIMIT 2",
            id,
        )?
        .map(PathBuf::from))
    }

    pub fn lookup_status(&self, id: &str) -> Result<Option<String>> {
        self.catch_up()?;
        lookup_status_on(self, id)
    }

    pub fn referrers(&self, id: &str) -> Result<Vec<Referrer>> {
        self.catch_up()?;
        referrers_on(self, id)
    }

    pub fn file_history(&self, rel: &Path, limit: usize) -> Result<Vec<HistoryEntry>> {
        self.catch_up()?;
        file_history_on(self, rel, limit)
    }

    pub fn change(&self, hash: &str) -> Result<Option<HistoryEntry>> {
        self.catch_up()?;
        change_on(self, hash)
    }

    pub fn recent(&self, limit: usize) -> Result<Vec<Activity>> {
        self.catch_up()?;
        recent_on(self, limit)
    }

    pub fn projects(&self) -> Result<Vec<(String, usize)>> {
        self.catch_up()?;
        projects_on(self)
    }

    /// The store's engine this index reads.
    pub fn engine(&self) -> &Engine {
        &self.engine
    }
}

/// A reference to a rune from another rune of the store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Referrer {
    /// The referring rune's id.
    pub id: String,
    /// Its file, store-relative.
    pub path: String,
    /// How it refers: `dep`, `milestone`, or a relation kind (`blocks`,
    /// `supersedes`, ...), as written in the referrer.
    pub kind: String,
}

/// Every rune whose frontmatter names `id` in `dep`, `milestone` or
/// `relations`, by id then kind (rn-eg2: backlinks and the candidates of
/// [`crate::refs::rewrite`]). Rows match what was last ingested; the caller
/// re-reads each file before acting on it.
pub fn referrers(store: &Store, id: &str) -> Result<Vec<Referrer>> {
    healing(store, || referrers_on(&*get(store)?, id))
}

fn referrers_on(index: &Index, id: &str) -> Result<Vec<Referrer>> {
    let mut stmt = index.conn.prepare_cached(
        "SELECT r.id, r.path, 'dep' FROM rune_deps d JOIN runes r ON r.rowid = d.rune WHERE d.dep_id = ?1
         UNION
         SELECT r.id, r.path, l.kind FROM rune_links l JOIN runes r ON r.rowid = l.rune WHERE l.target = ?1
         ORDER BY 1, 3, 2",
    )?;
    let rows = stmt.query_map([id], |r| {
        Ok(Referrer {
            id: r.get(0)?,
            path: r.get(1)?,
            kind: r.get(2)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

/// The changes of the file at `rel`, newest first, from the history index
/// (the file's key, so moves are followed). Empty for an untracked file.
pub fn file_history(store: &Store, rel: &Path, limit: usize) -> Result<Vec<HistoryEntry>> {
    healing(store, || file_history_on(&*get(store)?, rel, limit))
}

fn file_history_on(index: &Index, rel: &Path, limit: usize) -> Result<Vec<HistoryEntry>> {
    let Some(key) = index.engine.file_key(rel)? else {
        return Ok(Vec::new());
    };
    let mut stmt = index.conn.prepare_cached(
        "SELECT c.hash, c.timestamp, c.authors, c.message, c.batch FROM history h
         JOIN changes c ON c.seq = h.seq WHERE h.vertex = ?1 ORDER BY h.seq DESC LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![key, limit.min(i64::MAX as usize) as i64], |r| {
        Ok(HistoryEntry {
            hash: r.get(0)?,
            timestamp: r.get(1)?,
            authors: authors_from(&r.get::<_, String>(2)?),
            message: r.get(3)?,
            batch: r.get(4)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

/// One change from the history index, by hash.
pub fn change(store: &Store, hash: &str) -> Result<Option<HistoryEntry>> {
    healing(store, || change_on(&*get(store)?, hash))
}

fn change_on(index: &Index, hash: &str) -> Result<Option<HistoryEntry>> {
    let entry = index
        .conn
        .prepare_cached(
            "SELECT hash, timestamp, authors, message, batch FROM changes WHERE hash = ?1",
        )?
        .query_row([hash], |r| {
            Ok(HistoryEntry {
                hash: r.get(0)?,
                timestamp: r.get(1)?,
                authors: authors_from(&r.get::<_, String>(2)?),
                message: r.get(3)?,
                batch: r.get(4)?,
            })
        })
        .optional()?;
    Ok(entry)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deferred_search_handles_rowid_reuse_and_transaction_rollback() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        let scanned = |word: &str| Scanned {
            rel: "proj/aa--rune.md".into(),
            stat: scan::Stat {
                size: 1,
                mtime_ns: 1,
            },
            hash: word.into(),
            entry: scan::Entry {
                id: "proj-aa".into(),
                title: word.into(),
                body: word.into(),
                ..Default::default()
            },
        };
        let original = Inserter::new(&conn, None)
            .unwrap()
            .insert(&scanned("originalword"), None, None, None, None)
            .unwrap();
        let matches = |db: &Connection, word: &str| -> i64 {
            db.query_row(
                "SELECT count(*) FROM rune_fts WHERE rune_fts MATCH ?1",
                [word],
                |r| r.get(0),
            )
            .unwrap()
        };
        // First abort after flushing; then commit the same sequence. This
        // exercises real SQLite rowid allocation, including reuse of the max.
        for commit in [false, true] {
            let tx = conn.transaction().unwrap();
            let mut pending = FtsBatch::default();
            delete_row(&tx, original, Some(&mut pending)).unwrap();
            let reused = Inserter::new(&tx, Some(&mut pending))
                .unwrap()
                .insert(&scanned("intermediateword"), None, None, None, None)
                .unwrap();
            assert_eq!(reused, original);
            delete_row(&tx, reused, Some(&mut pending)).unwrap();
            let final_row = Inserter::new(&tx, Some(&mut pending))
                .unwrap()
                .insert(&scanned("finalword"), None, None, None, None)
                .unwrap();
            assert_eq!(final_row, original);
            let mut removed = scanned("removedword");
            removed.rel = "proj/bb--removed.md".into();
            removed.entry.id = "proj-bb".into();
            let removed_row = Inserter::new(&tx, Some(&mut pending))
                .unwrap()
                .insert(&removed, None, None, None, None)
                .unwrap();
            delete_row(&tx, removed_row, Some(&mut pending)).unwrap();
            pending.flush(&tx).unwrap();
            for absent in ["originalword", "intermediateword", "removedword"] {
                assert_eq!(matches(&tx, absent), 0);
            }
            assert_eq!(matches(&tx, "finalword"), 1);
            if commit {
                tx.commit().unwrap();
            } else {
                // A later constraint error must not expose the flushed search
                // rows independently of the main rows/checkpoint transaction.
                assert!(tx
                    .execute("INSERT INTO runes(path) VALUES ('invalid')", [])
                    .is_err());
                drop(tx);
            }
            assert_eq!(matches(&conn, "originalword"), i64::from(!commit));
            assert_eq!(matches(&conn, "finalword"), i64::from(commit));
            let hash: String = conn
                .query_row("SELECT hash FROM runes", [], |r| r.get(0))
                .unwrap();
            assert_eq!(hash, if commit { "finalword" } else { "originalword" });
        }
    }

    #[test]
    fn status_filter_matches_substates_of_a_core_state() {
        let filter = CacheFilter {
            statuses: vec!["closed".to_string(), "wip:review".to_string()],
            ..CacheFilter::default()
        };
        let parts = filter_sql(&filter);
        assert_eq!(
            parts.conditions,
            vec!["(runes.state = ? OR runes.status = ? OR runes.conflict != 0)".to_string()]
        );
        assert_eq!(parts.params.len(), 2);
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

    #[test]
    fn sort_parses_keys_and_directions() {
        assert_eq!(Sort::parse("updated").unwrap(), Sort::default());
        assert_eq!(
            Sort::parse("title").unwrap(),
            Sort {
                key: SortKey::Title,
                desc: false
            }
        );
        assert!(Sort::parse("id:desc").unwrap().desc);
        assert!(Sort::parse("size").is_err());
        assert!(Sort::parse("id:up").is_err());
    }
}
