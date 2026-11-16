//! Recorded references, independent of drafts in the working-copy index.

use super::{cycle_edges, declared, parent, Found, MissingReference};
use crate::engine::Engine;
use crate::Result;
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

const VERSION: i64 = 1;

thread_local! {
    static READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(crate) fn reads() -> usize {
    READS.with(|n| n.get())
}

pub(crate) fn checks() -> usize {
    CHECKS.with(|n| n.get())
}

fn reset(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "DROP TABLE IF EXISTS meta;
         DROP TABLE IF EXISTS files;
         DROP TABLE IF EXISTS refs;
         DROP TABLE IF EXISTS pending;
         CREATE TABLE meta (changes INTEGER NOT NULL, state TEXT NOT NULL);
         INSERT INTO meta VALUES (0, '');
         CREATE TABLE files (key TEXT PRIMARY KEY, id TEXT NOT NULL, deleted INTEGER NOT NULL);
         CREATE INDEX files_id ON files(id);
         CREATE TABLE refs (source TEXT NOT NULL, kind TEXT NOT NULL, target TEXT NOT NULL,
                            PRIMARY KEY(source,kind,target));
         CREATE INDEX refs_target ON refs(target,source);
         CREATE TABLE pending (id TEXT PRIMARY KEY);
         PRAGMA user_version = 1;",
    )?;
    Ok(())
}

fn strings(conn: &Connection, sql: &str, values: impl rusqlite::Params) -> Result<Vec<String>> {
    let mut statement = conn.prepare_cached(sql)?;
    let rows = statement.query_map(values, |r| r.get(0))?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

fn run(engine: &Engine, paths: &[PathBuf], path: &Path) -> Result<Found> {
    let mut conn = Connection::open(path)?;
    let tx = conn.transaction()?;
    let schema = [
        "SELECT changes,state FROM meta",
        "SELECT key,id,deleted FROM files",
        "SELECT source,kind,target FROM refs",
        "SELECT id FROM pending",
    ];
    if tx.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))? != VERSION
        || schema.iter().any(|sql| tx.prepare(sql).is_err())
    {
        reset(&tx)?;
    }
    let (mut changes, state): (u64, String) =
        match tx.query_row("SELECT changes,state FROM meta", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        }) {
            Ok(saved) => saved,
            Err(_) => {
                reset(&tx)?;
                (0, String::new())
            }
        };
    let now = engine.channel_position()?;
    if (changes == 0 && state != engine.state_after(0)?)
        || changes > now.changes
        || (changes > 0 && !engine.has_state_at(&state, changes - 1)?)
    {
        reset(&tx)?;
        changes = 0;
    }
    let previous_pending: BTreeSet<String> = strings(&tx, "SELECT id FROM pending", [])?
        .into_iter()
        .collect();
    let mut affected = previous_pending.clone();
    let feed = engine.changes_since(changes)?;
    let mut keys: BTreeSet<String> = feed
        .changes
        .iter()
        .flat_map(|c| c.files.iter().cloned())
        .collect();
    for key in keys.clone() {
        if let Some(path) = engine.path_of_key(&key)? {
            if !path.is_empty() {
                keys.extend(engine.descendant_file_keys(Path::new(&path))?);
            }
        }
    }
    for key in &keys {
        affected.extend(strings(&tx, "SELECT id FROM files WHERE key = ?1", [key])?);
        tx.execute("DELETE FROM refs WHERE source = ?1", [key])?;
        tx.execute("DELETE FROM files WHERE key = ?1", [key])?;
        let Some(path) = engine.path_of_key(key)?.map(PathBuf::from) else {
            continue;
        };
        if crate::layout::path_id(&path).is_none() {
            continue;
        }
        READS.with(|n| n.set(n.get() + 1));
        let Some(mut decl) = engine.recorded_text(&path)?.as_deref().and_then(declared) else {
            continue;
        };
        if let Some(parent) = parent(&path) {
            decl.refs.push(("parent".into(), parent));
        }
        affected.insert(decl.id.clone());
        tx.execute(
            "INSERT INTO files VALUES (?1,?2,?3)",
            params![key, decl.id, decl.deleted],
        )?;
        if !decl.deleted {
            for (kind, target) in decl.refs {
                tx.execute(
                    "INSERT OR IGNORE INTO refs VALUES (?1,?2,?3)",
                    params![key, kind, target],
                )?;
            }
        }
    }
    affected.extend(paths.iter().filter_map(|p| crate::layout::path_id(p)));
    // A target can disappear without touching any of the runes that refer to it.
    for id in affected.clone() {
        affected.extend(strings(
            &tx,
            "SELECT f.id FROM refs r JOIN files f ON f.key = r.source WHERE r.target = ?1",
            [&id],
        )?);
    }
    let mut found = Found::default();
    let mut graph = BTreeMap::new();
    let mut todo: Vec<_> = affected.iter().cloned().collect();
    while let Some(id) = todo.pop() {
        if graph.contains_key(&id) {
            continue;
        }
        let refs = {
            let mut q = tx.prepare_cached(
                "SELECT DISTINCT r.kind,r.target FROM refs r JOIN files f ON f.key = r.source
                 WHERE f.id = ?1 AND f.deleted = 0 ORDER BY r.kind,r.target",
            )?;
            let rows = q.query_map([&id], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };
        let mut deps = Vec::new();
        for (kind, target) in refs {
            if affected.contains(&id) {
                CHECKS.with(|n| n.set(n.get() + 1));
                let exists = tx
                    .query_row(
                        "SELECT 1 FROM files WHERE id = ?1 AND deleted = 0 LIMIT 1",
                        [&target],
                        |_| Ok(()),
                    )
                    .optional()?
                    .is_some();
                if !exists {
                    if kind == "dep" {
                        found.dangling.push((id.clone(), target.clone()));
                    } else {
                        found.missing_references.push(MissingReference {
                            id: id.clone(),
                            kind: kind.clone(),
                            target: target.clone(),
                        });
                    }
                }
            }
            if kind == "dep" {
                todo.push(target.clone());
                deps.push(target);
            }
        }
        graph.insert(id, deps);
    }
    found.cycles = cycle_edges(&graph);
    found.dangling.sort();
    found.dangling.dedup();
    found.missing_references.sort();
    found.missing_references.dedup();
    let pending: BTreeSet<_> = found
        .cycles
        .iter()
        .chain(&found.dangling)
        .map(|(id, _)| id.clone())
        .chain(found.missing_references.iter().map(|r| r.id.clone()))
        .collect();
    if pending != previous_pending {
        tx.execute("DELETE FROM pending", [])?;
        for id in pending {
            tx.execute("INSERT INTO pending VALUES (?1)", [id])?;
        }
    }
    if feed.position.changes != changes || feed.position.state != state {
        tx.execute(
            "UPDATE meta SET changes = ?1, state = ?2",
            params![feed.position.changes, feed.position.state],
        )?;
    }
    tx.commit()?;
    Ok(found)
}

pub(super) fn check(engine: &Engine, paths: &[PathBuf]) -> Result<Found> {
    let path = engine
        .root()
        .join(crate::engine::DOT_DIR)
        .join("runes-domain.sqlite");
    match run(engine, paths, &path) {
        Err(e) if e.is_corrupt_db() => {
            std::fs::remove_file(&path)?;
            run(engine, paths, &path)
        }
        result => result,
    }
}
