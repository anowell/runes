//! A fixed advanced store and a stale index for every catch-up sample.
//! The old checkpoint-only rewind remains a separate recovery workload.

use crate::fixture;
use runes_core::engine::{Author, ChangeMeta, Engine};
use runes_core::model::{parse_doc, render_doc};
use std::fs;
use std::path::Path;

/// Capture the complete index before making one body edit per distinct rune.
pub fn prepare(store: &Path, db: &Path, snapshot: &Path, count: usize) -> Result<(), String> {
    let engine = Engine::open(store).map_err(|e| e.to_string())?;
    let lock = engine.lock_write().map_err(|e| e.to_string())?;
    let before = engine.channel_position().map_err(|e| e.to_string())?;
    let conn = rusqlite::Connection::open(db).map_err(|e| e.to_string())?;
    let indexed: (String, String) = conn.query_row(
        "SELECT (SELECT value FROM meta WHERE key = 'changes'), (SELECT value FROM meta WHERE key = 'state')",
        [], |row| Ok((row.get(0)?, row.get(1)?)),
    ).map_err(|e| e.to_string())?;
    if indexed != (before.changes.to_string(), before.state.clone()) {
        return Err("catch-up setup requires an index current with the store".into());
    }
    if snapshot.exists() {
        fs::remove_file(snapshot).map_err(|e| e.to_string())?;
    }
    // VACUUM INTO includes committed WAL content in one standalone database.
    conn.execute("VACUUM INTO ?1", [snapshot.to_string_lossy().as_ref()])
        .map_err(|e| e.to_string())?;
    drop(conn);

    let mut groups = Vec::with_capacity(count);
    for i in 1..=count {
        let rel = fixture::relpath(i);
        let full = store.join(&rel);
        let mut doc = parse_doc(&full).map_err(|e| e.to_string())?;
        doc.body.push_str(&format!("\ncatchuppending{i}\n"));
        runes_core::write_atomic(&full, render_doc(&doc)).map_err(|e| e.to_string())?;
        groups.push((
            vec![rel],
            ChangeMeta::new(
                format!("catch-up body edit {i}"),
                Author::new("Bench", "bench@runes.dev"),
            ),
        ));
    }
    let recorded = engine
        .record_each(&lock, &groups)
        .map_err(|e| e.to_string())?;
    let after = engine.channel_position().map_err(|e| e.to_string())?;
    if recorded.iter().flatten().count() != count || after.changes - before.changes != count as u64
    {
        return Err(format!(
            "catch-up fixture did not record {count} distinct changes"
        ));
    }
    Ok(())
}

/// Called only between CLI subprocesses, with every index handle closed.
pub fn restore(db: &Path, snapshot: &Path) -> Result<(), String> {
    for suffix in ["", "-wal", "-shm"] {
        let mut path = db.as_os_str().to_owned();
        path.push(suffix);
        match fs::remove_file(Path::new(&path)) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.to_string()),
        }
    }
    fs::copy(snapshot, db).map_err(|e| e.to_string())?;
    Ok(())
}
