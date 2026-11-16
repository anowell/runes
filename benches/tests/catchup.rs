use runes_bench::{catchup, fixture};
use runes_core::{config::Store, engine::Engine, index};
use rusqlite::{types::Value, Connection};
use std::path::{Path, PathBuf};

struct Cleanup(PathBuf);
impl Drop for Cleanup {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

fn rows(conn: &Connection, sql: &str) -> Vec<Vec<Value>> {
    let mut statement = conn.prepare(sql).unwrap();
    let columns = statement.column_count();
    let mapped = statement
        .query_map([], |row| {
            (0..columns)
                .map(|i| row.get(i))
                .collect::<rusqlite::Result<Vec<Value>>>()
        })
        .unwrap();
    mapped.collect::<rusqlite::Result<_>>().unwrap()
}

fn contents(db: &Path) -> Vec<Vec<Vec<Value>>> {
    let conn = Connection::open(db).unwrap();
    [
        "SELECT path, id, vertex, title, status, labels, created, updated, touched, size, mtime_ns, hash, recorded, blocked FROM runes ORDER BY path",
        "SELECT r.path, f.title, f.body FROM rune_fts f JOIN runes r ON r.rowid = f.rowid ORDER BY r.path",
        "SELECT vertex, seq FROM history ORDER BY vertex, seq",
        "SELECT seq, hash, timestamp, authors, message, batch FROM changes ORDER BY seq",
        "SELECT key, value FROM meta ORDER BY key",
    ].iter().map(|sql| rows(&conn, sql)).collect()
}

fn hashes(db: &Path) -> std::collections::BTreeMap<String, String> {
    let conn = Connection::open(db).unwrap();
    let mut statement = conn.prepare("SELECT path, hash FROM runes").unwrap();
    let mapped = statement
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    mapped.collect::<rusqlite::Result<_>>().unwrap()
}

#[test]
fn catchup_restores_genuinely_stale_rows_and_matches_a_cold_index() {
    let root = std::env::temp_dir().join(format!("runes-bench-catchup-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let _cleanup = Cleanup(root.clone());
    runes_bench::isolate_process(&root.join("home")).unwrap();
    let mut spec = fixture::Spec::new(12, 4);
    spec.deep_edits = 3;
    let built = fixture::ensure(fixture::Tier::Small, &spec, &root.join("fixtures")).unwrap();
    let db = root.join("live.index.sqlite");
    let snapshot = root.join("stale.index.sqlite");
    let store = Store::new("t", &built.store).with_index(&db);
    index::rebuild_cache(&store).unwrap();
    let initial = contents(&db);
    let initial_hashes = hashes(&db);
    let engine = Engine::open(&built.store).unwrap();
    let before = engine.channel_position().unwrap();
    catchup::prepare(&built.store, &db, &snapshot, 6).unwrap();
    let after = engine.channel_position().unwrap();
    assert_eq!(after.changes - before.changes, 6);
    assert_eq!(
        contents(&db),
        initial,
        "recording must not refresh the stale index"
    );
    for i in 1..=6 {
        let rel = fixture::relpath(i);
        let recorded = engine.recorded_text(&rel).unwrap().unwrap();
        assert!(recorded.contains(&format!("catchuppending{i}")));
        assert_eq!(
            std::fs::read_to_string(built.store.join(rel)).unwrap(),
            recorded
        );
    }

    let cold = root.join("cold.index.sqlite");
    index::rebuild_cache(&Store::new("cold", &built.store).with_index(&cold)).unwrap();
    let expected = contents(&cold);
    let current_hashes = hashes(&cold);
    for i in 1..=spec.runes {
        let rel = fixture::relpath(i).to_string_lossy().into_owned();
        assert_eq!(initial_hashes[&rel] != current_hashes[&rel], i <= 6);
    }
    for _ in 0..2 {
        catchup::restore(&db, &snapshot).unwrap();
        assert_eq!(contents(&db), initial);
        {
            let conn = Connection::open(&db).unwrap();
            let matches: i64 = conn
                .query_row(
                    "SELECT count(*) FROM rune_fts WHERE rune_fts MATCH 'catchuppending*'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(matches, 0, "search must also start stale");
        }
        drop(index::Index::open(&store).unwrap());
        assert_eq!(
            contents(&db),
            expected,
            "incremental content, FTS, hashes and history must match a cold rebuild"
        );
        {
            let conn = Connection::open(&db).unwrap();
            let matches: i64 = conn
                .query_row(
                    "SELECT count(*) FROM rune_fts WHERE rune_fts MATCH 'catchuppending*'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(matches, 6);
        }
        assert_eq!(
            engine.channel_position().unwrap(),
            after,
            "all samples must see the same advanced store"
        );
    }
}
