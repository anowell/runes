//! The index (rn-xzr): schema and rebuilds, catch-up from the channel,
//! drift from edits made outside runes (the freshness contract), history
//! and identity, conflict rows, pages and sorts, concurrent readers, and an
//! oracle that compares the index's answers with a scan of the files.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};

mod support;
use runes_core::engine::{Author, ChangeMeta, Engine};
use support::TestEnv;

struct S {
    env: TestEnv,
    path: PathBuf,
}

fn setup(name: &str) -> S {
    let env = TestEnv::new(name);
    let path = env.home().join(".runes").join("stores").join("test");
    let out = env
        .runes()
        .args(["store", "init", "test", "--default", "--path"])
        .arg(&path)
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", text(&out.stderr));
    S { env, path }
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).to_string()
}

impl S {
    fn run(&self, args: &[&str]) -> Output {
        self.env.runes().args(args).output().unwrap()
    }

    fn ok(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert!(
            out.status.success(),
            "runes {} failed:\n{}",
            args.join(" "),
            text(&out.stderr)
        );
        text(&out.stdout)
    }

    fn new_rune(&self, title: &str) -> String {
        let out = self.ok(&["new", "--project", "test:proj", title, "--commit", "--json"]);
        let json: serde_json::Value = serde_json::from_str(&out).unwrap();
        json["id"].as_str().unwrap().to_string()
    }

    /// `list` with `args`, as the JSON envelope.
    fn list(&self, args: &[&str]) -> serde_json::Value {
        let mut all = vec!["list", "--project", "test:proj", "--json"];
        all.extend_from_slice(args);
        serde_json::from_str(&self.ok(&all)).unwrap()
    }

    fn search(&self, term: &str, args: &[&str]) -> serde_json::Value {
        let mut all = vec!["search", term, "--project", "proj", "--json"];
        all.extend_from_slice(args);
        serde_json::from_str(&self.ok(&all)).unwrap()
    }

    fn ids(&self, args: &[&str]) -> Vec<String> {
        items(&self.list(args))
            .iter()
            .map(|r| r["id"].as_str().unwrap().to_string())
            .collect()
    }

    fn row(&self, args: &[&str], id: &str) -> Option<serde_json::Value> {
        items(&self.list(args)).into_iter().find(|r| r["id"] == id)
    }

    /// Every rune file, by id (a scan of the store, not the index).
    fn files(&self) -> BTreeMap<String, PathBuf> {
        let mut out = BTreeMap::new();
        for rel in md_files(&self.path.join("proj")) {
            let name = rel.file_name().unwrap().to_string_lossy().to_string();
            if let Some((short, _)) = name.split_once("--") {
                out.insert(format!("proj-{short}"), rel);
            }
        }
        out
    }

    fn file(&self, id: &str) -> PathBuf {
        self.files()
            .remove(id)
            .unwrap_or_else(|| panic!("no file for {id}"))
    }

    fn db_path(&self) -> PathBuf {
        self.env
            .home()
            .join(".runes")
            .join("cache")
            .join("test.index.sqlite")
    }

    fn db(&self) -> rusqlite::Connection {
        rusqlite::Connection::open(self.db_path()).unwrap()
    }

    fn remove_index(&self) {
        for suffix in ["", "-wal", "-shm"] {
            let mut p = self.db_path().into_os_string();
            p.push(suffix);
            let _ = fs::remove_file(PathBuf::from(p));
        }
    }

    /// Change one frontmatter or body line of a rune file, as an editor
    /// outside runes would.
    fn edit_file(&self, id: &str, from: &str, to: &str) {
        let path = self.file(id);
        let text = fs::read_to_string(&path).unwrap();
        assert!(text.contains(from), "{from:?} not in {text}");
        fs::write(&path, text.replacen(from, to, 1)).unwrap();
    }

    fn engine(&self) -> Engine {
        Engine::open(&self.path).unwrap()
    }
}

fn items(v: &serde_json::Value) -> Vec<serde_json::Value> {
    v["items"].as_array().unwrap().clone()
}

/// A JSON item's status as the CLI writes it: `state[:substate]`, or the
/// conflict label of a conflicted row.
fn status(item: &serde_json::Value) -> String {
    match item["conflict"].as_str() {
        Some("fragment") => return "conflict (fragment)".into(),
        Some(_) => return "conflict".into(),
        None => {}
    }
    let state = item["status"]["state"].as_str().unwrap_or("").to_string();
    match item["status"]["substate"].as_str() {
        Some(sub) => format!("{state}:{sub}"),
        None => state,
    }
}

/// Draft or modified: the old `uncommitted` flag.
fn uncommitted(item: &serde_json::Value) -> bool {
    item["draft"] == true || item["modified"] == true
}

fn md_files(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let Ok(entries) = fs::read_dir(dir) else {
        return out;
    };
    for e in entries.flatten() {
        let p = e.path();
        if e.file_name().to_string_lossy().starts_with('.') {
            continue;
        }
        if p.is_dir() {
            out.extend(md_files(&p));
        } else if p.extension().is_some_and(|x| x == "md") {
            out.push(p);
        }
    }
    out.sort();
    out
}

fn counters(out: &Output) -> BTreeMap<String, usize> {
    text(&out.stderr)
        .lines()
        .filter_map(|l| l.split_once('='))
        .filter_map(|(k, v)| Some((k.to_string(), v.trim().parse().ok()?)))
        .collect()
}

// ---- schema, rebuilds, deletion ----

#[test]
fn old_recorded_hash_cache_cannot_certify_a_foreign_draft() {
    let s = setup("idx-old-recorded-hash");
    let id = s.new_rune("Draft owner");
    let other = s.new_rune("Other rune");
    let path = s.file(&id);
    let draft = format!("{}\nFOREIGN DRAFT\n", fs::read_to_string(&path).unwrap());
    fs::write(&path, &draft).unwrap();
    s.list(&["--all"]);
    // Version 11 could promote an editor's bytes during a recorded batch refresh.
    s.db()
        .execute("UPDATE runes SET recorded = hash WHERE id = ?1", [&id])
        .unwrap();
    s.db().pragma_update(None, "user_version", 11).unwrap();

    s.ok(&["edit", &id, &other, "--label", "owned"]);
    let rel = path.strip_prefix(&s.path).unwrap();
    let recorded = s.engine().recorded_bytes(rel).unwrap().unwrap();
    assert!(!text(&recorded).contains("FOREIGN DRAFT"));
    assert!(fs::read_to_string(path).unwrap().contains("FOREIGN DRAFT"));
    assert_eq!(s.row(&[], &id).unwrap()["modified"], true);
}

#[test]
fn unreadable_recorded_text_does_not_certify_a_foreign_draft() {
    let s = setup("idx-unreadable-recorded-hash");
    let id = s.new_rune("Draft owner");
    let other = s.new_rune("Other rune");
    s.ok(&["comment", &id, "-m", "Recorded comment"]);
    let engine = s.engine();
    let change = engine.change_file(engine.log(1, false).unwrap()[0].hash);
    let saved = fs::read(&change).unwrap();
    fs::write(&change, b"damaged change").unwrap();
    let path = s.file(&id);
    let draft = format!("{}\nFOREIGN DRAFT\n", fs::read_to_string(&path).unwrap());
    fs::write(&path, &draft).unwrap();
    s.remove_index();
    s.list(&["--all"]);
    let recorded: Option<String> = s
        .db()
        .query_row("SELECT recorded FROM runes WHERE id = ?1", [&id], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(recorded, None);
    assert_eq!(s.row(&[], &id).unwrap()["modified"], true);
    let out = s.run(&["edit", &id, &other, "--label", "owned"]);
    assert!(!out.status.success());
    assert_eq!(fs::read_to_string(&path).unwrap(), draft);

    fs::write(change, saved).unwrap();
    s.ok(&["edit", &id, &other, "--label", "owned"]);
    let rel = path.strip_prefix(&s.path).unwrap();
    let recorded = s.engine().recorded_bytes(rel).unwrap().unwrap();
    assert!(!text(&recorded).contains("FOREIGN DRAFT"));
    assert!(fs::read_to_string(path).unwrap().contains("FOREIGN DRAFT"));
}

#[test]
fn cache_schema_mismatch_rebuilds() {
    let s = setup("idx-schema");
    let id = s.new_rune("Schema check");
    assert_eq!(s.ids(&[]), vec![id.clone()]);
    for version in [4, 99] {
        s.db().pragma_update(None, "user_version", version).unwrap();
        assert_eq!(s.ids(&[]), vec![id.clone()], "user_version {version}");
        let v: i64 = s
            .db()
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(v, runes_core::index::SCHEMA_VERSION);
    }
    // A corrupt file, and a file with a table missing.
    s.remove_index();
    fs::write(
        s.db_path(),
        b"this is not a database at all, not even close....",
    )
    .unwrap();
    assert_eq!(s.ids(&[]), vec![id.clone()]);
    s.db().execute_batch("DROP TABLE history").unwrap();
    assert_eq!(s.ids(&[]), vec![id.clone()]);
    // A stale WAL next to a deleted index is not replayed into a new one.
    s.ok(&["comment", &id, "-m", "hello"]);
    let mut wal = s.db_path().into_os_string();
    wal.push("-wal");
    let _ = fs::remove_file(s.db_path());
    fs::write(PathBuf::from(&wal), b"garbage wal").unwrap();
    assert_eq!(s.ids(&[]), vec![id]);
}

/// e2e-migration H2: the jj-era binary recreates `runes` in its own schema
/// under the same user_version; the next command rebuilds instead of failing
/// with a raw SQL error. Its own cache file (`<store>.sqlite`) is never read.
#[test]
fn foreign_runes_table_rebuilds() {
    let s = setup("idx-foreign");
    let id = s.new_rune("Foreign check");
    assert_eq!(s.ids(&[]), vec![id.clone()]);
    s.db()
        .execute_batch(
            "DROP TABLE runes; CREATE TABLE runes (id TEXT PRIMARY KEY, short_id TEXT NOT NULL, project TEXT NOT NULL, kind TEXT NOT NULL, status TEXT NOT NULL, assignee TEXT, title TEXT NOT NULL, path TEXT NOT NULL, labels TEXT NOT NULL, updated INTEGER, blocked INTEGER NOT NULL DEFAULT 0);",
        )
        .unwrap();
    assert_eq!(s.ids(&[]), vec![id.clone()]);
    let old = s.db_path().with_file_name("test.sqlite");
    fs::write(&old, b"the jj-era cache, never opened").unwrap();
    assert_eq!(s.ids(&[]), vec![id]);
    assert_eq!(fs::read(&old).unwrap(), b"the jj-era cache, never opened");
}

fn dump(s: &S) -> Vec<String> {
    let conn = s.db();
    let mut out = Vec::new();
    for sql in [
        "SELECT path, id, short_id, project, kind, status, state, assignee, title, labels, archived, blocked, conflict, vertex, created, updated, touched, size, mtime_ns, hash, recorded FROM runes ORDER BY path",
        "SELECT seq, hash, timestamp, authors, message, batch FROM changes ORDER BY seq",
        "SELECT vertex, seq FROM history ORDER BY vertex, seq",
        "SELECT r.path, d.dep_id FROM rune_deps d JOIN runes r ON r.rowid = d.rune ORDER BY 1, 2",
        "SELECT r.path, l.kind, l.target FROM rune_links l JOIN runes r ON r.rowid = l.rune ORDER BY 1, 2, 3",
        "SELECT r.path, f.title, f.body FROM rune_fts f JOIN runes r ON r.rowid = f.rowid ORDER BY r.path",
        "SELECT old_id, new_id FROM identities ORDER BY 1",
    ] {
        let mut stmt = conn.prepare(sql).unwrap();
        let n = stmt.column_count();
        let rows = stmt
            .query_map([], |r| {
                let mut cols = Vec::new();
                for i in 0..n {
                    let v: rusqlite::types::Value = r.get(i)?;
                    cols.push(format!("{v:?}"));
                }
                Ok(cols.join("|"))
            })
            .unwrap();
        out.extend(rows.map(|r| r.unwrap()));
    }
    out
}

#[test]
fn cache_deleted_rebuilds_identically() {
    let s = setup("idx-rebuild");
    let a = s.new_rune("Alpha");
    let b = s.new_rune("Beta");
    let c = s.new_rune("Gamma");
    s.ok(&["comment", &a, "-m", "first comment"]);
    s.ok(&["edit", &b, "--status", "wip", "--dep", &c]);
    s.ok(&["edit", &c, "--title", "Gamma renamed"]);
    s.ok(&["edit", &a, "--status", "closed"]);
    // Every row returned once, so nothing is left unknown.
    s.list(&["--all"]);
    let incremental = dump(&s);
    s.remove_index();
    s.list(&["--all"]);
    let rebuilt = dump(&s);
    assert_eq!(incremental, rebuilt);
    // Deleting the index while nothing is open, then reading: the same.
    s.remove_index();
    s.ok(&["show", &b]);
    s.list(&["--all"]);
    assert_eq!(dump(&s), rebuilt);
}

#[test]
fn cache_ingests_changes_made_outside_this_process() {
    let s = setup("idx-outside");
    let a = s.new_rune("Recorded by runes");
    s.list(&[]);
    // A change recorded through the library alone: no runes process saw it.
    let rel = s.file(&a).strip_prefix(&s.path).unwrap().to_path_buf();
    let new_rel = rel.with_file_name("zzzzz--made-elsewhere.md");
    fs::write(
        s.path.join(&new_rel),
        "---\ntask \"proj-zzzzz\" {\n  status \"wip\"\n}\n---\n\n# Made elsewhere\n",
    )
    .unwrap();
    let engine = s.engine();
    let lock = engine.lock_write().unwrap();
    engine
        .record(
            &lock,
            &[new_rel],
            &ChangeMeta::new("elsewhere", Author::new("Other", "other@x")),
        )
        .unwrap()
        .unwrap();
    drop(lock);
    drop(engine);
    let row = s.row(&[], "proj-zzzzz").expect("ingested from the channel");
    assert_eq!(status(&row), "wip");
    assert!(!uncommitted(&row));
    let log = s.ok(&["log", "proj-zzzzz", "--json", "--no-pager"]);
    assert!(log.contains("elsewhere"), "{log}");
}

// ---- drift (rn-7qd's cases) ----

#[test]
fn drift_same_second_edit_detected_by_ns_mtime() {
    let s = setup("idx-same-second");
    let id = s.new_rune("Same second");
    // Same size, written right after the commit (same second): the
    // nanosecond mtime differs, so the read hashes the file again. Without
    // that (a coarse clock, a kept mtime) the edit is missed:
    // `same_size_edit_with_the_same_mtime_is_missed_until_reread`.
    s.edit_file(&id, "# Same second", "# Same secoNd");
    let row = s.row(&[], &id).unwrap();
    assert_eq!(row["title"], "Same secoNd");
    assert_eq!(row["modified"], true);
}

#[test]
fn drift_touch_without_change_is_clean() {
    let s = setup("idx-touch");
    let id = s.new_rune("Touched");
    let path = s.file(&id);
    let later = std::time::SystemTime::now() + std::time::Duration::from_secs(5);
    fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(later)
        .unwrap();
    let row = s.row(&[], &id).unwrap();
    assert_eq!(row["modified"], false);
    assert!(!uncommitted(&row));
}

#[test]
fn drift_edit_then_revert_is_clean() {
    let s = setup("idx-revert");
    let id = s.new_rune("Revert me");
    s.edit_file(&id, "# Revert me", "# Reverted not");
    assert_eq!(s.row(&[], &id).unwrap()["modified"], true);
    s.edit_file(&id, "# Reverted not", "# Revert me");
    let row = s.row(&[], &id).unwrap();
    assert_eq!(row["modified"], false);
    assert_eq!(row["title"], "Revert me");
}

#[test]
fn drift_after_scoped_commit() {
    let s = setup("idx-scoped");
    let a = s.new_rune("Alpha");
    let b = s.new_rune("Beta");
    s.edit_file(&a, "# Alpha", "# Alpha edited");
    s.edit_file(&b, "# Beta", "# Beta edited");
    s.ok(&["commit", &a]);
    assert_eq!(s.row(&[], &a).unwrap()["modified"], false);
    assert_eq!(s.row(&[], &b).unwrap()["modified"], true);
    assert_eq!(s.row(&[], &b).unwrap()["title"], "Beta edited");
}

#[test]
fn drift_after_move() {
    let s = setup("idx-move");
    let id = s.new_rune("Moving rune");
    let from = s.file(&id);
    let to = from.with_file_name(format!(
        "{}--moved-by-hand.md",
        id.strip_prefix("proj-").unwrap()
    ));
    fs::rename(&from, &to).unwrap();
    let row = s.row(&[], &id).expect("found at its new path");
    assert_eq!(
        s.path.join(row["path"].as_str().unwrap()),
        to,
        "path follows the shell mv"
    );
    assert_eq!(row["modified"], false);
    s.ok(&["commit", &id]);
    let row = s.row(&[], &id).unwrap();
    assert_eq!(s.path.join(row["path"].as_str().unwrap()), to);
    assert!(!uncommitted(&row));
    let log = s.ok(&["log", &id, "--json", "--no-pager"]);
    let entries = items(&serde_json::from_str(&log).unwrap());
    assert!(entries.len() >= 2, "history kept across the move: {log}");
}

// ---- the freshness contract for filtered reads ----

#[test]
fn list_filter_after_external_edit() {
    let s = setup("idx-filter");
    let open = s.new_rune("Open rune");
    let closed = s.new_rune("Closed rune");
    s.ok(&["edit", &closed, "--status", "closed"]);
    s.list(&[]);

    // A returned row is re-read before it is printed: an open rune edited
    // to closed outside runes leaves the open listing at once.
    s.edit_file(&open, "status \"todo\"", "status \"closed\"");
    assert!(!s.ids(&[]).contains(&open));
    let row = s.row(&["closed"], &open).unwrap();
    assert_eq!(status(&row), "closed");
    assert_eq!(row["modified"], true);

    // The documented miss: a closed rune reopened outside runes is not
    // returned by a filtered list until something re-reads it ...
    s.edit_file(&closed, "status \"closed\"", "status \"wip\"");
    assert!(!s.ids(&[]).contains(&closed), "the documented miss");
    // ... --fresh re-reads every file ...
    let row = s.row(&["--fresh"], &closed).expect("--fresh sees it");
    assert_eq!(status(&row), "wip");
    assert_eq!(row["modified"], true);
    // ... and so does `runes commit <id>`.
    s.edit_file(&closed, "status \"wip\"", "status \"todo\"");
    s.ok(&["commit", &closed]);
    let row = s.row(&[], &closed).expect("commit re-reads it");
    assert_eq!(status(&row), "todo");
    assert_eq!(row["modified"], false);
}

#[test]
fn search_after_external_edit() {
    let s = setup("idx-search");
    let id = s.new_rune("Searchable kestrel");
    assert_eq!(items(&s.search("kestrel", &[])).len(), 1);
    // A returned row shows the new fields.
    s.edit_file(&id, "# Searchable kestrel", "# Renamed kestrel");
    let hits = items(&s.search("kestrel", &[]));
    assert_eq!(hits[0]["title"], "Renamed kestrel");
    // Body text added outside runes: missed until fresh or committed.
    let path = s.file(&id);
    let mut body = fs::read_to_string(&path).unwrap();
    body.push_str("\nA wandering albatross.\n");
    fs::write(&path, body).unwrap();
    assert!(
        items(&s.search("albatross", &[])).is_empty(),
        "documented miss"
    );
    assert_eq!(items(&s.search("albatross", &["--fresh"])).len(), 1);
    let id2 = s.new_rune("Other");
    let path2 = s.file(&id2);
    let mut body = fs::read_to_string(&path2).unwrap();
    body.push_str("\nA second albatross.\n");
    fs::write(&path2, body).unwrap();
    s.ok(&["commit", &id2]);
    assert_eq!(items(&s.search("albatross", &[])).len(), 2);
}

#[test]
fn external_delete_new_file_and_garbage() {
    let s = setup("idx-shapes");
    let a = s.new_rune("Doomed");
    let b = s.new_rune("Garbled");
    s.list(&[]);
    // Deleted outside runes: never returned again.
    fs::remove_file(s.file(&a)).unwrap();
    assert!(!s.ids(&[]).contains(&a));
    assert!(!s.ids(&["--fresh"]).contains(&a));
    // Replaced with garbage: listed as a conflict row, never dropped.
    fs::write(s.file(&b), "%%% not a rune %%%\n").unwrap();
    let row = s.row(&[], &b).expect("garbage stays listed");
    assert_eq!(status(&row), "conflict (fragment)");
    // A new file made outside runes: --fresh lists it as a draft.
    let dir = s.file(&b).parent().unwrap().to_path_buf();
    fs::write(
        dir.join("hand1--made-by-hand.md"),
        "---\ntask \"proj-hand1\" {\n  status \"todo\"\n}\n---\n\n# Made by hand\n",
    )
    .unwrap();
    let row = s.row(&["--fresh"], "proj-hand1").expect("--fresh finds it");
    assert!(uncommitted(&row));
    assert_eq!(row["modified"], false);
    // And show finds it by id.
    assert!(s.ok(&["show", "proj-hand1"]).contains("Made by hand"));
}

// ---- concurrent readers ----

#[test]
fn concurrent_reads_after_pull_ingest_once() {
    let s = setup("idx-concurrent");
    let a = s.new_rune("Seed");
    s.list(&[]);
    // New changes the index has not seen, recorded outside runes.
    let dir = s
        .file(&a)
        .parent()
        .unwrap()
        .strip_prefix(&s.path)
        .unwrap()
        .to_path_buf();
    let engine = s.engine();
    let lock = engine.lock_write().unwrap();
    for i in 0..20 {
        let rel = dir.join(format!("cc{i:03}--pulled-{i}.md"));
        fs::write(
            s.path.join(&rel),
            format!("---\ntask \"proj-cc{i:03}\" {{\n  status \"todo\"\n}}\n---\n\n# Pulled {i}\n"),
        )
        .unwrap();
        engine
            .record(
                &lock,
                &[rel],
                &ChangeMeta::new("pull", Author::new("P", "p@x")),
            )
            .unwrap();
    }
    drop(lock);
    drop(engine);
    let children: Vec<_> = (0..8)
        .map(|_| {
            s.env
                .runes()
                .args(["list", "--project", "test:proj", "--json", "--limit", "100"])
                .env("RUNES_TEST_COUNT_OPENS", "1")
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    let outs: Vec<Output> = children
        .into_iter()
        .map(|c| c.wait_with_output().unwrap())
        .collect();
    let mut ingests = 0;
    for out in &outs {
        assert!(out.status.success(), "{}", text(&out.stderr));
        assert!(
            !text(&out.stderr).contains("locked"),
            "{}",
            text(&out.stderr)
        );
        ingests += counters(out)["index-ingests"];
        assert_eq!(out.stdout, outs[0].stdout, "identical output");
    }
    assert_eq!(ingests, 1, "one process ingests, the others find it done");
    assert_eq!(
        items(&serde_json::from_slice(&outs[0].stdout).unwrap()).len(),
        21
    );
}

// ---- history, attribution, identity ----

#[test]
fn reads_never_walk_history() {
    let s = setup("idx-no-walk");
    let id = s.new_rune("History rune");
    s.ok(&["comment", &id, "-m", "one"]);
    s.ok(&["edit", &id, "--status", "wip"]);
    s.list(&[]);
    for args in [
        vec!["list", "--project", "test:proj"],
        vec!["search", "History", "--project", "proj"],
        vec!["show", id.as_str()],
        vec!["log", id.as_str(), "--no-pager"],
    ] {
        let out = s
            .env
            .runes()
            .args(&args)
            .env("RUNES_TEST_COUNT_OPENS", "1")
            .output()
            .unwrap();
        assert!(out.status.success(), "{args:?}: {}", text(&out.stderr));
        assert_eq!(counters(&out)["history-walks"], 0, "{args:?}");
    }
}

#[test]
fn show_attribution_from_credit() {
    let s = setup("idx-credit");
    let id = s.new_rune("Credited");
    s.ok(&["comment", &id, "-m", "a remark"]);
    let other = s
        .env
        .runes()
        .args(["comment", &id, "-m", "another remark"])
        .env("RUNES_USER", "Second Person <second@runes.dev>")
        .output()
        .unwrap();
    assert!(other.status.success(), "{}", text(&other.stderr));
    let shown = s.ok(&["show", &id]);
    let first = shown.find("a remark").unwrap();
    let second = shown.find("another remark").unwrap();
    let before_first = &shown[..first];
    let between = &shown[first..second];
    assert!(before_first.contains("Test User"), "{shown}");
    assert!(between.contains("Second Person"), "{shown}");
    assert!(shown.contains("created_by"), "{shown}");
}

#[test]
fn log_follows_moves() {
    let s = setup("idx-log-moves");
    let id = s.new_rune("Before rename");
    s.ok(&["comment", &id, "-m", "before the move"]);
    s.ok(&["edit", &id, "--title", "After rename"]);
    assert!(s.file(&id).to_string_lossy().contains("after-rename"));
    s.ok(&["comment", &id, "-m", "after the move"]);
    let log = s.ok(&["log", &id, "--json", "--no-pager"]);
    let entries = items(&serde_json::from_str(&log).unwrap());
    assert!(
        entries.len() >= 4,
        "creation, comment, rename, comment: {log}"
    );
}

#[test]
fn old_id_lookup_after_move() {
    let s = setup("idx-old-id");
    let id = s.new_rune("Wanderer");
    s.ok(&["list", "--project", "test:proj"]);
    let out = s.ok(&["move", &id, "--project", "other"]);
    let _ = out;
    let shown = s.run(&["show", &id]);
    assert!(shown.status.success(), "{}", text(&shown.stderr));
    let note = text(&shown.stderr);
    assert!(note.contains(&format!("{id} is now other-")), "{note}");
    assert!(text(&shown.stdout).contains("Wanderer"));
}

// ---- conflict rows ----

#[test]
fn conflicted_rune_stays_listed() {
    let s = setup("idx-conflict");
    let id = s.new_rune("Conflicted");
    let path = s.file(&id);
    let text = fs::read_to_string(&path).unwrap();
    fs::write(
        &path,
        format!("{text}\n>>>>>>> 1 [ABC]\nmine\n======= 2 [DEF]\ntheirs\n<<<<<<< 1\n"),
    )
    .unwrap();
    // Markers no conflict recorded in the store draws are left in the
    // working copy (a fold's) and never recorded (rn-ghj): the index
    // lists the working copy.
    let row = s.row(&[], &id).expect("listed");
    assert_eq!(status(&row), "conflict");
    assert_eq!(row["conflict"], "markers");
    assert_eq!(items(&s.search("theirs", &[])).len(), 1);
    assert!(s
        .ok(&["list", "--project", "test:proj"])
        .contains("conflict"));
}

#[test]
fn unparsable_rune_stays_listed() {
    let s = setup("idx-unparsable");
    let id = s.new_rune("Broken frontmatter");
    let path = s.file(&id);
    fs::write(&path, "---\nthis is { not kdl\n").unwrap();
    s.ok(&["commit", &id]);
    let row = s.row(&["--kind", "task"], &id).expect("listed");
    assert_eq!(status(&row), "conflict");
}

#[test]
fn fragment_file_listed() {
    let s = setup("idx-fragment");
    let id = s.new_rune("Fragment");
    let path = s.file(&id);
    fs::write(&path, ">>>>>>> 1 [X]\nedited line\n<<<<<<< 1\n").unwrap();
    assert!(
        !s.run(&["commit", &id]).status.success(),
        "markers no recorded conflict draws are not recorded"
    );
    let row = s.row(&[], &id).expect("listed by its path");
    assert_eq!(status(&row), "conflict (fragment)");
    assert!(row["path"].as_str().unwrap().ends_with(".md"));
}

// ---- pages and sorts ----

#[test]
fn pagination_stable_under_ties() {
    let s = setup("idx-pages");
    for i in 0..7 {
        s.new_rune(&format!("Rune {i}"));
    }
    for sort in ["updated", "status", "created:asc"] {
        let all = s.ids(&["--sort", sort, "--limit", "100"]);
        assert_eq!(all.len(), 7);
        let mut paged = Vec::new();
        for offset in (0..7).step_by(3) {
            let off = offset.to_string();
            let page = s.list(&["--sort", sort, "--limit", "3", "--offset", &off]);
            assert_eq!(page["total"], 7);
            paged.extend(
                items(&page)
                    .iter()
                    .map(|r| r["id"].as_str().unwrap().to_string()),
            );
        }
        assert_eq!(paged, all, "{sort}");
    }
    // Ties broken by id.
    let by_status = s.ids(&["--sort", "status"]);
    let mut sorted = by_status.clone();
    sorted.sort();
    assert_eq!(by_status, sorted);
    // The human footer.
    let human = s.ok(&["list", "--project", "test:proj", "--limit", "3"]);
    assert!(human.contains("3 of 7 (--all, --offset 3)"), "{human}");
}

#[test]
fn sort_options() {
    let s = setup("idx-sorts");
    let b = s.new_rune("Bravo");
    let a = s.new_rune("alpha");
    let c = s.new_rune("Charlie");
    s.ok(&["edit", &a, "--status", "wip"]);
    let mut ids = vec![a.clone(), b.clone(), c.clone()];
    ids.sort();
    assert_eq!(s.ids(&["--sort", "id"]), ids);
    ids.reverse();
    assert_eq!(s.ids(&["--sort", "id:desc"]), ids);
    assert_eq!(
        s.ids(&["--sort", "title"]),
        vec![a.clone(), b.clone(), c.clone()]
    );
    // Creation times are seconds: ties fall back to the id.
    let created: Vec<(String, String)> = items(&s.list(&["--sort", "created:asc"]))
        .iter()
        .map(|r| {
            (
                r["created"].as_str().unwrap().to_string(),
                r["id"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    let mut want = created.clone();
    want.sort();
    assert_eq!(created, want);
    // RFC 3339 UTC strings sort as their times.
    let updated: Vec<String> = items(&s.list(&["--sort", "updated"]))
        .iter()
        .map(|r| r["updated"].as_str().unwrap().to_string())
        .collect();
    assert!(updated.windows(2).all(|w| w[0] >= w[1]), "{updated:?}");
    assert_eq!(s.ids(&["--sort", "status:desc"])[0], a, "wip after todo");
    assert!(!s.run(&["list", "--sort", "size"]).status.success());
}

#[test]
fn list_json_envelope_shape() {
    let s = setup("idx-envelope");
    for i in 0..3 {
        s.new_rune(&format!("Env {i}"));
    }
    let v = s.list(&["--limit", "2", "--offset", "1"]);
    assert_eq!(v["schema"], 1);
    assert_eq!(v["total"], 3);
    assert_eq!(v["offset"], 1);
    assert_eq!(v["limit"], 2);
    assert_eq!(items(&v).len(), 2);
    for key in [
        "id", "title", "status", "path", "updated", "created", "draft", "modified",
    ] {
        assert!(items(&v)[0].get(key).is_some(), "{key}");
    }
    let all = s.list(&["--all"]);
    assert_eq!(all["limit"], serde_json::Value::Null);
    assert_eq!(items(&all).len(), 3);
    let default = s.list(&[]);
    assert_eq!(default["limit"], 50);
}

// ---- oracle ----

/// What a scan of the files says: id -> (status, title, text).
fn truth(s: &S) -> BTreeMap<String, (String, String, String)> {
    let mut out = BTreeMap::new();
    for (id, path) in s.files() {
        let text = fs::read_to_string(&path).unwrap_or_default();
        // A file with conflict markers is a conflict however it parses (a
        // folded draft can carry them, rn-ghj).
        let (status, title) = match runes_core::model::parse_doc_text(&text, &path) {
            Ok(doc) if !runes_core::cache::has_conflict_markers(&text) => (doc.status, doc.title),
            _ => ("conflict".to_string(), String::new()),
        };
        out.insert(id, (status, title, text));
    }
    out
}

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

fn check_against_truth(s: &S, step: usize, exact: bool) {
    let want = truth(s);
    let rows = |args: &[&str]| -> BTreeMap<String, (String, String)> {
        items(&s.list(args))
            .iter()
            .map(|r| {
                (
                    r["id"].as_str().unwrap().to_string(),
                    (status(r), r["title"].as_str().unwrap().to_string()),
                )
            })
            .collect()
    };
    let simple =
        |m: &BTreeMap<String, (String, String, String)>| -> BTreeMap<String, (String, String)> {
            m.iter()
                .map(|(k, (st, t, _))| (k.clone(), (st.clone(), t.clone())))
                .collect()
        };
    let want_rows = simple(&want);
    let engine = s.engine();
    let normalize = |m: BTreeMap<String, (String, String)>| -> BTreeMap<String, (String, String)> {
        m.into_iter()
            .map(|(k, (st, t))| {
                if st.starts_with("conflict") {
                    (k, ("conflict".to_string(), String::new()))
                } else {
                    (k, (st, t))
                }
            })
            .collect()
    };
    // Not fresh, first (before any fresh read re-ingests everything):
    // every row returned exists and shows current fields, and is
    // modified exactly when the engine says so. The default page too.
    for args in [&["all", "--limit", "1000"][..], &[][..]] {
        let listed = items(&s.list(args));
        for r in &listed {
            let id = r["id"].as_str().unwrap();
            let rel = Path::new(r["relPath"].as_str().unwrap());
            if engine.is_tracked(rel).unwrap() && r["conflict"].is_null() {
                assert_eq!(
                    uncommitted(r),
                    engine.is_modified(rel).unwrap(),
                    "step {step}: {args:?} modified of {id}"
                );
            }
        }
    }
    let paged = normalize(rows(&["all", "--limit", "1000"]));
    for (id, fields) in &paged {
        assert_eq!(
            Some(fields),
            want_rows.get(id),
            "step {step}: list row {id}"
        );
    }
    let page = normalize(rows(&[]));
    for (id, fields) in &page {
        assert_eq!(
            Some(fields),
            want_rows.get(id),
            "step {step}: default page row {id}"
        );
        assert!(!fields.0.starts_with("closed"), "step {step}: {id} closed");
    }
    if exact {
        assert_eq!(paged, want_rows, "step {step}: list after commit");
    }
    // Fresh: exactly the files.
    let fresh = normalize(rows(&["all", "--fresh", "--limit", "1000"]));
    assert_eq!(fresh, want_rows, "step {step}: list --fresh");
    // Filters: open runes.
    let open = normalize(rows(&["--fresh", "--limit", "1000"]));
    let want_open: BTreeMap<_, _> = want_rows
        .iter()
        .filter(|(_, (st, _))| !st.starts_with("closed"))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(open, want_open, "step {step}: open view --fresh");
    for (id, (status, title, text)) in want.iter().take(4) {
        // show and id resolution
        let short = id.strip_prefix("proj-").unwrap();
        let shown = s.ok(&["show", short]);
        assert!(
            shown.contains(text.lines().last().unwrap_or("")),
            "step {step}: show {id}"
        );
        if status != "conflict" {
            let json: serde_json::Value =
                serde_json::from_str(&s.ok(&["show", id, "--json"])).unwrap();
            assert_eq!(&self::status(&json), status, "step {step}: show {id}");
            assert_eq!(
                json["title"].as_str().unwrap(),
                title,
                "step {step}: show {id}"
            );
        }
    }
    // Search for each token: fresh is exact, the index never returns a
    // rune that does not hold it.
    for tok in 0..6 {
        let token = format!("tok{tok}x");
        let want_ids: BTreeSet<String> = want
            .iter()
            .filter(|(_, (_, _, text))| text.contains(&token))
            .map(|(k, _)| k.clone())
            .collect();
        let got = |args: &[&str]| -> BTreeSet<String> {
            items(&s.search(&token, args))
                .iter()
                .map(|r| r["id"].as_str().unwrap().to_string())
                .collect()
        };
        assert_eq!(
            got(&["--fresh", "--all"]),
            want_ids,
            "step {step}: search {token} --fresh"
        );
        let plain = got(&[]);
        assert!(
            plain.is_subset(&want_ids),
            "step {step}: search {token}: {plain:?} vs {want_ids:?}"
        );
        if exact {
            assert_eq!(plain, want_ids, "step {step}: search {token} after commit");
        }
    }
}

#[test]
fn index_answers_match_a_scan_of_the_files() {
    let s = setup("idx-oracle");
    // RUNES_ORACLE_SEED explores other sequences; the suite runs one seed.
    let seed = std::env::var("RUNES_ORACLE_SEED")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0x9e37_79b9_7f4a_7c15u64);
    let mut rng = Rng(seed);
    let mut ids: Vec<String> = (0..4)
        .map(|i| s.new_rune(&format!("Seed tok{i}x")))
        .collect();
    let statuses = ["todo", "wip", "closed"];
    for step in 0..36 {
        let live: Vec<String> = ids
            .iter()
            .filter(|id| s.files().contains_key(*id))
            .cloned()
            .collect();
        let pick = |rng: &mut Rng| {
            live[rng
                .below(live.len().max(1))
                .min(live.len().saturating_sub(1))]
            .clone()
        };
        // Runes' own commands only on runes that parse.
        let parsed: Vec<String> = live
            .iter()
            .filter(|id| {
                let path = s.file(id);
                let text = fs::read_to_string(&path).unwrap_or_default();
                runes_core::model::parse_doc_text(&text, &path).is_ok()
            })
            .cloned()
            .collect();
        let mut exact = false;
        let mut op = if live.is_empty() { 0 } else { rng.below(12) };
        if parsed.is_empty() && (1..=3).contains(&op) {
            op = 0;
        }
        eprintln!("step {step}: op {op}");
        match op {
            0 => ids.push(s.new_rune(&format!("New tok{}x", rng.below(6)))),
            1 => {
                let id = parsed[rng.below(parsed.len())].clone();
                s.ok(&["comment", &id, "-m", &format!("said tok{}x", rng.below(6))]);
            }
            2 => {
                let id = parsed[rng.below(parsed.len())].clone();
                let st = statuses[rng.below(3)];
                s.ok(&["edit", &id, "--status", st]);
            }
            3 => {
                let id = parsed[rng.below(parsed.len())].clone();
                s.ok(&[
                    "edit",
                    &id,
                    "--title",
                    &format!("Retitled tok{}x", rng.below(6)),
                ]);
            }
            4 => {
                // Frontmatter edited by hand.
                let id = pick(&mut rng);
                let path = s.file(&id);
                let text = fs::read_to_string(&path).unwrap();
                if let Some(line) = text.lines().find(|l| l.trim_start().starts_with("status ")) {
                    let st = statuses[rng.below(3)];
                    let new = text.replacen(line, &format!("  status \"{st}\""), 1);
                    fs::write(&path, new).unwrap();
                }
            }
            5 => {
                // Title changed by hand (the file keeps its name).
                let id = pick(&mut rng);
                let path = s.file(&id);
                let text = fs::read_to_string(&path).unwrap();
                if let Some(line) = text.lines().find(|l| l.starts_with("# ")) {
                    let new = text.replacen(line, &format!("# Hand tok{}x", rng.below(6)), 1);
                    fs::write(&path, new).unwrap();
                }
            }
            6 => {
                // Deleted by hand.
                let id = pick(&mut rng);
                fs::remove_file(s.file(&id)).unwrap();
            }
            7 => {
                // Moved by hand (new slug).
                let id = pick(&mut rng);
                let from = s.file(&id);
                let short = id.strip_prefix("proj-").unwrap();
                let to = from.with_file_name(format!("{short}--moved-{step}.md"));
                fs::rename(&from, &to).unwrap();
            }
            8 => {
                // A new file nobody told runes about.
                let id = pick(&mut rng);
                let dir = s.file(&id).parent().unwrap().to_path_buf();
                let short = format!("h{step:04}");
                fs::write(
                    dir.join(format!("{short}--hand-made.md")),
                    format!(
                        "---\ntask \"proj-{short}\" {{\n  status \"todo\"\n}}\n---\n\n# Hand made tok{}x\n",
                        rng.below(6)
                    ),
                )
                .unwrap();
                ids.push(format!("proj-{short}"));
            }
            9 => {
                // Replaced with garbage.
                let id = pick(&mut rng);
                fs::write(s.file(&id), format!("garbage tok{}x\n", rng.below(6))).unwrap();
            }
            10 => {
                let id = pick(&mut rng);
                s.ok(&["commit", &id]);
            }
            _ => {
                s.ok(&["commit", "--store", "test"]);
                exact = true;
            }
        }
        eprintln!("step {step} done");
        check_against_truth(&s, step, exact);
    }
}

// ---- rn-xzr review findings ----

impl S {
    /// `n` runes written by hand next to `beside`'s file and recorded in one
    /// `commit --store`; returns their ids.
    fn bulk(&self, beside: &str, prefix: char, n: usize, status: &str) -> Vec<String> {
        let dir = self.file(beside).parent().unwrap().to_path_buf();
        let ids: Vec<String> = (0..n)
            .map(|i| {
                let short = format!("{prefix}{i:04}");
                fs::write(
                    dir.join(format!("{short}--bulk-{i}.md")),
                    format!(
                        "---\ntask \"proj-{short}\" {{\n  status \"{status}\"\n}}\n---\n\n# Bulk {i}\n"
                    ),
                )
                .unwrap();
                format!("proj-{short}")
            })
            .collect();
        self.ok(&["commit", "--store", "test"]);
        ids
    }
}

fn set_mtime(path: &Path, when: std::time::SystemTime) {
    fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(when)
        .unwrap();
}

/// H1: a page whose rows keep drifting out of the filter is settled until
/// no row it returns drifted, however many rounds that takes.
#[test]
fn listing_settles_every_round_after_a_bulk_direct_edit() {
    let s = setup("idx-bulk-drift");
    let first = s.new_rune("First");
    let ids = s.bulk(&first, 'b', 260, "todo");
    s.list(&[]);
    for id in &ids[..250] {
        s.edit_file(id, "status \"todo\"", "status \"closed\"");
    }
    let listing = s.list(&[]);
    for row in items(&listing) {
        let id = row["id"].as_str().unwrap();
        let text = fs::read_to_string(s.file(id)).unwrap();
        let want = if text.contains("status \"closed\"") {
            "closed"
        } else {
            "todo"
        };
        assert_eq!(status(&row), want, "{id}");
        assert_eq!(want, "todo", "{id}: a closed rune in the open view");
    }
    // 10 bulk runes and `first` are still open.
    assert_eq!(items(&listing).len(), 11);
    assert_eq!(listing["total"], 11);
}

/// H2: a move to a project that sorts after the source keeps the old id
/// resolvable, whether the next read is this process or another one.
#[test]
fn old_id_lookup_after_move_to_a_later_project() {
    let s = setup("idx-old-id-later");
    let id = s.new_rune("Wanderer");
    s.list(&[]);
    s.ok(&["move", &id, "--project", "zzz"]);
    let shown = s.run(&["show", &id]);
    assert!(shown.status.success(), "{}", text(&shown.stderr));
    assert!(
        text(&shown.stderr).contains(&format!("{id} is now zzz-")),
        "{}",
        text(&shown.stderr)
    );
    // The same rename recorded by another process (the library alone).
    let id2 = s.new_rune("Second wanderer");
    s.list(&[]);
    let rel = s.file(&id2).strip_prefix(&s.path).unwrap().to_path_buf();
    let short = id2.strip_prefix("proj-").unwrap();
    let text_now = fs::read_to_string(s.path.join(&rel)).unwrap();
    let new_rel = PathBuf::from("zzz").join(format!("{short}--second-wanderer.md"));
    fs::create_dir_all(s.path.join("zzz")).unwrap();
    let engine = s.engine();
    let lock = engine.lock_write().unwrap();
    engine.move_path(&lock, &rel, &new_rel).unwrap();
    fs::write(
        s.path.join(&new_rel),
        text_now.replace(&format!("\"{id2}\""), &format!("\"zzz-{short}\"")),
    )
    .unwrap();
    engine
        .record(
            &lock,
            &[rel.clone(), new_rel.clone()],
            &ChangeMeta::new("moved elsewhere", Author::new("Other", "other@x")),
        )
        .unwrap()
        .unwrap();
    drop(lock);
    drop(engine);
    let shown = s.run(&["show", &id2]);
    assert!(shown.status.success(), "{}", text(&shown.stderr));
    assert!(
        text(&shown.stderr).contains(&format!("{id2} is now zzz-{short}")),
        "{}",
        text(&shown.stderr)
    );
}

/// M1: a file restored with an older mtime is not taken as recorded by a
/// cold rebuild.
#[test]
fn rebuild_does_not_trust_an_old_mtime() {
    let s = setup("idx-old-mtime");
    let id = s.new_rune("Recorded title");
    s.edit_file(&id, "# Recorded title", "# Restored other text");
    set_mtime(
        &s.file(&id),
        std::time::SystemTime::now() - std::time::Duration::from_secs(3600),
    );
    s.remove_index();
    let row = s.row(&[], &id).unwrap();
    assert_eq!(row["title"], "Restored other text");
    assert_eq!(row["modified"], true);
    assert!(s
        .engine()
        .is_modified(s.file(&id).strip_prefix(&s.path).unwrap())
        .unwrap());
}

/// M2: old ids survive a cold rebuild (a deleted index, a schema bump).
/// v5, either form of v7 (authors, tombstones; unknown rows) and v8 all
/// rebuild into v9.
#[test]
fn old_id_lookup_survives_a_rebuild() {
    let s = setup("idx-old-id-rebuild");
    let id = s.new_rune("Wanderer");
    s.ok(&["move", &id, "--project", "other"]);
    s.list(&[]);
    for version in [5, 7, 8] {
        s.db().pragma_update(None, "user_version", version).unwrap();
        let shown = s.run(&["show", &id]);
        assert!(shown.status.success(), "{}", text(&shown.stderr));
        assert!(
            text(&shown.stderr).contains(&format!("{id} is now other-")),
            "after a schema bump from v{version}: {}",
            text(&shown.stderr)
        );
    }
    s.ok(&["store", "doctor", "test"]);
    let shown = s.run(&["show", &id]);
    assert!(
        text(&shown.stderr).contains(&format!("{id} is now other-")),
        "after store doctor: {}",
        text(&shown.stderr)
    );
}

/// M3: a damaged data page is rebuilt, not reported on every command.
#[test]
fn corrupt_data_page_rebuilds() {
    let s = setup("idx-corrupt-page");
    let first = s.new_rune("First");
    s.bulk(&first, 'c', 2000, "todo");
    assert_eq!(items(&s.list(&["--all"])).len(), 2001);
    s.db()
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap();
    let len = fs::metadata(s.db_path()).unwrap().len();
    assert!(len > 64 * 1024, "index of {len} bytes");
    {
        use std::io::{Seek, SeekFrom, Write};
        let mut f = fs::File::options().write(true).open(s.db_path()).unwrap();
        // Page-aligned, past the header and schema pages: a quarter, half
        // and three quarters into the file.
        for at in [len / 4, len / 2, len / 4 * 3] {
            f.seek(SeekFrom::Start(at & !4095)).unwrap();
            f.write_all(&[0xA5; 4096]).unwrap();
        }
    }
    assert_eq!(items(&s.list(&["--all"])).len(), 2001);
    assert_eq!(items(&s.search("Bulk", &["--all"])).len(), 2000);
    assert!(s.ok(&["show", &first]).contains("First"));
}

/// M4: created/updated are the earliest and latest change times, the same
/// in a rebuilt index as in one built change by change.
#[test]
fn rebuild_and_catch_up_agree_on_times() {
    let s = setup("idx-times");
    let id = s.new_rune("Timed");
    s.list(&[]);
    let rel = s.file(&id).strip_prefix(&s.path).unwrap().to_path_buf();
    let engine = s.engine();
    let lock = engine.lock_write().unwrap();
    for (n, ts) in [(1, 2_000_000_000i64), (2, 1_000_000_000)] {
        let path = s.path.join(&rel);
        let mut body = fs::read_to_string(&path).unwrap();
        body.push_str(&format!("\nline {n}\n"));
        fs::write(&path, body).unwrap();
        let mut meta = ChangeMeta::new(format!("dated {n}"), Author::new("Other", "o@x"));
        meta.timestamp = Some(ts);
        engine
            .record(&lock, std::slice::from_ref(&rel), &meta)
            .unwrap()
            .unwrap();
    }
    drop(lock);
    drop(engine);
    s.list(&["--all"]);
    let incremental = dump(&s);
    s.remove_index();
    s.list(&["--all"]);
    assert_eq!(incremental, dump(&s));
    let row = s.row(&[], &id).unwrap();
    assert!(row["created"].as_str() <= row["updated"].as_str(), "{row}");
}

#[test]
fn catch_up_search_matches_rebuild_after_moves_duplicates_and_broken_text() {
    let s = setup("idx-fts-batch");
    let ids: Vec<_> = (0..4)
        .map(|i| s.new_rune(&format!("obsoleteword{i}")))
        .collect();
    s.list(&["--all"]);
    let paths: Vec<_> = ids
        .iter()
        .map(|id| s.file(id).strip_prefix(&s.path).unwrap().to_path_buf())
        .collect();
    let engine = s.engine();
    let lock = engine.lock_write().unwrap();
    fs::write(s.path.join(&paths[0]), format!(
        "---\ntask \"{}\" {{\n  status \"wip\"\n  dep \"{}\"\n}}\n---\n\n# currentword\n\ncurrentbody\n", ids[0], ids[1]
    )).unwrap();
    let moved = paths[1].with_file_name(format!(
        "{}--moved.md",
        ids[1].strip_prefix("proj-").unwrap()
    ));
    engine.move_path(&lock, &paths[1], &moved).unwrap();
    let text = fs::read_to_string(s.path.join(&moved))
        .unwrap()
        .replace("obsoleteword1", "movedword");
    fs::write(s.path.join(&moved), text).unwrap();
    fs::write(
        s.path.join(&paths[2]),
        "---\nbroken {\n---\n\nbrokentextword\n",
    )
    .unwrap();
    fs::remove_file(s.path.join(&paths[3])).unwrap();
    let duplicate = paths[0].with_file_name(format!(
        "{}--duplicate.md",
        ids[0].strip_prefix("proj-").unwrap()
    ));
    let text = fs::read_to_string(s.path.join(&paths[0]))
        .unwrap()
        .replace("currentword", "duplicateword");
    fs::write(s.path.join(&duplicate), text).unwrap();
    engine
        .record(
            &lock,
            &[
                paths[0].clone(),
                moved,
                paths[2].clone(),
                paths[3].clone(),
                duplicate,
            ],
            &ChangeMeta::new("mixed cache catch-up", Author::new("Other", "o@x")),
        )
        .unwrap()
        .unwrap();
    drop(lock);
    drop(engine);
    s.list(&["--all"]);
    let incremental = dump(&s);
    let search_count = |word: &str| -> i64 {
        s.db()
            .query_row(
                "SELECT count(*) FROM rune_fts WHERE rune_fts MATCH ?1",
                [word],
                |r| r.get(0),
            )
            .unwrap()
    };
    for word in [
        "obsoleteword0",
        "obsoleteword1",
        "obsoleteword2",
        "obsoleteword3",
    ] {
        assert_eq!(search_count(word), 0, "old token {word} survived");
    }
    for word in [
        "currentword",
        "movedword",
        "brokentextword",
        "duplicateword",
    ] {
        assert_eq!(search_count(word), 1, "new token {word} missing");
    }
    s.remove_index();
    s.list(&["--all"]);
    assert_eq!(incremental, dump(&s));
}

/// M5, a documented limit: a same-size edit that keeps the file's mtime
/// (`cp -p`, `rsync -t`, or two writes inside one mtime tick) is not seen
/// by reads, `--fresh` included, until something re-reads the file
/// (`commit`, `store doctor`).
#[test]
fn same_size_edit_with_the_same_mtime_is_missed_until_reread() {
    let s = setup("idx-same-mtime");
    let id = s.new_rune("Same mtime");
    s.list(&[]);
    let path = s.file(&id);
    let before = fs::metadata(&path).unwrap().modified().unwrap();
    s.edit_file(&id, "# Same mtime", "# Same mtimE");
    set_mtime(&path, before);
    assert_eq!(s.row(&[], &id).unwrap()["title"], "Same mtime");
    assert_eq!(s.row(&["--fresh"], &id).unwrap()["title"], "Same mtime");
    s.ok(&["store", "doctor", "test"]);
    let row = s.row(&[], &id).unwrap();
    assert_eq!(row["title"], "Same mtimE");
    assert_eq!(row["modified"], true);
}

/// The oracle over a store larger than a page, edited in bulk by hand
/// between reads (multi-round settling, M6 of the rn-xzr review).
#[test]
fn index_answers_match_after_bulk_direct_edits() {
    let s = setup("idx-oracle-bulk");
    let first = s.new_rune("First tok0x");
    let ids = s.bulk(&first, 'd', 150, "todo");
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    let statuses = ["todo", "wip", "closed"];
    for step in 0..4 {
        for _ in 0..90 {
            let id = &ids[rng.below(ids.len())];
            let path = s.file(id);
            let text = fs::read_to_string(&path).unwrap();
            let line = text
                .lines()
                .find(|l| l.trim_start().starts_with("status "))
                .unwrap()
                .to_string();
            let st = statuses[rng.below(3)];
            fs::write(
                &path,
                text.replacen(&line, &format!("  status \"{st}\""), 1),
            )
            .unwrap();
        }
        check_against_truth(&s, step, false);
        if step == 2 {
            s.ok(&["commit", "--store", "test"]);
            check_against_truth(&s, step, true);
        }
    }
}

/// L2: a recorded file that is not valid UTF-8 is clean, in the engine and
/// in a rebuilt index (recorded bytes are compared, not lossy text).
#[test]
fn invalid_utf8_rune_is_clean_once_recorded() {
    let s = setup("idx-bytes");
    let id = s.new_rune("Bytes");
    let path = s.file(&id);
    let mut bytes = fs::read(&path).unwrap();
    bytes.extend_from_slice(b"\nraw \xff\xfe bytes\n");
    fs::write(&path, bytes).unwrap();
    s.ok(&["commit", &id]);
    let rel = path.strip_prefix(&s.path).unwrap().to_path_buf();
    assert!(!s.engine().is_modified(&rel).unwrap());
    assert_eq!(s.row(&[], &id).unwrap()["modified"], false);
    s.remove_index();
    assert_eq!(s.row(&[], &id).unwrap()["modified"], false);
}

impl S {
    /// `list --json` with `args`, and the process's counters.
    fn counted_list(&self, args: &[&str]) -> (serde_json::Value, BTreeMap<String, usize>) {
        let mut all = vec!["list", "--project", "test:proj", "--json"];
        all.extend_from_slice(args);
        let out = self
            .env
            .runes()
            .args(&all)
            .env("RUNES_TEST_COUNT_OPENS", "1")
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", text(&out.stderr));
        (serde_json::from_slice(&out.stdout).unwrap(), counters(&out))
    }

    fn unknown_rows(&self) -> i64 {
        self.db()
            .query_row("SELECT count(*) FROM runes WHERE recorded = '?'", [], |r| {
                r.get(0)
            })
            .unwrap()
    }

    fn set_all_mtimes(&self, when: std::time::SystemTime) {
        for path in md_files(&self.path.join("proj")) {
            set_mtime(&path, when);
        }
    }
}

/// Ids whose row is `modified`, from a listing.
fn modified_ids(listing: &serde_json::Value) -> BTreeSet<String> {
    items(listing)
        .iter()
        .filter(|r| r["modified"] == true)
        .map(|r| r["id"].as_str().unwrap().to_string())
        .collect()
}

/// rn-xzr H3: a cold rebuild settles what was recorded for every file, so
/// the first full read after it reads no recorded text, even when every
/// file is newer than its last change (a checkout, a clone, a migration),
/// and the modified flags are right.
#[test]
fn first_full_read_after_a_rebuild_reads_no_recorded_text() {
    let s = setup("idx-after-rebuild");
    let first = s.new_rune("First");
    let ids = s.bulk(&first, 'r', 40, "todo");
    for id in &ids[..3] {
        s.edit_file(id, "# Bulk", "# Edited bulk");
    }
    s.set_all_mtimes(std::time::SystemTime::now() + std::time::Duration::from_secs(60));
    s.ok(&["store", "doctor", "test"]);
    assert_eq!(s.unknown_rows(), 0);
    let (listing, counts) = s.counted_list(&["--all"]);
    assert_eq!(counts["index-recorded-reads"], 0);
    assert_eq!(items(&listing).len(), 41);
    let edited: BTreeSet<String> = ids[..3].iter().cloned().collect();
    assert_eq!(modified_ids(&listing), edited);
    for row in items(&listing) {
        let edited = edited.contains(row["id"].as_str().unwrap());
        assert_eq!(
            row["title"].as_str().unwrap().starts_with("Edited"),
            edited,
            "{row}"
        );
    }
}

/// rn-xzr H3: after every file's mtime moved with its content kept (a
/// touch, a copy, a restore), a fresh read updates the stats alone: no
/// recorded text is read, clean rows keep their sort time, and a file
/// whose content did change in the same sweep (its mtime set back) is
/// re-ingested and shown modified.
#[test]
fn mass_touch_updates_stats_and_keeps_flags() {
    let s = setup("idx-mass-touch");
    let first = s.new_rune("First");
    let ids = s.bulk(&first, 't', 60, "todo");
    s.edit_file(&ids[0], "# Bulk", "# Edited bulk");
    s.list(&["--all"]);
    let touched = |s: &S| -> BTreeMap<String, i64> {
        let conn = s.db();
        let mut stmt = conn
            .prepare("SELECT id, touched FROM runes WHERE recorded = hash")
            .unwrap();
        let rows = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        rows
    };
    let before = touched(&s);
    assert_eq!(before.len(), 60, "{before:?}");
    let now = std::time::SystemTime::now();
    s.set_all_mtimes(now + std::time::Duration::from_secs(120));
    // Changed content in the same sweep, its mtime set back an hour.
    s.edit_file(&ids[1], "# Bulk", "# Restored bulk");
    set_mtime(&s.file(&ids[1]), now - std::time::Duration::from_secs(3600));
    let (listing, counts) = s.counted_list(&["--fresh", "--all"]);
    assert_eq!(counts["index-recorded-reads"], 0);
    let want: BTreeSet<String> = ids[..2].iter().cloned().collect();
    assert_eq!(modified_ids(&listing), want);
    // Every row: ids[1]'s file time is an hour back, so on a 50-row page of
    // 61 it can fall off (rows tied on time are ordered by id).
    let row = s.row(&["--all"], &ids[1]).unwrap();
    assert_eq!(row["title"], "Restored bulk 1");
    let mut after = touched(&s);
    after.remove(&ids[1]);
    let mut kept = before.clone();
    kept.remove(&ids[1]);
    assert_eq!(after, kept, "clean rows keep their sort time");
    // The stats were taken: the next read finds nothing to do.
    let (_, counts) = s.counted_list(&[]);
    assert_eq!(counts["index-recorded-reads"], 0);
    assert_eq!(s.unknown_rows(), 0);
}

#[test]
fn recorded_edit_ingests_each_file_once() {
    let s = setup("idx-ingest-once");
    let first = s.new_rune("First");
    let ids = s.bulk(&first, 'e', 10, "todo");
    s.list(&["--all"]);
    let counted = |args: &[&str]| {
        let out = s
            .env
            .runes()
            .args(args)
            .env("RUNES_TEST_COUNT_OPENS", "1")
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", text(&out.stderr));
        counters(&out)["index-file-ingests"]
    };
    let mut args = vec!["edit"];
    args.extend(ids.iter().map(String::as_str));
    args.extend(["--label", "batch"]);
    assert_eq!(counted(&args), 10);
    assert_eq!(counted(&["edit", &ids[0], "--label", "single"]), 1);
    let (listing, counts) = s.counted_list(&["--all"]);
    assert_eq!(counts["index-file-ingests"], 0);
    assert!(modified_ids(&listing).is_empty(), "{listing}");
    for row in items(&listing) {
        let id = row["id"].as_str().unwrap();
        if ids.iter().any(|i| i == id) {
            let labels = row["labels"].to_string();
            assert!(labels.contains("batch"), "{row}");
            assert_eq!(labels.contains("single"), id == ids[0], "{row}");
        }
    }
}

/// rn-xzr H3: files of changes ingested from the channel get their
/// recorded hash when they are ingested, so the reads after a catch-up read
/// no recorded text, and a file edited on top of the ingested change is
/// still shown modified.
#[test]
fn catch_up_reads_recorded_text_once() {
    let s = setup("idx-catch-up-recorded");
    let first = s.new_rune("First");
    let ids = s.bulk(&first, 'c', 30, "todo");
    s.list(&["--all"]);
    // Ten runes edited and recorded through the library alone.
    let rels: Vec<PathBuf> = ids[..10]
        .iter()
        .map(|id| s.file(id).strip_prefix(&s.path).unwrap().to_path_buf())
        .collect();
    for id in &ids[..10] {
        s.edit_file(id, "# Bulk", "# Elsewhere bulk");
    }
    let engine = s.engine();
    let lock = engine.lock_write().unwrap();
    engine
        .record(
            &lock,
            &rels,
            &ChangeMeta::new("elsewhere", Author::new("Other", "other@x")),
        )
        .unwrap()
        .unwrap();
    drop(lock);
    drop(engine);
    // One of them edited again on disk, not recorded.
    s.edit_file(&ids[0], "# Elsewhere bulk", "# Local bulk");
    let (listing, counts) = s.counted_list(&["--all"]);
    assert_eq!(counts["index-ingests"], 1);
    assert_eq!(counts["index-recorded-reads"], 10);
    assert_eq!(s.unknown_rows(), 0);
    assert_eq!(modified_ids(&listing), BTreeSet::from([ids[0].clone()]));
    let (_, counts) = s.counted_list(&["--all"]);
    assert_eq!(counts["index-recorded-reads"], 0);
}
