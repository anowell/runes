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
            .join("test.sqlite")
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

fn dump(s: &S) -> Vec<String> {
    let conn = s.db();
    let mut out = Vec::new();
    for sql in [
        "SELECT path, id, short_id, project, kind, status, state, assignee, title, labels, archived, blocked, conflict, vertex, created, updated, touched, size, mtime_ns, hash, recorded FROM runes ORDER BY path",
        "SELECT seq, hash, timestamp, authors, message, batch FROM changes ORDER BY seq",
        "SELECT vertex, seq FROM history ORDER BY vertex, seq",
        "SELECT r.path, d.dep_id FROM rune_deps d JOIN runes r ON r.rowid = d.rune ORDER BY 1, 2",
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
fn drift_same_second_edit_detected() {
    let s = setup("idx-same-second");
    let id = s.new_rune("Same second");
    // Same size, written right after the commit (same second).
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
    s.ok(&["commit", &id]);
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
    s.ok(&["commit", &id]);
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
        let (status, title) = match runes_core::model::parse_doc_text(&text, &path) {
            Ok(doc) => (doc.status, doc.title),
            Err(_) => ("conflict".to_string(), String::new()),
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
    // Fresh: exactly the files.
    let fresh = normalize(rows(&["all", "--fresh", "--limit", "1000"]));
    assert_eq!(fresh, want_rows, "step {step}: list --fresh");
    // Not fresh: every row returned exists and shows current fields.
    let paged = normalize(rows(&["all", "--limit", "1000"]));
    for (id, fields) in &paged {
        assert_eq!(
            Some(fields),
            want_rows.get(id),
            "step {step}: list row {id}"
        );
    }
    if exact {
        assert_eq!(paged, want_rows, "step {step}: list after commit");
    }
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
    // RUNES_ORACLE_SEED explores other sequences; the suite runs one.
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
