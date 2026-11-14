//! Contract tests for the engine layer on pijul-core beta.26 (rn-cjn).
//! Library only: no `pijul` or `jj` binary, no home directory.

use runes_core::engine::{Author, ChangeMeta, Engine, StoreId};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

struct TempStore {
    root: PathBuf,
}

impl TempStore {
    fn new(name: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "runes-engine-{name}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        Self { root }
    }
    fn write(&self, rel: &str, text: &str) {
        let path = self.root.join(rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }
    fn read(&self, rel: &str) -> String {
        fs::read_to_string(self.root.join(rel)).unwrap()
    }
}

impl Drop for TempStore {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

fn meta(message: &str) -> ChangeMeta {
    ChangeMeta::new(message, Author::new("Test User", "test@runes.dev"))
}

fn p(rel: &str) -> PathBuf {
    PathBuf::from(rel)
}

fn rune(id: &str, body: &str) -> String {
    format!("---\ntask \"{id}\" {{\n  status \"todo\"\n}}\n---\n\n# {id}\n\n{body}\n")
}

fn id_of(text: &str) -> Option<String> {
    text.lines()
        .find(|l| l.starts_with("task \""))
        .and_then(|l| l.split('"').nth(1))
        .map(str::to_string)
}

/// Every `.md` file under the store, as the working copy holds it.
fn disk_files(root: &Path) -> std::collections::BTreeMap<String, Vec<u8>> {
    let mut out = std::collections::BTreeMap::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(&dir).unwrap().flatten() {
            let path = entry.path();
            if entry.file_name().to_string_lossy().starts_with('.') {
                continue;
            }
            if path.is_dir() {
                dirs.push(path);
            } else {
                let rel = path
                    .strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .to_string();
                out.insert(rel, fs::read(&path).unwrap());
            }
        }
    }
    out
}

#[test]
fn record_scoped_ignores_other_drafts() {
    let s = TempStore::new("scoped");
    let e = Engine::init(&s.root).unwrap();
    s.write("rn/a.md", &rune("rn-a", "one"));
    s.write("rn/b.md", &rune("rn-b", "one"));
    let lock = e.lock_write().unwrap();
    e.record(&lock, &[p("rn/a.md"), p("rn/b.md")], &meta("both"))
        .unwrap();
    s.write("rn/a.md", &rune("rn-a", "two"));
    s.write("rn/b.md", &rune("rn-b", "draft"));
    let h = e.record(&lock, &[p("rn/a.md")], &meta("a only")).unwrap();
    assert!(h.is_some());
    assert!(!e.is_modified(&p("rn/a.md")).unwrap());
    assert!(
        e.is_modified(&p("rn/b.md")).unwrap(),
        "b's draft must stay unrecorded"
    );
    assert_eq!(
        e.recorded_text(&p("rn/b.md")).unwrap().unwrap(),
        rune("rn-b", "one")
    );
    // Nothing to record is not a change.
    assert!(e
        .record(&lock, &[p("rn/a.md")], &meta("again"))
        .unwrap()
        .is_none());
}

#[test]
fn move_is_native_and_keeps_history() {
    let s = TempStore::new("move");
    let e = Engine::init(&s.root).unwrap();
    s.write("rn/a--old.md", &rune("rn-a", "one"));
    let lock = e.lock_write().unwrap();
    let created = e
        .record(&lock, &[p("rn/a--old.md")], &meta("new"))
        .unwrap()
        .unwrap();
    s.write("rn/a--old.md", &rune("rn-a", "two"));
    e.record(&lock, &[p("rn/a--old.md")], &meta("edit"))
        .unwrap();
    e.move_path(&lock, &p("rn/a--old.md"), &p("rn/_archive/a--new.md"))
        .unwrap();
    assert!(!s.root.join("rn/a--old.md").exists());
    let moved = e
        .record(&lock, &[p("rn/_archive/a--new.md")], &meta("move"))
        .unwrap()
        .unwrap();
    let history = e.history(&p("rn/_archive/a--new.md"), 10).unwrap();
    let hashes: Vec<_> = history.iter().map(|c| c.hash).collect();
    assert_eq!(hashes.first(), Some(&moved), "{history:?}");
    assert_eq!(hashes.last(), Some(&created), "{history:?}");
    assert_eq!(history.len(), 3, "{history:?}");
    assert!(!e.is_tracked(&p("rn/a--old.md")).unwrap());
    assert_eq!(e.checkout().unwrap(), disk_files(&s.root));
}

#[test]
fn concurrent_edit_follows_native_move() {
    let a = TempStore::new("p2-a");
    let b = TempStore::new("p2-b");
    let id = [7u8; 32];
    let ea = Engine::init_with_id(&a.root, &StoreId::new(id, 2026)).unwrap();
    let eb = Engine::init_with_id(&b.root, &StoreId::new(id, 2026)).unwrap();
    a.write("rn/x--old.md", &rune("rn-x", "line one\nline two"));
    let la = ea.lock_write().unwrap();
    ea.record(&la, &[p("rn/x--old.md")], &meta("new")).unwrap();
    let lb = eb.lock_write().unwrap();
    eb.apply_from(&lb, &ea).unwrap();
    assert_eq!(b.read("rn/x--old.md"), rune("rn-x", "line one\nline two"));

    // a renames; b edits at the old path.
    ea.move_path(&la, &p("rn/x--old.md"), &p("rn/x--new.md"))
        .unwrap();
    ea.record(&la, &[p("rn/x--new.md")], &meta("rename"))
        .unwrap();
    b.write(
        "rn/x--old.md",
        &rune("rn-x", "line one\nline two\nline three"),
    );
    eb.record(&lb, &[p("rn/x--old.md")], &meta("edit")).unwrap();

    ea.apply_from(&la, &eb).unwrap();
    assert!(!a.root.join("rn/x--old.md").exists());
    assert_eq!(
        a.read("rn/x--new.md"),
        rune("rn-x", "line one\nline two\nline three")
    );
}

#[test]
fn delete_is_recorded_with_ignore_missing() {
    let s = TempStore::new("delete");
    let e = Engine::init(&s.root).unwrap();
    s.write("rn/a.md", &rune("rn-a", "one"));
    s.write("rn/b.md", &rune("rn-b", "one"));
    let lock = e.lock_write().unwrap();
    e.record(&lock, &[p("rn/a.md"), p("rn/b.md")], &meta("both"))
        .unwrap();
    s.write("rn/b.md", &rune("rn-b", "draft"));
    let h = e
        .delete_path(&lock, &p("rn/a.md"), &meta("delete a"))
        .unwrap();
    assert!(h.is_some());
    assert!(!e.is_tracked(&p("rn/a.md")).unwrap());
    let files = e.checkout().unwrap();
    assert!(!files.contains_key("rn/a.md"), "{:?}", files.keys());
    // The deletion recorded nothing of b's draft.
    assert_eq!(files["rn/b.md"], rune("rn-b", "one").into_bytes());
}

#[test]
fn force_rediff_sees_same_second_edits() {
    let s = TempStore::new("rediff");
    let e = Engine::init(&s.root).unwrap();
    let lock = e.lock_write().unwrap();
    s.write("rn/a.md", &rune("rn-a", "aaaa"));
    let path = s.root.join("rn/a.md");
    let mtime = fs::metadata(&path).unwrap().modified().unwrap();
    e.record(&lock, &[p("rn/a.md")], &meta("one")).unwrap();
    // Same size, same mtime: only a content diff can see it.
    s.write("rn/a.md", &rune("rn-a", "bbbb"));
    fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(mtime)
        .unwrap();
    assert!(e
        .record(&lock, &[p("rn/a.md")], &meta("two"))
        .unwrap()
        .is_some());
    assert_eq!(
        e.recorded_text(&p("rn/a.md")).unwrap().unwrap(),
        rune("rn-a", "bbbb")
    );
}

#[test]
fn move_inferred_from_frontmatter_id() {
    let s = TempStore::new("infer");
    let e = Engine::init(&s.root).unwrap();
    let lock = e.lock_write().unwrap();
    s.write("rn/a--old.md", &rune("rn-a", "one"));
    s.write("rn/b.md", &rune("rn-b", "one"));
    let created = e
        .record(&lock, &[p("rn/a--old.md"), p("rn/b.md")], &meta("new"))
        .unwrap()
        .unwrap();
    // A shell `mv`, then a commit naming the new path.
    fs::rename(s.root.join("rn/a--old.md"), s.root.join("rn/a--new.md")).unwrap();
    let moves = e.infer_moves(&lock, &[p("rn")], &id_of).unwrap();
    assert_eq!(moves.len(), 1, "{moves:?}");
    assert_eq!(moves[0].from, p("rn/a--old.md"));
    let moved = e
        .record(&lock, &[p("rn/a--new.md")], &meta("move"))
        .unwrap()
        .unwrap();
    let history = e.history(&p("rn/a--new.md"), 10).unwrap();
    assert_eq!(
        history.iter().map(|c| c.hash).collect::<Vec<_>>(),
        vec![moved, created]
    );
    assert_eq!(e.checkout().unwrap(), disk_files(&s.root));
}

#[test]
fn contract_scoped_output_matches_full_output() {
    let s = TempStore::new("contract");
    let e = Engine::init(&s.root).unwrap();
    let lock = e.lock_write().unwrap();
    for i in 0..6 {
        s.write(&format!("rn/r{i}.md"), &rune(&format!("rn-r{i}"), "base"));
    }
    let all: Vec<PathBuf> = (0..6).map(|i| p(&format!("rn/r{i}.md"))).collect();
    e.record(&lock, &all, &meta("import")).unwrap();
    for round in 0..3 {
        for i in 0..6 {
            if (i + round) % 2 == 0 {
                s.write(
                    &format!("rn/r{i}.md"),
                    &rune(&format!("rn-r{i}"), &format!("round {round}")),
                );
                e.record(&lock, &[p(&format!("rn/r{i}.md"))], &meta("edit"))
                    .unwrap();
            }
        }
    }
    e.move_path(&lock, &p("rn/r1.md"), &p("rn/_archive/r1.md"))
        .unwrap();
    e.record(&lock, &[p("rn/_archive/r1.md")], &meta("archive"))
        .unwrap();
    e.move_path(&lock, &p("rn/r2.md"), &p("rn/r2--renamed.md"))
        .unwrap();
    e.record(&lock, &[p("rn/r2--renamed.md")], &meta("rename"))
        .unwrap();
    e.delete_path(&lock, &p("rn/r3.md"), &meta("delete"))
        .unwrap();
    assert_eq!(e.checkout().unwrap(), disk_files(&s.root));
}

#[test]
fn restore_roundtrip_and_diff_between_changes() {
    let s = TempStore::new("revisions");
    let e = Engine::init(&s.root).unwrap();
    let lock = e.lock_write().unwrap();
    s.write("rn/a.md", &rune("rn-a", "v1"));
    let c1 = e
        .record(&lock, &[p("rn/a.md")], &meta("v1"))
        .unwrap()
        .unwrap();
    s.write("rn/b.md", &rune("rn-b", "other"));
    e.record(&lock, &[p("rn/b.md")], &meta("b")).unwrap();
    s.write("rn/a.md", &rune("rn-a", "v2"));
    let c2 = e
        .record(&lock, &[p("rn/a.md")], &meta("v2"))
        .unwrap()
        .unwrap();
    s.write("rn/a.md", &rune("rn-a", "v3"));
    e.record(&lock, &[p("rn/a.md")], &meta("v3")).unwrap();

    assert_eq!(
        e.file_at(&p("rn/a.md"), c1, true).unwrap().unwrap(),
        rune("rn-a", "v1")
    );
    assert_eq!(
        e.file_at(&p("rn/a.md"), c2, true).unwrap().unwrap(),
        rune("rn-a", "v2")
    );
    assert_eq!(
        e.file_at(&p("rn/a.md"), c2, false).unwrap().unwrap(),
        rune("rn-a", "v1")
    );
    assert_eq!(e.file_at(&p("rn/a.md"), c1, false).unwrap(), None);
    // The rewind is never committed.
    assert_eq!(
        e.recorded_text(&p("rn/a.md")).unwrap().unwrap(),
        rune("rn-a", "v3")
    );

    let versions = e.file_versions(&p("rn/a.md"), 10).unwrap();
    let texts: Vec<_> = versions.iter().map(|(_, t)| t.clone().unwrap()).collect();
    assert_eq!(
        texts,
        vec![rune("rn-a", "v3"), rune("rn-a", "v2"), rune("rn-a", "v1")]
    );

    // Restore = file_at + scoped record.
    let old = e.file_at(&p("rn/a.md"), c1, true).unwrap().unwrap();
    s.write("rn/a.md", &old);
    e.record(&lock, &[p("rn/a.md")], &meta("restore"))
        .unwrap()
        .unwrap();
    assert_eq!(
        e.recorded_text(&p("rn/a.md")).unwrap().unwrap(),
        rune("rn-a", "v1")
    );
    let prefix = &c2.to_string()[..10];
    assert_eq!(e.resolve_change(prefix).unwrap(), c2);
}

/// `files_at` reads several points in one pass (a revision's diff: just
/// before and just after it) and agrees with `file_at` at each, near (a
/// rewind) and far back (a replay).
#[test]
fn files_at_agrees_with_file_at() {
    let s = TempStore::new("files-at");
    let e = Engine::init(&s.root).unwrap();
    let lock = e.lock_write().unwrap();
    let mut hashes = Vec::new();
    for n in 0..20 {
        s.write("rn/a.md", &rune("rn-a", &format!("v{n}")));
        hashes.push(
            e.record(&lock, &[p("rn/a.md")], &meta("a"))
                .unwrap()
                .unwrap(),
        );
        s.write("rn/b.md", &rune("rn-b", &format!("b{n}")));
        e.record(&lock, &[p("rn/b.md")], &meta("b")).unwrap();
    }
    for n in [0, 1, 5, 17, 19] {
        let both = e
            .files_at(&p("rn/a.md"), &[(hashes[n], false), (hashes[n], true)])
            .unwrap();
        let before = e.file_at(&p("rn/a.md"), hashes[n], false).unwrap();
        let after = e.file_at(&p("rn/a.md"), hashes[n], true).unwrap();
        assert_eq!(both, vec![before, after], "change {n}");
        assert_eq!(
            both[1].as_deref(),
            Some(&rune("rn-a", &format!("v{n}"))[..])
        );
    }
    assert_eq!(
        e.recorded_text(&p("rn/a.md")).unwrap().unwrap(),
        rune("rn-a", "v19")
    );
}

/// `changed_paths` keeps the stats of the files it found clean (rn-ghj,
/// `commit.store-100`; the speed is the benchmark's claim). What this
/// shows is that keeping them hides no edit: pijul-core's stat is the
/// later of mtime and ctime, so an edit is found even with its mtime set
/// back to the cached one, and a file found changed is not cached, so it
/// stays changed until it is recorded.
#[test]
fn changed_paths_keeps_clean_stats_and_still_finds_edits() {
    let s = TempStore::new("stat-cache");
    let e = Engine::init(&s.root).unwrap();
    let lock = e.lock_write().unwrap();
    for name in ["a", "b"] {
        s.write(
            &format!("rn/{name}.md"),
            &rune(&format!("rn-{name}"), "body"),
        );
    }
    e.record(&lock, &[p("rn/a.md"), p("rn/b.md")], &meta("ab"))
        .unwrap()
        .unwrap();
    let old = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
    let set_mtime = |rel: &str| {
        fs::File::options()
            .write(true)
            .open(s.root.join(rel))
            .unwrap()
            .set_modified(old)
            .unwrap();
    };
    // Content kept, stat moved (a copy, a touch): clean, and cached.
    set_mtime("rn/a.md");
    set_mtime("rn/b.md");
    assert!(e.changed_paths().unwrap().is_empty());
    assert!(e.changed_paths().unwrap().is_empty());
    // An edit of the same size, its mtime put back: still found.
    s.write("rn/a.md", &rune("rn-a", "BODY"));
    set_mtime("rn/a.md");
    assert_eq!(e.changed_paths().unwrap(), vec![p("rn/a.md")]);
    // Found again: a changed file's stat is not kept.
    assert_eq!(e.changed_paths().unwrap(), vec![p("rn/a.md")]);
    s.write("rn/b.md", &rune("rn-b", "edited body"));
    assert_eq!(e.changed_paths().unwrap(), vec![p("rn/a.md"), p("rn/b.md")]);
    e.record(&lock, &[p("rn/a.md"), p("rn/b.md")], &meta("ab2"))
        .unwrap()
        .unwrap();
    assert!(e.changed_paths().unwrap().is_empty());
}

/// Far back (more later changes than a rewind takes), reads replay forward
/// on a scratch channel and agree with the rewind.
#[test]
fn far_revisions_replay_forward() {
    let s = TempStore::new("replay");
    let e = Engine::init(&s.root).unwrap();
    let lock = e.lock_write().unwrap();
    let mut hashes = Vec::new();
    for n in 0..20 {
        s.write("rn/a.md", &rune("rn-a", &format!("v{n}")));
        hashes.push(
            e.record(&lock, &[p("rn/a.md")], &meta("a"))
                .unwrap()
                .unwrap(),
        );
        // Another rune's change between each, so positions interleave.
        s.write("rn/b.md", &rune("rn-b", &format!("b{n}")));
        e.record(&lock, &[p("rn/b.md")], &meta("b")).unwrap();
    }
    for n in [0, 3, 10, 19] {
        assert_eq!(
            e.file_at(&p("rn/a.md"), hashes[n], true).unwrap().unwrap(),
            rune("rn-a", &format!("v{n}")),
            "inclusive {n}"
        );
    }
    assert_eq!(
        e.file_at(&p("rn/a.md"), hashes[3], false).unwrap().unwrap(),
        rune("rn-a", "v2")
    );
    assert_eq!(e.file_at(&p("rn/a.md"), hashes[0], false).unwrap(), None);

    let at = e.annotate(&p("rn/a.md"), Some(hashes[5])).unwrap().unwrap();
    assert_eq!(at.text, rune("rn-a", "v5"));
    let history = e.history_at(&p("rn/a.md"), hashes[5], 100).unwrap();
    assert_eq!(history.len(), 6);
    // Nothing of the replay is committed.
    assert_eq!(
        e.recorded_text(&p("rn/a.md")).unwrap().unwrap(),
        rune("rn-a", "v19")
    );
    assert_eq!(e.log(100, false).unwrap().len(), 40);
}

#[test]
fn credit_names_the_change_of_each_line() {
    let s = TempStore::new("credit");
    let e = Engine::init(&s.root).unwrap();
    let lock = e.lock_write().unwrap();
    s.write("rn/a.md", "one\ntwo\n");
    let c1 = e
        .record(&lock, &[p("rn/a.md")], &meta("one"))
        .unwrap()
        .unwrap();
    s.write("rn/a.md", "one\ntwo\nthree\nfour\n");
    let c2 = e
        .record(&lock, &[p("rn/a.md")], &meta("two"))
        .unwrap()
        .unwrap();
    let annotated = e.annotate(&p("rn/a.md"), None).unwrap().unwrap();
    assert_eq!(annotated.text, "one\ntwo\nthree\nfour\n");
    let flat: Vec<_> = annotated
        .credits
        .iter()
        .map(|c| (c.lines.clone(), c.change))
        .collect();
    assert_eq!(flat, vec![(0..2, c1), (2..4, c2)]);
}

#[test]
fn stores_share_a_root_change_only_with_the_same_id() {
    let a = TempStore::new("root-a");
    let b = TempStore::new("root-b");
    let c = TempStore::new("root-c");
    let ea = Engine::init_with_id(&a.root, &StoreId::new([1; 32], 2026)).unwrap();
    let eb = Engine::init_with_id(&b.root, &StoreId::new([1; 32], 2026)).unwrap();
    let ec = Engine::init_with_id(&c.root, &StoreId::new([2; 32], 2026)).unwrap();
    let state = |e: &Engine| e.channel_position().unwrap();
    assert_eq!(state(&ea), state(&eb));
    assert_ne!(state(&ea), state(&ec));
    assert_eq!(state(&ea).changes, 1);
    // The root change is bookkeeping, not part of the log runes shows.
    assert!(ea.log(10, false).unwrap().is_empty());
}

#[test]
fn opening_jj_store_is_refused() {
    let s = TempStore::new("jj");
    fs::create_dir_all(s.root.join(".jj")).unwrap();
    let err = Engine::open(&s.root)
        .err()
        .expect("a jj store must not open")
        .to_string();
    assert!(err.contains("This store uses jj"), "{err}");
    assert!(err.contains("needs a one-time conversion"), "{err}");
    assert!(err.contains("--from-jj"), "{err}");
}
