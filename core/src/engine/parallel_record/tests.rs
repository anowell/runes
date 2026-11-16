use super::*;

struct TempDir(PathBuf);
impl TempDir {
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}

fn fixture() -> (TempDir, Engine, Vec<(Vec<PathBuf>, ChangeMeta)>) {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let dir = TempDir(std::env::temp_dir().join(format!(
        "runes-parallel-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )));
    fs::create_dir_all(dir.path()).unwrap();
    let engine = Engine::init_with_id(dir.path(), &StoreId::new([17; 32], 2026)).unwrap();
    let groups = groups();
    for (i, (paths, _)) in groups.iter().enumerate() {
        let path = &paths[0];
        fs::create_dir_all(dir.path().join(path.parent().unwrap())).unwrap();
        fs::write(dir.path().join(path), format!("file {i}\nfirst\nsecond\n")).unwrap();
    }
    let paths: Vec<_> = groups
        .iter()
        .flat_map(|(paths, _)| paths.iter().cloned())
        .collect();
    let lock = engine.lock_write().unwrap();
    engine.record(&lock, &paths, &groups[0].1).unwrap();
    for (i, (paths, _)) in groups.iter().enumerate() {
        if i % 7 != 0 {
            fs::write(
                dir.path().join(&paths[0]),
                format!("file {i}\nchanged\nsecond\nnew line\n"),
            )
            .unwrap();
        }
    }
    drop(lock);
    (dir, engine, groups)
}

fn groups() -> Vec<(Vec<PathBuf>, ChangeMeta)> {
    (0..50)
        .map(|i| {
            let path = PathBuf::from(format!("rn/d{}/file{i}.md", i % 3));
            let mut meta =
                ChangeMeta::new(format!("edit {i}"), Author::new("Test", "test@example.com"));
            meta.timestamp = Some(10_000 + i);
            meta.batch = Some("one batch".into());
            (vec![path], meta)
        })
        .collect()
}

#[test]
fn independent_records_match_serial_hashes_and_replay() {
    for workers in 1..=4 {
        let (_a, parallel, groups) = fixture();
        let (_b, serial, _) = fixture();
        let _lock = parallel.lock_write().unwrap();
        let (txn, channel) = parallel.txn().unwrap();
        let hashes = parallel
            .record_independent_with_workers(&txn, &channel, &groups, workers)
            .unwrap()
            .expect("eligible edits");
        txn.commit().unwrap();
        let _serial_lock = serial.lock_write().unwrap();
        let (txn, channel) = serial.txn().unwrap();
        let wc = WorkingCopy::from_root(serial.root());
        let expected: Vec<_> = groups
            .iter()
            .map(|(paths, meta)| {
                serial
                    .record_group(&txn, &channel, &wc, paths, meta)
                    .unwrap()
            })
            .collect();
        txn.commit().unwrap();
        assert_eq!(
            hashes, expected,
            "headers, dependencies, extra_known and contents must all match"
        );
        for (paths, _) in &groups {
            assert_eq!(
                parallel.recorded_bytes(&paths[0]).unwrap(),
                serial.recorded_bytes(&paths[0]).unwrap()
            );
            assert!(!parallel.is_modified(&paths[0]).unwrap());
        }
    }
}

#[test]
fn repeated_file_and_new_file_use_serial_path_without_writes() {
    let (_dir, engine, mut groups) = fixture();
    let _lock = engine.lock_write().unwrap();
    let (txn, channel) = engine.txn().unwrap();
    let first = groups[0].clone();
    groups[47] = first;
    assert!(engine
        .record_independent(&txn, &channel, &groups)
        .unwrap()
        .is_none());
    groups[47].0 = vec![PathBuf::from("rn/new.md")];
    fs::write(engine.root().join("rn/new.md"), "new\n").unwrap();
    assert!(engine
        .record_independent(&txn, &channel, &groups)
        .unwrap()
        .is_none());
    drop(txn);
    assert!(engine
        .recorded_text(Path::new("rn/new.md"))
        .unwrap()
        .is_none());
    assert!(engine.is_modified(&groups[1].0[0]).unwrap());
}

#[test]
fn parallel_save_failure_leaves_the_entire_batch_as_drafts() {
    for workers in 1..=4 {
        let (_a, reference, groups) = fixture();
        let (_b, engine, _) = fixture();
        let hashes = reference
            .record_each(&reference.lock_write().unwrap(), &groups)
            .unwrap();
        let hash = hashes[31].unwrap();
        let blocked = engine.changes.filename(&hash.0);
        fs::create_dir_all(&blocked).unwrap();
        let before = engine.channel_position().unwrap();
        let result = {
            let _lock = engine.lock_write().unwrap();
            let (txn, channel) = engine.txn().unwrap();
            engine.record_independent_with_workers(&txn, &channel, &groups, workers)
        };
        assert!(result.is_err(), "saving over a directory must fail");
        assert_eq!(engine.channel_position().unwrap(), before);
        for (i, (paths, _)) in groups.iter().enumerate() {
            assert_eq!(engine.is_modified(&paths[0]).unwrap(), i % 7 != 0);
        }
        fs::remove_dir(&blocked).unwrap();
        assert_eq!(
            engine
                .record_each(&engine.lock_write().unwrap(), &groups)
                .unwrap(),
            hashes
        );
    }
}

#[cfg(unix)]
#[test]
fn metadata_change_falls_back_before_saving() {
    use std::os::unix::fs::PermissionsExt;
    let (_dir, engine, groups) = fixture();
    let path = engine.root().join(&groups[47].0[0]);
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    let changes = || {
        fs::read_dir(engine.root().join(DOT_DIR).join("changes"))
            .unwrap()
            .map(|dir| fs::read_dir(dir.unwrap().path()).unwrap().count())
            .sum::<usize>()
    };
    let before = changes();
    let _lock = engine.lock_write().unwrap();
    let (txn, channel) = engine.txn().unwrap();
    assert!(engine
        .record_independent(&txn, &channel, &groups)
        .unwrap()
        .is_none());
    assert_eq!(
        changes(),
        before,
        "unsupported prepared hunks must not be saved"
    );
}

#[test]
fn record_crash_child() {
    let Some(root) = std::env::var_os("RUNES_PARALLEL_CRASH_STORE") else {
        return;
    };
    let engine = Engine::open(Path::new(&root)).unwrap();
    engine
        .record_each(&engine.lock_write().unwrap(), &groups())
        .unwrap();
    panic!("crash point was not reached");
}

#[cfg(unix)]
#[test]
fn process_kill_never_commits_a_partial_parallel_batch() {
    for workers in 0..=4 {
        use std::os::unix::process::ExitStatusExt;
        for point in ["after-save", "after-apply", "before-commit", "after-commit"] {
            let (dir, engine, groups) = fixture();
            let before = engine.channel_position().unwrap();
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "engine::parallel_record::tests::record_crash_child",
                    "--nocapture",
                ])
                .env("RUNES_PARALLEL_CRASH_STORE", dir.path())
                .env("RUNES_TEST_CRASH_AT", point)
                .env("RUNES_TEST_RECORD_WORKERS", workers.to_string())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            let pid = child.id();
            let output = child.wait_with_output().unwrap();
            assert_eq!(
                output.status.signal(),
                Some(9),
                "{point}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let engine = Engine::open(dir.path()).unwrap();
            let after = engine.channel_position().unwrap();
            if point == "after-commit" {
                assert_eq!(after.changes, before.changes + 42);
            } else {
                assert_eq!(
                    after,
                    before,
                    "workers={workers}, point={point}, child={pid}, root={}",
                    dir.path().display()
                );
            }
            for (i, (paths, _)) in groups.iter().enumerate() {
                let changed = i % 7 != 0;
                assert_eq!(
                    engine.is_modified(&paths[0]).unwrap(),
                    changed && point != "after-commit",
                    "{point}: {i}"
                );
                assert_eq!(
                    fs::read_to_string(dir.path().join(&paths[0]))
                        .unwrap()
                        .contains("changed"),
                    changed
                );
            }
            if point != "after-commit" {
                engine
                    .record_each(&engine.lock_write().unwrap(), &groups)
                    .unwrap();
                assert_eq!(
                    engine.channel_position().unwrap().changes,
                    before.changes + 42
                );
            }
        }
    }
}
