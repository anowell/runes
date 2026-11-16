//! The optional cache must prove the exact native pre-batch state, never merely
//! that disk bytes appeared in an older index. These use real recorded stores.
mod support_merge;
use runes_core::{config::Store, engine::RecordedHashSource, index, merge::testing};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use support_merge::*;

fn source(r: &Replica) -> (Store, Arc<dyn RecordedHashSource>) {
    let store = Store::new("drafts", &r.root).with_index(r.root.join(".index.sqlite"));
    drop(index::Index::open(&store).unwrap());
    let source = index::recorded_hash_source(&store).unwrap();
    (store, source)
}

fn detect(r: &Replica, source: &dyn RecordedHashSource) -> (Vec<PathBuf>, usize, usize) {
    r.engine
        .detect_drafts_for_testing(&[PathBuf::from(PATH)], Some(source))
        .unwrap()
}

fn apply(
    to: &Replica,
    from: &Replica,
    source: &dyn RecordedHashSource,
) -> runes_core::engine::Applied {
    let lock = to.engine.lock_write().unwrap();
    let hashes = testing::missing(&to.engine, &from.engine).unwrap();
    testing::copy_changes(&to.engine, &from.engine, &hashes).unwrap();
    to.engine
        .apply_received_with_recorded_hashes(&lock, &hashes, Some(source))
        .unwrap()
}

#[test]
fn cached_detection_requires_exact_root_checkpoint_identity_and_known_hash() {
    let rs = replicas("draft-cache-proof", 2);
    let r = &rs[0];
    let (store, source) = source(r);
    assert_eq!(detect(r, source.as_ref()), (vec![], 1, 0));
    // A source configured for another clone cannot certify this root, even
    // though the relative name, native key, channel state and bytes agree.
    assert_eq!(detect(&rs[1], source.as_ref()), (vec![], 0, 1));
    let db = store.index.as_ref().unwrap();
    for sql in [
        "PRAGMA user_version = 11",
        "UPDATE meta SET value = '0' WHERE key = 'changes'",
        "UPDATE meta SET value = 'wrong' WHERE key = 'state'",
        "UPDATE meta SET value = 'wrong' WHERE key = 'root'",
        "UPDATE runes SET vertex = 'wrong'",
        "UPDATE runes SET path = 'wrong'",
        "UPDATE runes SET recorded = NULL",
    ] {
        let conn = rusqlite::Connection::open(db).unwrap();
        conn.execute_batch(sql).unwrap();
        drop(conn);
        assert_eq!(detect(r, source.as_ref()), (vec![], 0, 1), "{sql}");
        index::rebuild_cache(&store).unwrap();
    }
    // An unreadable optional cache is a miss, not a failed incoming operation.
    std::fs::write(db, b"not sqlite").unwrap();
    assert_eq!(detect(r, source.as_ref()), (vec![], 0, 1));
}

#[test]
fn equal_stat_draft_is_folded_and_reused_source_rechecks_every_batch() {
    let rs = replicas("draft-cache-batches", 2);
    let (local, remote) = (&rs[0], &rs[1]);
    let (_, source) = source(local);
    remote.edit(
        |t| t.replace("Paragraph one.", "Paragraph ONE."),
        "remote",
        T0 + 1,
    );
    apply(local, remote, source.as_ref());
    assert!(local.read(PATH).contains("Paragraph ONE."));
    // Same provider, next batch. The old cache still contains this exact text,
    // but it is now an unrecorded reversal of the first received edit.
    let path = local.root.join(PATH);
    let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
    let draft = local.read(PATH).replace("Paragraph ONE.", "Paragraph one.");
    std::fs::write(&path, &draft).unwrap();
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(modified))
        .unwrap();
    assert_eq!(
        detect(local, source.as_ref()),
        (vec![PathBuf::from(PATH)], 0, 1)
    );
    remote.edit(|t| comment(t, "incoming second batch"), "remote", T0 + 2);
    let out = apply(local, remote, source.as_ref());
    assert!(out.drafts_kept.contains(&PathBuf::from(PATH)), "{out:?}");
    let disk = local.read(PATH);
    assert!(disk.contains("Paragraph one."), "{disk}");
    assert!(disk.contains("incoming second batch"), "{disk}");
    assert!(local.recorded(PATH).contains("Paragraph ONE."));
    assert!(local.engine.is_modified(Path::new(PATH)).unwrap());
}

#[test]
fn warm_source_still_reads_equal_stat_drafts_and_marker_like_text() {
    let rs = replicas("draft-cache-dirty", 2);
    let r = &rs[0];
    let (_, source) = source(r);
    let path = r.root.join(PATH);
    let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
    std::fs::write(&path, BASE.replace("Paragraph one.", "Paragraph ONE.")).unwrap();
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(modified))
        .unwrap();
    assert_eq!(
        detect(r, source.as_ref()),
        (vec![PathBuf::from(PATH)], 0, 1)
    );
    rs[1].edit(
        |t| comment(t, "incoming onto equal-stat draft"),
        "remote",
        T0 + 3,
    );
    let out = apply(r, &rs[1], source.as_ref());
    assert!(out.drafts_kept.contains(&PathBuf::from(PATH)));
    assert!(r.read(PATH).contains("Paragraph ONE."));
    assert!(r.read(PATH).contains("incoming onto equal-stat draft"));
    assert!(r.recorded(PATH).contains("Paragraph one."));
    // Literal marker-like content is conservative even when graph and index
    // both contain it; normalized hashes are not exact-byte exchange evidence.
    r.write(
        PATH,
        &format!("{BASE}\n======= example\n"),
        "writer",
        T0 + 4,
    );
    let (_, source) = self::source(r);
    assert_eq!(detect(r, source.as_ref()), (vec![], 0, 1));
}

#[test]
fn server_reuses_only_the_source_and_requests_fresh_prebatch_evidence() {
    use runes_core::engine::{LogPosition, RecordedFile};
    use std::collections::BTreeMap;
    use std::sync::Mutex;
    struct Observed {
        source: Arc<dyn RecordedHashSource>,
        positions: Mutex<Vec<String>>,
    }
    impl RecordedHashSource for Observed {
        fn snapshot(
            &self,
            root: &Path,
            position: &LogPosition,
            files: &[RecordedFile],
        ) -> runes_core::Result<BTreeMap<RecordedFile, String>> {
            self.positions.lock().unwrap().push(position.state.clone());
            self.source.snapshot(root, position, files)
        }
    }
    let rs = replicas("draft-cache-server", 2);
    let (receiver, sender) = (&rs[0], &rs[1]);
    let (_, source) = source(receiver);
    let observed = Arc::new(Observed {
        source,
        positions: Mutex::new(vec![]),
    });
    let mut server = runes_core::exchange::Server::new(&receiver.root, false)
        .with_recorded_hashes(observed.clone());
    sender.edit(
        |t| t.replace("Paragraph one.", "Paragraph ONE."),
        "sender",
        T0 + 1,
    );
    runes_core::exchange::push(&sender.engine, &mut server, "test", None).unwrap();
    std::fs::write(receiver.root.join(PATH), BASE).unwrap();
    sender.edit(|t| comment(t, "another batch"), "sender", T0 + 2);
    runes_core::exchange::push(&sender.engine, &mut server, "test", None).unwrap();
    let positions = observed.positions.lock().unwrap();
    assert_eq!(positions.len(), 2);
    assert_ne!(positions[0], positions[1]);
    assert!(receiver.read(PATH).contains("Paragraph one."));
    assert!(receiver.read(PATH).contains("another batch"));
    assert!(receiver.recorded(PATH).contains("Paragraph ONE."));
}

#[test]
fn cached_exchange_preserves_move_and_deleted_file_draft_like_native_detection() {
    use runes_core::engine::{Author, ChangeMeta};
    const DOOMED: &str = "rn/0bc/d--doomed.md";
    const MOVED: &str = "rn/0bc/x--moved.md";
    let rs = replicas("draft-cache-lifecycle", 3);
    rs[0].write(DOOMED, &BASE.replace("rn-x", "rn-d"), "origin", T0 + 1);
    for r in &rs[1..] {
        r.pull(&rs[0], false);
    }
    let (_, source) = source(&rs[1]);
    for r in &rs[1..] {
        std::fs::write(
            r.root.join(DOOMED),
            format!("{}\nkept orphan draft\n", r.read(DOOMED)),
        )
        .unwrap();
    }
    {
        let lock = rs[0].engine.lock_write().unwrap();
        rs[0]
            .engine
            .move_path(&lock, Path::new(PATH), Path::new(MOVED))
            .unwrap();
        std::fs::remove_file(rs[0].root.join(DOOMED)).unwrap();
        rs[0]
            .engine
            .record(
                &lock,
                &[PathBuf::from(MOVED), PathBuf::from(DOOMED)],
                &ChangeMeta::new("move and remove", Author::new("origin", "origin@x")),
            )
            .unwrap();
    }
    let cached = apply(&rs[1], &rs[0], source.as_ref());
    let native = {
        let r = &rs[2];
        let hashes = testing::missing(&r.engine, &rs[0].engine).unwrap();
        testing::copy_changes(&r.engine, &rs[0].engine, &hashes).unwrap();
        let lock = r.engine.lock_write().unwrap();
        r.engine.apply_received(&lock, &hashes).unwrap()
    };
    assert_eq!(cached.drafts_kept, native.drafts_kept);
    assert_eq!(cached.conflicts, native.conflicts);
    assert_eq!(rs[1].read(MOVED), rs[2].read(MOVED));
    assert_eq!(rs[1].read(DOOMED), rs[2].read(DOOMED));
    assert!(rs[1].read(DOOMED).contains("kept orphan draft"));
    assert!(!rs[1].root.join(PATH).exists());
    assert_eq!(rs[1].checkout(), rs[2].checkout());
}

#[test]
fn cached_exchange_keeps_native_name_conflict_behavior() {
    const LOCAL: &str = "rn/0bc/x--local.md";
    const REMOTE: &str = "rn/0bc/x--remote.md";
    let rs = replicas("draft-cache-names", 3);
    for r in &rs[1..] {
        {
            let lock = r.engine.lock_write().unwrap();
            r.engine
                .move_path(&lock, Path::new(PATH), Path::new(LOCAL))
                .unwrap();
        }
        r.write(LOCAL, BASE, "local", T0 + 1).unwrap();
    }
    let (_, source) = source(&rs[1]);
    assert_eq!(
        rs[1]
            .engine
            .detect_drafts_for_testing(&[PathBuf::from(LOCAL)], Some(source.as_ref()))
            .unwrap(),
        (vec![], 1, 0)
    );
    {
        let lock = rs[0].engine.lock_write().unwrap();
        rs[0]
            .engine
            .move_path(&lock, Path::new(PATH), Path::new(REMOTE))
            .unwrap();
    }
    rs[0].write(REMOTE, BASE, "remote", T0 + 2).unwrap();
    let cached = apply(&rs[1], &rs[0], source.as_ref());
    let native = {
        let r = &rs[2];
        let hashes = testing::missing(&r.engine, &rs[0].engine).unwrap();
        testing::copy_changes(&r.engine, &rs[0].engine, &hashes).unwrap();
        let lock = r.engine.lock_write().unwrap();
        r.engine.apply_received(&lock, &hashes).unwrap()
    };
    // Native name-conflict output may select either alive alias. The cache
    // must preserve the same inode and text, not promise a specific drawing.
    let original_key = rs[0].engine.file_key(Path::new(REMOTE)).unwrap().unwrap();
    for r in &rs[1..] {
        let paths: Vec<_> = [LOCAL, REMOTE]
            .into_iter()
            .filter(|p| r.root.join(p).is_file())
            .collect();
        assert_eq!(paths.len(), 1, "{paths:?}");
        assert_eq!(r.read(paths[0]), BASE);
        assert_eq!(
            r.engine.file_key(Path::new(paths[0])).unwrap().as_ref(),
            Some(&original_key)
        );
    }
    assert_eq!(cached.drafts_kept, native.drafts_kept);
    assert!(cached.drafts_kept.is_empty());
    for out in [&cached, &native] {
        assert!(
            out.merge
                .unplaced
                .iter()
                .any(|(_, why)| why.contains("name conflict")),
            "{out:?}"
        );
    }
}
