//! Changes from elsewhere meet the working copy (rn-ghj): direct placement
//! against a full output, the draft fold on apply, atomicity on error, kill
//! -9 at every step, and the post-apply hook an exchange calls.

mod support_merge;
use runes_core::engine::{ChangeHash, Engine};
use runes_core::merge::{self, testing};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use support_merge::*;

const MOVER: &str = "rn/0bc/m--mover.md";
const MOVED: &str = "rn/0bc/m--moved.md";
const DOOMED: &str = "rn/0bc/d--doomed.md";
const QUIET: &str = "rn/0bc/q--quiet.md";
const NEW_SAME: &str = "rn/0bc/n--new.md";
const NEW_FAR: &str = "rn/011/f--far.md";
const DRAFT: &str = "DRAFT LINE";

fn rune(id: &str, title: &str) -> String {
    format!("---\ntask \"rn-{id}\" {{\n  status \"todo\"\n}}\n---\n\n# {title}\n\n## Description\n\nText of {title}.\n")
}

/// Every file of the working copy (not `.pijul`), with its bytes.
fn disk(root: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            let p = entry.path();
            let name = entry.file_name().to_string_lossy().to_string();
            if name.starts_with('.') {
                continue;
            }
            if p.is_dir() {
                walk(root, &p, out);
            } else {
                let rel = p.strip_prefix(root).unwrap().to_string_lossy().to_string();
                out.insert(rel, std::fs::read(&p).unwrap());
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

/// Origin with the base rune and three more, and `k` replicas of it.
fn stores(tag: &str, k: usize) -> Vec<Replica> {
    let rs = replicas(tag, k + 1);
    for (path, id) in [(MOVER, "m"), (DOOMED, "d"), (QUIET, "q")] {
        rs[0].write(path, &rune(id, id), "origin", T0 - 80_000);
    }
    for r in &rs[1..] {
        r.pull(&rs[0], false);
    }
    rs
}

/// On the origin: an edit of the base rune, a new rune in its bucket and
/// one in a new bucket, a move and a file deletion.
fn origin_changes(o: &Replica) {
    o.edit(|t| comment(t, "incoming comment"), "origin", T0 + 10);
    o.write(NEW_SAME, &rune("n", "new"), "origin", T0 + 11);
    o.write(NEW_FAR, &rune("f", "far"), "origin", T0 + 12);
    {
        let lock = o.engine.lock_write().unwrap();
        o.engine
            .move_path(&lock, Path::new(MOVER), Path::new(MOVED))
            .unwrap();
    }
    o.write(MOVED, &rune("m", "moved"), "origin", T0 + 13);
    std::fs::remove_file(o.root.join(DOOMED)).unwrap();
    {
        let lock = o.engine.lock_write().unwrap();
        o.engine
            .record(
                &lock,
                &[PathBuf::from(DOOMED)],
                &runes_core::engine::ChangeMeta::new(
                    "delete",
                    runes_core::engine::Author::new("origin", "o@x"),
                ),
            )
            .unwrap()
            .unwrap();
    }
}

fn incoming(to: &Replica, from: &Replica) -> merge::Incoming {
    let lock = to.engine.lock_write().unwrap();
    let hashes = testing::missing(&to.engine, &from.engine).unwrap();
    testing::copy_changes(&to.engine, &from.engine, &hashes).unwrap();
    merge::apply_incoming(&to.engine, &lock, &hashes).unwrap()
}

fn add_draft(r: &Replica, path: &str) -> String {
    let text = r.read(path).replacen(
        "## Description\n",
        &format!("## Description\n\n{DRAFT}\n"),
        1,
    );
    std::fs::write(r.root.join(path), &text).unwrap();
    text
}

/// New runes (same bucket and a new bucket), a move and a deletion, placed
/// directly, give the bytes, the tracked files and the clean state a full
/// libpijul output gives.
#[test]
fn direct_placement_matches_full_output() {
    let rs = stores("place", 2);
    origin_changes(&rs[0]);
    let out = incoming(&rs[1], &rs[0]);
    rs[2].pull(&rs[0], false);
    assert_eq!(disk(&rs[1].root), disk(&rs[2].root));
    assert_eq!(
        rs[1].engine.tracked_files().unwrap(),
        rs[2].engine.tracked_files().unwrap()
    );
    assert!(rs[1].engine.changed_paths().unwrap().is_empty());
    assert!(rs[1].root.join(NEW_FAR).is_file());
    assert!(!rs[1].root.join(MOVER).exists() && !rs[1].root.join(DOOMED).exists());
    assert!(out.unplaced.is_empty(), "{:?}", out.unplaced);
    assert!(out.folded.is_empty());
    // Every following record and pull still works from here.
    rs[1].edit(|t| comment(t, "after"), "r1", T0 + 30);
    rs[0].pull(&rs[1], false);
    assert_eq!(rs[0].read(PATH), rs[1].read(PATH));
}

/// A draft in a touched file is folded: the incoming comment and the draft
/// are both on disk, the draft unrecorded; a moved rune's draft follows it;
/// a deleted rune's draft stays on disk, untracked.
#[test]
fn incoming_fold_keeps_drafts_moves_and_orphans() {
    let rs = stores("fold", 1);
    let r = &rs[1];
    add_draft(r, PATH);
    add_draft(r, MOVER);
    add_draft(r, DOOMED);
    origin_changes(&rs[0]);
    let out = incoming(r, &rs[0]);
    let text = r.read(PATH);
    assert!(
        text.contains(DRAFT) && text.contains("incoming comment"),
        "{text}"
    );
    assert!(!has_markers(&text), "{text}");
    assert!(!r.recorded(PATH).contains(DRAFT));
    assert!(r.recorded(PATH).contains("incoming comment"));
    let moved = r.read(MOVED);
    assert!(
        moved.contains(DRAFT) && moved.contains("# moved"),
        "{moved}"
    );
    assert!(!r.root.join(MOVER).exists());
    assert!(r.read(DOOMED).contains(DRAFT));
    assert!(!r.engine.is_tracked(Path::new(DOOMED)).unwrap());
    let mut folded = out.folded.clone();
    folded.sort();
    assert_eq!(folded, vec![PathBuf::from(MOVED), PathBuf::from(PATH)]);
    assert_eq!(out.orphaned, vec![PathBuf::from(DOOMED)]);
    // Only the drafts are unrecorded; committing them records them.
    let mut changed = r.engine.changed_paths().unwrap();
    changed.sort();
    assert_eq!(
        changed,
        vec![
            PathBuf::from(DOOMED),
            PathBuf::from(MOVED),
            PathBuf::from(PATH)
        ]
    );
}

/// An overlapping draft escalates with the draft kept inside the markers.
#[test]
fn incoming_fold_overlap_escalates_keeping_draft() {
    let rs = stores("fold-overlap", 1);
    let r = &rs[1];
    let draft = r
        .read(PATH)
        .replace("Paragraph two.", "Paragraph two, drafted.");
    std::fs::write(r.root.join(PATH), &draft).unwrap();
    rs[0].edit(
        |t| t.replace("Paragraph two.", "Paragraph two, theirs."),
        "origin",
        T0 + 10,
    );
    let out = incoming(r, &rs[0]);
    let text = r.read(PATH);
    assert!(has_markers(&text), "{text}");
    assert!(
        text.contains("drafted") && text.contains("theirs"),
        "{text}"
    );
    assert!(!r.recorded(PATH).contains("drafted"));
    assert!(!out.report.conflicts.is_empty());
}

/// A fold touches only the files the changes touch: every other file of
/// the bucket keeps its bytes, mtime and inode, and another rune's draft
/// stays as it was.
#[test]
fn fold_leaves_untouched_files_bytes_mtime_and_inode() {
    use std::os::unix::fs::MetadataExt;
    let rs = stores("untouched", 1);
    let r = &rs[1];
    add_draft(r, PATH);
    let other_draft = add_draft(r, QUIET);
    let before: BTreeMap<String, (Vec<u8>, i64, i64, u64)> = disk(&r.root)
        .into_iter()
        .filter(|(p, _)| p != PATH)
        .map(|(p, bytes)| {
            let m = std::fs::metadata(r.root.join(&p)).unwrap();
            (p, (bytes, m.mtime(), m.mtime_nsec(), m.ino()))
        })
        .collect();
    std::thread::sleep(std::time::Duration::from_millis(20));
    rs[0].edit(|t| comment(t, "incoming"), "origin", T0 + 10);
    let out = incoming(r, &rs[0]);
    assert_eq!(out.folded, vec![PathBuf::from(PATH)]);
    for (p, (bytes, mtime, nsec, ino)) in &before {
        let m = std::fs::metadata(r.root.join(p)).unwrap();
        assert_eq!(&std::fs::read(r.root.join(p)).unwrap(), bytes, "{p}");
        assert_eq!(
            (m.mtime(), m.mtime_nsec(), m.ino()),
            (*mtime, *nsec, *ino),
            "{p}"
        );
    }
    assert_eq!(r.read(QUIET), other_draft);
}

/// An error before anything is written leaves the working copy as it was;
/// the next command that takes the write lock finishes the apply.
#[test]
fn fold_is_atomic_on_error() {
    let rs = stores("atomic", 2);
    add_draft(&rs[1], PATH);
    add_draft(&rs[2], PATH);
    origin_changes(&rs[0]);
    let before = disk(&rs[1].root);
    testing::fail_at(Some("incoming-plan"));
    let err = {
        let lock = rs[1].engine.lock_write().unwrap();
        let hashes = testing::missing(&rs[1].engine, &rs[0].engine).unwrap();
        testing::copy_changes(&rs[1].engine, &rs[0].engine, &hashes).unwrap();
        merge::apply_incoming(&rs[1].engine, &lock, &hashes)
    };
    testing::fail_at(None);
    assert!(err.is_err());
    assert_eq!(disk(&rs[1].root), before, "the working copy changed");
    assert!(!rs[1].recorded(PATH).contains(DRAFT));
    // The next writer finishes it, as an uninterrupted apply would have.
    drop(rs[1].engine.lock_write().unwrap());
    incoming(&rs[2], &rs[0]);
    assert_eq!(disk(&rs[1].root), disk(&rs[2].root));
    assert_eq!(
        rs[1].engine.changed_paths().unwrap(),
        vec![PathBuf::from(PATH)]
    );
}

/// The post-apply hook, after an exchange applied another replica's
/// changes to the channel and wrote nothing: drafts folded, files placed.
#[test]
fn after_apply_hook_finishes_an_exchange() {
    let rs = stores("hook", 2);
    add_draft(&rs[1], PATH);
    add_draft(&rs[2], PATH);
    origin_changes(&rs[0]);
    let out = {
        let lock = rs[1].engine.lock_write().unwrap();
        let hashes = testing::missing(&rs[1].engine, &rs[0].engine).unwrap();
        let applied =
            testing::apply_channel_only(&rs[1].engine, &lock, &rs[0].engine, &hashes).unwrap();
        merge::after_apply(&rs[1].engine, &lock, &applied).unwrap()
    };
    assert_eq!(out.folded.len(), 1);
    incoming(&rs[2], &rs[0]);
    assert_eq!(disk(&rs[1].root), disk(&rs[2].root));
    assert_eq!(
        rs[1].engine.tracked_files().unwrap(),
        rs[2].engine.tracked_files().unwrap()
    );
    assert_eq!(
        rs[1].engine.changed_paths().unwrap(),
        vec![PathBuf::from(PATH)]
    );
}

/// An amended change (beta.26 `replaces`) is left out of a batch, and the
/// rest of the batch is applied (rn-ghj's policy; review M7: before, one
/// amended change refused the whole batch, so every later pull from that
/// peer failed).
#[test]
fn amended_change_policy() {
    let rs = stores("amend", 1);
    let h = rs[0].edit(|t| comment(t, "first"), "origin", T0 + 10);
    let amend = testing::amend(&rs[0].engine, h, |t| comment(t, "first, amended"), PATH).unwrap();
    let h2 = rs[0].edit(|t| comment(t, "second"), "origin", T0 + 20);
    let lock = rs[1].engine.lock_write().unwrap();
    testing::copy_changes(&rs[1].engine, &rs[0].engine, &[h, amend, h2]).unwrap();
    let out = merge::apply_incoming(&rs[1].engine, &lock, &[h, amend, h2]).unwrap();
    assert_eq!(out.refused.len(), 1, "{:?}", out.refused);
    assert_eq!(out.refused[0].0, amend);
    assert!(out.refused[0].1.contains("amends"), "{:?}", out.refused);
    assert!(!rs[1].log().contains(&amend), "the amend is not applied");
    let text = rs[1].read(PATH);
    assert!(
        text.contains("first\n") && text.contains("second\n"),
        "{text}"
    );
    assert!(!text.contains("amended"), "{text}");
    // A batch of the amend alone applies nothing and leaves the store.
    let before = (rs[1].log(), rs[1].read(PATH));
    let out = merge::apply_incoming(&rs[1].engine, &lock, &[amend]).unwrap();
    assert_eq!(out.refused.len(), 1);
    assert!(out.applied.is_empty());
    assert_eq!((rs[1].log(), rs[1].read(PATH)), before);
}

/// The exchange applies the same policy (rn-ghj, review M7): a received
/// batch with an amended change in it applies the rest, reports the amend
/// as refused and keeps no file of it. Before, the receive check refused
/// the whole batch, so every later pull from that peer failed.
#[test]
fn exchange_leaves_an_amended_change_out_of_a_batch() {
    let rs = stores("amend-ex", 1);
    let h = rs[0].edit(|t| comment(t, "first"), "origin", T0 + 10);
    let amend = testing::amend(&rs[0].engine, h, |t| comment(t, "first, amended"), PATH).unwrap();
    let h2 = rs[0].edit(|t| comment(t, "second"), "origin", T0 + 20);
    let batch: Vec<(ChangeHash, Vec<u8>)> = [h, amend, h2]
        .iter()
        .map(|x| {
            (
                *x,
                std::fs::read(testing::change_file(&rs[0].engine, *x)).unwrap(),
            )
        })
        .collect();
    let out = runes_core::exchange::receive_batch(&rs[1].engine, &batch).unwrap();
    let refused = &out.applied.merge.refused;
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert_eq!(refused[0].0, amend);
    assert!(refused[0].1.contains("amends"), "{refused:?}");
    assert_eq!(out.applied.applied, vec![h, h2]);
    assert!(!rs[1].log().contains(&amend));
    assert!(!testing::change_file(&rs[1].engine, amend).exists());
    let text = rs[1].read(PATH);
    assert!(
        text.contains("first\n") && text.contains("second\n"),
        "{text}"
    );
    assert!(!text.contains("amended"), "{text}");
}

const CHILD: &str = "RUNES_INCOMING_CHILD";

/// Child side of the kill -9 test: apply what `from` has to `to`.
#[test]
#[ignore = "run by fold_kill9_* as a child process"]
fn child_apply() {
    let Ok(dirs) = std::env::var(CHILD) else {
        return;
    };
    let (to, from) = dirs.split_once('\n').unwrap();
    let (to, from) = (
        Engine::open(Path::new(to)).unwrap(),
        Engine::open(Path::new(from)).unwrap(),
    );
    let lock = to.lock_write().unwrap();
    let hashes = testing::missing(&to, &from).unwrap();
    testing::copy_changes(&to, &from, &hashes).unwrap();
    merge::apply_incoming(&to, &lock, &hashes).unwrap();
}

const STEPS: &[&str] = &[
    "incoming-after-marker",
    "incoming-after-apply",
    "incoming-after-resolve",
    "incoming-after-plan",
    "incoming-mid-write",
    "incoming-after-write",
    "incoming-after-tree",
    // Review M1: killed between dropping the marker and the plan.
    "incoming-between-finish",
];

fn temporary_on_channel(engine: &Engine) -> bool {
    testing::log(engine)
        .unwrap()
        .into_iter()
        .any(|h: ChangeHash| {
            engine
                .change_info(h)
                .unwrap()
                .message
                .contains("draft (temporary)")
        })
}

fn kill9_at(step: &str) {
    let rs = stores(&format!("kill9-{step}"), 2);
    let draft = add_draft(&rs[1], PATH);
    add_draft(&rs[2], PATH);
    origin_changes(&rs[0]);
    let incoming_hashes = testing::missing(&rs[1].engine, &rs[0].engine).unwrap();
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "child_apply",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(
            CHILD,
            format!("{}\n{}", rs[1].root.display(), rs[0].root.display()),
        )
        .env("RUNES_TEST_CRASH_AT", step)
        .output()
        .unwrap();
    assert!(!status.status.success(), "{step}: the child was not killed");
    // Before or after: the channel has all the changes or none.
    let engine = Engine::open(&rs[1].root).unwrap();
    let log = testing::log(&engine).unwrap();
    let have = incoming_hashes.iter().filter(|h| log.contains(h)).count();
    assert!(
        have == 0 || have == incoming_hashes.len(),
        "{step}: {have} applied"
    );
    assert!(
        !temporary_on_channel(&engine),
        "{step}: a temporary change on main"
    );
    // The draft is never lost and never recorded.
    let disk_text = std::fs::read_to_string(rs[1].root.join(PATH)).unwrap();
    assert!(disk_text.contains(DRAFT), "{step}: draft lost\n{disk_text}");
    if have == 0 {
        assert_eq!(disk_text, draft, "{step}");
    }
    assert!(
        !engine
            .recorded_text(Path::new(PATH))
            .unwrap()
            .unwrap()
            .contains(DRAFT),
        "{step}: draft recorded"
    );
    // The next command repairs or proceeds; then it is as if never cut.
    drop(engine.lock_write().unwrap());
    let lock = engine.lock_write().unwrap();
    let hashes = testing::missing(&engine, &rs[0].engine).unwrap();
    testing::copy_changes(&engine, &rs[0].engine, &hashes).unwrap();
    merge::apply_incoming(&engine, &lock, &hashes).unwrap();
    drop(lock);
    incoming(&rs[2], &rs[0]);
    assert_eq!(disk(&rs[1].root), disk(&rs[2].root), "{step}");
    assert_eq!(
        engine.changed_paths().unwrap(),
        vec![PathBuf::from(PATH)],
        "{step}"
    );
    assert!(!temporary_on_channel(&engine), "{step}");
}

#[test]
fn fold_kill9_leaves_draft_unrecorded() {
    for step in STEPS {
        kill9_at(step);
    }
}

/// A draft comment and an incoming comment: ordered, the draft last.
#[test]
fn incoming_fold_orders_draft_comment_last() {
    let rs = stores("fold-comments", 1);
    let r = &rs[1];
    let draft = comment(&r.read(PATH), "draft comment");
    std::fs::write(r.root.join(PATH), &draft).unwrap();
    rs[0].edit(|t| comment(t, "incoming comment"), "origin", T0 + 10);
    let out = incoming(r, &rs[0]);
    let text = r.read(PATH);
    assert!(
        out.report.conflicts.is_empty(),
        "{:?}\n{text}",
        out.report.conflicts
    );
    assert!(!has_markers(&text), "{text}");
    let (i, d) = (
        text.find("incoming comment").unwrap(),
        text.find("draft comment").unwrap(),
    );
    assert!(i < d, "{text}");
}

/// Review H2, scenario 3: an apply killed with its plan saved; before the
/// next command, a person edits a file the plan would write. The repair
/// keeps the person's text instead of overwriting it.
#[test]
fn repair_does_not_overwrite_a_file_edited_after_the_crash() {
    let rs = stores("repair-edited", 1);
    add_draft(&rs[1], PATH);
    origin_changes(&rs[0]);
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "child_apply",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(
            CHILD,
            format!("{}\n{}", rs[1].root.display(), rs[0].root.display()),
        )
        .env("RUNES_TEST_CRASH_AT", "incoming-after-plan")
        .output()
        .unwrap();
    assert!(!status.status.success(), "the child was not killed");
    let edited = format!("{}EDITED AFTER THE CRASH\n", rs[1].read(PATH));
    std::fs::write(rs[1].root.join(PATH), &edited).unwrap();
    let engine = Engine::open(&rs[1].root).unwrap();
    drop(engine.lock_write().unwrap());
    assert_eq!(rs[1].read(PATH), edited, "the repair overwrote the edit");
    assert!(!rs[1].root.join(".pijul-runes/runes-applying").exists());
}

/// Review H3: a rune renamed on two replicas, with a body edit on one, is
/// in a name conflict on a third that receives both. It is not placed (its
/// name is not settled), but its file holds the new text under the name it
/// has, so the next commit records nothing and no incoming edit is
/// reverted.
#[test]
fn unplaced_name_conflict_is_not_reverted_by_commit() {
    let rs = stores("unplaced", 3);
    let rename = |r: &Replica, to: &str, secs: i64| {
        {
            let lock = r.engine.lock_write().unwrap();
            r.engine
                .move_path(&lock, Path::new(QUIET), Path::new(to))
                .unwrap();
        }
        let text = r
            .read(to)
            .replace("Text of q.", "Text of q, edited by them.");
        r.write(to, &text, &r.name, secs);
    };
    rename(&rs[1], "rn/0bc/q--one.md", T0 + 1);
    rename(&rs[2], "rn/0bc/q--two.md", T0 + 2);
    let to = &rs[3];
    incoming(to, &rs[1]);
    let out = incoming(to, &rs[2]);
    assert!(
        out.unplaced
            .iter()
            .any(|(_, why)| why.contains("name conflict")),
        "{:?}",
        out.unplaced
    );
    let changed = to.engine.changed_paths().unwrap();
    assert!(changed.is_empty(), "a commit would record {changed:?}");
    let on_disk: Vec<String> = disk(&to.root)
        .into_iter()
        .filter(|(p, _)| p.starts_with("rn/0bc/q--"))
        .map(|(_, b)| String::from_utf8(b).unwrap())
        .collect();
    assert_eq!(on_disk.len(), 1, "{on_disk:?}");
    assert!(on_disk[0].contains("edited by them"), "{}", on_disk[0]);
}

/// Review H4: an apply whose working-copy update fails on every try (here
/// a persistent injected failure) does not wedge the store: later write
/// locks succeed and record edits of other runes; the update is retried
/// and finished once it can be.
#[test]
fn repair_error_does_not_wedge_the_store() {
    let rs = stores("wedge", 2);
    origin_changes(&rs[0]);
    testing::fail_at(Some("incoming-plan"));
    let err = {
        let lock = rs[1].engine.lock_write().unwrap();
        let hashes = testing::missing(&rs[1].engine, &rs[0].engine).unwrap();
        testing::copy_changes(&rs[1].engine, &rs[0].engine, &hashes).unwrap();
        merge::apply_incoming(&rs[1].engine, &lock, &hashes)
    };
    assert!(err.is_err());
    // Still failing: a write on an untouched rune goes through.
    let text = rs[1]
        .read(QUIET)
        .replace("Text of q.", "Text of q, edited.");
    rs[1].write(QUIET, &text, "r1", T0 + 20);
    assert!(rs[1].recorded(QUIET).contains("edited"));
    testing::fail_at(None);
    // Once it can, the next write lock finishes the update.
    drop(rs[1].engine.lock_write().unwrap());
    incoming(&rs[2], &rs[0]);
    assert_eq!(rs[1].read(PATH), rs[2].read(PATH));
    assert!(rs[1].root.join(NEW_FAR).is_file());
}

/// Review L8: a draft that is not UTF-8 text is never folded (the fold
/// works on text and would write replacement characters back): its bytes
/// stay as they are and the file is listed as unplaced.
#[test]
fn non_utf8_draft_is_kept_byte_for_byte() {
    let rs = stores("fold-binary", 1);
    let r = &rs[1];
    let mut draft = r.read(PATH).into_bytes();
    draft.extend_from_slice(b"\nbad bytes \xff\xfe end\n");
    std::fs::write(r.root.join(PATH), &draft).unwrap();
    rs[0].edit(|t| comment(t, "incoming comment"), "origin", T0 + 10);
    let out = incoming(r, &rs[0]);
    assert_eq!(std::fs::read(r.root.join(PATH)).unwrap(), draft);
    assert!(
        out.unplaced.iter().any(|(p, _)| p == Path::new(PATH)),
        "{:?}",
        out.unplaced
    );
    assert!(r.recorded(PATH).contains("incoming comment"));
}
