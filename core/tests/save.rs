//! Merge on save and the draft fold (rn-ghj), on real stores: an edit made
//! from an older recorded state is merged under protocol v1; a draft that is
//! not the saving command's own stays unrecorded, folded on top.

mod support_merge;
use runes_core::engine::{set_test_clock, Author, ChangeMeta};
use runes_core::merge::{self, Base, Edit};
use std::path::{Path, PathBuf};
use support_merge::*;

fn meta(who: &str) -> ChangeMeta {
    ChangeMeta::new(format!("{who} save"), Author::new(who, format!("{who}@x")))
}

fn base(r: &Replica) -> Base {
    Base::of(&r.engine, Path::new(PATH)).unwrap().unwrap()
}

/// Save `result` made from `from` (and a draft, if any) at `secs`.
fn save(
    r: &Replica,
    from: &Base,
    result: Option<&str>,
    draft: Option<(&str, &Base)>,
    secs: i64,
) -> merge::Saved {
    let lock = r.engine.lock_write().unwrap();
    let m = meta("saver");
    set_test_clock(Some(secs));
    let saved = merge::save(
        &r.engine,
        &lock,
        &Edit {
            path: Path::new(PATH),
            result: result.map(|t| (t, from, &m)),
            draft,
        },
    );
    set_test_clock(None);
    saved.unwrap()
}

fn change_files(r: &Replica) -> usize {
    fn count(dir: &Path) -> usize {
        std::fs::read_dir(dir)
            .map(|it| {
                it.flatten()
                    .map(|e| {
                        let p = e.path();
                        if p.is_dir() {
                            count(&p)
                        } else {
                            usize::from(p.extension().is_some_and(|x| x == "change"))
                        }
                    })
                    .sum()
            })
            .unwrap_or(0)
    }
    count(&r.root.join(".pijul-runes/changes"))
}

#[test]
fn stale_save_keeps_both_comments_ours_last() {
    let rs = replicas("save-comments", 1);
    let r = &rs[0];
    let b = base(r);
    r.edit(|t| comment(t, "theirs"), "other", T0 + 10);
    let saved = save(r, &b, Some(&comment(&b.text, "ours")), None, T0 + 20);
    assert!(saved.merged);
    assert!(saved.conflicts.is_empty(), "{:?}", saved.conflicts);
    let text = r.read(PATH);
    assert_eq!(text, r.recorded(PATH));
    assert!(!has_markers(&text), "{text}");
    let (a, o) = (text.find("theirs\n").unwrap(), text.find("ours\n").unwrap());
    assert!(a < o, "ladder order: the later change last\n{text}");
}

#[test]
fn stale_save_merges_fields_by_rule() {
    let rs = replicas("save-fields", 1);
    let r = &rs[0];
    let b = base(r);
    // Theirs: status (the pair) and a label added. Ours, later: assignee
    // (the pair again) and a label removed.
    r.edit(
        |t| set_labels(&set_field(t, "status", "wip"), &["l1", "l2", "l3"]),
        "other",
        T0 + 10,
    );
    let ours = set_labels(&set_field(&b.text, "assignee", "b"), &["l2"]);
    let saved = save(r, &b, Some(&ours), None, T0 + 20);
    assert!(saved.conflicts.is_empty(), "{:?}", saved.conflicts);
    let text = r.read(PATH);
    // The pair is ours whole (later): status todo with assignee b.
    assert!(
        text.contains("  status \"todo\"\n  assignee \"b\"\n"),
        "{text}"
    );
    assert_eq!(labels_of(&text), vec!["l2", "l3"], "{text}");
}

#[test]
fn stale_save_conflicting_prose_escalates_with_prompt() {
    let rs = replicas("save-prose", 1);
    let r = &rs[0];
    let b = base(r);
    r.edit(
        |t| t.replace("Paragraph two.", "Theirs two."),
        "other",
        T0 + 10,
    );
    let ours = b.text.replace("Paragraph two.", "Ours two.");
    let saved = save(r, &b, Some(&ours), None, T0 + 20);
    let text = r.read(PATH);
    assert!(has_markers(&text), "{text}");
    assert!(
        text.contains("Theirs two.") && text.contains("Ours two."),
        "{text}"
    );
    assert_eq!(text, saved.recorded);
    assert!(!saved.draft_kept);
    assert_eq!(saved.conflicts.len(), 1, "{:?}", saved.conflicts);
    let prompt = &saved.conflicts[0].prompt;
    assert!(prompt.contains("runes commit rn-x"), "{prompt}");
    assert!(prompt.contains("saver"), "{prompt}");
}

#[test]
fn fold_keeps_non_overlapping_draft() {
    let rs = replicas("fold-keep", 1);
    let r = &rs[0];
    let b = base(r);
    let draft = b.text.replace("Paragraph one.", "Drafted one.");
    std::fs::write(r.root.join(PATH), &draft).unwrap();
    let ours = comment(&b.text, "recorded comment");
    let saved = save(r, &b, Some(&ours), Some((&draft, &b)), T0 + 20);
    let recorded = r.recorded(PATH);
    assert!(recorded.contains("recorded comment"), "{recorded}");
    assert!(!recorded.contains("Drafted one."), "the draft was recorded");
    let text = r.read(PATH);
    assert!(
        text.contains("recorded comment") && text.contains("Drafted one."),
        "{text}"
    );
    assert!(saved.draft_kept);
    assert!(!saved.merged);
}

#[test]
fn fold_orders_draft_comment_last() {
    let rs = replicas("fold-order", 1);
    let r = &rs[0];
    let b = base(r);
    let draft = comment(&b.text, "draft comment");
    std::fs::write(r.root.join(PATH), &draft).unwrap();
    save(
        r,
        &b,
        Some(&comment(&b.text, "recorded comment")),
        Some((&draft, &b)),
        T0 + 20,
    );
    let text = r.read(PATH);
    assert!(!has_markers(&text), "{text}");
    let (rec, dr) = (
        text.find("recorded comment").unwrap(),
        text.find("draft comment").unwrap(),
    );
    assert!(rec < dr, "{text}");
    assert!(!r.recorded(PATH).contains("draft comment"));
}

#[test]
fn fold_overlap_escalates_keeping_draft() {
    let rs = replicas("fold-overlap", 1);
    let r = &rs[0];
    let b = base(r);
    let draft = b.text.replace("Paragraph two.", "Draft two.");
    std::fs::write(r.root.join(PATH), &draft).unwrap();
    let files = change_files(r);
    let ours = b.text.replace("Paragraph two.", "Recorded two.");
    let saved = save(r, &b, Some(&ours), Some((&draft, &b)), T0 + 20);
    assert_eq!(r.recorded(PATH), ours, "the record is ours alone");
    let text = r.read(PATH);
    assert!(has_markers(&text), "{text}");
    assert!(
        text.contains("Draft two.") && text.contains("Recorded two."),
        "{text}"
    );
    assert!(saved.draft_kept);
    assert!(!saved.conflicts.is_empty());
    // Only our change was added; the draft's temporary change is gone.
    assert_eq!(change_files(r), files + 1);
}

/// The fold alone (no result), as an apply of incoming changes uses it: a
/// draft made before a pull is kept on top of what the pull brought.
#[test]
fn fold_after_pull_keeps_draft_and_incoming() {
    let rs = replicas("fold-pull", 2);
    let b = base(&rs[0]);
    let draft = comment(&b.text, "draft comment").replace("Paragraph three.", "Drafted three.");
    rs[1].edit(|t| comment(t, "incoming comment"), "u1", T0 + 10);
    rs[0].pull(&rs[1], false); // writes the incoming text over the file
    let saved = save(&rs[0], &b, None, Some((&draft, &b)), T0 + 20);
    let text = rs[0].read(PATH);
    assert!(!has_markers(&text), "{text}");
    assert!(text.contains("incoming comment") && text.contains("draft comment"));
    assert!(text.contains("Drafted three."), "{text}");
    assert!(text.find("incoming comment") < text.find("draft comment"));
    assert!(saved.change.is_none() && saved.draft_kept);
    assert!(!rs[0].recorded(PATH).contains("draft comment"));
}

/// An edit made before a move is saved under the rune's new name: the
/// change is an edit, the move stays.
#[test]
fn stale_save_follows_a_move() {
    let rs = replicas("save-move", 1);
    let r = &rs[0];
    let b = base(r);
    let moved = "rn/0bc/x--renamed.md";
    {
        let lock = r.engine.lock_write().unwrap();
        r.engine
            .move_path(&lock, Path::new(PATH), Path::new(moved))
            .unwrap();
        r.engine
            .record(&lock, &[PathBuf::from(moved)], &meta("mover"))
            .unwrap()
            .unwrap();
    }
    let lock = r.engine.lock_write().unwrap();
    let m = meta("saver");
    let ours = comment(&b.text, "after the move");
    let saved = merge::save(
        &r.engine,
        &lock,
        &Edit {
            path: Path::new(moved),
            result: Some((&ours, &b, &m)),
            draft: None,
        },
    )
    .unwrap();
    assert!(saved.merged && saved.conflicts.is_empty(), "{saved:?}");
    let text = std::fs::read_to_string(r.root.join(moved)).unwrap();
    assert!(text.contains("after the move"), "{text}");
    assert!(!r.root.join(PATH).exists());
    let tracked = r.engine.tracked_files().unwrap();
    assert!(tracked.contains(&PathBuf::from(moved)), "{tracked:?}");
    assert!(!tracked.contains(&PathBuf::from(PATH)), "{tracked:?}");
}

/// rn-cjn under merge on save: a recorded change depends on the file's
/// heads, and a stale edit's are the heads of the state it was made
/// from, not of the store now. So an edit made from an older state, with
/// an older clock, stays concurrent with what was recorded since and loses
/// the pair by the ladder: it is not taken as causally later.
#[test]
fn stale_save_with_an_older_clock_loses_by_the_ladder() {
    let rs = replicas("save-stale-ladder", 1);
    let r = &rs[0];
    let b = base(r);
    let theirs = r.edit(|t| set_field(t, "status", "wip"), "other", T0 + 20);
    let ours = set_field(&b.text, "status", "closed");
    let saved = save(r, &b, Some(&ours), None, T0 + 10);
    assert!(saved.merged);
    let ours = saved.change.unwrap();
    let deps = merge::testing::change_text(&r.engine, ours).unwrap();
    assert!(
        !deps.contains(&theirs.to_string()[..12]),
        "the stale edit depends on the newer change:\n{deps}"
    );
    let text = r.read(PATH);
    assert!(text.contains("  status \"wip\""), "{text}");
    assert!(!has_markers(&text), "{text}");
}
