//! Authority resolutions (docs/merge-protocol.md, "Authority resolutions"):
//! what the hub settles that clients leave as conflicts.

mod support_merge;

use runes_core::engine::ChangeHash;
use runes_core::merge::{self, testing};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use support_merge::*;

/// A hub and two clients holding `base`.
fn network(tag: &str, base: &str) -> (Replica, Replica, Replica) {
    let hub = Replica::new(tag, "hub");
    hub.write(PATH, base, "origin", T0 - 86_400).unwrap();
    let a = Replica::new(tag, "a");
    let b = Replica::new(tag, "b");
    a.pull(&hub, false);
    b.pull(&hub, false);
    (hub, a, b)
}

fn authority(r: &Replica) -> merge::Report {
    let lock = r.engine.lock_write().unwrap();
    merge::resolve_as_authority(&r.engine, &lock, &[PathBuf::from(PATH)]).unwrap()
}

/// The clients push to the hub in this order (the hub resolves after each
/// push), then pull from it; returns the hub's reports.
fn sync(hub: &Replica, clients: &[&Replica]) -> Vec<merge::Report> {
    let mut out = Vec::new();
    for c in clients {
        if !hub.pull(c, false).is_empty() {
            out.push(authority(hub));
        }
    }
    for c in clients {
        if !c.pull(hub, false).is_empty() {
            assert!(c.resolve().resolutions.is_empty());
        }
    }
    out
}

fn settled(hub: &Replica, clients: &[&Replica]) -> String {
    let text = hub.read(PATH);
    assert!(!has_markers(&text), "{text}");
    for c in clients {
        assert_eq!(c.read(PATH), text, "{} differs", c.name);
        assert_eq!(c.state(), hub.state());
    }
    let again = authority(hub);
    assert!(
        again.resolutions.is_empty() && again.conflicts.is_empty(),
        "{again:?}"
    );
    for h in hub.log() {
        if testing::change_text(&hub.engine, h)
            .unwrap()
            .contains("runes: resolve")
        {
            merge::verify(&hub.engine, h).unwrap();
            for c in clients {
                merge::verify(&c.engine, h).unwrap();
            }
        }
    }
    text
}

/// The author of the change credited with the line `line` of the file.
fn credited(r: &Replica, line: &str) -> String {
    let ann = r.engine.annotate(Path::new(PATH), None).unwrap().unwrap();
    let n = ann
        .text
        .lines()
        .position(|l| l == line)
        .unwrap_or_else(|| panic!("{line:?} not in\n{}", ann.text));
    let c = ann.credits.iter().find(|c| c.lines.contains(&n)).unwrap();
    let text = testing::change_text(&r.engine, c.change).unwrap();
    let at = text.find("name = \"").unwrap() + 8;
    text[at..].split('"').next().unwrap().to_string()
}

fn authority_changes(r: &Replica) -> Vec<ChangeHash> {
    r.log()
        .into_iter()
        .filter(|h| {
            testing::change_text(&r.engine, *h)
                .unwrap()
                .contains("runes: resolve authority v1")
        })
        .collect()
}

fn prose_conflict(hub: &Replica, clients: &[&Replica], expected: &[&str]) -> merge::Report {
    let report = authority(hub);
    assert!(
        report.resolutions.is_empty() && report.superseded.is_empty(),
        "{report:?}"
    );
    assert!(
        report
            .conflicts
            .iter()
            .any(|c| c.area == merge::Area::Prose),
        "{report:?}"
    );
    let fresh = Replica::new("au-conflict-clone", "fresh");
    let mut order = hub.log();
    order.reverse();
    fresh.apply(hub, &order);
    for replica in clients.iter().copied().chain([hub, &fresh]) {
        let text = replica.read(PATH);
        assert!(has_markers(&text), "{text}");
        for expected in expected {
            assert!(
                text.contains(expected),
                "{} missing {expected:?}: {text}",
                replica.name
            );
        }
        assert_eq!(replica.state(), hub.state());
        assert_eq!(replica.resolve().conflicts, report.conflicts);
    }
    report
}

#[test]
fn concurrent_prose_preserves_both_sides_and_attributes_edits_in_both_push_orders() {
    for later_first in [false, true] {
        let (hub, a, b) = network("au-para", BASE);
        a.edit(
            |t| t.replace("Paragraph two.", "Alice's two."),
            "alice",
            T0 + 10,
        );
        b.edit(
            |t| t.replace("Paragraph two.", "Bob's two."),
            "bob",
            T0 + 20,
        );
        let order = if later_first { [&b, &a] } else { [&a, &b] };
        sync(&hub, &order);
        let report = prose_conflict(&hub, &[&a, &b], &["Alice's two.", "Bob's two."]);
        let prompt = &report.conflicts[0].prompt;
        assert!(
            prompt.contains("alice") && prompt.contains("bob"),
            "{prompt}"
        );
        assert!(authority_changes(&hub).is_empty());
    }
}

#[test]
fn causal_and_disjoint_prose_edits_remain_clean() {
    for causal in [false, true] {
        let (hub, a, b) = network("au-clean-prose", BASE);
        a.edit(
            |t| t.replace("Paragraph two.", "Alice's two."),
            "alice",
            T0 + 20,
        );
        if causal {
            b.pull(&a, false);
            b.edit(
                |t| t.replace("Alice's two.", "Bob includes Alice's change."),
                "bob",
                T0 + 10,
            );
        } else {
            b.edit(
                |t| t.replace("Paragraph one.", "Bob's one."),
                "bob",
                T0 + 10,
            );
        }
        sync(&hub, &[&b, &a]);
        let text = settled(&hub, &[&a, &b]);
        assert!(
            text.contains(if causal {
                "Bob includes Alice's change."
            } else {
                "Alice's two."
            }),
            "{text}"
        );
        if !causal {
            assert!(text.contains("Bob's one."), "{text}");
        }
        assert!(authority_changes(&hub).is_empty());
    }
}

#[test]
fn mixed_title_and_body_conflict_cannot_discard_prose() {
    let base = "---\ntask \"rn-x\" {\n  status \"todo\"\n}\n---\n\n# Original\nOriginal body.\n";
    let (hub, a, b) = network("au-title-body", base);
    a.edit(
        |t| t.replace("# Original\nOriginal body.", "# Alice\nAlice's body."),
        "alice",
        T0 + 10,
    );
    b.edit(
        |t| t.replace("# Original\nOriginal body.", "# Bob\nBob's body."),
        "bob",
        T0 + 20,
    );
    sync(&hub, &[&a, &b]);
    prose_conflict(&hub, &[&a, &b], &["Alice's body.", "Bob's body."]);
    assert!(authority_changes(&hub).is_empty());
}

#[test]
fn a_fenced_comment_heading_does_not_turn_body_conflicts_into_comments() {
    for marker in ["```", "~~~"] {
        let base = BASE.replace(
            "Paragraph one.",
            &format!("{marker}md\n## Comments\n{marker}\n\nParagraph one."),
        );
        let (hub, a, b) = network("au-fenced-heading", &base);
        a.edit(
            |t| t.replace("Paragraph two.", "Alice's body."),
            "alice",
            T0 + 10,
        );
        b.edit(
            |t| t.replace("Paragraph two.", "Bob's body."),
            "bob",
            T0 + 20,
        );
        sync(&hub, &[&a, &b]);
        prose_conflict(&hub, &[&a, &b], &["Alice's body.", "Bob's body."]);
        assert!(authority_changes(&hub).is_empty());
    }
}

#[test]
fn a_conflicted_opening_fence_cannot_hide_a_prose_conflict() {
    let base = "---\ntask \"rn-x\" {\n  status \"todo\"\n}\n---\n\n# Rune x\n\n## Description\n\nOpening placeholder.\n\n## Comments\n\nExample body.\n";
    let (hub, a, b) = network("au-conflicted-fence", base);
    a.edit(
        |t| {
            t.replace("Opening placeholder.", "```md")
                .replace("Example body.", "Alice's example.")
        },
        "alice",
        T0 + 10,
    );
    b.edit(
        |t| {
            t.replace("Opening placeholder.", "~~~md")
                .replace("Example body.", "Bob's example.")
        },
        "bob",
        T0 + 20,
    );
    sync(&hub, &[&a, &b]);
    prose_conflict(&hub, &[&a, &b], &["Alice's example.", "Bob's example."]);
    assert!(authority_changes(&hub).is_empty());
}

#[test]
fn concurrent_titles_later_wins() {
    let (hub, a, b) = network("au-title", BASE);
    a.edit(
        |t| t.replace("# Rune x\n", "# Alice's title\n"),
        "alice",
        T0 + 30,
    );
    b.edit(
        |t| t.replace("# Rune x\n", "# Bob's title\n"),
        "bob",
        T0 + 20,
    );
    sync(&hub, &[&a, &b]);
    let text = settled(&hub, &[&a, &b]);
    assert!(
        text.contains("# Alice's title\n") && !text.contains("Bob's title"),
        "{text}"
    );
    let changes = authority_changes(&hub);
    assert_eq!(changes.len(), 1);
    assert!(merge::superseded(&hub.engine, changes[0])
        .unwrap()
        .iter()
        .any(|s| s.text.contains("Bob's title")));
}

const NO_COMMENTS: &str =
    "---\ntask \"rn-x\" {\n  status \"todo\"\n}\n---\n\n# Rune x\n\n## Description\n\nParagraph one.\n";

/// `runes comment` on a rune with no comment section yet.
fn first_comment(text: &str, c: &str) -> String {
    format!("{}\n\n## Comments\n\n{c}\n", text.trim_end())
}

#[test]
fn two_first_comments_both_stay_in_history_order() {
    let (hub, a, b) = network("au-first", NO_COMMENTS);
    let ta = first_comment(NO_COMMENTS, "from alice");
    a.write(PATH, &ta, "alice", T0 + 20).unwrap();
    let tb = first_comment(NO_COMMENTS, "from bob");
    b.write(PATH, &tb, "bob", T0 + 10).unwrap();
    let reports = sync(&hub, &[&a, &b]);
    let text = settled(&hub, &[&a, &b]);
    assert!(
        text.ends_with("## Comments\n\nfrom bob\n\n---\n\nfrom alice\n"),
        "{text}"
    );
    assert_eq!(text.matches("## Comments").count(), 1);
    assert!(
        reports.iter().all(|r| r.superseded.is_empty()),
        "{reports:?}"
    );
}

#[test]
fn first_comments_with_a_later_comment_on_one_side() {
    let (hub, a, b) = network("au-first3", NO_COMMENTS);
    let ta = first_comment(NO_COMMENTS, "from alice");
    a.write(PATH, &ta, "alice", T0 + 20).unwrap();
    let tb = first_comment(NO_COMMENTS, "from bob");
    b.write(PATH, &tb, "bob", T0 + 10).unwrap();
    // Bob comments again before syncing.
    b.write(PATH, &comment(&tb, "bob again"), "bob", T0 + 30)
        .unwrap();
    sync(&hub, &[&a, &b]);
    sync(&hub, &[&a, &b]);
    let text = settled(&hub, &[&a, &b]);
    for want in ["from alice", "from bob", "bob again"] {
        assert_eq!(text.matches(want).count(), 1, "{text}");
    }
}

#[test]
fn first_comment_below_a_concurrently_edited_last_line_settles() {
    for (i, alice_first) in [true, false].into_iter().enumerate() {
        let (hub, a, b) = network(&format!("au-lastline{i}"), NO_COMMENTS);
        let edited = NO_COMMENTS.replace("Paragraph one.", "Paragraph one, edited.");
        a.write(PATH, &edited, "alice", T0 + 5).unwrap();
        a.write(
            PATH,
            &first_comment(&edited, "from alice"),
            "alice",
            T0 + 20,
        )
        .unwrap();
        b.write(
            PATH,
            &first_comment(NO_COMMENTS, "from bob"),
            "bob",
            T0 + 10,
        )
        .unwrap();
        let order: [&Replica; 2] = if alice_first { [&a, &b] } else { [&b, &a] };
        let reports = sync(&hub, &order);
        assert!(
            reports.iter().all(|r| r.conflicts.is_empty()),
            "{reports:?}"
        );
        let text = settled(&hub, &[&a, &b]);
        assert!(text.contains("Paragraph one, edited.\n"), "{text}");
        assert_eq!(text.matches("## Comments").count(), 1, "{text}");
        for (who, line) in [("alice", "from alice"), ("bob", "from bob")] {
            assert_eq!(text.matches(line).count(), 1, "{text}");
            assert_eq!(credited(&hub, line), who);
        }
    }
}

#[test]
fn an_earlier_prose_deletion_followed_by_a_comment_still_competes_with_an_edit() {
    let (hub, a, b) = network("au-prefix-delete", NO_COMMENTS);
    let edited = NO_COMMENTS.replace("Paragraph one.", "Alice's edited paragraph.");
    a.write(
        PATH,
        &first_comment(&edited, "Alice comment"),
        "alice",
        T0 + 30,
    )
    .unwrap();
    let deleted = NO_COMMENTS.replace("Paragraph one.\n", "");
    b.write(PATH, &deleted, "bob", T0 + 10).unwrap();
    b.write(
        PATH,
        &first_comment(&deleted, "Bob comment"),
        "bob",
        T0 + 20,
    )
    .unwrap();
    sync(&hub, &[&a, &b]);
    prose_conflict(
        &hub,
        &[&a, &b],
        &["Alice's edited paragraph.", "Alice comment", "Bob comment"],
    );
    assert!(authority_changes(&hub).is_empty());
}

#[test]
fn a_comment_after_seeing_both_sides_does_not_resolve_their_prose_conflict() {
    let (hub, a, b) = network("au-prefix-seen-delete", NO_COMMENTS);
    let edited = NO_COMMENTS.replace("Paragraph one.", "Alice's edited paragraph.");
    a.write(PATH, &edited, "alice", T0 + 10).unwrap();
    let deleted = NO_COMMENTS.replace("Paragraph one.\n", "");
    b.write(
        PATH,
        &first_comment(&deleted, "Bob comment"),
        "bob",
        T0 + 20,
    )
    .unwrap();
    a.pull(&b, false);
    a.edit(|text| comment(text, "Alice comment"), "alice", T0 + 30);
    sync(&hub, &[&a, &b]);
    prose_conflict(
        &hub,
        &[&a, &b],
        &["Alice's edited paragraph.", "Alice comment", "Bob comment"],
    );
    assert_eq!(credited(&hub, "Alice comment"), "alice");
    assert_eq!(credited(&hub, "Bob comment"), "bob");
}

#[test]
fn a_prose_blank_line_deletion_is_not_proved_to_be_a_comment_append() {
    let (hub, a, b) = network("au-prefix-blank-delete", NO_COMMENTS);
    let edited = NO_COMMENTS.replace("Paragraph one.", "Alice's edited paragraph.");
    a.write(
        PATH,
        &first_comment(&edited, "Alice comment"),
        "alice",
        T0 + 30,
    )
    .unwrap();
    let deleted = NO_COMMENTS.replace("\n\nParagraph one.", "\nParagraph one.");
    b.write(PATH, &deleted, "bob", T0 + 10).unwrap();
    b.write(
        PATH,
        &first_comment(&deleted, "Bob comment"),
        "bob",
        T0 + 20,
    )
    .unwrap();
    sync(&hub, &[&a, &b]);
    prose_conflict(
        &hub,
        &[&a, &b],
        &["Alice's edited paragraph.", "Alice comment", "Bob comment"],
    );
    for change in authority_changes(&hub) {
        assert!(merge::superseded(&hub.engine, change).unwrap().is_empty());
    }
}

#[test]
fn a_prose_blank_line_insertion_is_not_proved_to_be_a_comment_append() {
    let (hub, a, b) = network("au-prefix-blank-insert", NO_COMMENTS);
    let edited = NO_COMMENTS.replace("Paragraph one.", "Alice's edited paragraph.");
    a.write(
        PATH,
        &first_comment(&edited, "Alice comment"),
        "alice",
        T0 + 30,
    )
    .unwrap();
    let inserted = NO_COMMENTS.replace("## Description\n", "## Description\n\n");
    b.write(PATH, &inserted, "bob", T0 + 10).unwrap();
    b.write(
        PATH,
        &first_comment(&inserted, "Bob comment"),
        "bob",
        T0 + 20,
    )
    .unwrap();
    sync(&hub, &[&a, &b]);
    prose_conflict(
        &hub,
        &[&a, &b],
        &["Alice's edited paragraph.", "Alice comment", "Bob comment"],
    );
}

#[test]
fn concurrent_delete_and_edit_preserve_the_edited_side_for_resolution() {
    let two = BASE.replace("Paragraph two.\n", "Paragraph two\nline b.\n");
    for (edit_at, del_at) in [(T0 + 20, T0 + 10), (T0 + 10, T0 + 20)] {
        let (hub, a, b) = network("au-zombie", &two);
        a.edit(
            |t| t.replace("line b.\n", "line b edited.\n"),
            "alice",
            edit_at,
        );
        b.edit(
            |t| t.replace("Paragraph two\nline b.\n\n", ""),
            "bob",
            del_at,
        );
        sync(&hub, &[&a, &b]);
        let report = prose_conflict(&hub, &[&a, &b], &["line b edited."]);
        assert!(authority_changes(&hub).is_empty());
        assert_eq!(credited(&hub, "line b edited."), "alice");
        let prompt = &report.conflicts[0].prompt;
        assert!(
            prompt.contains("alice") && prompt.contains("bob"),
            "{prompt}"
        );
    }
}

/// A deletion conflict in the comment section (a comment deleted on one
/// side, a comment added right after it on the other): the comment stays
/// whoever is later, and every comment line keeps its author (rn-52k).
#[test]
fn comment_deletion_conflict_keeps_comments_and_their_authors() {
    let base = BASE.replace(
        "first comment\n",
        "first comment\n\n---\n\ncarol's comment\n",
    );
    for (add_at, del_at) in [(T0 + 20, T0 + 10), (T0 + 10, T0 + 20)] {
        let (hub, a, b) = network("au-czombie", &base);
        a.edit(
            |t| t.replace("carol's comment\n", "carol's comment\nmore from alice\n"),
            "alice",
            add_at,
        );
        b.edit(
            |t| t.replace("\n---\n\ncarol's comment\n", ""),
            "bob",
            del_at,
        );
        sync(&hub, &[&a, &b]);
        sync(&hub, &[&a, &b]);
        let text = settled(&hub, &[&a, &b]);
        assert!(text.contains("more from alice"), "{text}");
        assert_eq!(authority_changes(&hub).len(), 1);
        assert_eq!(credited(&hub, "more from alice"), "alice");
        if text.contains("carol's comment") {
            assert_eq!(credited(&hub, "carol's comment"), "origin");
        }
        assert_eq!(credited(&hub, "first comment"), "origin");
    }
}

/// The hub's resolution races client edits made before they synced: the
/// next round settles them, and a round with no new edit moves nothing.
#[test]
fn edits_on_conflicting_prose_remain_preserved_after_the_next_round() {
    let (hub, a, b) = network("au-race", BASE);
    a.edit(
        |t| t.replace("Paragraph two.", "Alice's two."),
        "alice",
        T0 + 10,
    );
    b.edit(
        |t| t.replace("Paragraph two.", "Bob's two."),
        "bob",
        T0 + 20,
    );
    hub.pull(&a, false);
    hub.pull(&b, false);
    authority(&hub);
    // Not yet synced: Alice edits her losing paragraph again, Bob his
    // winning one.
    a.edit(
        |t| t.replace("Alice's two.", "Alice's two, again."),
        "alice",
        T0 + 40,
    );
    b.edit(
        |t| t.replace("Bob's two.", "Bob's two, again."),
        "bob",
        T0 + 30,
    );
    let mut rounds = 0;
    loop {
        rounds += 1;
        assert!(rounds <= 3, "not settled in 3 rounds");
        let moved = sync(&hub, &[&a, &b]).len();
        if moved == 0 {
            break;
        }
    }
    prose_conflict(
        &hub,
        &[&a, &b],
        &["Alice's two, again.", "Bob's two, again."],
    );
    assert!(rounds <= 2, "{rounds} rounds");
}

#[test]
fn clients_never_build_authority_resolutions() {
    let (_hub, a, b) = network("au-client", BASE);
    a.edit(
        |t| t.replace("Paragraph two.", "Alice's two."),
        "alice",
        T0 + 10,
    );
    b.edit(
        |t| t.replace("Paragraph two.", "Bob's two."),
        "bob",
        T0 + 20,
    );
    a.pull(&b, false);
    let rep = a.resolve();
    assert!(rep.resolutions.is_empty());
    assert!(rep.conflicts.iter().any(|c| c.area == merge::Area::Prose));
    let rep = authority(&a);
    assert!(rep.resolutions.is_empty());
    assert!(rep.conflicts.iter().any(|c| c.area == merge::Area::Prose));
    assert!(has_markers(&a.read(PATH)));
}

// --- rn-c3w shapes through the authority ------------------------------------
//
// Historical engine shapes must retain their human changes and report prose
// conflicts, rather than invoking the withdrawn automatic prose-winner policy.

const C3W: &str = "rn/0bc/c--c3w.md";

fn rune(ps: &[&str]) -> String {
    let body: String = ps.iter().map(|p| format!("{p}\n\n")).collect();
    format!("---\ntask \"rn-c\" {{\n  status \"todo\"\n}}\n---\n\n# C\n\n{body}")
}

/// `edits`: (client, paragraphs, seconds after T0), recorded in this order
/// on clients 0..n (a client's edits stack). Returns the settled text.
fn through_hub(
    tag: &str,
    base: &[&str],
    n: usize,
    edits: &[(usize, &[&str], i64)],
    native_topology_differs: bool,
) {
    let mut out = BTreeSet::new();
    let mut reports = Vec::new();
    let mut drawing_differences = 0;
    for reversed in [false, true] {
        let hub = Replica::new(tag, "hub");
        hub.write(C3W, &rune(base), "origin", T0).unwrap();
        let cs: Vec<Replica> = (0..n)
            .map(|i| Replica::new(tag, &format!("c{i}")))
            .collect();
        for c in &cs {
            c.pull(&hub, false);
        }
        for (i, ps, at) in edits {
            cs[*i]
                .write(C3W, &rune(ps), &format!("u{i}"), T0 + at)
                .unwrap();
        }
        let mut order: Vec<&Replica> = cs.iter().collect();
        if reversed {
            order.reverse();
        }
        for _round in 0..3 {
            for c in &order {
                if !hub.pull(c, reversed).is_empty() {
                    let lock = hub.engine.lock_write().unwrap();
                    merge::resolve_as_authority(&hub.engine, &lock, &[PathBuf::from(C3W)]).unwrap();
                }
            }
            for c in &order {
                c.pull(&hub, !reversed);
                let lock = c.engine.lock_write().unwrap();
                let rep = merge::resolve(&c.engine, &lock, &[PathBuf::from(C3W)]).unwrap();
                assert!(rep.resolutions.is_empty(), "{rep:?}");
            }
        }
        let text = hub.read(C3W);
        let report = {
            let lock = hub.engine.lock_write().unwrap();
            merge::resolve_as_authority(&hub.engine, &lock, &[PathBuf::from(C3W)]).unwrap()
        };
        assert!(
            report.resolutions.is_empty() && report.superseded.is_empty(),
            "{report:?}"
        );
        assert!(
            report
                .conflicts
                .iter()
                .all(|c| c.area == merge::Area::Prose),
            "{report:?}"
        );
        let fresh = Replica::new(tag, "fresh");
        let mut log = hub.log();
        log.reverse();
        fresh.apply(&hub, &log);
        for r in cs.iter().chain([&hub, &fresh]) {
            assert_eq!(r.state(), hub.state(), "{tag}: {}", r.name);
            let disk = r.read(C3W);
            if canonical(&disk) != canonical(&text) {
                drawing_differences += 1;
                assert!(
                    native_topology_differs,
                    "{tag}: {} differs: {disk} vs {text}",
                    r.name
                );
                let payload = |text: &str| {
                    let mut lines: Vec<_> = text
                        .lines()
                        .filter(|l| {
                            !l.starts_with(">>>>>>>")
                                && !l.starts_with("=======")
                                && !l.starts_with("<<<<<<<")
                        })
                        .map(str::to_owned)
                        .collect();
                    lines.sort();
                    lines
                };
                assert_eq!(
                    payload(&disk),
                    payload(&text),
                    "the pinned topology difference must not lose any payload"
                );
            }
            let pristine = r.checkout().remove(C3W).unwrap();
            assert_eq!(
                String::from_utf8(pristine).unwrap(),
                disk,
                "{tag}: {} re-output",
                r.name
            );
            let lock = r.engine.lock_write().unwrap();
            let theirs = merge::resolve(&r.engine, &lock, &[PathBuf::from(C3W)]).unwrap();
            assert_eq!(
                theirs.conflicts, report.conflicts,
                "{tag}: {} report",
                r.name
            );
        }
        out.insert(canonical(&text));
        reports.push(report.conflicts);
    }
    assert!(
        reports.windows(2).all(|pair| pair[0] == pair[1]),
        "{reports:?}"
    );
    if native_topology_differs {
        assert!(
            drawing_differences > 0,
            "the pinned native topology difference no longer reproduces"
        );
    } else {
        assert_eq!(out.len(), 1, "{tag}: push orders differ: {out:#?}");
    }
}

#[test]
fn c3w_bug1_shape_keeps_prose_for_resolution() {
    through_hub(
        "au-c3w1",
        &["Paragraph 1.", "Paragraph 2.", "Paragraph 4."],
        2,
        &[
            (0, &["A0 edits p0.", "Paragraph 2.", "Paragraph 4."], 1),
            (
                1,
                &[
                    "C0 inserted at 1.",
                    "C0 inserted at 2.",
                    "Paragraph 1.",
                    "Paragraph 2.",
                ],
                2,
            ),
        ],
        false,
    );
}

#[test]
fn c3w_bug2_shape_keeps_prose_for_resolution() {
    through_hub(
        "au-c3w2",
        &["Paragraph 1.", "Paragraph 2.", "Paragraph 3."],
        2,
        &[
            (0, &["Paragraph 2.", "B0 inserted at 2.", "Paragraph 3."], 1),
            (0, &["B1 edits p1.", "B0 inserted at 2.", "Paragraph 3."], 2),
            (1, &["Paragraph 1.", "Paragraph 2."], 3),
        ],
        false,
    );
}

#[test]
fn known_native_topology_differs_for_c3w_bug3_shape() {
    through_hub(
        "au-c3w3",
        &["Paragraph 2.", "Paragraph 3.", "Paragraph 4."],
        2,
        &[
            (0, &["Paragraph 2.", "Paragraph 3."], 1),
            (1, &["Paragraph 2.", "C0 edits p3.", "C0 edits p4."], 2),
            (
                1,
                &[
                    "Paragraph 2.",
                    "C0 edits p3.",
                    "C1 inserted at 4.",
                    "C0 edits p4.",
                ],
                3,
            ),
        ],
        true,
    );
}

/// Expected failure (rn-c3w case 4, pijul-core): the four changes of
/// `known_c3w_case4_prose_deletes_drawn_by_apply_order` (two concurrent
/// deletes sharing a blank line, a rewrite and a comment) through the hub.
/// The canonical report retains the overlapping prose edit/delete conflict.
/// Some apply orders additionally draw a deletion conflict around the untouched
/// comment. That extra drawing remains an engine limitation, not a prose policy.
/// When the engine no longer reproduces it, this expected-difference pin fails.
#[test]
fn known_c3w_case4_still_draws_by_apply_order_through_the_hub() {
    let base = "---\ntask \"rn-x\" {\n  status \"todo\"\n  assignee \"a\"\n  labels \"l1\" \"l2\"\n  dep \"rn-d1\"\n}\n---\n\n# Rune rn-x\n\n## Description\n\nParagraph one of rn-x.\n\nParagraph two\nhas two lines.\n\nParagraph three.\n\n## Comments\n\nfirst comment\n";
    let mut diverged = 0;
    for reversed in [false, true] {
        let hub = Replica::new("au-c3w4", "hub");
        hub.write(PATH, base, "origin", T0).unwrap();
        let us: Vec<Replica> = (0..4)
            .map(|i| Replica::new("au-c3w4", &format!("u{i}")))
            .collect();
        for u in &us {
            u.pull(&hub, false);
        }
        let edit = |r: &Replica, f: &dyn Fn(&str) -> String, secs: i64| {
            let t = f(&r.read(PATH));
            r.write(PATH, &t, &r.name, secs).unwrap()
        };
        edit(
            &us[0],
            &|t| t.replace("Paragraph two\nhas two lines.", "u0 rewrote this."),
            T0 + 10,
        );
        edit(&us[1], &|t| comment(t, "u1 comment"), T0 + 20);
        // u2 has u0's rewrite (through the hub) before deleting.
        hub.pull(&us[0], false);
        us[2].pull(&hub, false);
        edit(&us[2], &|t| t.replace("\nParagraph three.\n", ""), T0 + 30);
        edit(
            &us[3],
            &|t| t.replace("Paragraph two\nhas two lines.\n\n", ""),
            T0 + 40,
        );
        let mut order: Vec<&Replica> = us.iter().collect();
        if reversed {
            order.reverse();
        }
        for _round in 0..3 {
            for u in &order {
                if !hub.pull(u, reversed).is_empty() {
                    authority(&hub);
                }
            }
            for u in &order {
                u.pull(&hub, !reversed);
                u.resolve();
            }
        }
        let text = hub.read(PATH);
        let report = authority(&hub);
        assert!(
            report
                .conflicts
                .iter()
                .any(|c| c.area == merge::Area::Prose),
            "{report:?}"
        );
        assert!(
            !has_markers(&text[text.find("## Comments").unwrap()..]),
            "the hub's comments are clean:\n{text}"
        );
        assert_eq!(text.matches("u1 comment").count(), 1, "{text}");
        for u in &us {
            assert_eq!(u.state(), hub.state(), "same changes");
            let mine = u.read(PATH);
            assert_eq!(u.resolve().conflicts, report.conflicts);
            if canonical(&mine) != canonical(&text) {
                assert!(
                    has_markers(&mine[mine.find("## Comments").unwrap()..]),
                    "{mine}"
                );
                assert!(testing::conflict_kinds(&u.engine, Path::new(PATH))
                    .unwrap()
                    .iter()
                    .all(|k| *k == 1));
                assert_eq!(mine.matches("u1 comment").count(), 1, "{mine}");
                diverged += 1;
            }
        }
    }
    assert!(
        diverged > 0,
        "rn-c3w case 4 no longer shows through the hub: every client draws the hub's bytes"
    );
}

// --- domain breaks ----------------------------------------------------------

const X: &str = "rn/0bc/x--x.md";
const Y: &str = "rn/0bc/y--y.md";

fn plain(id: &str, extra: &str) -> String {
    format!("---\ntask \"{id}\" {{\n  status \"todo\"\n{extra}}}\n---\n\n# {id}\n")
}

fn authority_on(r: &Replica, paths: &[&str]) -> merge::Report {
    let lock = r.engine.lock_write().unwrap();
    let paths: Vec<PathBuf> = paths.iter().map(PathBuf::from).collect();
    merge::resolve_as_authority(&r.engine, &lock, &paths).unwrap()
}

#[test]
fn clean_push_reports_dependency_cycles_without_removing_edges() {
    let hub = Replica::new("au-cycle", "hub");
    hub.write(X, &plain("rn-x", ""), "origin", T0).unwrap();
    hub.write(Y, &plain("rn-y", ""), "origin", T0).unwrap();
    let (a, b) = (Replica::new("au-cycle", "a"), Replica::new("au-cycle", "b"));
    a.pull(&hub, false);
    b.pull(&hub, false);
    a.write(X, &plain("rn-x", "  dep \"rn-y\"\n"), "alice", T0 + 10)
        .unwrap();
    b.write(Y, &plain("rn-y", "  dep \"rn-x\"\n"), "bob", T0 + 20)
        .unwrap();
    let mut reports = Vec::new();
    for c in [&a, &b] {
        let mut server = runes_core::exchange::Server::new(&hub.root, false).with_authority(true);
        reports.push(
            runes_core::exchange::push(&c.engine, &mut server, "hub", None)
                .unwrap()
                .report,
        );
    }
    assert!(reports[0].cycles.is_empty());
    assert_eq!(
        reports[1].cycles,
        vec![
            ("rn-x".into(), "rn-y".into()),
            ("rn-y".into(), "rn-x".into())
        ]
    );
    assert!(reports[1].conflicts.is_empty());
    assert!(hub.read(X).contains("dep \"rn-y\""));
    assert!(hub.read(Y).contains("dep \"rn-x\""));
    for c in [&a, &b] {
        c.pull(&hub, false);
        assert_eq!(c.read(X), hub.read(X));
        assert_eq!(c.read(Y), hub.read(Y));
        assert_eq!(c.state(), hub.state());
    }
}

#[test]
fn dangling_reference_is_kept_and_reported() {
    let hub = Replica::new("au-dangle", "hub");
    hub.write(
        X,
        &plain("rn-x", "  dep \"rn-gone\"\n  dep \"rn-y\"\n"),
        "o",
        T0,
    )
    .unwrap();
    hub.write(
        Y,
        &plain("rn-y", "  archived #true\n  deleted #true\n"),
        "o",
        T0,
    )
    .unwrap();
    let rep = authority_on(&hub, &[X]);
    assert_eq!(
        rep.dangling,
        vec![
            ("rn-x".to_string(), "rn-gone".to_string()),
            ("rn-x".to_string(), "rn-y".to_string())
        ]
    );
    assert!(hub.read(X).contains("dep \"rn-gone\""));
    assert!(rep.resolutions.is_empty());
}

#[test]
fn comments_appended_while_first_comments_await_the_hub() {
    for alice_first in [false, true] {
        let (hub, a, b) = network("au-pending-first", NO_COMMENTS);
        a.write(
            PATH,
            &first_comment(NO_COMMENTS, "alice 1"),
            "alice",
            T0 + 1,
        )
        .unwrap();
        a.edit(|t| comment(t, "alice 2"), "alice", T0 + 2);
        b.write(PATH, &first_comment(NO_COMMENTS, "bob 1"), "bob", T0 + 3)
            .unwrap();
        hub.pull(&b, false);
        a.pull(&hub, true);
        a.edit(|t| comment(t, "alice 3"), "alice", T0 + 4);
        b.edit(|t| comment(t, "bob 2"), "bob", T0 + 12);
        let order = if alice_first { [&a, &b] } else { [&b, &a] };
        let reports = sync(&hub, &order);
        assert!(
            reports.iter().all(|r| r.conflicts.is_empty()),
            "{reports:?}"
        );
        let fresh = Replica::new("au-pending-first", "fresh");
        fresh.pull(&hub, true);
        let text = settled(&hub, &[&a, &b, &fresh]);
        for (who, n) in [("alice", 3), ("bob", 2)] {
            for i in 1..=n {
                let line = format!("{who} {i}");
                assert_eq!(text.matches(&line).count(), 1, "{text}");
                for r in [&hub, &a, &b, &fresh] {
                    assert_eq!(credited(r, &line), who);
                }
            }
        }
        assert!(
            text.find("bob 1").unwrap() < text.find("alice 3").unwrap(),
            "{text}"
        );
    }
}
