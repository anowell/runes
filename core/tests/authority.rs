//! Authority resolutions (docs/merge-protocol.md, "Authority resolutions"):
//! what the hub settles that clients leave as conflicts.

mod support_merge;

use runes_core::engine::ChangeHash;
use runes_core::merge::{self, testing, ResolutionKind};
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
    assert!(authority(hub).is_quiet());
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

#[test]
fn same_paragraph_later_edit_wins_and_loser_is_superseded() {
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
        let order: Vec<&Replica> = if later_first {
            vec![&b, &a]
        } else {
            vec![&a, &b]
        };
        let reports = sync(&hub, &order);
        let text = settled(&hub, &[&a, &b]);
        assert!(
            text.contains("Bob's two.") && !text.contains("Alice's two."),
            "{text}"
        );
        // Every change it knew is a dependency (none merely known): it is
        // never applied before one of them (0xa0c00079).
        for h in authority_changes(&hub) {
            let t = testing::change_text(&hub.engine, h).unwrap();
            assert!(!t.lines().any(|l| l.starts_with("[*]")), "{t}");
        }
        let sup: Vec<_> = reports.iter().flat_map(|r| r.superseded.clone()).collect();
        assert_eq!(sup.len(), 1, "{sup:?}");
        assert_eq!(sup[0].2.text, "Alice's two.\n");
        let alice = a.log().into_iter().find(|h| {
            testing::change_text(&a.engine, *h)
                .unwrap()
                .contains("alice edit")
        });
        assert_eq!(Some(sup[0].2.change), alice);
        // Findable later, from the change alone, on any replica.
        let res = authority_changes(&a);
        assert_eq!(res.len(), 1);
        assert_eq!(
            merge::superseded(&a.engine, res[0]).unwrap(),
            vec![sup[0].2.clone()]
        );
    }
}

#[test]
fn same_resolution_in_both_push_orders() {
    let mut hashes = Vec::new();
    for later_first in [false, true] {
        let (hub, a, b) = network("au-hash", BASE);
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
        let order: Vec<&Replica> = if later_first {
            vec![&b, &a]
        } else {
            vec![&a, &b]
        };
        sync(&hub, &order);
        settled(&hub, &[&a, &b]);
        hashes.push(authority_changes(&hub));
    }
    assert_eq!(hashes[0].len(), 1);
    assert_eq!(hashes[0], hashes[1]);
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
fn edit_against_delete_later_wins() {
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
        sync(&hub, &[&a, &b]);
        let text = settled(&hub, &[&a, &b]);
        assert!(!text.contains("Paragraph two"), "{text}");
        assert_eq!(text.contains("line b edited."), edit_at > del_at, "{text}");
        if edit_at > del_at {
            // Kept by making the deleted edges alive again: the line is
            // still Alice's.
            assert_eq!(credited(&hub, "line b edited."), "alice");
        }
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
fn hub_resolution_racing_client_edits_settles_next_round() {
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
    let text = settled(&hub, &[&a, &b]);
    // Alice's second edit is the latest edit of the paragraph.
    assert!(
        text.contains("Alice's two, again.") && !text.contains("Bob's"),
        "{text}"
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
    assert_eq!(rep.resolutions.len(), 1);
    assert_eq!(rep.resolutions[0].kind, ResolutionKind::Authority);
    assert!(!has_markers(&a.read(PATH)));
    assert!(testing::conflict_kinds(&a.engine, Path::new(PATH))
        .unwrap()
        .is_empty());
}

// --- rn-c3w shapes through the authority ------------------------------------
//
// The setups of `replica_fuzz.rs`'s `known_c3w_*` tests, in a rune, with
// the hub resolving instead of a person recording an edited file. Each
// runs both push orders; afterwards every client, the hub, and a fresh
// replica applying the hub's changes in reverse order hold the same bytes,
// with no conflict.

const C3W: &str = "rn/0bc/c--c3w.md";

fn rune(ps: &[&str]) -> String {
    let body: String = ps.iter().map(|p| format!("{p}\n\n")).collect();
    format!("---\ntask \"rn-c\" {{\n  status \"todo\"\n}}\n---\n\n# C\n\n{body}")
}

/// `edits`: (client, paragraphs, seconds after T0), recorded in this order
/// on clients 0..n (a client's edits stack). Returns the settled text.
fn through_hub(tag: &str, base: &[&str], n: usize, edits: &[(usize, &[&str], i64)]) -> String {
    let mut out = BTreeSet::new();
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
        assert!(
            !has_markers(&text),
            "{tag}: the hub is left in a conflict:\n{text}"
        );
        let fresh = Replica::new(tag, "fresh");
        let mut log = hub.log();
        log.reverse();
        fresh.apply(&hub, &log);
        for r in cs.iter().chain([&hub, &fresh]) {
            assert_eq!(r.state(), hub.state(), "{tag}: {}", r.name);
            let disk = r.read(C3W);
            assert_eq!(disk, text, "{tag}: {} differs", r.name);
            let pristine = r.checkout().remove(C3W).unwrap();
            assert_eq!(
                String::from_utf8(pristine).unwrap(),
                text,
                "{tag}: {} re-output",
                r.name
            );
            assert!(testing::conflict_kinds(&r.engine, Path::new(C3W))
                .unwrap()
                .is_empty());
        }
        out.insert(text);
    }
    assert_eq!(
        out.len(),
        1,
        "{tag}: the push orders settle differently: {out:#?}"
    );
    out.into_iter().next().unwrap()
}

#[test]
fn c3w_bug1_shape_settles_through_the_hub() {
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
    );
}

#[test]
fn c3w_bug2_shape_settles_through_the_hub() {
    through_hub(
        "au-c3w2",
        &["Paragraph 1.", "Paragraph 2.", "Paragraph 3."],
        2,
        &[
            (0, &["Paragraph 2.", "B0 inserted at 2.", "Paragraph 3."], 1),
            (0, &["B1 edits p1.", "B0 inserted at 2.", "Paragraph 3."], 2),
            (1, &["Paragraph 1.", "Paragraph 2."], 3),
        ],
    );
}

#[test]
fn c3w_bug3_shape_settles_through_the_hub() {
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
    );
}

/// Expected failure (rn-c3w case 4, pijul-core): the four changes of
/// `known_c3w_case4_prose_deletes_drawn_by_apply_order` (two concurrent
/// deletes sharing a blank line, a rewrite and a comment) through the hub.
/// The hub's canonical replay draws the file without a conflict, so the
/// authority builds nothing there; a client that applied the same changes
/// in another order still draws a deletion conflict around the untouched
/// comment. The single-authority topology does not avoid case 4: it is a
/// drawing by apply order, not a resolution. When pijul-core fixes it,
/// this test fails and the marker is removed.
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
        assert!(!has_markers(&text), "the hub is clean:\n{text}");
        assert_eq!(text.matches("u1 comment").count(), 1, "{text}");
        for u in &us {
            assert_eq!(u.state(), hub.state(), "same changes");
            let mine = u.read(PATH);
            if mine != text {
                // Only a deletion conflict drawn around the comment.
                assert!(has_markers(&mine), "{mine}");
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
fn dependency_cycle_drops_the_later_edge() {
    for (x_at, y_at) in [(T0 + 10, T0 + 20), (T0 + 20, T0 + 10)] {
        let hub = Replica::new("au-cycle", "hub");
        hub.write(X, &plain("rn-x", ""), "origin", T0).unwrap();
        hub.write(Y, &plain("rn-y", ""), "origin", T0).unwrap();
        let (a, b) = (Replica::new("au-cycle", "a"), Replica::new("au-cycle", "b"));
        a.pull(&hub, false);
        b.pull(&hub, false);
        a.write(X, &plain("rn-x", "  dep \"rn-y\"\n"), "alice", x_at)
            .unwrap();
        b.write(Y, &plain("rn-y", "  dep \"rn-x\"\n"), "bob", y_at)
            .unwrap();
        let mut reports = Vec::new();
        for c in [&a, &b] {
            hub.pull(c, false);
            reports.push(authority_on(&hub, &[X, Y]));
        }
        for c in [&a, &b] {
            c.pull(&hub, false);
        }
        let (x, y) = (hub.read(X), hub.read(Y));
        // The later edge is dropped, the earlier kept.
        assert_eq!(x.contains("dep \"rn-y\""), x_at < y_at, "{x}");
        assert_eq!(y.contains("dep \"rn-x\""), y_at < x_at, "{y}");
        assert!(reports.iter().any(|r| r
            .resolutions
            .iter()
            .any(|res| res.kind == ResolutionKind::Authority)));
        for c in [&a, &b] {
            assert_eq!(c.read(X), x);
            assert_eq!(c.read(Y), y);
            assert_eq!(c.state(), hub.state());
            let mut drops = 0;
            for h in c.log() {
                let t = testing::change_text(&c.engine, h).unwrap();
                if t.contains("runes: resolve dep-cycle v1") {
                    merge::verify(&c.engine, h).unwrap();
                    drops += 1;
                }
            }
            assert_eq!(drops, 1);
        }
        assert!(authority_on(&hub, &[X, Y]).resolutions.is_empty());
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
