//! Merge protocol v1: the comment and field resolvers on real stores.

mod support_merge;
use runes_core::merge::{testing, Area};
use support_merge::*;

#[test]
fn comment_order_same_hash_both_orders() {
    let rs = replicas("corder", 2);
    rs[0].edit(|t| comment(t, "from r0"), "u0", T0 + 10);
    rs[1].edit(|t| comment(t, "from r1"), "u1", T0 + 20);
    rs[0].pull(&rs[1], false);
    rs[1].pull(&rs[0], true);
    assert!(has_markers(&rs[0].read(PATH)), "{}", rs[0].read(PATH));
    let a = rs[0].resolve();
    let b = rs[1].resolve();
    assert_eq!(a.resolutions.len(), 1, "{a:?}");
    assert_eq!(a.resolutions[0].change, b.resolutions[0].change);
    let text = assert_converged(&rs);
    assert!(
        text.contains("from r0") && text.contains("from r1"),
        "{text}"
    );
    assert_eq!(rs[0].read(PATH), text);
}

#[test]
fn comment_side_of_several_changes_converges() {
    let rs = replicas("cmulti", 3);
    for (i, r) in rs.iter().enumerate() {
        for c in 0..3 {
            r.edit(
                |t| comment(t, &format!("r{i} c{c}")),
                &format!("u{i}"),
                T0 + 10 * c + i as i64,
            );
        }
    }
    converge(&rs, 6);
    let text = assert_converged(&rs);
    for i in 0..3 {
        for c in 0..3 {
            assert_eq!(text.matches(&format!("r{i} c{c}\n")).count(), 1, "{text}");
        }
    }
}

#[test]
fn comment_late_arrival_after_resolution_resolves() {
    let rs = replicas("clate", 3);
    rs[0].edit(|t| comment(t, "a"), "u0", T0 + 10);
    rs[1].edit(|t| comment(t, "b"), "u1", T0 + 20);
    rs[2].edit(|t| comment(t, "c"), "u2", T0 + 5);
    rs[0].pull(&rs[1], false);
    assert_eq!(rs[0].resolve().resolutions.len(), 1);
    rs[1].pull(&rs[0], false);
    assert!(rs[1].resolve().resolutions.is_empty());
    // c arrives after a and b were ordered.
    rs[0].pull(&rs[2], false);
    let late = rs[0].resolve();
    assert_eq!(late.resolutions.len(), 1, "{late:?}");
    converge(&rs, 6);
    let text = assert_converged(&rs);
    assert!(
        ["a\n", "b\n", "c\n"].iter().all(|c| text.contains(c)),
        "{text}"
    );
}

#[test]
fn resolution_hash_independent_of_apply_order() {
    let rs = replicas("corders", 3);
    let hs: Vec<_> = (0..3)
        .map(|i| {
            rs[i].edit(
                |t| comment(t, &format!("from {i}")),
                &format!("u{i}"),
                T0 + i as i64,
            )
        })
        .collect();
    let mut hashes = std::collections::BTreeSet::new();
    let mut fresh = Vec::new();
    for (n, p) in perms(3).into_iter().enumerate() {
        let f = Replica::new("corders-f", &format!("o{n}"));
        f.pull(&rs[0], false);
        // rs[0]'s own comment is already there; deliver the others in order.
        for &i in &p {
            if i != 0 {
                f.apply(&rs[i], &[hs[i]]);
            }
        }
        let rep = f.resolve();
        for r in &rep.resolutions {
            hashes.insert(r.change);
        }
        fresh.push(f);
    }
    assert_eq!(hashes.len(), 1, "{hashes:?}");
    assert_converged(&fresh);
}

#[test]
fn field_pair_never_splits() {
    // Alice closes; Bob, not having seen it, reassigns later: Bob's pair wins
    // whole (rn-52k, kept by the user 2026-11-12).
    let rs = replicas("pair", 2);
    rs[0].edit(|t| set_field(t, "status", "closed"), "alice", T0 + 10);
    rs[1].edit(|t| set_field(t, "assignee", "carol"), "bob", T0 + 20);
    converge(&rs, 6);
    let text = assert_converged(&rs);
    assert!(
        fields(&text).starts_with("  status \"todo\"|  assignee \"carol\"|"),
        "{text}"
    );
}

#[test]
fn field_pair_later_status_wins_whole_pair() {
    let rs = replicas("pair2", 2);
    rs[0].edit(|t| set_field(t, "assignee", "carol"), "bob", T0 + 10);
    rs[1].edit(|t| set_field(t, "status", "closed"), "alice", T0 + 20);
    converge(&rs, 6);
    let text = assert_converged(&rs);
    assert!(
        fields(&text).starts_with("  status \"closed\"|  assignee \"a\"|"),
        "{text}"
    );
}

#[test]
fn labels_merge_per_element() {
    let rs = replicas("labels", 3);
    rs[0].edit(|t| set_labels(t, &["l1", "l2", "l3"]), "u0", T0 + 10);
    rs[1].edit(|t| set_labels(t, &["l2"]), "u1", T0 + 20);
    rs[2].edit(|t| set_labels(t, &["l1", "l2", "l4"]), "u2", T0 + 5);
    converge(&rs, 6);
    let text = assert_converged(&rs);
    assert_eq!(labels_of(&text), ["l2", "l4", "l3"], "{text}");
}

#[test]
fn labels_removed_then_readded_merge() {
    let rs = replicas("relabel", 2);
    rs[0].edit(|t| set_labels(t, &["l2"]), "u0", T0 + 10);
    rs[0].edit(|t| set_labels(t, &["l2", "l1"]), "u0", T0 + 11);
    rs[1].edit(|t| set_labels(t, &["l1", "l2", "l9"]), "u1", T0 + 5);
    converge(&rs, 6);
    let text = assert_converged(&rs);
    let mut got = labels_of(&text);
    got.sort();
    assert_eq!(got, ["l1", "l2", "l9"], "{text}");
}

#[test]
fn deps_merge_per_element() {
    let rs = replicas("deps", 2);
    rs[0].edit(|t| add_dep(t, "rn-d2"), "u0", T0 + 10);
    rs[1].edit(|t| add_dep(&rm_dep(t, "rn-d1"), "rn-d3"), "u1", T0 + 20);
    converge(&rs, 6);
    let text = assert_converged(&rs);
    let deps: Vec<&str> = text.lines().filter(|l| l.starts_with("  dep ")).collect();
    assert_eq!(deps, ["  dep \"rn-d2\"", "  dep \"rn-d3\""], "{text}");
}

#[test]
fn single_value_last_writer_wins() {
    let rs = replicas("single", 2);
    rs[0].edit(|t| set_field(t, "milestone", "m-early"), "u0", T0 + 10);
    rs[1].edit(|t| set_field(t, "milestone", "m-late"), "u1", T0 + 20);
    converge(&rs, 6);
    let text = assert_converged(&rs);
    assert!(text.contains("  milestone \"m-late\"\n"), "{text}");
    assert!(!text.contains("m-early"), "{text}");
}

#[test]
fn single_value_causal_beats_timestamp() {
    // A change made after seeing another is later, whatever its clock says.
    let rs = replicas("causal", 2);
    rs[0].edit(|t| set_field(t, "milestone", "m-a"), "u0", T0 + 100);
    rs[1].pull(&rs[0], false);
    rs[1].edit(|t| set_field(t, "milestone", "m-b"), "u1", T0 + 1);
    rs[0].edit(|t| set_field(t, "status", "wip"), "u0", T0 + 200);
    converge(&rs, 6);
    let text = assert_converged(&rs);
    assert!(text.contains("  milestone \"m-b\"\n"), "{text}");
    assert!(text.contains("  status \"wip\"\n"), "{text}");
}

#[test]
fn equal_timestamps_lower_hash_wins() {
    let rs = replicas("tie", 2);
    let a = rs[0].edit(|t| set_field(t, "milestone", "m-a"), "u0", T0);
    let b = rs[1].edit(|t| set_field(t, "milestone", "m-b"), "u1", T0);
    converge(&rs, 6);
    let text = assert_converged(&rs);
    let winner = if a.to_string() < b.to_string() {
        "m-a"
    } else {
        "m-b"
    };
    assert!(
        text.contains(&format!("  milestone \"{winner}\"\n")),
        "{text}"
    );
}

#[test]
fn clock_skew_follows_timestamps_not_arrival() {
    // r1's clock is an hour behind: its later edit (in wall time) loses.
    let rs = replicas("skew", 3);
    rs[0].edit(|t| set_field(t, "milestone", "m-0"), "u0", T0 + 20);
    rs[1].edit(|t| set_field(t, "milestone", "m-1"), "u1", T0 + 30 - 3600);
    rs[2].edit(|t| set_labels(t, &["l1"]), "u2", T0 + 40);
    converge(&rs, 6);
    let text = assert_converged(&rs);
    assert!(text.contains("  milestone \"m-0\"\n"), "{text}");
}

/// The WP0.5 spike's experiment A: three edits from three replicas,
/// delivered in all six orders. Lazy: one resolution per order, all the
/// same hash. Eager: resolve after every delivery, then gossip.
fn all_orders(variant: &str) {
    let rs = replicas(&format!("orders-{variant}"), 3);
    let ts = |i: i64| match variant {
        "equal-ts" | "pair-tie" => T0,
        "skew" if i == 1 => T0 + 20 - 3600,
        _ => T0 + 10 * (i + 1),
    };
    let u0 = rs[0].edit(|t| set_field(t, "status", "wip"), "u0", ts(0));
    let u1 = if variant == "pair-tie" {
        rs[1].edit(|t| set_field(t, "status", "closed"), "u1", ts(1))
    } else {
        rs[1].edit(|t| set_field(t, "assignee", "b"), "u1", ts(1))
    };
    let u2 = rs[2].edit(|t| set_labels(t, &["l2", "l3"]), "u2", ts(2));
    let us = [u0, u1, u2];
    let srcs = [&rs[0], &rs[1], &rs[2]];
    let mut hashes = std::collections::BTreeSet::new();
    let mut lazy = Vec::new();
    for (n, p) in perms(3).into_iter().enumerate() {
        let r = Replica::new(&format!("orders-{variant}-l"), &format!("o{n}"));
        r.apply(&rs[0], &rs[0].log()[..4]);
        for &i in &p {
            r.apply(srcs[i], &[us[i]]);
        }
        let rep = r.resolve();
        assert_eq!(rep.resolutions.len(), 1, "{variant} {p:?}: {rep:?}");
        hashes.insert(rep.resolutions[0].change);
        lazy.push(r);
    }
    assert_eq!(hashes.len(), 1, "{variant}: {hashes:?}");
    let text = assert_converged(&lazy);
    let mut eager = Vec::new();
    for (n, p) in perms(3).into_iter().enumerate() {
        let r = Replica::new(&format!("orders-{variant}-e"), &format!("o{n}"));
        r.apply(&rs[0], &rs[0].log()[..4]);
        for &i in &p {
            r.apply(srcs[i], &[us[i]]);
            r.resolve();
        }
        eager.push(r);
    }
    converge(&eager, 8);
    assert_eq!(
        assert_converged(&eager),
        text,
        "{variant}: eager and lazy differ"
    );
}

#[test]
fn field_resolution_same_hash_all_six_orders() {
    for variant in ["normal", "equal-ts", "skew", "pair-tie"] {
        all_orders(variant);
    }
}

#[test]
fn eager_resolution_converges() {
    // Resolve after every delivery, with partial knowledge, then gossip.
    let rs = replicas("eager", 4);
    for round in 0..4i64 {
        for (i, r) in rs.iter().enumerate() {
            let i = i as i64;
            match (round + i) % 4 {
                0 => r.edit(
                    |t| set_field(t, "status", &format!("wip:s{round}{i}")),
                    "u",
                    T0 + round * 60 + i,
                ),
                1 => r.edit(
                    |t| comment(t, &format!("c{round}{i}")),
                    "u",
                    T0 + round * 60 + i,
                ),
                2 => r.edit(
                    |t| set_field(t, "assignee", &format!("p{i}")),
                    "u",
                    T0 + round * 60 + i,
                ),
                _ => r.edit(
                    |t| add_dep(t, &format!("rn-e{round}{i}")),
                    "u",
                    T0 + round * 60 + i,
                ),
            };
        }
        let k = rs.len();
        for i in 0..k {
            if !rs[i].pull(&rs[(i + 1) % k], round % 2 == 0).is_empty() {
                rs[i].resolve();
            }
        }
    }
    converge(&rs, 8);
    assert_converged(&rs);
}

/// ry, built without x's further edit, arrives at x after it.
#[test]
fn resolution_arrives_after_further_local_edit() {
    let rs = replicas("further", 3);
    let (x, y) = (&rs[0], &rs[1]);
    let u1 = x.edit(|t| set_field(t, "status", "wip"), "x", T0 + 10);
    let u2 = y.edit(|t| set_field(t, "status", "closed"), "y", T0 + 20);
    y.edit(|t| comment(t, "comment from y"), "y", T0 + 25);
    x.apply(y, &[u2]);
    assert_eq!(x.resolve().resolutions.len(), 1);
    x.edit(|t| set_field(t, "assignee", "q"), "x", T0 + 30);
    y.apply(x, &[u1]);
    let ry = y.resolve();
    assert_eq!(ry.resolutions.len(), 1);
    x.apply(y, &[ry.resolutions[0].change]);
    x.resolve();
    converge(&rs, 8);
    let text = assert_converged(&rs);
    assert!(
        fields(&text).starts_with("  status \"closed\"|  assignee \"q\"|"),
        "{text}"
    );
}

#[test]
fn prose_conflict_escalates_with_prompt() {
    let rs = replicas("prose", 2);
    rs[0].edit(
        |t| t.replace("Paragraph two.", "Paragraph two, as Alice has it."),
        "alice",
        T0 + 10,
    );
    rs[1].edit(
        |t| t.replace("Paragraph two.", "Paragraph two, as Bob has it."),
        "bob",
        T0 + 20,
    );
    rs[0].pull(&rs[1], false);
    let report = rs[0].resolve();
    assert!(report.resolutions.is_empty(), "{report:?}");
    assert_eq!(report.conflicts.len(), 1, "{report:?}");
    let c = &report.conflicts[0];
    assert_eq!(c.area, runes_core::merge::Area::Prose);
    assert_eq!(c.id.as_deref(), Some("rn-x"));
    for needle in [
        "as Alice has it",
        "as Bob has it",
        "alice@x at 2026-09-21T14:13:30Z",
        "bob@x at 2026-09-21T14:13:40Z",
        "Base (the text these sides replaced)",
        "| Paragraph two.",
        "runes commit rn-x",
        "do not guess",
    ] {
        assert!(
            c.prompt.contains(needle),
            "missing {needle:?} in:\n{}",
            c.prompt
        );
    }
    // Markers stay; the other replica reports the same.
    assert!(has_markers(&rs[0].read(PATH)));
    rs[1].pull(&rs[0], false);
    assert_eq!(rs[1].resolve().conflicts, report.conflicts);
}

#[test]
fn prose_conflict_does_not_block_fields_and_comments() {
    let rs = replicas("prosemix", 2);
    rs[0].edit(
        |t| {
            comment(
                &set_field(&t.replace("Paragraph two.", "P2 by r0."), "status", "wip"),
                "c0",
            )
        },
        "u0",
        T0 + 10,
    );
    rs[1].edit(
        |t| {
            comment(
                &set_field(&t.replace("Paragraph two.", "P2 by r1."), "assignee", "z"),
                "c1",
            )
        },
        "u1",
        T0 + 20,
    );
    converge(&rs, 6);
    let a = rs[0].recorded(PATH);
    assert_eq!(canonical(&a), canonical(&rs[1].recorded(PATH)));
    let (head, rest) = a.split_once("## Description").unwrap();
    let (prose, comments) = rest.split_once("## Comments").unwrap();
    assert!(!has_markers(head) && !has_markers(comments), "{a}");
    assert!(has_markers(prose), "{a}");
    assert!(
        fields(&a).starts_with("  status \"todo\"|  assignee \"z\"|"),
        "{a}"
    );
}

#[test]
fn resolution_message_carries_protocol_version() {
    let rs = replicas("msg", 2);
    rs[0].edit(
        |t| comment(&set_field(t, "status", "wip"), "c0"),
        "u0",
        T0 + 10,
    );
    rs[1].edit(
        |t| comment(&set_field(t, "status", "closed"), "c1"),
        "u1",
        T0 + 20,
    );
    rs[0].pull(&rs[1], false);
    let report = rs[0].resolve();
    let kinds: Vec<_> = report.resolutions.iter().map(|r| r.kind).collect();
    assert!(
        kinds.contains(&runes_core::merge::ResolutionKind::Fields),
        "{report:?}"
    );
    assert!(
        kinds.contains(&runes_core::merge::ResolutionKind::Comments),
        "{report:?}"
    );
    for r in &report.resolutions {
        let shape = rs[0].engine.change_shape(r.change).unwrap();
        let kind = match r.kind {
            runes_core::merge::ResolutionKind::Fields => "fields",
            runes_core::merge::ResolutionKind::Comments => "comments",
            runes_core::merge::ResolutionKind::Mailmap => "mailmap",
            runes_core::merge::ResolutionKind::Authority => "authority",
        };
        assert_eq!(shape.info.message, format!("runes: resolve {kind} v1"));
        assert_eq!(runes_core::merge::PROTOCOL_VERSION, 1);
        assert_eq!(shape.info.authors.len(), 1);
        assert_eq!(shape.info.authors[0].name, "runes");
        assert_eq!(shape.info.authors[0].email, "");
        assert!(shape.metadata_empty && !shape.unhashed);
        // Timestamp: the latest input change.
        assert_eq!(shape.info.timestamp, T0 + 20);
        // Dependencies sorted by base32 hash.
        let deps: Vec<String> = shape.info.deps.iter().map(|d| d.to_string()).collect();
        let mut sorted = deps.clone();
        sorted.sort();
        assert_eq!(deps, sorted);
    }
}

#[test]
fn newer_protocol_resolution_is_not_overridden() {
    let rs = replicas("newer", 2);
    rs[0].edit(|t| set_field(t, "status", "wip"), "u0", T0 + 10);
    rs[1].edit(|t| set_field(t, "status", "closed"), "u1", T0 + 20);
    rs[0].pull(&rs[1], false);
    rs[1].pull(&rs[0], false);
    // r0 runs a newer Runes.
    let newer = runes_core::merge::testing::as_protocol(2, || rs[0].resolve());
    assert_eq!(newer.resolutions.len(), 1);
    let msg = rs[0]
        .engine
        .change_shape(newer.resolutions[0].change)
        .unwrap()
        .info
        .message;
    assert_eq!(msg, "runes: resolve fields v2");
    // r1 (v1) gets it: it builds nothing over it and says why.
    rs[1].pull(&rs[0], false);
    let report = rs[1].resolve();
    assert!(report.resolutions.is_empty(), "{report:?}");
    assert_eq!(report.conflicts.len(), 1, "{report:?}");
    assert_eq!(
        report.conflicts[0].area,
        runes_core::merge::Area::NewerProtocol
    );
    assert!(report.conflicts[0].prompt.contains("protocol v2"));
    // Nor does it rebuild one it cannot verify.
    let err = runes_core::merge::rebuild(&rs[1].engine, newer.resolutions[0].change).unwrap_err();
    assert!(err.to_string().contains("protocol v2"), "{err}");
}

#[test]
fn duplicate_id_after_merge_is_listed() {
    let rs = replicas("dup", 2);
    rs[0].write(
        "rn/0bc/dup--from-a.md",
        &BASE.replace("rn-x", "rn-dup"),
        "u0",
        T0,
    );
    rs[1].write(
        "rn/0bc/dup--from-b.md",
        &BASE.replace("rn-x", "rn-dup"),
        "u1",
        T0,
    );
    let touched = rs[0].pull(&rs[1], false);
    let lock = rs[0].engine.lock_write().unwrap();
    let report = runes_core::merge::resolve(&rs[0].engine, &lock, &touched).unwrap();
    assert_eq!(
        report.duplicate_ids,
        [(
            "rn-dup".to_string(),
            vec![
                std::path::PathBuf::from("rn/0bc/dup--from-a.md"),
                std::path::PathBuf::from("rn/0bc/dup--from-b.md")
            ]
        )]
    );
    // Listed, not re-IDed: both files keep their content.
    assert!(rs[0].root.join("rn/0bc/dup--from-a.md").exists());
}

#[test]
fn runes_change_verifiable_by_rebuild() {
    use runes_core::merge::{rebuild, testing, verify};
    let rs = replicas("rebuild", 2);
    rs[0].write(
        "rn/1bc/y--other.md",
        &BASE.replace("rn-x", "rn-y"),
        "u0",
        T0,
    );
    rs[0].edit(
        |t| comment(&set_field(t, "status", "wip"), "c0"),
        "u0",
        T0 + 10,
    );
    rs[1].edit(
        |t| comment(&set_field(t, "status", "closed"), "c1"),
        "u1",
        T0 + 20,
    );
    rs[0].pull(&rs[1], false);
    let report = rs[0].resolve();
    assert_eq!(report.resolutions.len(), 2, "{report:?}");
    let mut kinds = std::collections::BTreeSet::new();
    for h in rs[0].log() {
        let info = rs[0].engine.change_shape(h).unwrap().info;
        if info.authors.len() == 1 && info.authors[0].name == "runes" {
            verify(&rs[0].engine, h).unwrap_or_else(|e| panic!("{}: {e}", info.message));
            kinds.insert(
                info.message
                    .split(' ')
                    .take(2)
                    .collect::<Vec<_>>()
                    .join(" "),
            );
        } else {
            assert!(
                rebuild(&rs[0].engine, h).is_err(),
                "a person's change rebuilt"
            );
        }
    }
    assert_eq!(kinds.len(), 4, "root, project, bucket, resolve: {kinds:?}");
    for r in &report.resolutions {
        let bad = testing::tamper(&rs[0].engine, r.change).unwrap();
        assert_ne!(bad, r.change);
        assert!(
            verify(&rs[0].engine, bad).is_err(),
            "tampered {:?} verified",
            r.kind
        );
    }
}

#[test]
fn resolve_keeps_an_unrecorded_draft() {
    let rs = replicas("draft", 2);
    rs[0].edit(|t| set_field(t, "status", "wip"), "u0", T0 + 10);
    rs[1].edit(|t| set_field(t, "status", "closed"), "u1", T0 + 20);
    rs[0].pull(&rs[1], false);
    // A person starts editing the conflicted file before resolve runs.
    let draft = rs[0]
        .read(PATH)
        .replace("Paragraph one.", "Paragraph one, being edited.");
    std::fs::write(rs[0].root.join(PATH), &draft).unwrap();
    let report = rs[0].resolve();
    assert_eq!(report.resolutions.len(), 1, "{report:?}");
    assert_eq!(report.drafts_kept, [std::path::PathBuf::from(PATH)]);
    assert_eq!(rs[0].read(PATH), draft, "the draft was overwritten");
    // The resolution is recorded all the same.
    assert!(!has_markers(&rs[0].recorded(PATH)));
}

#[test]
fn body_lines_shaped_like_fields_are_not_fields() {
    // A rune documenting the frontmatter format: its code block holds
    // field-shaped lines. Concurrent field edits must not pick them up.
    let rs = replicas("bodyfields", 2);
    rs[0].edit(
        |t| t.replace("Paragraph one.", "```kdl\ntask \"rn-z\" {\n  labels \"bogus\"\n  dep \"rn-bogus\"\n  status \"closed\"\n}\n```"),
        "u0",
        T0 + 5,
    );
    rs[1].pull(&rs[0], false);
    rs[0].edit(|t| set_labels(t, &["l1", "l2", "l3"]), "u0", T0 + 10);
    rs[1].edit(|t| set_field(t, "status", "wip"), "u1", T0 + 20);
    converge(&rs, 6);
    let text = assert_converged(&rs);
    assert!(
        fields(&text).starts_with(
            "  status \"wip\"|  assignee \"a\"|  labels \"l1\" \"l2\" \"l3\"|  dep \"rn-d1\""
        ),
        "{text}"
    );
    assert_eq!(text.matches("bogus").count(), 2, "{text}");
}

/// The WP0.5 spike's experiment D (rn-c3w interaction): a frontmatter line
/// deleted on one replica while others edit next to it. Every apply order
/// resolves to the same text, and each resolution applied on top of any
/// order, without resolving again, gives that text with no markers.
#[test]
fn frontmatter_delete_vs_edit_all_orders() {
    type Edit = fn(&str) -> String;
    let scenarios: Vec<(&str, [Edit; 3])> = vec![
        (
            "rm labels | edit assignee above | edit dep below",
            [
                |t| set_labels(t, &[]),
                |t| set_field(t, "assignee", "b"),
                |t| add_dep(&rm_dep(t, "rn-d1"), "rn-d2"),
            ],
        ),
        (
            "rm labels | rm dep below | edit status",
            [
                |t| set_labels(t, &[]),
                |t| rm_dep(t, "rn-d1"),
                |t| set_field(t, "status", "wip"),
            ],
        ),
        (
            "rm labels | edit labels | edit assignee",
            [
                |t| set_labels(t, &[]),
                |t| set_labels(t, &["l1", "l2", "l3"]),
                |t| set_field(t, "assignee", "c"),
            ],
        ),
        (
            "rm dep + add label | edit assignee | rm labels",
            [
                |t| set_labels(&rm_dep(t, "rn-d1"), &["l1", "l2", "l9"]),
                |t| set_field(t, "assignee", "q"),
                |t| set_labels(t, &[]),
            ],
        ),
        (
            "rm assignee | edit status | edit assignee",
            [
                |t| remove_field(t, "assignee"),
                |t| set_field(t, "status", "closed"),
                |t| set_field(t, "assignee", "z"),
            ],
        ),
    ];
    for (si, (name, edits)) in scenarios.into_iter().enumerate() {
        let rs = replicas(&format!("del{si}"), 3);
        let us: Vec<_> = edits
            .iter()
            .enumerate()
            .map(|(i, f)| rs[i].edit(f, &format!("u{i}"), T0 + 10 * i as i64))
            .collect();
        let base = rs[0].log()[..4].to_vec();
        let srcs = [&rs[0], &rs[1], &rs[2]];
        let deliver = |tag: &str, n: usize, p: &[usize]| {
            let r = Replica::new(&format!("del{si}-{tag}"), &format!("o{n}"));
            r.apply(&rs[0], &base);
            for &i in p {
                r.apply(srcs[i], &[us[i]]);
            }
            r
        };
        let mut texts = std::collections::BTreeSet::new();
        let mut resolutions = std::collections::BTreeSet::new();
        for (n, p) in perms(3).into_iter().enumerate() {
            let r = deliver("o", n, &p);
            for res in r.resolve().resolutions {
                resolutions.insert(res.change);
            }
            let t = r.recorded(PATH);
            assert!(!has_markers(&t), "{name} {p:?}:\n{t}");
            assert_eq!(r.checkout()[PATH], t.as_bytes(), "{name} {p:?}");
            texts.insert(t);
        }
        assert_eq!(texts.len(), 1, "{name}: {texts:#?}");
        assert!(resolutions.len() <= 1, "{name}: {resolutions:?}");
        let resolver = deliver("src", 9, &[0, 1, 2]);
        resolver.resolve();
        for h in &resolutions {
            for (n, p) in perms(3).into_iter().enumerate() {
                let r = deliver("x", n, &p);
                r.apply(&resolver, &[*h]);
                let t = r.recorded(PATH);
                assert!(texts.contains(&t), "{name} {p:?} + resolution:\n{t}");
                assert_eq!(r.checkout()[PATH], t.as_bytes());
            }
        }
    }
}

#[test]
fn field_edit_concurrent_with_a_resolution() {
    // r0 and r1 edit fields concurrently; r0 resolves. r2, not knowing
    // the resolution, edits status. Every replica converges.
    for (s0, a1, s2) in [
        ("wip", "c", "closed:done"),
        ("closed", "b", "wip"),
        ("wip", "x", "closed"),
    ] {
        let rs = replicas("fconcres", 3);
        rs[0].edit(|t| set_field(t, "status", s0), "u0", T0 + 10);
        rs[1].edit(|t| set_field(t, "assignee", a1), "u1", T0 + 20);
        rs[2].edit(|t| set_labels(t, &["l1", "l2", "l3"]), "u2", T0 + 25);
        rs[0].pull(&rs[1], false);
        rs[0].pull(&rs[2], false);
        rs[0].resolve();
        rs[2].edit(|t| set_field(t, "status", s2), "u2", T0 + 30);
        rs[1].pull(&rs[2], false);
        rs[1].resolve();
        converge(&rs, 6);
        let text = assert_converged(&rs);
        assert!(text.contains(&format!("  status \"{s2}\"\n")), "{text}");
    }
}

#[test]
fn field_edit_after_the_resolved_change_on_another_replica() {
    // Fuzz seed 0x5eed00c2. r0 changes assignee; r2 adds a dep, then sets
    // status; r0 pulls both and resolves (r2's later pair wins). r1 pulls
    // r2's two changes, sets status again (earlier clock, causally later),
    // and r0 pulls that.
    let rs = replicas("fafter", 3);
    rs[0].edit(|t| set_field(t, "assignee", "x"), "u0", T0 + 420);
    rs[2].edit(|t| add_dep(t, "rn-d3"), "u2", T0 + 1380);
    rs[0].pull(&rs[2], false);
    rs[0].resolve();
    rs[2].edit(|t| set_field(t, "status", "wip:review"), "u2", T0 + 1500);
    rs[0].edit(
        |t| t.replace("Paragraph three.", "r0 rewrote\nthis on two lines."),
        "u0",
        T0 + 660,
    );
    rs[0].pull(&rs[2], false);
    rs[0].resolve();
    rs[1].pull(&rs[2], false);
    rs[1].resolve();
    rs[1].edit(|t| set_field(t, "status", "todo"), "u1", T0 - 2700);
    rs[0].pull(&rs[1], false);
    rs[0].resolve();
    converge(&rs, 6);
    let text = assert_converged(&rs);
    assert!(text.contains("  status \"todo\"\n"), "{text}");
}

/// Review H1: a resolution never deletes a frontmatter line its parser
/// does not read (a KDL bare identifier here); the conflict escalates.
#[test]
fn field_resolution_escalates_unparsed_line() {
    let rs = replicas("unparsed", 2);
    rs[0].edit(
        |t| set_field(t, "status", "wip").replace("  dep ", "  priority high\n  dep "),
        "u0",
        T0 + 10,
    );
    rs[1].edit(|t| set_field(t, "status", "closed"), "u1", T0 + 20);
    rs[0].pull(&rs[1], false);
    let report = rs[0].resolve();
    let text = rs[0].read(PATH);
    assert!(text.contains("  priority high\n"), "{text}");
    assert!(
        report.conflicts.iter().any(|c| c.area == Area::Frontmatter),
        "{report:?}"
    );
    assert!(report.resolutions.is_empty(), "{report:?}");
}

/// Review H1 with C1's stickiness: after a field merge, a person records a
/// line the parser does not read; a later merge of an unrelated comment
/// keeps it, and reports no conflict (the field merge is settled).
#[test]
fn unparsed_line_recorded_after_a_field_merge_survives() {
    let rs = replicas("unparsed2", 2);
    rs[0].edit(|t| set_field(t, "status", "wip"), "u0", T0 + 10);
    rs[1].edit(|t| set_field(t, "assignee", "b"), "u1", T0 + 20);
    converge(&rs, 6);
    rs[0].edit(
        |t| t.replace("  dep ", "  priority high\n  dep "),
        "u0",
        T0 + 30,
    );
    rs[1].edit(|t| comment(t, "unrelated"), "u1", T0 + 40);
    converge(&rs, 6);
    let text = assert_converged(&rs);
    assert!(
        text.contains("  priority high\n") && text.contains("unrelated"),
        "{text}"
    );
    assert!(!has_markers(&text), "{text}");
    let report = rs[0].resolve();
    assert!(report.conflicts.is_empty(), "{report:?}");
}

fn set_kind(text: &str, kind: &str) -> String {
    let root = text.lines().nth(1).expect("a root line").to_string();
    let (_, rest) = root.split_once(' ').expect("kind and id");
    text.replacen(&root, &format!("{kind} {rest}"), 1)
}

/// Review M4: rn-52k makes `kind` last writer wins. Two concurrent kind
/// changes replace the root line on both sides; the later one wins, in
/// every order, with no conflict.
#[test]
fn concurrent_kind_changes_last_writer_wins() {
    let rs = replicas("kind-lww", 2);
    rs[0].edit(|t| set_kind(t, "doc"), "u0", T0 + 10);
    rs[1].edit(|t| set_kind(t, "decision"), "u1", T0 + 20);
    converge(&rs, 6);
    let text = assert_converged(&rs);
    assert!(text.starts_with("---\ndecision \"rn-x\" {\n"), "{text}");
    assert!(!has_markers(&text), "{text}");
    assert!(rs[0].resolve().conflicts.is_empty());
}

/// A kind change next to a concurrent status edit (adjacent lines) merges
/// both, whichever side Pijul draws first.
#[test]
fn kind_change_and_adjacent_status_edit_merge() {
    let rs = replicas("kind-status", 2);
    rs[0].edit(|t| set_kind(t, "doc"), "u0", T0 + 10);
    rs[1].edit(|t| set_field(t, "status", "wip"), "u1", T0 + 20);
    converge(&rs, 6);
    let text = assert_converged(&rs);
    assert!(text.starts_with("---\ndoc \"rn-x\" {\n"), "{text}");
    assert!(text.contains("  status \"wip\"\n"), "{text}");
    assert!(!has_markers(&text), "{text}");
}

/// rn-52k tier 3: a merged kind that makes the merged status's substate
/// invalid (built-in states; `impl` is not a `doc` substate) escalates.
#[test]
fn kind_change_making_the_substate_invalid_escalates() {
    let rs = replicas("kind-invalid", 2);
    rs[0].edit(|t| set_kind(t, "doc"), "u0", T0 + 20);
    rs[1].edit(
        |t| set_kind(t, "task").replace("  status \"todo\"", "  status \"wip:impl\""),
        "u1",
        T0 + 10,
    );
    // u1 rewrote the root line too (same kind): both sides set the root.
    rs[0].pull(&rs[1], false);
    let report = rs[0].resolve();
    let text = rs[0].read(PATH);
    assert!(
        report
            .conflicts
            .iter()
            .any(|c| c.area == Area::Frontmatter && c.reason.contains("impl")),
        "{report:?}\n{text}"
    );
}

/// Two alive root lines with different ids (a move against a kind change)
/// escalate: an id is never chosen by last writer wins.
#[test]
fn root_lines_with_different_ids_escalate() {
    let rs = replicas("root-ids", 2);
    rs[0].edit(
        |t| t.replacen("task \"rn-x\" {", "task \"other-x\" {", 1),
        "u0",
        T0 + 10,
    );
    rs[1].edit(|t| set_kind(t, "doc"), "u1", T0 + 20);
    rs[0].pull(&rs[1], false);
    let report = rs[0].resolve();
    assert!(
        report
            .conflicts
            .iter()
            .any(|c| c.area == Area::Frontmatter && c.reason.contains("id")),
        "{report:?}"
    );
    assert!(report.resolutions.is_empty(), "{report:?}");
}

/// Review M6: the protocol's byte rule for a field resolution's timestamp,
/// pinned: the latest change by a person touching the file (a later
/// comment counts), not only those touching the frontmatter.
#[test]
fn field_resolution_timestamp_is_the_latest_person_change_to_the_file() {
    let rs = replicas("fields-ts", 2);
    rs[0].edit(|t| set_field(t, "status", "wip"), "u0", T0 + 10);
    rs[1].edit(|t| set_field(t, "status", "closed"), "u1", T0 + 20);
    rs[1].edit(|t| comment(t, "later comment"), "u1", T0 + 99);
    rs[0].pull(&rs[1], false);
    let report = rs[0].resolve();
    let fields: Vec<_> = report
        .resolutions
        .iter()
        .filter(|r| r.kind == runes_core::merge::ResolutionKind::Fields)
        .collect();
    assert_eq!(fields.len(), 1, "{report:?}");
    let info = rs[0].engine.change_info(fields[0].change).unwrap();
    assert_eq!(info.timestamp, T0 + 99);
}

/// Review L1, pinned (not changed): `archived` and `deleted` are two single
/// values, each last writer wins. A delete (sets `deleted #true`) concurrent
/// with a later unarchive (`archived #false`) ends `deleted #true` and
/// `archived #false`: a deleted rune is hidden whatever `archived` says
/// (decision 158), so nothing shows it. Making the two one pair, like
/// status/assignee, would let the later unarchive undo the delete; that is
/// a protocol choice left to the user.
#[test]
fn tombstone_vs_later_unarchive_keeps_deleted() {
    let archived = |t: &str| t.replacen("\n}\n---", "\n  archived #true\n}\n---", 1);
    let rs = replicas("l1", 2);
    rs[0].edit(archived, "a", T0 + 1);
    rs[1].pull(&rs[0], false);
    rs[0].edit(
        |t| {
            t.replacen(
                "  archived #true\n",
                "  archived #true\n  deleted #true\n",
                1,
            )
        },
        "a",
        T0 + 10,
    );
    rs[1].edit(
        |t| t.replacen("  archived #true\n", "  archived #false\n", 1),
        "b",
        T0 + 20,
    );
    converge(&rs, 6);
    let text = assert_converged(&rs);
    let f = fields(&text);
    assert!(f.contains("deleted #true"), "{text}");
    assert!(f.contains("archived #false"), "{text}");
}

#[test]
fn stale_side_order_after_editing_a_side_records_no_marker_line() {
    for side in 0..2 {
        let rs = replicas(&format!("stale{side}"), 2);
        rs[0].edit(|t| t.replace("# Rune x", "# Title by r0"), "u0", T0 + 10);
        rs[1].edit(|t| t.replace("# Rune x", "# Title by r1"), "u1", T0 + 20);
        rs[0].pull(&rs[1], false);
        let drawn = rs[0].read(PATH);
        assert!(has_markers(&drawn), "{drawn}");
        let first = drawn
            .lines()
            .filter(|l| l.starts_with("# Title by"))
            .nth(side)
            .unwrap()
            .to_string();
        let edited = drawn.replacen(&first, &format!("{first} edited"), 1);
        rs[0].write(PATH, &edited, "u0", T0 + 30).unwrap();
        rs[0]
            .write(PATH, &comment(&edited, "after the edit"), "u0", T0 + 40)
            .unwrap();
        let recorded = rs[0].recorded(PATH);
        for want in [">>>>>>>", "=======", "<<<<<<<"] {
            assert_eq!(
                recorded.lines().filter(|l| l.starts_with(want)).count(),
                1,
                "side {side}: {want} drawn once:\n{recorded}"
            );
        }
        assert!(recorded.contains(&format!("{first} edited")), "{recorded}");
        assert!(recorded.contains("after the edit"), "{recorded}");
        for h in rs[0].log() {
            let text = testing::change_text(&rs[0].engine, h).unwrap();
            assert!(
                !text.lines().any(|l| ["+ >>>>>>>", "+ =======", "+ <<<<<<<"]
                    .iter()
                    .any(|p| l.starts_with(p))),
                "side {side}: a marker line recorded as text:\n{text}"
            );
        }
    }
}
