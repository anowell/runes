//! Resolutions are built on the canonical replay (merge protocol v1,
//! `docs/merge-protocol.md`, "The canonical replay"): the bytes of every
//! resolution depend only on the set of changes a replica holds, never on
//! the order it applied them. For small sets of concurrent changes, every
//! apply order (all of them up to five changes, seeded random ones beyond)
//! builds the same resolutions, every replica verifies them, and a replica
//! that receives a resolution built elsewhere builds nothing more.

mod support_merge;
use runes_core::engine::ChangeHash;
use runes_core::merge::{self, Report};
use std::collections::BTreeSet;
use std::path::PathBuf;
use support_merge::*;

/// What a replica ended with after applying the changes in one order and
/// resolving once.
struct Outcome {
    replica: Replica,
    resolutions: Vec<ChangeHash>,
    text: String,
}

fn resolve_paths(r: &Replica, paths: &[&str]) -> Report {
    let lock = r.engine.lock_write().unwrap();
    let paths: Vec<PathBuf> = paths.iter().map(PathBuf::from).collect();
    merge::resolve(&r.engine, &lock, &paths).unwrap()
}

/// For each order of `concurrent` (indices into it): a fresh replica takes
/// the rest of `hub`'s log, then `concurrent` in that order, and resolves
/// `paths` once. Every order must build the same resolutions (same hashes,
/// same order), give the same bytes and graph, verify every resolution, and
/// leave nothing to do on a second resolve. Then a replica that receives the
/// first order's resolutions before resolving builds nothing, and a sync
/// both ways moves no change (no resolution ping-pong).
fn every_order_builds_one_resolution(
    tag: &str,
    hub: &Replica,
    concurrent: &[ChangeHash],
    orders: &[Vec<usize>],
    paths: &[&str],
) -> Vec<ChangeHash> {
    let set: BTreeSet<ChangeHash> = concurrent.iter().copied().collect();
    let base: Vec<ChangeHash> = hub.log().into_iter().filter(|h| !set.contains(h)).collect();
    let fresh = |name: &str, order: &[usize]| {
        let r = Replica::new(tag, name);
        r.apply(hub, &base);
        for &i in order {
            r.apply(hub, &[concurrent[i]]);
        }
        r
    };
    let mut outcomes: Vec<Outcome> = Vec::new();
    for (n, order) in orders.iter().enumerate() {
        let r = fresh(&format!("o{n}"), order);
        let rep = resolve_paths(&r, paths);
        let resolutions: Vec<ChangeHash> = rep.resolutions.iter().map(|x| x.change).collect();
        for h in &resolutions {
            merge::verify(&r.engine, *h).unwrap_or_else(|e| panic!("{tag} {order:?}: {e}"));
        }
        assert!(
            resolve_paths(&r, paths).resolutions.is_empty(),
            "{tag} {order:?}: a second resolve builds more"
        );
        let text = paths.iter().map(|p| r.recorded(p)).collect::<String>();
        if let Some(first) = outcomes.first() {
            assert_eq!(
                resolutions, first.resolutions,
                "{tag}: order {order:?} built other resolutions than {:?}",
                orders[0]
            );
            assert_eq!(text, first.text, "{tag}: order {order:?} other bytes");
            assert_eq!(r.checkout(), first.replica.checkout(), "{tag} {order:?}");
        }
        outcomes.push(Outcome {
            replica: r,
            resolutions,
            text,
        });
    }
    let first = &outcomes[0];
    // Every resolution verifies on every replica (they all hold the same
    // changes now).
    for o in &outcomes {
        for h in &first.resolutions {
            assert_eq!(merge::rebuild(&o.replica.engine, *h).unwrap(), *h, "{tag}");
        }
    }
    // A replica that receives the resolutions before resolving (in the
    // reverse of the last order) builds nothing and ends with the same
    // graph; syncing both ways then moves nothing.
    let last = orders.last().unwrap();
    let rev: Vec<usize> = last.iter().rev().copied().collect();
    let receiver = fresh("receiver", &rev);
    receiver.apply(&first.replica, &first.resolutions);
    let rep = resolve_paths(&receiver, paths);
    assert!(rep.resolutions.is_empty(), "{tag}: receiver built {rep:?}");
    assert_eq!(receiver.checkout(), first.replica.checkout(), "{tag}");
    assert_eq!(receiver.state(), first.replica.state(), "{tag}");
    for (a, b) in [(&receiver, &first.replica), (&first.replica, &receiver)] {
        let before = a.log().len();
        a.pull(b, false);
        assert_eq!(a.log().len(), before, "{tag}: a second sync moved changes");
        assert!(resolve_paths(a, paths).resolutions.is_empty(), "{tag}");
    }
    first.resolutions.clone()
}

/// One person's edit of the rune's text, and its timestamp.
type EditFn = dyn Fn(&str) -> String;

/// A small deterministic generator (xorshift) for seeded orders.
fn seeded_orders(n: usize, count: usize, seed: u64) -> Vec<Vec<usize>> {
    let mut x = seed | 1;
    let mut next = move || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    (0..count)
        .map(|_| {
            let mut v: Vec<usize> = (0..n).collect();
            for i in (1..n).rev() {
                v.swap(i, (next() % (i as u64 + 1)) as usize);
            }
            v
        })
        .collect()
}

/// `edits[i]` made on replica i from the common base; the hub pulls them
/// all (no resolve) and returns with their hashes.
fn concurrent_edits(tag: &str, edits: &[(&EditFn, i64)]) -> (Replica, Vec<ChangeHash>) {
    let rs = replicas(tag, edits.len() + 1);
    let hub = &rs[0];
    let mut hs = Vec::new();
    for (i, (f, secs)) in edits.iter().enumerate() {
        hs.push(rs[i + 1].edit(|t| f(t), &format!("u{i}"), *secs));
    }
    for r in &rs[1..] {
        hub.pull(r, false);
    }
    let mut rs = rs;
    (rs.swap_remove(0), hs)
}

#[test]
fn comment_order_resolution_is_the_same_in_every_order_of_five() {
    let cs: Vec<String> = (0..5).map(|i| format!("comment {i}")).collect();
    let edits: Vec<Box<EditFn>> = cs
        .iter()
        .map(|c| {
            let c = c.clone();
            Box::new(move |t: &str| comment(t, &c)) as Box<EditFn>
        })
        .collect();
    // Two equal timestamps: the ladder breaks the tie by hash.
    let ts = [T0 + 10, T0 + 30, T0 + 20, T0 + 20, T0 + 5];
    let refs: Vec<(&EditFn, i64)> = edits.iter().zip(ts).map(|(f, t)| (&**f, t)).collect();
    let (hub, hs) = concurrent_edits("canon-c5", &refs);
    let built = every_order_builds_one_resolution("canon-c5", &hub, &hs, &perms(5), &[PATH]);
    assert!(!built.is_empty());
}

#[test]
fn field_and_kind_resolution_is_the_same_in_every_order_of_five() {
    let edits: [(&EditFn, i64); 5] = [
        (&|t| set_field(t, "status", "wip"), T0 + 10),
        (&|t| set_field(t, "assignee", "b"), T0 + 20),
        (&|t| set_labels(t, &["l2", "l3"]), T0 + 15),
        (&|t| add_dep(t, "rn-d2"), T0 + 20),
        (&|t| t.replacen("task \"rn-x\"", "bug \"rn-x\"", 1), T0 + 12),
    ];
    let (hub, hs) = concurrent_edits("canon-f5", &edits);
    let built = every_order_builds_one_resolution("canon-f5", &hub, &hs, &perms(5), &[PATH]);
    assert!(!built.is_empty());
}

#[test]
fn mixed_resolutions_are_the_same_in_seeded_orders_of_seven() {
    let edits: [(&EditFn, i64); 7] = [
        (&|t| comment(t, "c0"), T0 + 1),
        (&|t| set_field(t, "status", "closed"), T0 + 2),
        (&|t| comment(t, "c2"), T0 + 2),
        (&|t| set_labels(t, &["l1", "l9"]), T0 + 4),
        (&|t| set_field(t, "assignee", "q"), T0 + 5),
        (&|t| comment(t, "c5"), T0 + 6),
        (&|t| rm_dep(t, "rn-d1"), T0 + 7),
    ];
    let (hub, hs) = concurrent_edits("canon-m7", &edits);
    let orders = seeded_orders(7, 24, 0x005e_edc6);
    every_order_builds_one_resolution("canon-m7", &hub, &hs, &orders, &[PATH]);
}

#[test]
fn resolution_on_top_of_an_earlier_resolution_is_the_same_in_every_order() {
    // An earlier comment and field resolution is in everyone's history.
    let rs = replicas("canon-top", 6);
    rs[1].edit(|t| comment(t, "early a"), "a", T0 + 1);
    rs[2].edit(|t| comment(t, "early b"), "b", T0 + 2);
    rs[1].edit(|t| set_field(t, "status", "wip"), "a", T0 + 3);
    rs[2].edit(|t| set_field(t, "assignee", "b"), "b", T0 + 4);
    rs[0].pull(&rs[1], false);
    rs[0].pull(&rs[2], false);
    let early = rs[0].resolve();
    assert!(early.resolutions.len() >= 2, "{early:?}");
    for r in &rs[3..] {
        r.pull(&rs[0], false);
    }
    rs[1].pull(&rs[0], false);
    let hs = vec![
        rs[1].edit(|t| comment(t, "late 1"), "a", T0 + 10),
        rs[3].edit(|t| comment(t, "late 3"), "c", T0 + 10),
        rs[4].edit(|t| set_field(t, "status", "closed"), "d", T0 + 11),
        rs[5].edit(|t| set_labels(t, &["l1", "l7"]), "e", T0 + 9),
    ];
    for i in [1, 3, 4, 5] {
        rs[0].pull(&rs[i], false);
    }
    every_order_builds_one_resolution("canon-top", &rs[0], &hs, &perms(4), &[PATH]);
}

#[test]
fn resolution_after_a_person_prose_resolution_is_the_same_in_every_order() {
    // rn-c3w case 6's shape: a person resolves a prose conflict, then
    // concurrent comments and fields arrive.
    let rs = replicas("canon-prose", 6);
    rs[1].edit(
        |t| t.replace("Paragraph two.", "Paragraph two, by a."),
        "a",
        T0 + 1,
    );
    rs[2].edit(|t| t.replace("Paragraph two.\n\n", ""), "b", T0 + 2);
    rs[0].pull(&rs[1], false);
    rs[0].pull(&rs[2], true);
    rs[0].resolve();
    let text = rs[0].read(PATH);
    assert!(has_markers(&text), "{text}");
    let fixed: String = text
        .lines()
        .filter(|l| {
            !(l.starts_with(">>>>>>>") || l.starts_with("=======") || l.starts_with("<<<<<<<"))
        })
        .map(|l| format!("{l}\n"))
        .collect();
    rs[0].write(PATH, &fixed, "p", T0 + 3).unwrap();
    for r in &rs[1..] {
        r.pull(&rs[0], false);
    }
    let hs = vec![
        rs[1].edit(|t| comment(t, "after 1"), "a", T0 + 10),
        rs[2].edit(|t| comment(t, "after 2"), "b", T0 + 12),
        rs[3].edit(|t| set_field(t, "status", "wip"), "c", T0 + 11),
        rs[4].edit(|t| set_field(t, "assignee", "d"), "d", T0 + 13),
        rs[5].edit(|t| comment(t, "after 5"), "e", T0 + 12),
    ];
    for i in 1..6 {
        rs[0].pull(&rs[i], false);
    }
    every_order_builds_one_resolution("canon-prose", &rs[0], &hs, &perms(5), &[PATH]);
}
