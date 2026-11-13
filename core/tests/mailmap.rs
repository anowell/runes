//! The `.mailmap` resolver (docs/merge-protocol.md, "The mailmap"; e2e
//! finding H1): concurrent first names merge as a set of sorted lines, the
//! resolution is the same change whatever the apply order, resolving at
//! every step or once gives the same bytes, and a peer can rebuild it.

mod support_merge;
use runes_core::engine::store_paths::bookkeeping_entry;
use runes_core::engine::{set_test_clock, Author, ChangeHash, ChangeMeta};
use runes_core::merge::{self, verify, ResolutionKind};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use support_merge::*;

const MAILMAP: &str = ".mailmap";

/// `k` replicas sharing the empty `.mailmap` (its fixed creating change).
fn mailmap_replicas(tag: &str, k: usize) -> Vec<Replica> {
    let rs: Vec<Replica> = (0..k)
        .map(|i| Replica::new(tag, &format!("r{i}")))
        .collect();
    let (msg, secs) = bookkeeping_entry(MAILMAP, 2026).unwrap();
    let mut created = BTreeSet::new();
    for r in &rs {
        let lock = r.engine.lock_write().unwrap();
        created.insert(
            r.engine
                .ensure_file(&lock, Path::new(MAILMAP), &msg, secs)
                .unwrap(),
        );
    }
    assert_eq!(created.len(), 1, "one creating change everywhere");
    rs
}

/// Append `line` to the replica's mailmap and record it as `who` at `secs`.
fn add_line(r: &Replica, line: &str, who: &str, secs: i64) -> ChangeHash {
    let full = r.root.join(MAILMAP);
    let mut text = std::fs::read_to_string(&full).unwrap();
    text.push_str(line);
    text.push('\n');
    std::fs::write(&full, text).unwrap();
    let lock = r.engine.lock_write().unwrap();
    set_test_clock(Some(secs));
    let h = r
        .engine
        .record(
            &lock,
            &[PathBuf::from(MAILMAP)],
            &ChangeMeta::new(format!("{who} name"), Author::new(who, format!("{who}@x"))),
        )
        .unwrap()
        .unwrap();
    set_test_clock(None);
    h
}

fn resolve(r: &Replica) -> merge::Report {
    let lock = r.engine.lock_write().unwrap();
    merge::resolve(&r.engine, &lock, &[PathBuf::from(MAILMAP)]).unwrap()
}

/// Pull all pairs, resolving after each pull, until nothing moves.
fn converge_mailmap(rs: &[Replica]) {
    for _ in 0..8 {
        let mut moved = 0;
        for a in 0..rs.len() {
            for b in 0..rs.len() {
                if a != b {
                    let touched = rs[a].pull(&rs[b], (a + b) % 2 == 0);
                    if !touched.is_empty() {
                        resolve(&rs[a]);
                    }
                    moved += touched.len();
                }
            }
        }
        if moved == 0 {
            return;
        }
    }
    panic!("not converged");
}

fn bytes(r: &Replica) -> String {
    r.read(MAILMAP)
}

#[test]
fn three_first_names_resolve_to_one_change_in_every_order() {
    let rs = mailmap_replicas("mm-orders", 3);
    let lines = ["Cy C <c@x.org>", "Ana A <a@x.org>", "Bo B <b@x.org>"];
    let us: Vec<ChangeHash> = rs
        .iter()
        .zip(lines)
        .enumerate()
        .map(|(i, (r, l))| add_line(r, l, &format!("u{i}"), T0 + i as i64))
        .collect();
    let want = "Ana A <a@x.org>\nBo B <b@x.org>\nCy C <c@x.org>\n";
    let mut hashes = BTreeSet::new();
    let mut lazy = Vec::new();
    for (n, p) in perms(3).into_iter().enumerate() {
        let r = mailmap_replicas(&format!("mm-lazy{n}"), 1).pop().unwrap();
        for &i in &p {
            r.apply(&rs[i], &[us[i]]);
        }
        let rep = resolve(&r);
        assert_eq!(rep.resolutions.len(), 1, "{p:?}: {rep:?}");
        assert_eq!(rep.resolutions[0].kind, ResolutionKind::Mailmap);
        assert!(rep.conflicts.is_empty(), "{rep:?}");
        hashes.insert(rep.resolutions[0].change);
        verify(&r.engine, rep.resolutions[0].change).unwrap();
        assert_eq!(bytes(&r), want);
        assert!(resolve(&r).is_quiet(), "a second resolve builds nothing");
        lazy.push(r);
    }
    assert_eq!(hashes.len(), 1, "{hashes:?}");
    // Eager: resolve after every pull, between the original replicas.
    converge_mailmap(&rs);
    for r in &rs {
        assert_eq!(bytes(r), want, "{}", r.name);
        assert_eq!(r.checkout(), rs[0].checkout());
        assert!(resolve(r).is_quiet());
    }
}

#[test]
fn same_line_twice_is_kept_once() {
    let rs = mailmap_replicas("mm-same", 2);
    add_line(&rs[0], "Ana A <a@x.org>", "a", T0);
    add_line(&rs[1], "Ana A <a@x.org>", "a", T0 + 5);
    converge_mailmap(&rs);
    for r in &rs {
        assert_eq!(bytes(r), "Ana A <a@x.org>\n");
    }
}

/// Decided (e2e H1): one email given two names concurrently keeps the line
/// of the later person change by the ladder (timestamp, then lower hash).
#[test]
fn one_email_two_names_later_change_wins_in_every_order() {
    for (t0, t1, want) in [
        (T0, T0 + 10, "Ana Ruiz <a@x.org>\n"),
        (T0 + 10, T0, "Ana A <a@x.org>\n"),
    ] {
        let rs = mailmap_replicas("mm-names", 2);
        let a = add_line(&rs[0], "Ana A <a@x.org>", "a", t0);
        let b = add_line(&rs[1], "Ana Ruiz <a@x.org>", "a", t1);
        for (p, srcs) in [([a, b], [&rs[0], &rs[1]]), ([b, a], [&rs[1], &rs[0]])] {
            let r = mailmap_replicas("mm-names-o", 1).pop().unwrap();
            r.apply(srcs[0], &[p[0]]);
            r.apply(srcs[1], &[p[1]]);
            let rep = resolve(&r);
            assert!(rep.conflicts.is_empty(), "{rep:?}");
            assert_eq!(bytes(&r), want);
        }
        converge_mailmap(&rs);
        for r in &rs {
            assert_eq!(bytes(r), want);
        }
    }
}

/// e2e H1: a conflict in a file that is not a rune is never described as a
/// rune, and names the project-wide commit.
#[test]
fn a_non_rune_conflict_prompt_names_the_file() {
    let rs = replicas("mm-kinds", 2);
    let path = ".kinds/task.md";
    rs[0].write(path, "# Template\n\nline\n", "u0", T0);
    rs[1].pull(&rs[0], false);
    rs[0].write(path, "# Template\n\nmine\n", "u0", T0 + 10);
    rs[1].write(path, "# Template\n\nyours\n", "u1", T0 + 20);
    rs[0].pull(&rs[1], false);
    let lock = rs[0].engine.lock_write().unwrap();
    let rep = merge::resolve(&rs[0].engine, &lock, &[PathBuf::from(path)]).unwrap();
    assert_eq!(rep.conflicts.len(), 1, "{rep:?}");
    let c = &rep.conflicts[0];
    assert!(
        c.prompt
            .starts_with("File .kinds/task.md has 1 conflict(s). It is not a rune"),
        "{}",
        c.prompt
    );
    assert!(!c.prompt.contains("Rune "), "{}", c.prompt);
    assert!(!c.prompt.contains("comment on the rune"), "{}", c.prompt);
    assert!(
        c.prompt.contains("`runes commit --store <store>`"),
        "{}",
        c.prompt
    );
}

/// The canonical replay (docs/merge-protocol.md): five first names, every
/// apply order of the five changes builds the same resolution, which every
/// replica verifies; a replica that receives it before resolving builds
/// nothing, and syncing both ways then moves no change.
#[test]
fn five_names_one_resolution_in_all_120_orders() {
    let rs = mailmap_replicas("mm-c5", 5);
    let lines = [
        "Eve E <e@x.org>",
        "Ana A <a@x.org>",
        "Cy C <c@x.org>",
        "Bo B <b@x.org>",
        "Di D <d@x.org>",
    ];
    // Two equal timestamps: the order breaks the tie by hash.
    let ts = [T0 + 3, T0 + 1, T0 + 3, T0 + 2, T0];
    let us: Vec<ChangeHash> = rs
        .iter()
        .zip(lines)
        .enumerate()
        .map(|(i, (r, l))| add_line(r, l, &format!("u{i}"), ts[i]))
        .collect();
    let mut built: Option<(ChangeHash, String)> = None;
    let mut first: Option<Replica> = None;
    for (n, p) in perms(5).into_iter().enumerate() {
        let r = mailmap_replicas(&format!("mm-c5-{n}"), 1).pop().unwrap();
        for &i in &p {
            r.apply(&rs[i], &[us[i]]);
        }
        let rep = resolve(&r);
        assert_eq!(rep.resolutions.len(), 1, "{p:?}: {rep:?}");
        let h = rep.resolutions[0].change;
        verify(&r.engine, h).unwrap();
        match &built {
            Some((b, text)) => {
                assert_eq!(*b, h, "{p:?}");
                assert_eq!(&bytes(&r), text, "{p:?}");
            }
            None => built = Some((h, bytes(&r))),
        }
        if first.is_none() {
            first = Some(r);
        }
    }
    let (h, _) = built.unwrap();
    let first = first.unwrap();
    let receiver = mailmap_replicas("mm-c5-recv", 1).pop().unwrap();
    for i in (0..5).rev() {
        receiver.apply(&rs[i], &[us[i]]);
    }
    receiver.apply(&first, &[h]);
    verify(&receiver.engine, h).unwrap();
    assert!(resolve(&receiver).resolutions.is_empty());
    assert_eq!(receiver.checkout(), first.checkout());
    for (a, b) in [(&receiver, &first), (&first, &receiver)] {
        let before = a.log().len();
        a.pull(b, false);
        assert_eq!(a.log().len(), before, "a second sync moved changes");
    }
}
