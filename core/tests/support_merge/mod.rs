//! Replicas of one store for merge tests: real engine stores in temporary
//! directories, a rune-shaped file, edits with chosen timestamps and
//! authors, and pulls in chosen orders.

#![allow(dead_code)]

use runes_core::engine::{set_test_clock, Author, ChangeHash, ChangeMeta, Engine, StoreId};
use runes_core::layout;
use runes_core::merge::{self, testing, Report};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

pub const PATH: &str = "rn/0bc/x--rune.md";
/// 2026-09-21 (`T0` of the WP0.5 spike).
pub const T0: i64 = 1_790_000_000;

pub const BASE: &str = "---\ntask \"rn-x\" {\n  status \"todo\"\n  assignee \"a\"\n  labels \"l1\" \"l2\"\n  dep \"rn-d1\"\n}\n---\n\n# Rune x\n\n## Description\n\nParagraph one.\n\nParagraph two.\n\nParagraph three.\n\n## Comments\n\nfirst comment\n";

pub fn store_id() -> StoreId {
    StoreId::new(*b"runes-merge-tests-store-id-0001!", 2026)
}

pub struct Replica {
    pub name: String,
    pub root: PathBuf,
    pub engine: Engine,
}

impl Replica {
    pub fn new(tag: &str, name: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "runes-merge-{tag}-{}-{}-{name}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let engine = Engine::init_with_id(&root, &store_id()).unwrap();
        Self {
            name: name.to_string(),
            root,
            engine,
        }
    }

    pub fn read(&self, path: &str) -> String {
        std::fs::read_to_string(self.root.join(path)).unwrap()
    }

    pub fn recorded(&self, path: &str) -> String {
        self.engine.recorded_text(Path::new(path)).unwrap().unwrap()
    }

    /// Write `text` at `path` and record it as `who` at `secs`.
    pub fn write(&self, path: &str, text: &str, who: &str, secs: i64) -> Option<ChangeHash> {
        let lock = self.engine.lock_write().unwrap();
        let full = self.root.join(path);
        std::fs::create_dir_all(full.parent().unwrap()).unwrap();
        std::fs::write(&full, text).unwrap();
        layout::prepare(&self.engine, &lock, Path::new(path)).unwrap();
        set_test_clock(Some(secs));
        let h = self
            .engine
            .record(
                &lock,
                &[PathBuf::from(path)],
                &ChangeMeta::new(format!("{who} edit"), Author::new(who, format!("{who}@x"))),
            )
            .unwrap();
        set_test_clock(None);
        h
    }

    /// Edit the file on disk with `f` and record it.
    pub fn edit(&self, f: impl Fn(&str) -> String, who: &str, secs: i64) -> ChangeHash {
        let text = f(&self.read(PATH));
        self.write(PATH, &text, who, secs)
            .expect("the edit changed something")
    }

    /// Pull everything `from` has, in `from`'s order, or reversed.
    pub fn pull(&self, from: &Replica, reversed: bool) -> Vec<PathBuf> {
        let lock = self.engine.lock_write().unwrap();
        testing::pull(&self.engine, &lock, &from.engine, &mut |v| {
            if reversed {
                v.reverse()
            }
        })
        .unwrap()
    }

    pub fn apply(&self, from: &Replica, hashes: &[ChangeHash]) -> Vec<PathBuf> {
        let lock = self.engine.lock_write().unwrap();
        testing::apply(&self.engine, &lock, &from.engine, hashes).unwrap()
    }

    pub fn resolve(&self) -> Report {
        let lock = self.engine.lock_write().unwrap();
        merge::resolve(&self.engine, &lock, &[PathBuf::from(PATH)]).unwrap()
    }

    pub fn log(&self) -> Vec<ChangeHash> {
        testing::log(&self.engine).unwrap()
    }

    pub fn state(&self) -> String {
        self.engine.channel_position().unwrap().state
    }

    pub fn checkout(&self) -> std::collections::BTreeMap<String, Vec<u8>> {
        self.engine.checkout().unwrap()
    }
}

impl Drop for Replica {
    fn drop(&mut self) {
        // `RUNES_FUZZ_KEEP=1` keeps every replica, to inspect a failure.
        if !std::thread::panicking() && std::env::var_os("RUNES_FUZZ_KEEP").is_none() {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }
}

/// `k` replicas holding the base rune.
pub fn replicas(tag: &str, k: usize) -> Vec<Replica> {
    let rs: Vec<Replica> = (0..k)
        .map(|i| Replica::new(tag, &format!("r{i}")))
        .collect();
    rs[0].write(PATH, BASE, "origin", T0 - 86_400).unwrap();
    for r in &rs[1..] {
        r.pull(&rs[0], false);
    }
    rs
}

pub fn has_markers(t: &str) -> bool {
    t.lines().any(|l| {
        l.starts_with(">>>>>>> ")
            || l.starts_with("<<<<<<< ")
            || l.starts_with("======= ")
            || l == ">>>>>>>"
            || l == "<<<<<<<"
    })
}

/// The frontmatter field lines.
pub fn fields(text: &str) -> String {
    let fm = text.split("---\n").nth(1).unwrap_or("");
    fm.lines()
        .filter(|l| l.starts_with("  "))
        .collect::<Vec<_>>()
        .join("|")
}

fn set_field_all(text: &str, k: &str, v: &str) -> String {
    let mut out = String::new();
    let mut done = false;
    for l in text.split_inclusive('\n') {
        if !done && l.starts_with(&format!("  {k} ")) {
            out.push_str(&format!("  {k} \"{v}\"\n"));
            done = true;
        } else {
            out.push_str(l);
        }
    }
    if !done {
        out = out.replacen("\n}\n", &format!("\n  {k} \"{v}\"\n}}\n"), 1);
    }
    out
}

fn remove_field_all(text: &str, k: &str) -> String {
    text.split_inclusive('\n')
        .filter(|l| !l.starts_with(&format!("  {k} ")))
        .collect()
}

pub fn labels_of(text: &str) -> Vec<String> {
    text.lines()
        .find(|l| l.starts_with("  labels "))
        .map(|l| l.split('"').skip(1).step_by(2).map(String::from).collect())
        .unwrap_or_default()
}

fn set_labels_all(text: &str, labels: &[&str]) -> String {
    let line = if labels.is_empty() {
        String::new()
    } else {
        format!(
            "  labels {}\n",
            labels
                .iter()
                .map(|l| format!("\"{l}\""))
                .collect::<Vec<_>>()
                .join(" ")
        )
    };
    let mut out = String::new();
    let mut done = false;
    for l in text.split_inclusive('\n') {
        if l.starts_with("  labels ") {
            out.push_str(&line);
            done = true;
        } else {
            out.push_str(l);
            if !done && l.starts_with("  assignee ") && !text.contains("  labels ") {
                out.push_str(&line);
                done = true;
            }
        }
    }
    out
}

fn add_dep_all(text: &str, d: &str) -> String {
    text.replacen("\n}\n", &format!("\n  dep \"{d}\"\n}}\n"), 1)
}

fn rm_dep_all(text: &str, d: &str) -> String {
    text.split_inclusive('\n')
        .filter(|l| *l != format!("  dep \"{d}\"\n"))
        .collect()
}

/// Append a comment the way `runes comment` does.
pub fn comment(text: &str, c: &str) -> String {
    format!("{}\n\n---\n\n{c}\n", text.trim_end_matches('\n'))
}

/// Every permutation of `0..n`.
pub fn perms(n: usize) -> Vec<Vec<usize>> {
    if n == 0 {
        return vec![vec![]];
    }
    let mut out = Vec::new();
    for p in perms(n - 1) {
        for i in 0..=p.len() {
            let mut q = p.clone();
            q.insert(i, n - 1);
            out.push(q);
        }
    }
    out
}

/// Pull all pairs, resolving after each pull, until a pass moves nothing.
pub fn converge(rs: &[Replica], max: usize) -> usize {
    for round in 1..=max {
        let mut moved = 0;
        for a in 0..rs.len() {
            for b in 0..rs.len() {
                if a != b {
                    let touched = rs[a].pull(&rs[b], (a + b + round) % 2 == 0);
                    if !touched.is_empty() {
                        rs[a].resolve();
                    }
                    moved += touched.len();
                }
            }
        }
        if moved == 0 {
            // A pull that only brought changes touching nothing still moves.
            let logs: std::collections::BTreeSet<Vec<String>> = rs
                .iter()
                .map(|r| {
                    let mut v: Vec<String> = r.log().iter().map(|h| h.to_string()).collect();
                    v.sort();
                    v
                })
                .collect();
            if logs.len() == 1 {
                return round;
            }
        }
    }
    panic!("not converged after {max} passes");
}

/// Same changes, same state, same bytes, no markers, nothing left to resolve.
pub fn assert_converged(rs: &[Replica]) -> String {
    let states: std::collections::BTreeSet<String> = rs.iter().map(|r| r.state()).collect();
    let texts: Vec<String> = rs.iter().map(|r| r.recorded(PATH)).collect();
    for (r, t) in rs.iter().zip(&texts) {
        assert_eq!(
            t, &texts[0],
            "{} differs from {}:\n{t}\n---\n{}",
            r.name, rs[0].name, texts[0]
        );
    }
    assert_eq!(states.len(), 1, "states differ");
    assert!(!has_markers(&texts[0]), "markers:\n{}", texts[0]);
    for r in rs {
        assert_eq!(r.checkout(), rs[0].checkout());
        let report = r.resolve();
        assert!(
            report.resolutions.is_empty(),
            "{} still resolves: {report:?}",
            r.name
        );
    }
    texts[0].clone()
}

/// Apply `f` to the frontmatter only (through the closing `}` line).
fn in_fm(text: &str, f: impl Fn(&str) -> String) -> String {
    match text.find("\n}\n---\n") {
        Some(i) => f(&text[..i + 3]) + &text[i + 3..],
        None => f(text),
    }
}

pub fn set_field(text: &str, k: &str, v: &str) -> String {
    in_fm(text, |t| set_field_all(t, k, v))
}

pub fn remove_field(text: &str, k: &str) -> String {
    in_fm(text, |t| remove_field_all(t, k))
}

pub fn set_labels(text: &str, labels: &[&str]) -> String {
    in_fm(text, |t| set_labels_all(t, labels))
}

pub fn add_dep(text: &str, d: &str) -> String {
    in_fm(text, |t| add_dep_all(t, d))
}

pub fn rm_dep(text: &str, d: &str) -> String {
    in_fm(text, |t| rm_dep_all(t, d))
}

/// `text` with every conflict's sides sorted, at every nesting level, and
/// the conflict numbers dropped from the marker lines: Pijul renders sides
/// in local apply order and numbers conflicts as it meets them, which
/// differs between replicas.
pub fn canonical(text: &str) -> String {
    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    let mut i = 0;
    let mut out = canonical_seq(&lines, &mut i);
    // Unbalanced closing markers: keep the rest as it is.
    out.extend(lines[i..].iter().copied());
    out
}

/// The marker line without its conflict number: `[<change> <message>]`.
fn side_label(l: &str) -> String {
    l.find(" [")
        .map_or(String::new(), |j| l[j + 1..].to_string())
}

fn canonical_seq(lines: &[&str], i: &mut usize) -> String {
    let mut out = String::new();
    while *i < lines.len() {
        let l = lines[*i];
        if l.starts_with("=======") || l.starts_with("<<<<<<<") {
            break;
        }
        *i += 1;
        if !l.starts_with(">>>>>>>") {
            out.push_str(l);
            continue;
        }
        let mut sides = Vec::new();
        let mut label = side_label(l);
        loop {
            let side = canonical_seq(lines, i);
            sides.push(format!("{label}{side}"));
            match lines.get(*i) {
                Some(l) if l.starts_with("=======") => {
                    label = side_label(l);
                    *i += 1;
                }
                Some(_) => {
                    *i += 1;
                    break;
                }
                None => break,
            }
        }
        sides.sort();
        out.push_str(&format!(
            "<conflict>\n{}</conflict>\n",
            sides.join("<next>\n")
        ));
    }
    out
}
