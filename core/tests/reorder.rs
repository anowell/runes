//! Line order within a rune is content (rn-cjn): a reorder recorded in one
//! store is reproduced exactly by the store's own graph and by a clone.

use runes_core::engine::{Author, ChangeMeta, Engine, StoreId};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

struct Tmp(PathBuf);
impl Tmp {
    fn new(name: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "runes-reorder-{name}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        Tmp(root)
    }
}
impl Drop for Tmp {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}

fn meta(m: &str) -> ChangeMeta {
    ChangeMeta::new(m, Author::new("Test User", "test@runes.dev"))
}

const ID: [u8; 32] = [9u8; 32];
const FILE: &str = "p/0bd/xxx--x.md";

fn doc(deps: &[&str], status: &str) -> String {
    let mut s = format!("---\ntask \"p-xxx\" {{\n  status \"{status}\"\n");
    for d in deps {
        s.push_str(&format!("  dep \"{d}\"\n"));
    }
    s.push_str("}\n---\n\n# x\n");
    s
}

fn record(e: &Engine, root: &Path, text: &str, m: &str) {
    let full = root.join(FILE);
    fs::create_dir_all(full.parent().unwrap()).unwrap();
    fs::write(&full, text).unwrap();
    let lock = e.lock_write().unwrap();
    e.record(&lock, &[PathBuf::from(FILE)], &meta(m)).unwrap();
}

#[test]
fn dep_reorder_then_status_edit_reproduces_in_store_and_clone() {
    let a = Tmp::new("a");
    let e = Engine::init_with_id(&a.0, &StoreId::new(ID, 2026)).unwrap();
    let v1 = doc(&["p-aaa", "p-bbb", "p-ccc", "p-ddd", "p-eee"], "todo");
    let v2 = doc(&["p-aaa", "p-ccc", "p-ddd", "p-eee", "p-bbb"], "todo");
    let v3 = doc(&["p-aaa", "p-ccc", "p-ddd", "p-eee", "p-bbb"], "wip");
    for (i, v) in [&v1, &v2, &v3].into_iter().enumerate() {
        record(&e, &a.0, v, &format!("v{}", i + 1));
        let rec = e.recorded_text(Path::new(FILE)).unwrap().unwrap();
        let co = e.checkout().unwrap();
        let out = String::from_utf8(co[FILE].clone()).unwrap();
        assert_eq!(&rec, v, "recorded_text after v{}", i + 1);
        assert_eq!(&out, v, "full output after v{}", i + 1);
    }
    let b = Tmp::new("b");
    let eb = Engine::init_with_id(&b.0, &StoreId::new(ID, 2026)).unwrap();
    let lb = eb.lock_write().unwrap();
    eb.apply_from(&lb, &e).unwrap();
    assert_eq!(fs::read_to_string(b.0.join(FILE)).unwrap(), v3, "clone");
}

/// The clone a pull makes: apply what `from` has, then run the merge rules
/// on what arrived, as `sync` does.
fn pull(to: &Engine, from: &Engine) {
    let lock = to.lock_write().unwrap();
    let applied = to.apply_from(&lock, from).unwrap();
    runes_core::merge::after_apply(to, &lock, &applied).unwrap();
}

#[test]
fn dep_reorder_then_status_edit_is_not_resolved_on_pull() {
    let a = Tmp::new("pa");
    let e = Engine::init_with_id(&a.0, &StoreId::new(ID, 2026)).unwrap();
    let v3 = doc(&["p-aaa", "p-ccc", "p-ddd", "p-eee", "p-bbb"], "wip");
    record(
        &e,
        &a.0,
        &doc(&["p-aaa", "p-bbb", "p-ccc", "p-ddd", "p-eee"], "todo"),
        "v1",
    );
    record(
        &e,
        &a.0,
        &doc(&["p-aaa", "p-ccc", "p-ddd", "p-eee", "p-bbb"], "todo"),
        "v2",
    );
    record(&e, &a.0, &v3, "v3");
    let b = Tmp::new("pb");
    let eb = Engine::init_with_id(&b.0, &StoreId::new(ID, 2026)).unwrap();
    pull(&eb, &e);
    assert_eq!(fs::read_to_string(b.0.join(FILE)).unwrap(), v3, "clone");
    assert_eq!(
        e.log(100, false).unwrap().len(),
        eb.log(100, false).unwrap().len(),
        "a pull made no resolution"
    );
}

/// Status then, later in the same store, assignee with a line between
/// them: the second edit knows the first, so a pull keeps both.
#[test]
fn sequential_pair_edits_are_not_concurrent() {
    let a = Tmp::new("sa");
    let e = Engine::init_with_id(&a.0, &StoreId::new(ID, 2026)).unwrap();
    let mk = |status: &str, who: &str| {
        format!("---\ntask \"p-xxx\" {{\n  status \"{status}\"\n  labels \"x\"\n  milestone \"p-m\"\n  assignee \"{who}\"\n}}\n---\n\n# x\n")
    };
    record(&e, &a.0, &mk("todo", "a@x"), "v1");
    record(&e, &a.0, &mk("wip", "a@x"), "v2");
    record(&e, &a.0, &mk("wip", "b@x"), "v3");
    let b = Tmp::new("sb");
    let eb = Engine::init_with_id(&b.0, &StoreId::new(ID, 2026)).unwrap();
    pull(&eb, &e);
    assert_eq!(
        fs::read_to_string(b.0.join(FILE)).unwrap(),
        mk("wip", "b@x")
    );
}

/// A small deterministic generator (xorshift), so a failing seed replays.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
}

/// A rune split where edits apply: field lines, then body paragraphs.
#[derive(Clone)]
struct Doc {
    fields: Vec<String>,
    paras: Vec<String>,
}

impl Doc {
    fn start() -> Self {
        Doc {
            fields: [
                "  status \"todo\"",
                "  labels \"a\" \"b\"",
                "  relations {",
                "    blocks \"p-r1\"",
                "    related \"p-r2\"",
                "  }",
                "  dep \"p-aaa\"",
                "  dep \"p-bbb\"",
                "  dep \"p-ccc\"",
                "  milestone \"p-m\"",
            ]
            .map(String::from)
            .to_vec(),
            paras: [
                "first comment\nline two",
                "second comment",
                "third\nparagraph",
            ]
            .map(String::from)
            .to_vec(),
        }
    }
    fn render(&self) -> String {
        let mut s = String::from("---\ntask \"p-xxx\" {\n");
        for f in &self.fields {
            s.push_str(f);
            s.push('\n');
        }
        s.push_str("}\n---\n\n# x\n");
        for p in &self.paras {
            s.push('\n');
            s.push_str(p);
            s.push('\n');
        }
        s
    }
    /// One random edit; its name, for the failure message.
    fn edit(&mut self, r: &mut Rng) -> &'static str {
        let n = self.fields.len();
        match r.below(9) {
            0 if n > 1 => {
                let x = self.fields.remove(r.below(n));
                self.fields.insert(r.below(n), x);
                "move a field line"
            }
            1 if n > 1 => {
                let i = r.below(n - 1);
                self.fields.swap(i, i + 1);
                "swap two field lines"
            }
            2 if self.paras.len() > 1 => {
                let i = r.below(self.paras.len() - 1);
                self.paras.swap(i, i + 1);
                "swap two paragraphs"
            }
            3 if n > 0 => {
                let i = r.below(n);
                let l = &mut self.fields[i];
                *l = match l.strip_prefix("  ") {
                    Some(rest) if r.below(2) == 0 => format!("    {rest}"),
                    _ => format!(" {}", l.trim_start()),
                };
                "change indentation"
            }
            4 if n > 0 => {
                let i = r.below(n);
                let l = self.fields[i].clone();
                self.fields.insert(r.below(n + 1), l);
                "duplicate a line"
            }
            5 => {
                let s = ["todo", "wip", "closed", "closed:done"][r.below(4)];
                match self.fields.iter_mut().find(|l| l.contains("status ")) {
                    Some(l) => *l = format!("  status \"{s}\""),
                    None => self.fields.insert(0, format!("  status \"{s}\"")),
                }
                "change status"
            }
            6 => {
                let d = format!("  dep \"p-{}\"", r.below(50));
                self.fields.insert(r.below(n + 1), d);
                "add a dep"
            }
            7 if n > 0 => {
                self.fields.remove(r.below(n));
                "delete a line"
            }
            _ => {
                let i = r.below(self.paras.len());
                self.paras[i].push_str(&format!(" e{}", r.below(1000)));
                "edit a paragraph"
            }
        }
    }
}

/// Every step of a random frontmatter edit sequence, recorded one at a
/// time: the store's file, its recorded text and a full output agree, a
/// clone pulling after each step holds the same bytes, and `is_modified`
/// is false exactly when the file equals the recorded text.
#[test]
fn recorded_edit_sequences_reproduce_exactly() {
    let seeds: u64 = std::env::var("RUNES_REORDER_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(300);
    for seed in 1..=seeds {
        let mut r = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let a = Tmp::new("fa");
        let b = Tmp::new("fb");
        let e = Engine::init_with_id(&a.0, &StoreId::new(ID, 2026)).unwrap();
        let eb = Engine::init_with_id(&b.0, &StoreId::new(ID, 2026)).unwrap();
        let mut d = Doc::start();
        record(&e, &a.0, &d.render(), "new");
        let mut done = vec!["new"];
        for _ in 0..1 + r.below(6) {
            let what = d.edit(&mut r);
            done.push(what);
            let want = d.render();
            // Unrecorded, the edit shows as modified.
            fs::write(a.0.join(FILE), &want).unwrap();
            let rec = e.recorded_text(Path::new(FILE)).unwrap().unwrap();
            assert_eq!(
                e.is_modified(Path::new(FILE)).unwrap(),
                rec != want,
                "seed {seed} {done:?}"
            );
            record(&e, &a.0, &want, what);
            let ctx = format!("seed {seed} after {done:?}");
            assert_eq!(
                e.recorded_text(Path::new(FILE)).unwrap().unwrap(),
                want,
                "{ctx}: recorded"
            );
            assert_eq!(
                String::from_utf8(e.checkout().unwrap()[FILE].clone()).unwrap(),
                want,
                "{ctx}: output"
            );
            assert!(!e.is_modified(Path::new(FILE)).unwrap(), "{ctx}: modified");
            pull(&eb, &e);
            assert_eq!(
                fs::read_to_string(b.0.join(FILE)).unwrap(),
                want,
                "{ctx}: clone"
            );
            assert_eq!(
                eb.log(1000, false).unwrap().len(),
                e.log(1000, false).unwrap().len(),
                "{ctx}: the clone made a resolution"
            );
        }
    }
}
