//! One damaged change file never breaks a whole store (e2e finding H4):
//! reads degrade per change, `store doctor` finds it, and `runes pull`
//! from a replica that has the change repairs it. A damaged signature
//! (outside the hash) leaves the change usable and shows `(invalid
//! signature)`; damaged contents (or a missing file) show `(change file
//! unreadable)` and are fetched again.

use std::fs;
use std::path::PathBuf;
use std::process::Output;

mod support;
use runes_core::engine::change_file::check_header;
use runes_core::engine::{ChangeHash, Engine};
use support::TestEnv;

struct Machine {
    env: TestEnv,
}

impl Machine {
    fn new(name: &str) -> Self {
        Self {
            env: TestEnv::new(name),
        }
    }

    fn store(&self) -> PathBuf {
        self.env.runes_home().join("stores").join("s")
    }

    fn run(&self, args: &[&str]) -> Output {
        self.env.runes().args(args).output().unwrap()
    }

    fn ok(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert!(
            out.status.success(),
            "runes {} failed:\n{}\n{}",
            args.join(" "),
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }

    fn json(&self, args: &[&str]) -> serde_json::Value {
        let mut all = args.to_vec();
        all.push("--json");
        serde_json::from_str(&self.ok(&all)).unwrap()
    }

    fn engine(&self) -> Engine {
        Engine::open(&self.store()).unwrap()
    }
}

/// A hub store with two runes, published (so its changes are signed), and
/// a clone of it: (origin, clone, rune ids).
fn setup(tag: &str) -> (Machine, Machine, Vec<String>) {
    let a = Machine::new(&format!("{tag}-a"));
    let store = a.store();
    a.ok(&[
        "store",
        "init",
        "s",
        "--path",
        store.to_str().unwrap(),
        "--default",
    ]);
    let ids: Vec<String> = ["First", "Second"]
        .iter()
        .map(|t| {
            a.json(&["new", "--project", "s:demo", t, "--commit"])["id"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    let hub = a.env.home().join("hub");
    a.ok(&["store", "remote", "add", "origin", hub.to_str().unwrap()]);
    a.ok(&["store", "publish", "origin"]);
    let b = Machine::new(&format!("{tag}-b"));
    let bstore = b.store();
    b.ok(&[
        "store",
        "clone",
        hub.to_str().unwrap(),
        "--name",
        "s",
        "--path",
        bstore.to_str().unwrap(),
        "--default",
    ]);
    (a, b, ids)
}

/// The change that created rune `id`, and its file, on `m`.
fn creation(m: &Machine, id: &str) -> (ChangeHash, PathBuf) {
    let log = m.json(&["log", id]);
    let rev = log["items"].as_array().unwrap().last().unwrap()["revision"]
        .as_str()
        .unwrap()
        .to_string();
    let hash = ChangeHash::parse(&rev).unwrap();
    (hash, m.engine().change_file(hash))
}

fn verification(m: &Machine, id: &str, hash: ChangeHash) -> serde_json::Value {
    let log = m.json(&["log", id]);
    log["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["revision"] == hash.to_string().as_str())
        .unwrap_or_else(|| panic!("{hash} not in {log}"))["verification"]
        .clone()
}

/// Every reading command still works on the store; `new` either works or,
/// when it must record next to a change whose contents are gone, fails
/// saying `runes pull` fetches it again.
fn store_still_works(m: &Machine, ids: &[String]) {
    let listed = m.json(&["list", "--project", "s:demo"]);
    for id in ids {
        assert!(listed.to_string().contains(id.as_str()), "{listed}");
        m.ok(&["show", id]);
        m.ok(&["log", id]);
    }
    m.ok(&["log"]);
    let out = m.run(&["new", "--project", "s:demo", "Still works", "--commit"]);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success() || (err.contains("runes pull") && !err.contains("panicked")),
        "{err}"
    );
}

fn flip(path: &std::path::Path, at: usize) {
    let mut bytes = fs::read(path).unwrap();
    bytes[at] ^= 0x5a;
    fs::write(path, bytes).unwrap();
}

#[test]
fn a_damaged_signature_leaves_the_change_usable_and_is_repaired_by_pull() {
    let (_a, b, ids) = setup("dmg-sig");
    let (hash, file) = creation(&b, &ids[0]);
    assert_eq!(verification(&b, &ids[0], hash)["state"], "signed");
    let bytes = fs::read(&file).unwrap();
    let o = check_header(&bytes).unwrap();
    assert!(o.contents_off > o.unhashed_off + 8, "a signed change");
    flip(
        &file,
        (o.unhashed_off + (o.contents_off - o.unhashed_off) / 2) as usize,
    );
    let v = verification(&b, &ids[0], hash);
    assert_eq!(v["state"], "invalid", "{v}");
    let text = b.ok(&["log", &ids[0]]);
    assert!(text.contains("(invalid signature)"), "{text}");
    store_still_works(&b, &ids);
    let pulled = b.json(&["pull"]);
    assert!(pulled["repaired"].as_u64().unwrap() >= 1, "{pulled}");
    assert_eq!(verification(&b, &ids[0], hash)["state"], "signed");
}

#[test]
fn a_missing_change_file_is_shown_unreadable_and_fetched_again() {
    let (_a, b, ids) = setup("dmg-missing");
    let (hash, file) = creation(&b, &ids[0]);
    fs::remove_file(&file).unwrap();
    let v = verification(&b, &ids[0], hash);
    assert_eq!(v["state"], "unreadable", "{v}");
    let text = b.ok(&["log", &ids[0]]);
    assert!(text.contains("(change file unreadable)"), "{text}");
    store_still_works(&b, &ids);
    let doctor = b.json(&["store", "doctor", "s"]);
    let found = doctor["changeFiles"].to_string();
    assert!(
        found.contains(&hash.to_string()) && found.contains("damaged"),
        "{doctor}"
    );
    let pulled = b.json(&["pull"]);
    assert!(pulled["repaired"].as_u64().unwrap() >= 1, "{pulled}");
    assert!(file.exists());
    assert_eq!(verification(&b, &ids[0], hash)["state"], "signed");
    b.ok(&["new", "--project", "s:demo", "After repair", "--commit"]);
    let doctor = b.json(&["store", "doctor", "s"]);
    assert_eq!(doctor["changeFiles"], serde_json::json!([]), "{doctor}");
}

#[test]
fn damaged_contents_are_never_trusted_and_are_fetched_again() {
    let (_a, b, ids) = setup("dmg-content");
    let (hash, file) = creation(&b, &ids[1]);
    let bytes = fs::read(&file).unwrap();
    let o = check_header(&bytes).unwrap();
    // A byte inside the hashed section: the change no longer matches its hash.
    flip(&file, 56 + ((o.unhashed_off as usize - 56) / 2));
    let v = verification(&b, &ids[1], hash);
    assert_eq!(v["state"], "unreadable", "{v}");
    store_still_works(&b, &ids[..1]);
    m_list_has(&b, &ids[1]);
    let pulled = b.json(&["pull"]);
    assert!(pulled["repaired"].as_u64().unwrap() >= 1, "{pulled}");
    assert_eq!(verification(&b, &ids[1], hash)["state"], "signed");
    store_still_works(&b, &ids);
}

fn m_list_has(m: &Machine, id: &str) {
    let listed = m.json(&["list", "--project", "s:demo"]);
    assert!(listed.to_string().contains(id), "{listed}");
}

#[test]
fn a_truncated_change_file_never_panics_any_command() {
    let (_a, b, ids) = setup("dmg-trunc");
    let (_, file) = creation(&b, &ids[1]);
    let len = fs::metadata(&file).unwrap().len();
    fs::OpenOptions::new()
        .write(true)
        .open(&file)
        .unwrap()
        .set_len(len / 2)
        .unwrap();
    for args in [
        &["list", "--project", "s:demo"][..],
        &["log"],
        &["show", &ids[0]],
        &["show", &ids[1]],
        &["log", &ids[1]],
        &["store", "doctor", "s"],
    ] {
        let out = b.run(args);
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(!err.contains("panicked"), "{args:?}: {err}");
    }
    store_still_works(&b, &ids[..1]);
}

/// After a pull repairs a change file, what the index read from the damaged
/// file (its authors) is read again: `show` names the author without an
/// index rebuild.
#[test]
fn a_repaired_change_shows_its_author_without_a_rebuild() {
    let (_a, b, ids) = setup("dmg-author");
    // The clone's index has caught up before the damage.
    let before = b.json(&["show", &ids[0]])["createdBy"].clone();
    assert!(before.to_string().contains("test@runes.dev"), "{before}");
    let (_hash, file) = creation(&b, &ids[0]);
    fs::remove_file(&file).unwrap();
    // A fresh index reads the change while it is damaged.
    let index = b.env.runes_home().join("cache").join("s.index.sqlite");
    let _ = fs::remove_file(&index);
    b.ok(&["list", "--project", "s:demo"]);
    let damaged = b.json(&["show", &ids[0]])["createdBy"].clone();
    let pulled = b.json(&["pull"]);
    assert!(pulled["repaired"].as_u64().unwrap() >= 1, "{pulled}");
    let after = b.json(&["show", &ids[0]])["createdBy"].clone();
    assert_eq!(after, before, "while damaged: {damaged}");
}

/// Where a change file is cut (e2e retest N1): nothing left, inside the
/// header, inside the hashed section, inside the signature section, inside
/// the contents.
fn cut_points(bytes: &[u8]) -> Vec<(&'static str, u64)> {
    let o = check_header(bytes).unwrap();
    vec![
        ("empty", 0),
        ("mid-header", 20),
        ("mid-hashed", 56 + (o.unhashed_off - 56) / 2),
        (
            "mid-signature",
            o.unhashed_off + (o.contents_off - o.unhashed_off) / 2,
        ),
        (
            "mid-contents",
            o.contents_off + (o.total - o.contents_off) / 2,
        ),
    ]
}

fn truncate(file: &std::path::Path, at: u64) {
    fs::OpenOptions::new()
        .write(true)
        .open(file)
        .unwrap()
        .set_len(at)
        .unwrap();
}

/// A truncated change file, cut anywhere, degrades per change exactly as a
/// missing one: reads work and say `(change file unreadable)`, `store
/// doctor` lists it, a write that needs it refuses cleanly before touching
/// the working file (no draft left), a write that does not need it works.
#[test]
fn a_truncated_change_file_degrades_per_change_at_every_cut() {
    let (_a, b, ids) = setup("dmg-cut");
    let (hash, file) = creation(&b, &ids[1]);
    let pristine = fs::read(&file).unwrap();
    for (label, at) in cut_points(&pristine) {
        truncate(&file, at);
        let ctx = format!("cut {label} at {at}");
        m_list_has(&b, &ids[1]);
        b.ok(&["show", &ids[0]]);
        let shown = b.run(&["show", &ids[1]]);
        let err = String::from_utf8_lossy(&shown.stderr);
        assert!(shown.status.success(), "{ctx}: {err}");
        assert!(
            err.is_empty() || (err.contains("runes pull") && err.contains(&hash.to_string())),
            "{ctx}: {err}"
        );
        b.ok(&["log"]);
        let v = verification(&b, &ids[1], hash);
        assert_eq!(v["state"], "unreadable", "{ctx}: {v}");
        b.ok(&["store", "info"]);
        let doctor = b.json(&["store", "doctor", "s"]);
        let found = doctor["changeFiles"].to_string();
        assert!(found.contains(&hash.to_string()), "{ctx}: {doctor}");
        assert!(found.contains("runes pull"), "{ctx}: {doctor}");
        // A write on the damaged rune: refused before the file is touched,
        // naming the change and the repair, or done.
        let rune = rune_file(&b, &ids[1]);
        let before = fs::read(&rune).unwrap();
        let edited = b.run(&["edit", &ids[1], "--status", "wip", "--json"]);
        let err = String::from_utf8_lossy(&edited.stderr).to_string()
            + &String::from_utf8_lossy(&edited.stdout);
        assert!(!err.contains("output file:"), "{ctx}: {err}");
        if !edited.status.success() {
            assert!(
                err.contains("runes pull") && err.contains(&hash.to_string()),
                "{ctx}: {err}"
            );
        }
        if !edited.status.success() {
            assert_eq!(
                fs::read(&rune).unwrap(),
                before,
                "{ctx}: refused edit left a draft"
            );
        }
        // Writes that do not need the damaged change.
        b.ok(&["edit", &ids[0], "--label", &format!("l{at}")]);
        let made = b.run(&[
            "new",
            "--project",
            "s:demo",
            &format!("During {label}"),
            "--commit",
        ]);
        let err = String::from_utf8_lossy(&made.stderr);
        assert!(made.status.success(), "{ctx}: {err}");
        fs::write(&file, &pristine).unwrap();
    }
}

fn rune_file(m: &Machine, id: &str) -> PathBuf {
    let listed = m.json(&["list", "--project", "s:demo"]);
    let path = listed["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["id"] == id)
        .unwrap_or_else(|| panic!("{id} not in {listed}"))["path"]
        .as_str()
        .unwrap()
        .to_string();
    m.store().join(path)
}

/// The first command that reads a truncated change file notes it, so the
/// next `pull` fetches it again: no `log` has to run first (retest N1).
/// Each command of the retest, on its own fresh damage.
#[test]
fn pull_repairs_a_truncated_change_file_after_any_reader() {
    let (_a, b, ids) = setup("dmg-cut-pull");
    let (hash, file) = creation(&b, &ids[1]);
    let pristine = fs::read(&file).unwrap();
    for reader in [
        &["show", ids[1].as_str()][..],
        &["store", "info"],
        &["store", "doctor", "s"],
    ] {
        truncate(&file, pristine.len() as u64 / 2);
        let _ = b.run(reader);
        let pulled = b.json(&["pull"]);
        assert!(
            pulled["repaired"].as_u64().unwrap() >= 1,
            "{reader:?}: {pulled}"
        );
        assert_eq!(fs::read(&file).unwrap(), pristine, "{reader:?}");
    }
    assert_eq!(verification(&b, &ids[1], hash)["state"], "signed");
    store_still_works(&b, &ids);
}
