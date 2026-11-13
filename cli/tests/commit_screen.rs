//! `runes commit` never records a file deletion, and a project-wide commit
//! records only valid rune files and says what it skipped (e2e findings H3,
//! L7, M2, M1 via commit); `store doctor` reports and repairs the same
//! states.

use std::fs;
use std::path::PathBuf;
use std::process::Output;

mod support;
use runes_core::engine::Engine;
use support::TestEnv;

struct Home {
    env: TestEnv,
}

impl Home {
    fn new(name: &str) -> Self {
        let h = Self {
            env: TestEnv::new(name),
        };
        let store = h.store();
        h.ok(&[
            "store",
            "init",
            "s",
            "--path",
            store.to_str().unwrap(),
            "--default",
        ]);
        h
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

    /// A recorded rune: (id, store-relative path).
    fn rune(&self, title: &str) -> (String, PathBuf) {
        let made = self.json(&["new", "--project", "s:demo", title, "--commit"]);
        let id = made["id"].as_str().unwrap().to_string();
        let shown = self.json(&["show", &id]);
        (id, PathBuf::from(shown["relPath"].as_str().unwrap()))
    }

    fn changes(&self) -> usize {
        Engine::open(&self.store())
            .unwrap()
            .change_set()
            .unwrap()
            .len()
    }

    fn tracked(&self, rel: &std::path::Path) -> bool {
        Engine::open(&self.store())
            .unwrap()
            .is_tracked(rel)
            .unwrap()
    }
}

#[test]
fn a_hand_rm_is_never_recorded_as_a_deletion() {
    let h = Home::new("screen-rm");
    let (id, rel) = h.rune("Removed by hand");
    let text = fs::read_to_string(h.store().join(&rel)).unwrap();
    let before = h.changes();
    // Project-wide commit: skipped, written back, exit 0, nothing recorded.
    fs::remove_file(h.store().join(&rel)).unwrap();
    let out = h.json(&["commit", "--store", "s"]);
    let skipped = out["skipped"].as_array().unwrap();
    assert_eq!(skipped.len(), 1, "{out}");
    assert_eq!(skipped[0]["id"], id.as_str());
    assert_eq!(skipped[0]["restored"], true);
    assert!(skipped[0]["reason"]
        .as_str()
        .unwrap()
        .contains(&format!("runes delete {id}")));
    assert_eq!(h.changes(), before);
    assert_eq!(fs::read_to_string(h.store().join(&rel)).unwrap(), text);
    assert!(h.tracked(&rel));
    h.ok(&["show", &id]);
    // `runes commit <id>`: refused, written back too.
    fs::remove_file(h.store().join(&rel)).unwrap();
    let out = h.run(&["commit", &id]);
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("Not recorded") && err.contains("runes delete"),
        "{err}"
    );
    assert_eq!(h.changes(), before);
    assert_eq!(fs::read_to_string(h.store().join(&rel)).unwrap(), text);
}

#[test]
fn a_purged_tombstone_is_skipped_and_stays_purged() {
    let h = Home::new("screen-purge");
    let (id, rel) = h.rune("Tombstone");
    h.ok(&["delete", &id, "--force"]);
    let before = h.changes();
    fs::remove_file(h.store().join(&rel)).unwrap();
    let out = h.json(&["commit", "--store", "s"]);
    assert_eq!(out["skipped"][0]["restored"], false, "{out}");
    assert_eq!(h.changes(), before);
    assert!(!h.store().join(&rel).exists());
    assert!(h.tracked(&rel), "the deletion was not recorded");
}

#[test]
fn a_hand_rename_to_a_name_without_the_id_is_not_recorded() {
    let h = Home::new("screen-rename");
    let (id, rel) = h.rune("Renamed by hand");
    let before = h.changes();
    let bad = rel.with_file_name("zzzzz--not-matching.md");
    fs::rename(h.store().join(&rel), h.store().join(&bad)).unwrap();
    let out = h.json(&["commit", "--store", "s"]);
    let reasons = out["skipped"].to_string();
    assert!(reasons.contains("renamed or replaced by hand"), "{out}");
    assert!(reasons.contains("zzzzz--not-matching.md"), "{out}");
    assert_eq!(h.changes(), before);
    assert!(h.tracked(&rel) && !h.tracked(&bad));
    // `store doctor` reports it and leaves the file where it is.
    let doctor = h.json(&["store", "doctor", "s"]);
    assert!(
        doctor["problems"]
            .to_string()
            .contains("renamed or replaced by hand"),
        "{doctor}"
    );
    // A rename that keeps the id's prefix is a move, and is recorded.
    let short = id.rsplit('-').next().unwrap();
    let good = rel.with_file_name(format!("{short}--new-slug.md"));
    fs::rename(h.store().join(&bad), h.store().join(&good)).unwrap();
    let out = h.json(&["commit", "--store", "s"]);
    assert_eq!(out["skipped"], serde_json::json!([]), "{out}");
    assert!(h.tracked(&good) && !h.tracked(&rel));
    h.ok(&["show", &id]);
}

#[test]
fn a_hand_copy_holding_an_existing_id_is_not_recorded() {
    let h = Home::new("screen-dup");
    let (id, rel) = h.rune("Original");
    let before = h.changes();
    let copy = rel.with_file_name("hand2--x.md");
    fs::copy(h.store().join(&rel), h.store().join(&copy)).unwrap();
    let out = h.json(&["commit", "--store", "s"]);
    let reasons = out["skipped"].to_string();
    assert!(reasons.contains(&format!("holds {id}")), "{out}");
    assert_eq!(h.changes(), before);
    assert!(!h.tracked(&copy));
}

#[test]
fn a_rune_that_does_not_parse_is_not_recorded() {
    let h = Home::new("screen-parse");
    let (id, rel) = h.rune("Broken by hand");
    let before = h.changes();
    let full = h.store().join(&rel);
    let text = fs::read_to_string(&full).unwrap();
    fs::write(&full, text.replacen("status \"todo\"", "status \"todo", 1)).unwrap();
    let out = h.json(&["commit", "--store", "s"]);
    assert!(
        out["skipped"].to_string().contains("does not parse"),
        "{out}"
    );
    assert_eq!(h.changes(), before);
    // Decided: `runes commit <id>` records what the person named (only a
    // deletion is never recorded); it is listed as unparsable afterwards.
    h.ok(&["commit", &id]);
    assert_eq!(h.changes(), before + 1);
}

#[test]
fn store_doctor_writes_back_a_removed_rune() {
    let h = Home::new("screen-doctor");
    let (id, rel) = h.rune("Doctor");
    let before = h.changes();
    fs::remove_file(h.store().join(&rel)).unwrap();
    let doctor = h.json(&["store", "doctor", "s"]);
    let problems = doctor["problems"].as_array().unwrap();
    assert_eq!(problems.len(), 1, "{doctor}");
    assert_eq!(problems[0]["restored"], true);
    assert!(h.store().join(&rel).exists());
    assert_eq!(h.changes(), before);
    h.ok(&["show", &id]);
    let doctor = h.json(&["store", "doctor", "s"]);
    assert_eq!(doctor["problems"], serde_json::json!([]), "{doctor}");
}

/// e2e-migration H2: the jj-era binary writes new runes directly in the
/// project directory. Neither a project-wide commit nor `runes commit <id>`
/// records such a draft; `store doctor` and `list` name it.
#[test]
fn a_draft_outside_a_bucket_is_never_recorded() {
    let h = Home::new("screen-flat");
    h.rune("Anchor");
    let before = h.changes();
    let rel = PathBuf::from("demo/jpa--old-binary.md");
    fs::write(
        h.store().join(&rel),
        "---\ntask \"demo-jpa\" {\n  status \"todo\"\n}\n---\n\n# Old binary\n",
    )
    .unwrap();
    let out = h.json(&["commit", "--store", "s"]);
    assert!(
        out["skipped"].to_string().contains("outside a bucket"),
        "{out}"
    );
    let named = h.run(&["commit", "demo-jpa"]);
    assert!(
        String::from_utf8_lossy(&named.stderr).contains("outside a bucket"),
        "{}",
        String::from_utf8_lossy(&named.stderr)
    );
    assert_eq!(h.changes(), before);
    assert!(!h.tracked(&rel));
    let doctor = h.json(&["store", "doctor", "s"]);
    assert!(
        doctor["problems"].to_string().contains("outside a bucket"),
        "{doctor}"
    );
    let listed = h.run(&["list", "--project", "s:demo"]);
    assert!(
        String::from_utf8_lossy(&listed.stderr).contains("outside a bucket"),
        "{}",
        String::from_utf8_lossy(&listed.stderr)
    );
}

/// e2e-migration M8: an edit that fails for lack of an author writes
/// nothing (one id and several).
#[test]
fn an_edit_without_an_author_writes_nothing() {
    let h = Home::new("screen-no-author");
    let (id, rel) = h.rune("Needs an author");
    let (id2, rel2) = h.rune("Also");
    let before = fs::read(h.store().join(&rel)).unwrap();
    let before2 = fs::read(h.store().join(&rel2)).unwrap();
    for args in [
        vec!["edit", id.as_str(), "--label", "oops"],
        vec!["edit", id.as_str(), id2.as_str(), "--label", "oops"],
    ] {
        let mut cmd = h.env.runes();
        cmd.env_remove("RUNES_USER");
        cmd.env("CLAUDECODE", "1");
        let out = cmd.args(&args).output().unwrap();
        assert!(!out.status.success(), "{args:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("No author configured"),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(fs::read(h.store().join(&rel)).unwrap(), before, "{args:?}");
        assert_eq!(
            fs::read(h.store().join(&rel2)).unwrap(),
            before2,
            "{args:?}"
        );
    }
}
