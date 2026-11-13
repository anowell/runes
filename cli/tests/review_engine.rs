//! CLI regressions from the adversarial review of the engine package
//! (rn-cjn): revision reads far back, read-modify-record under the write
//! lock, atomic rune writes, editor sessions racing other writers, a hung
//! lock holder, and multi-rune commits in the log.

use std::fs;
use std::path::PathBuf;
use std::process::Output;

mod support;
use runes_core::engine::Engine;
use support::TestEnv;

struct Store {
    env: TestEnv,
    path: PathBuf,
}

fn setup(name: &str) -> Store {
    let env = TestEnv::new(name);
    let path = env.home().join(".runes").join("stores").join("test");
    let out = env
        .runes()
        .args(["store", "init", "test", "--default", "--path"])
        .arg(&path)
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    Store { env, path }
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).to_string()
}

fn stdout(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).to_string()
}

impl Store {
    fn run(&self, args: &[&str]) -> Output {
        self.env.runes().args(args).output().unwrap()
    }

    fn ok(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert!(
            out.status.success(),
            "runes {} failed:\n{}",
            args.join(" "),
            stderr(&out)
        );
        stdout(&out)
    }

    /// A committed rune; returns its id.
    fn new_rune(&self, title: &str) -> String {
        let out = self.ok(&["new", "--project", "test:proj", title, "--commit", "--json"]);
        let json: serde_json::Value = serde_json::from_str(&out).unwrap();
        json["id"].as_str().unwrap().to_string()
    }

    /// The rune's file, as `show --json` reports it.
    fn file(&self, id: &str) -> PathBuf {
        let out = self.ok(&["show", &format!("test:{id}"), "--json"]);
        let json: serde_json::Value = serde_json::from_str(&out).unwrap();
        self.path.join(json["path"].as_str().unwrap())
    }

    /// The rune's revisions, newest first.
    fn revisions(&self, id: &str) -> Vec<String> {
        let out = self.ok(&["log", &format!("test:{id}"), "--json", "--no-pager"]);
        let json: Vec<serde_json::Value> = serde_json::from_str(&out).unwrap();
        json.iter()
            .map(|e| e["revision"].as_str().unwrap().to_string())
            .collect()
    }

    fn engine(&self) -> Engine {
        Engine::open(&self.path).unwrap()
    }

    /// Every rune is recorded: nothing pending on disk.
    fn assert_clean(&self) {
        let pending = self.engine().changed_paths().unwrap();
        assert!(pending.is_empty(), "unrecorded: {pending:?}");
    }
}

/// Finding 1: a revision with more later changes than a rewind takes is read
/// by replaying the rune's own history, so an earlier change the target does
/// not depend on (a comment, then a status edit far from it) is there, and
/// `restore` writes it back.
#[test]
fn far_revision_keeps_changes_it_does_not_depend_on() {
    let s = setup("far-revision");
    let id = s.new_rune("Far back");
    let target = format!("test:{id}");
    let out = s
        .env
        .runes()
        .env("RUNES_USER", "Commenter <commenter@runes.dev>")
        .args(["comment", &target, "-m", "FIRST COMMENT"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    s.ok(&["edit", &target, "--status", "wip"]);
    let status_change = s.revisions(&id)[0].clone();
    for i in 0..10 {
        s.ok(&["comment", &target, "-m", &format!("later {i}")]);
    }
    s.ok(&["edit", &target, "--status", "todo"]);

    let shown = s.ok(&["show", &target, "--revision", &status_change]);
    assert!(shown.contains("status \"wip\""), "{shown}");
    assert!(shown.contains("FIRST COMMENT"), "{shown}");
    assert!(!shown.contains("later 0"), "{shown}");
    // Attribution at that revision names the comment's author.
    assert!(shown.contains("by Commenter"), "{shown}");

    s.ok(&["restore", &target, "--revision", &status_change]);
    let text = fs::read_to_string(s.file(&id)).unwrap();
    assert!(text.contains("FIRST COMMENT"), "{text}");
    assert!(text.contains("status \"wip\""), "{text}");
    assert!(!text.contains("later 0"), "{text}");
    s.assert_clean();
}
