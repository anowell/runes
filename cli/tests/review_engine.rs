//! CLI regressions from the adversarial review of the engine package
//! (rn-cjn): revision reads far back, read-modify-record under the write
//! lock, atomic rune writes, editor sessions racing other writers, a hung
//! lock holder, and multi-rune commits in the log.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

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
    fn cmd(&self) -> Command {
        self.env.runes()
    }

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

/// Wait until `path` exists, at most `secs` seconds.
fn wait_for(path: &Path, secs: u64) -> bool {
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(secs) {
        if path.exists() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    false
}

/// Wait for `child` at most `secs` seconds; `None` if it is still running.
fn wait_child(child: &mut Child, secs: u64) -> Option<std::process::ExitStatus> {
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(secs) {
        if let Some(status) = child.try_wait().unwrap() {
            return Some(status);
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    None
}

/// Finding 5: a plain `show` (and `store info`) reads in a read transaction,
/// so a writer records while one is stopped in the middle of its read.
#[test]
fn plain_reads_do_not_block_writers() {
    let s = setup("reads-no-block");
    let long = s.new_rune("Long history");
    let other = s.new_rune("Other");
    for i in 0..12 {
        s.ok(&["comment", &format!("test:{long}"), "-m", &format!("c{i}")]);
    }
    for (n, read) in [
        vec!["show".to_string(), format!("test:{long}")],
        vec!["store".to_string(), "info".to_string(), "test".to_string()],
    ]
    .into_iter()
    .enumerate()
    {
        let dir = s.env.home().join(format!("pause-{n}"));
        fs::create_dir_all(&dir).unwrap();
        let reader = s
            .cmd()
            .env("RUNES_TEST_PAUSE_AT", "read")
            .env("RUNES_TEST_PAUSE_DIR", &dir)
            .args(&read)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        assert!(wait_for(&dir.join("paused"), 10), "{read:?} never paused");
        let mut writer = s
            .cmd()
            .args(["comment", &format!("test:{other}"), "-m", &format!("w{n}")])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let done = wait_child(&mut writer, 5);
        fs::write(dir.join("go"), "").unwrap();
        let reader = reader.wait_with_output().unwrap();
        assert!(reader.status.success(), "{}", stderr(&reader));
        let status = done.unwrap_or_else(|| {
            let _ = writer.wait();
            panic!("a writer waited more than 5 s behind a paused {read:?}")
        });
        assert!(status.success(), "{read:?}");
    }
}
