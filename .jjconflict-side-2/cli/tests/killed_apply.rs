//! e2e finding H2: a pull killed after it wrote the batch's files but
//! before its transaction committed left files holding a state the channel
//! never reached; the next pull took them for unrecorded edits and folded
//! them, so a rune nobody edited ended with its pulled comments repeated as
//! a draft. The crash point `exchange-after-output` sits in that window.

use std::fs;
use std::path::PathBuf;
use std::process::Output;

mod support;
use support::TestEnv;

struct Machine {
    env: TestEnv,
    user: &'static str,
}

impl Machine {
    fn store(&self) -> PathBuf {
        self.env.runes_home().join("stores").join("s")
    }

    fn run_env(&self, args: &[&str], env: &[(&str, &str)]) -> Output {
        let mut cmd = self.env.runes();
        cmd.env("RUNES_USER", self.user).args(args);
        for (k, v) in env {
            cmd.env(k, v);
        }
        cmd.output().unwrap()
    }

    fn ok(&self, args: &[&str]) -> String {
        let out = self.run_env(args, &[]);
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

    fn file(&self, id: &str) -> PathBuf {
        let shown = self.json(&["show", id]);
        self.store().join(shown["relPath"].as_str().unwrap())
    }
}

#[test]
fn a_pull_killed_before_its_commit_leaves_no_draft_and_no_repeated_comment() {
    let a = Machine {
        env: TestEnv::new("killed-apply-a"),
        user: "Ana <ana@example.com>",
    };
    let store = a.store();
    a.ok(&[
        "store",
        "init",
        "s",
        "--path",
        store.to_str().unwrap(),
        "--default",
    ]);
    let id = a.json(&["new", "--project", "s:demo", "Shared", "--commit"])["id"]
        .as_str()
        .unwrap()
        .to_string();
    a.ok(&["comment", &id, "-m", "c0"]);
    let hub = a.env.home().join("hub");
    a.ok(&["store", "remote", "add", "origin", hub.to_str().unwrap()]);
    a.ok(&["store", "publish", "origin"]);
    let b = Machine {
        env: TestEnv::new("killed-apply-b"),
        user: "Bo <bo@example.com>",
    };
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
    for c in ["c1", "c2", "c3"] {
        a.ok(&["comment", &id, "-m", c]);
    }
    a.ok(&["push"]);
    // Killed between writing the files and committing.
    let killed = b.run_env(
        &["pull"],
        &[("RUNES_TEST_CRASH_AT", "exchange-after-output")],
    );
    assert!(!killed.status.success(), "the crash point was not reached");
    // b comments the rune itself (the write lock puts the files back
    // first), then pulls: the pulled comments arrive once.
    b.ok(&["comment", &id, "-m", "local"]);
    let pulled = b.json(&["pull"]);
    assert_eq!(pulled["draftsKept"], serde_json::json!([]), "{pulled}");
    b.ok(&["push"]);
    a.ok(&["pull"]);
    assert_eq!(
        fs::read_to_string(b.file(&id)).unwrap(),
        fs::read_to_string(a.file(&id)).unwrap()
    );
    let text = fs::read_to_string(b.file(&id)).unwrap();
    for c in ["c1", "c2", "c3", "local"] {
        assert_eq!(text.matches(&format!("\n{c}\n")).count(), 1, "{text}");
    }
    let row = b.json(&["show", &id]);
    assert_eq!(row["draft"], false, "{row}");
    let listed = b.json(&["list", "--project", "s:demo"]);
    let item = listed["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["id"] == id.as_str())
        .unwrap()
        .clone();
    assert_eq!(item["modified"], false, "{item}");
    assert!(b.ok(&["diff", &id]).trim().is_empty());
}

/// The same window, with nothing pulled afterwards: any write lock (here a
/// comment on another rune) puts the files back.
#[test]
fn any_write_after_a_killed_pull_puts_its_files_back() {
    let a = Machine {
        env: TestEnv::new("killed-apply2-a"),
        user: "Ana <ana@example.com>",
    };
    let store = a.store();
    a.ok(&[
        "store",
        "init",
        "s",
        "--path",
        store.to_str().unwrap(),
        "--default",
    ]);
    let id = a.json(&["new", "--project", "s:demo", "Shared", "--commit"])["id"]
        .as_str()
        .unwrap()
        .to_string();
    let other = a.json(&["new", "--project", "s:demo", "Other", "--commit"])["id"]
        .as_str()
        .unwrap()
        .to_string();
    let hub = a.env.home().join("hub");
    a.ok(&["store", "remote", "add", "origin", hub.to_str().unwrap()]);
    a.ok(&["store", "publish", "origin"]);
    let b = Machine {
        env: TestEnv::new("killed-apply2-b"),
        user: "Bo <bo@example.com>",
    };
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
    let before = fs::read_to_string(b.file(&id)).unwrap();
    a.ok(&["comment", &id, "-m", "pulled"]);
    a.ok(&["push"]);
    let killed = b.run_env(
        &["pull"],
        &[("RUNES_TEST_CRASH_AT", "exchange-after-output")],
    );
    assert!(!killed.status.success());
    b.ok(&["comment", &other, "-m", "local"]);
    assert_eq!(fs::read_to_string(b.file(&id)).unwrap(), before);
    assert!(b.ok(&["diff", &id]).trim().is_empty());
}
