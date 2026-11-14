//! The CLI on the in-process Pijul engine: one open per command, no child
//! processes, a write lock that serializes writers but is never held across
//! an editor, crash safety, and revision reads.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Output, Stdio};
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
        let json: serde_json::Value = serde_json::from_str(&out).unwrap();
        json["items"]
            .as_array()
            .unwrap()
            .iter()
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

fn opens(out: &Output) -> usize {
    let text = stderr(out);
    text.lines()
        .find_map(|l| l.strip_prefix("engine-opens="))
        .unwrap_or_else(|| panic!("no open count in: {text}"))
        .trim()
        .parse()
        .unwrap()
}

#[test]
fn engine_opened_once_per_command() {
    let s = setup("engine-once");
    let id = s.new_rune("Counted");
    let target = format!("test:{id}");
    let edit_path = s.file(&id);
    let text = fs::read_to_string(&edit_path).unwrap();
    fs::write(
        &edit_path,
        text.replace("## Description\n", "## Description\n\nEdited.\n"),
    )
    .unwrap();
    for args in [
        vec!["list"],
        vec!["show", target.as_str()],
        vec!["commit", target.as_str(), "-m", "edit"],
        vec!["comment", target.as_str(), "-m", "hello"],
    ] {
        let out = s
            .env
            .runes()
            .env("RUNES_TEST_COUNT_OPENS", "1")
            .args(&args)
            .output()
            .unwrap();
        assert!(out.status.success(), "{args:?}: {}", stderr(&out));
        assert!(
            opens(&out) <= 1,
            "{args:?} opened the engine {} times",
            opens(&out)
        );
    }
}

#[test]
fn diff_spawns_no_process() {
    let s = setup("diff-no-process");
    let id = s.new_rune("Diffed");
    let path = s.file(&id);
    let text = fs::read_to_string(&path).unwrap();
    fs::write(
        &path,
        text.replace("## Description\n", "## Description\n\nPending line.\n"),
    )
    .unwrap();
    // An empty PATH: any spawned `pijul`, `jj` or pager would fail.
    let out = s
        .env
        .runes()
        .env("PATH", "")
        .args(["diff", &format!("test:{id}")])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(stdout(&out).contains("+Pending line."), "{}", stdout(&out));
}

#[test]
fn write_lock_serializes_writers() {
    let s = setup("write-lock");
    let id = s.new_rune("Busy");
    let target = format!("test:{id}");
    let spawn = |msg: &str| -> Child {
        s.env
            .runes()
            .args(["comment", &target, "-m", msg])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let children: Vec<Child> = (0..4).map(|i| spawn(&format!("writer {i}"))).collect();
    for child in children {
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "{}", stderr(&out));
    }
    let text = fs::read_to_string(s.file(&id)).unwrap();
    for i in 0..4 {
        assert!(
            text.contains(&format!("writer {i}")),
            "lost writer {i}: {text}"
        );
    }
    s.assert_clean();
    // Created, then one change per comment.
    assert_eq!(s.revisions(&id).len(), 5, "{:?}", s.revisions(&id));
}

fn wait_for(path: &Path, timeout: Duration) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if path.exists() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    false
}

#[test]
fn edit_e_does_not_block_other_writers() {
    let s = setup("edit-no-block");
    let edited = s.new_rune("Being edited");
    let other = s.new_rune("Other");
    let started = s.env.home().join("editor-started");
    let go = s.env.home().join("editor-go");
    let editor = s.env.home().join("slow-editor.sh");
    fs::write(
        &editor,
        format!(
            "#!/bin/sh\ntouch '{}'\nn=0\nwhile [ ! -e '{}' ] && [ $n -lt 500 ]; do sleep 0.02; n=$((n+1)); done\nprintf '\\nfrom the editor\\n' >> \"$1\"\n",
            started.display(),
            go.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&editor, fs::Permissions::from_mode(0o755)).unwrap();

    let edit = s
        .env
        .runes()
        .env("EDITOR", &editor)
        .args(["edit", &format!("test:{edited}"), "-e"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    assert!(
        wait_for(&started, Duration::from_secs(10)),
        "editor never ran"
    );

    // While the editor is open, another writer records in well under the
    // editor's own deadline.
    let start = Instant::now();
    s.ok(&["comment", &format!("test:{other}"), "-m", "while editing"]);
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "comment waited {:?} on the editor",
        start.elapsed()
    );
    fs::write(&go, "").unwrap();
    let out = edit.wait_with_output().unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(fs::read_to_string(s.file(&edited))
        .unwrap()
        .contains("from the editor"));
    assert!(fs::read_to_string(s.file(&other))
        .unwrap()
        .contains("while editing"));
}

/// Change files saved in the store (orphans included).
fn change_files(s: &Store) -> usize {
    let mut n = 0;
    let mut dirs = vec![s.path.join(".pijul-runes").join("changes")];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(&dir).unwrap().flatten() {
            if entry.path().is_dir() {
                dirs.push(entry.path());
            } else {
                n += 1;
            }
        }
    }
    n
}

/// `kill -9` of a two-rune commit at each step of the record. The crash
/// points are distinct: `after-save` (the first rune's change file saved,
/// nothing applied), `after-apply` (the first rune's change applied in the
/// open transaction, the second rune not yet recorded), `before-commit`
/// (both applied, both change files saved, nothing committed) and
/// `after-commit` (committed; the cache not yet refreshed). The first two
/// differ only in the transaction, which a crash discards.
#[test]
fn record_kill9_leaves_store_consistent() {
    for (point, orphans, committed) in [
        ("after-save", 1, false),
        ("after-apply", 1, false),
        ("before-commit", 2, false),
        ("after-commit", 0, true),
    ] {
        let s = setup(&format!("kill9-{point}"));
        let ids = [s.new_rune("Crashy one"), s.new_rune("Crashy two")];
        let before: Vec<usize> = ids.iter().map(|id| s.revisions(id).len()).collect();
        for id in &ids {
            let path = s.file(id);
            let text = fs::read_to_string(&path).unwrap();
            fs::write(
                &path,
                text.replace("## Description\n", "## Description\n\ninterrupted\n"),
            )
            .unwrap();
        }
        let files = change_files(&s);
        let out = s
            .env
            .runes()
            .env("RUNES_TEST_CRASH_AT", point)
            .args(["commit", "--store", "test", "-m", "crashing"])
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "{point}: the crash point never fired"
        );
        // Recorded change files: one per rune when committed, else orphans.
        let saved = if committed { 2 } else { orphans };
        assert_eq!(change_files(&s), files + saved, "{point}");

        // The store opens, reads, and the next commit records each edit
        // exactly once (or finds it already recorded).
        for (id, n) in ids.iter().zip(&before) {
            let expected = n + usize::from(committed);
            assert_eq!(s.revisions(id).len(), expected, "{point}: {id}");
        }
        s.ok(&["list"]);
        s.ok(&["commit", "--store", "test", "-m", "after the crash"]);
        s.assert_clean();
        for (id, n) in ids.iter().zip(&before) {
            assert_eq!(s.revisions(id).len(), n + 1, "{point}: {id}");
            let text = fs::read_to_string(s.file(id)).unwrap();
            assert_eq!(text.matches("interrupted").count(), 1, "{point}: {text}");
        }
    }
}

/// A rune with three recorded versions; returns its id and revisions
/// (newest first).
fn three_versions(s: &Store) -> (String, Vec<String>) {
    let id = s.new_rune("Versions");
    let path = s.file(&id);
    for n in 1..=2 {
        let text = fs::read_to_string(&path).unwrap();
        fs::write(
            &path,
            text.replace("## Description\n", &format!("## Description\n\nv{n}\n")),
        )
        .unwrap();
        s.ok(&["commit", &format!("test:{id}"), "-m", &format!("v{n}")]);
    }
    let revs = s.revisions(&id);
    assert_eq!(revs.len(), 3, "{revs:?}");
    (id, revs)
}

#[test]
fn show_at_revision() {
    let s = setup("show-revision");
    let (id, revs) = three_versions(&s);
    let shown = s.ok(&["show", &format!("test:{id}"), "--revision", &revs[1]]);
    assert!(shown.contains("v1") && !shown.contains("v2"), "{shown}");
    let first = s.ok(&["show", &format!("test:{id}"), "--revision", &revs[2][..10]]);
    assert!(!first.contains("v1"), "{first}");
}

#[test]
fn diff_between_changes() {
    let s = setup("diff-between");
    let (id, revs) = three_versions(&s);
    let one = s.ok(&["diff", &format!("test:{id}"), "-r", &revs[0]]);
    assert!(one.contains("+v2") && !one.contains("+v1"), "{one}");
    let span = s.ok(&[
        "diff",
        &format!("test:{id}"),
        "--from",
        &revs[2],
        "--to",
        &revs[0],
    ]);
    assert!(span.contains("+v2") && span.contains("+v1"), "{span}");
}

#[test]
fn restore_roundtrip() {
    let s = setup("restore");
    let (id, revs) = three_versions(&s);
    let path = s.file(&id);
    s.ok(&["restore", &format!("test:{id}"), "--revision", &revs[2]]);
    let text = fs::read_to_string(&path).unwrap();
    assert!(!text.contains("v1") && !text.contains("v2"), "{text}");
    s.assert_clean();
    // Restoring forward again brings back the newest text.
    let revs = s.revisions(&id);
    assert_eq!(revs.len(), 4, "{revs:?}");
    s.ok(&["restore", &format!("test:{id}"), "--revision", &revs[1]]);
    assert!(fs::read_to_string(&path).unwrap().contains("v2"));
}

#[test]
fn opening_jj_store_is_refused() {
    let env = TestEnv::new("jj-store");
    let path = env.home().join(".runes").join("stores").join("old");
    fs::create_dir_all(path.join(".jj")).unwrap();
    let out = env
        .runes()
        .args(["list", "--store", "old"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(
        stderr(&out).contains("This store uses jj: `old` needs a one-time conversion"),
        "{}",
        stderr(&out)
    );
}

/// An older config naming a jj store refuses that store only.
#[test]
fn a_jj_store_in_the_config_blocks_only_itself() {
    let s = setup("jj-config");
    let old = s.env.home().join("old-store");
    fs::create_dir_all(old.join(".jj")).unwrap();
    let config = s.env.runes_home().join("config.kdl");
    let mut text = fs::read_to_string(&config).unwrap();
    text.push_str(&format!(
        "store \"old\" {{\n  backend \"jj\"\n  path \"{}\"\n}}\n",
        old.display()
    ));
    fs::write(&config, text).unwrap();
    let out = s.run(&["list", "--store", "old"]);
    assert!(!out.status.success());
    assert!(
        stderr(&out).contains("This store uses jj"),
        "{}",
        stderr(&out)
    );
    s.new_rune("Still works");
    s.ok(&["list"]);
    // `sync` refuses it; the other stores sync as before (this one has no
    // remote: exit 8, docs/schema.md).
    let out = s.run(&["sync", "--store", "old"]);
    assert!(!out.status.success());
    assert!(
        stderr(&out).contains("This store uses jj"),
        "{}",
        stderr(&out)
    );
    let out = s.run(&["sync"]);
    assert_eq!(out.status.code(), Some(8), "{}", stderr(&out));
    assert!(stderr(&out).contains("has no remote"), "{}", stderr(&out));
    // Neither `store info` nor `store doctor` reads or writes anything of it.
    let out = s.run(&["store", "info", "old"]);
    assert!(!out.status.success());
    assert!(stdout(&out).is_empty(), "{}", stdout(&out));
    let out = s.run(&["store", "doctor", "old"]);
    assert!(!out.status.success());
    assert!(
        stderr(&out).contains("`old` needs a one-time conversion"),
        "{}",
        stderr(&out)
    );
    assert!(!s
        .env
        .runes_home()
        .join("cache")
        .join("old.index.sqlite")
        .exists());
}
