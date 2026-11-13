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

/// Spawn `runes args`, paused at `step` (see the engine's test pause hook)
/// in `dir`; returns once it has paused.
fn spawn_paused(s: &Store, step: &str, dir: &Path, args: &[&str]) -> Child {
    fs::create_dir_all(dir).unwrap();
    let child = s
        .cmd()
        .env("RUNES_TEST_PAUSE_AT", step)
        .env("RUNES_TEST_PAUSE_DIR", dir)
        .args(args)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    assert!(wait_for(&dir.join("paused"), 10), "{args:?} never paused");
    child
}

/// Finding 3: `move` reads the rune under the write lock, so a comment that
/// arrives while the move is between its read and its write waits, and
/// lands on the moved rune.
#[test]
fn move_racing_comment_loses_nothing() {
    let s = setup("move-race");
    s.ok(&["new", "--project", "test:other", "Seed other", "--commit"]);
    let id = s.new_rune("Moving");
    let dir = s.env.home().join("pause-move");
    let mover = spawn_paused(
        &s,
        "move-read",
        &dir,
        &["move", &format!("test:{id}"), "--project", "other"],
    );
    let mut commenter = s
        .cmd()
        .args(["comment", &format!("test:{id}"), "-m", "RACING COMMENT"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // The comment waits for the move, which holds the lock; give it time to
    // do the wrong thing.
    let early = wait_child(&mut commenter, 1);
    fs::write(dir.join("go"), "").unwrap();
    let moved = mover.wait_with_output().unwrap();
    assert!(moved.status.success(), "{}", stderr(&moved));
    assert!(early.is_none(), "the comment did not wait for the move");
    let commented = commenter.wait_with_output().unwrap();
    let moved_id = id.replacen("proj-", "other-", 1);
    let text = fs::read_to_string(s.file(&moved_id)).unwrap();
    // The move renamed the rune, so the waiting comment no longer finds
    // its id and fails; what is never allowed is a comment reported as
    // committed that is not there.
    assert_eq!(
        commented.status.success(),
        text.contains("RACING COMMENT"),
        "comment: {}\nrune: {text}",
        stderr(&commented)
    );
    s.assert_clean();
}

/// Finding 4: rune files are replaced atomically, so a reader never sees a
/// half-written one, however large.
#[test]
fn readers_never_see_a_half_written_rune() {
    let s = setup("torn-read");
    let id = s.new_rune("Large");
    let target = format!("test:{id}");
    let path = s.file(&id);
    let text = fs::read_to_string(&path).unwrap();
    // Few, long lines: a large write that is still cheap to record.
    let big: String = (0..40)
        .map(|i| format!("{i} {}\n", "x".repeat(100_000)))
        .collect();
    fs::write(
        &path,
        text.replace(
            "## Description\n",
            &format!("## Description\n\n{big}END-MARKER\n"),
        ),
    )
    .unwrap();
    s.ok(&["commit", &target, "-m", "large"]);
    // Thirty rewrites of the whole file, one process at a time, with reads
    // in between.
    let edit = |i: usize| {
        s.cmd()
            .args([
                "edit",
                &target,
                "--status",
                if i.is_multiple_of(2) { "wip" } else { "todo" },
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let mut writes = 0;
    let mut writer = edit(writes);
    let mut reads = 0;
    let mut torn = Vec::new();
    loop {
        if let Some(status) = writer.try_wait().unwrap() {
            assert!(status.success());
            writes += 1;
            if writes == 30 {
                break;
            }
            writer = edit(writes);
        }
        let out = s.run(&["show", &target, "--json"]);
        reads += 1;
        if !(out.status.success() && stdout(&out).contains("END-MARKER")) && torn.len() < 3 {
            torn.push(stderr(&out));
        }
    }
    assert!(reads > 5, "only {reads} reads overlapped the writer");
    assert!(torn.is_empty(), "torn reads: {torn:?}");
}

fn editor_script(s: &Store, name: &str, body: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let path = s.env.home().join(name);
    fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    path
}

/// Finding 2: an editor that reads its buffer when it opens and saves the
/// whole buffer at the end (as vim does) must not revert a comment committed
/// while it was open. The edit is refused and kept in its draft.
#[test]
fn edit_e_keeps_a_comment_committed_while_the_editor_was_open() {
    let s = setup("edit-e-buffered");
    let id = s.new_rune("Buffered");
    let target = format!("test:{id}");
    let started = s.env.home().join("editor-started");
    let go = s.env.home().join("editor-go");
    let editor = editor_script(
        &s,
        "buffered-editor.sh",
        &format!(
            "buf=$(cat \"$1\")\ntouch '{}'\nn=0\nwhile [ ! -e '{}' ] && [ $n -lt 500 ]; do sleep 0.02; n=$((n+1)); done\nprintf '%s\\n\\nFROM THE EDITOR\\n' \"$buf\" > \"$1\"",
            started.display(),
            go.display()
        ),
    );
    let edit = s
        .cmd()
        .env("EDITOR", &editor)
        .args(["edit", &target, "-e"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    assert!(wait_for(&started, 10), "editor never ran");
    s.ok(&["comment", &target, "-m", "CONCURRENT COMMENT"]);
    fs::write(&go, "").unwrap();
    let out = edit.wait_with_output().unwrap();
    let text = fs::read_to_string(s.file(&id)).unwrap();
    assert!(
        text.contains("CONCURRENT COMMENT"),
        "the edit reverted a committed comment: {text}"
    );
    // Not merged here (rn-ghj): refused, with the editor's text kept.
    assert!(!out.status.success(), "{}", stderr(&out));
    let err = stderr(&out);
    let draft = err
        .lines()
        .find_map(|l| l.strip_prefix("Your edits are saved in: "))
        .unwrap_or_else(|| panic!("no draft named: {err}"));
    assert!(
        fs::read_to_string(draft.trim())
            .unwrap()
            .contains("FROM THE EDITOR"),
        "{err}"
    );
    s.assert_clean();
}

/// Finding 2: a concurrent writer never deletes the draft an open editor is
/// working on.
#[test]
fn a_concurrent_comment_keeps_the_open_editors_draft() {
    let s = setup("edit-e-draft");
    let id = s.new_rune("Drafted");
    let other = s.new_rune("Other");
    let target = format!("test:{id}");
    let started = s.env.home().join("editor-started");
    let go = s.env.home().join("editor-go");
    let editor = editor_script(
        &s,
        "appending-editor.sh",
        &format!(
            "touch '{}'\nn=0\nwhile [ ! -e '{}' ] && [ $n -lt 500 ]; do sleep 0.02; n=$((n+1)); done\nprintf '\\nFROM THE EDITOR\\n' >> \"$1\"",
            started.display(),
            go.display()
        ),
    );
    let edit = s
        .cmd()
        .env("EDITOR", &editor)
        .args(["edit", &target, "-e"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    assert!(wait_for(&started, 10), "editor never ran");
    // A comment on another rune, then on this one, each prune drafts.
    s.ok(&["comment", &format!("test:{other}"), "-m", "elsewhere"]);
    let drafts = s.env.home().join(".runes/drafts/test/proj");
    let before: Vec<_> = fs::read_dir(&drafts).unwrap().flatten().collect();
    s.ok(&["comment", &target, "-m", "here"]);
    let after: Vec<_> = fs::read_dir(&drafts).unwrap().flatten().collect();
    assert_eq!(
        before.len(),
        after.len(),
        "a comment deleted the open draft"
    );
    fs::write(&go, "").unwrap();
    let out = edit.wait_with_output().unwrap();
    // The rune changed under the editor, so the edit is refused, not lost.
    let err = stderr(&out);
    assert!(!err.contains("missing frontmatter"), "{err}");
    assert!(err.contains("Your edits are saved in:"), "{err}");
}

/// Finding 10: the store log shows a multi-rune commit as one entry with
/// one revision; that revision reads each rune's own change of the commit.
#[test]
fn a_batch_revision_reads_each_runes_own_change() {
    let s = setup("batch-revision");
    let a = s.new_rune("Alpha");
    let b = s.new_rune("Beta");
    for (id, line) in [(&a, "ALPHA EDIT"), (&b, "BETA EDIT")] {
        let path = s.file(id);
        let text = fs::read_to_string(&path).unwrap();
        fs::write(
            &path,
            text.replace("## Description\n", &format!("## Description\n\n{line}\n")),
        )
        .unwrap();
    }
    s.ok(&["commit", "--store", "test", "-m", "both"]);
    let out = s.ok(&["log", "--all", "--json", "--no-pager"]);
    let json: serde_json::Value = serde_json::from_str(&out).unwrap();
    let revision = json["items"][0]["revision"].as_str().unwrap().to_string();
    for (id, line) in [(&a, "ALPHA EDIT"), (&b, "BETA EDIT")] {
        let target = format!("test:{id}");
        let diff = s.ok(&["diff", &target, "-r", &revision]);
        assert!(diff.contains(&format!("+{line}")), "{id}: {diff}");
        let shown = s.ok(&["show", &target, "--revision", &revision]);
        assert!(shown.contains(line), "{id}: {shown}");
    }
}

/// Finding 9: a writer behind a stuck lock holder gives up with an error
/// naming the holder, instead of waiting forever in silence.
#[test]
fn a_hung_lock_holder_times_out_with_its_pid() {
    let s = setup("hung-holder");
    let id = s.new_rune("Locked");
    let target = format!("test:{id}");
    let dir = s.env.home().join("pause-locked");
    let mut holder = spawn_paused(&s, "locked", &dir, &["comment", &target, "-m", "holder"]);
    let mut waiter = s
        .cmd()
        .env("RUNES_LOCK_TIMEOUT", "1")
        .args(["comment", &target, "-m", "waiter"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let done = wait_child(&mut waiter, 10);
    fs::write(dir.join("go"), "").unwrap();
    assert!(holder.wait().unwrap().success());
    let Some(status) = done else {
        let _ = waiter.kill();
        panic!("the waiter never gave up");
    };
    assert!(!status.success());
    let mut err = String::new();
    std::io::Read::read_to_string(&mut waiter.stderr.take().unwrap(), &mut err).unwrap();
    assert!(
        err.contains(&format!("held by pid {}", holder.id())),
        "{err}"
    );
    // Once the holder is gone, writers proceed.
    s.ok(&["comment", &target, "-m", "after"]);
}

/// Finding 8: `new --id` checks the id and creates the file under the write
/// lock, so two racing creations of one id give one rune.
#[test]
fn concurrent_new_with_one_id_creates_one_rune() {
    let s = setup("new-dup");
    s.new_rune("Seed");
    for n in 0..6 {
        let id = format!("dup{n}");
        let spawn = |title: &str| {
            s.cmd()
                .args([
                    "new",
                    "--project",
                    "test:proj",
                    title,
                    "--id",
                    &id,
                    "--commit",
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        };
        let (a, b) = (spawn(&format!("alpha {n}")), spawn(&format!("beta {n}")));
        let ok = [a, b]
            .into_iter()
            .map(|c| c.wait_with_output().unwrap())
            .filter(|o| o.status.success())
            .count();
        assert_eq!(ok, 1, "id {id}: {ok} creations succeeded");
        let mut files = Vec::new();
        let mut dirs = vec![s.path.clone()];
        while let Some(dir) = dirs.pop() {
            for entry in fs::read_dir(&dir).unwrap().flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                if entry.path().is_dir() && !name.starts_with('.') {
                    dirs.push(entry.path());
                } else if name.starts_with(&format!("{id}--")) {
                    files.push(name);
                }
            }
        }
        assert_eq!(files.len(), 1, "id {id}: {files:?}");
    }
}
