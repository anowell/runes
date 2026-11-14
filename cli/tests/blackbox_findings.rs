//! Findings of the black-box review of the integrated build (e2e-blackbox,
//! e2e-migration) that the CLI fixes: each test is the reproduction.

use std::fs;
use std::path::PathBuf;
use std::process::Output;

mod support;
use serde_json::Value;
use support::TestEnv;

struct S {
    env: TestEnv,
}

fn setup(name: &str) -> S {
    let env = TestEnv::new(name);
    let path = env.home().join(".runes").join("stores").join("test");
    let out = env
        .runes()
        .args(["store", "init", "test", "--default", "--path"])
        .arg(&path)
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", text(&out.stderr));
    S { env }
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).to_string()
}

impl S {
    fn run(&self, args: &[&str]) -> Output {
        self.env.runes().args(args).output().unwrap()
    }

    fn json(&self, args: &[&str]) -> (Output, Value) {
        let mut all = args.to_vec();
        all.push("--json");
        let out = self.run(&all);
        let value: Value = serde_json::from_slice(&out.stdout)
            .unwrap_or_else(|e| panic!("{}: {e}\n{}", all.join(" "), text(&out.stdout)));
        (out, value)
    }

    fn ok(&self, args: &[&str]) -> Value {
        let (out, value) = self.json(args);
        assert!(out.status.success(), "{}: {value}", args.join(" "));
        value
    }

    /// The error message of a command that must fail (exit 1).
    fn refused(&self, args: &[&str]) -> String {
        let (out, value) = self.json(args);
        assert_eq!(out.status.code(), Some(1), "{}: {value}", args.join(" "));
        value["error"]["message"].as_str().unwrap().to_string()
    }

    fn new_rune(&self, title: &str, extra: &[&str]) -> String {
        let mut args = vec!["new", "--project", "test:proj", title, "--commit"];
        args.extend_from_slice(extra);
        self.ok(&args)["id"].as_str().unwrap().to_string()
    }

    fn path(&self, id: &str) -> PathBuf {
        PathBuf::from(self.ok(&["show", id])["path"].as_str().unwrap())
    }
}

/// M3: `--parent` names a milestone; any other rune is refused, not dropped.
#[test]
fn parent_must_be_a_milestone() {
    let s = setup("bb-parent");
    let task = s.new_rune("A task", &[]);
    let msg = s.refused(&["new", "--project", "test:proj", "Child", "--parent", &task]);
    assert!(
        msg.contains("not a milestone") && msg.contains("--dep"),
        "{msg}"
    );
    let milestone = s.new_rune("A milestone", &["--kind", "milestone"]);
    let child = s.new_rune("Child", &["--parent", &milestone]);
    let path = s.path(&child);
    assert_eq!(
        path.parent(),
        s.path(&milestone).parent(),
        "{}",
        path.display()
    );
}

/// M4: a rune cannot depend on or relate to itself, and a dep that closes
/// a cycle is refused (no rune in a cycle could ever be ready).
#[test]
fn self_references_and_dep_cycles_are_refused() {
    let s = setup("bb-cycles");
    let a = s.new_rune("A", &[]);
    let b = s.new_rune("B", &[]);
    let c = s.new_rune("C", &[]);
    let msg = s.refused(&["edit", &a, "--dep", &a]);
    assert!(msg.contains("itself"), "{msg}");
    let msg = s.refused(&["edit", &a, "--relation", &format!("relates:{a}")]);
    assert!(msg.contains("itself"), "{msg}");
    s.ok(&["edit", &a, "--dep", &b]);
    s.ok(&["edit", &b, "--dep", &c]);
    let msg = s.refused(&["edit", &c, "--dep", &a]);
    assert!(msg.contains("cycle") && msg.contains(&b), "{msg}");
    let msg = s.refused(&["edit", &b, "--dep", &a]);
    assert!(msg.contains("cycle"), "{msg}");
    // Not a cycle: a second path to the same rune.
    s.ok(&["edit", &a, "--dep", &c]);
}

/// M5: a dep on another store's rune is free text, never checked, so it
/// never blocks; nor does a dep on a deleted rune (it can never close).
#[test]
fn foreign_and_deleted_deps_do_not_block() {
    let s = setup("bb-foreign");
    let id = s.new_rune("Cross", &["--dep", "work:x-abcde"]);
    assert_eq!(s.ok(&["show", &id])["blocked"], false);
    let ready = s.ok(&["list", "--ready"]).to_string();
    assert!(ready.contains(&id), "{ready}");
    let target = s.new_rune("Target", &[]);
    let waiting = s.new_rune("Waiting", &["--dep", &target]);
    assert_eq!(s.ok(&["show", &waiting])["blocked"], true);
    s.ok(&["delete", &target, "--force"]);
    let shown = s.ok(&["show", &waiting]);
    assert_eq!(shown["blocked"], false, "{shown}");
    // e2e-migration L5: the reference says the target was deleted.
    assert_eq!(shown["deps"][0]["deleted"], true, "{shown}");
}

/// M6: a usage error under --json names what is wrong in the JSON itself.
#[test]
fn json_usage_errors_keep_their_detail() {
    let s = setup("bb-usage");
    let id = s.new_rune("A", &[]);
    let (out, v) = s.json(&["restore", &id]);
    assert_eq!(out.status.code(), Some(2));
    assert_eq!(v["error"]["code"], "usage");
    let msg = v["error"]["message"].as_str().unwrap();
    assert!(msg.contains("--revision"), "{msg}");
}

/// M7: a local remote path with no store is unreachable (exit 4).
#[test]
fn a_missing_local_remote_is_unreachable() {
    let s = setup("bb-unreachable");
    s.new_rune("A", &[]);
    let missing = s.env.home().join("no-such-hub");
    s.ok(&["store", "remote", "add", "bad", missing.to_str().unwrap()]);
    for cmd in ["pull", "push", "sync"] {
        let (out, v) = s.json(&[cmd, "--remote", "bad"]);
        assert_eq!(out.status.code(), Some(4), "{cmd}: {v}");
        assert_eq!(v["error"]["code"], "unreachable", "{cmd}: {v}");
    }
}

/// L1, L2: a title is one non-empty line, for `new` and `edit --title`.
#[test]
fn titles_are_one_nonempty_line() {
    let s = setup("bb-title");
    for bad in ["", "   ", "two\nlines"] {
        let msg = s.refused(&["new", "--project", "test:proj", bad]);
        assert!(msg.contains("title"), "{bad:?}: {msg}");
    }
    let id = s.new_rune("Fine", &[]);
    let msg = s.refused(&["edit", &id, "--title", "a\nb"]);
    assert!(msg.contains("one line"), "{msg}");
}

/// L3: a title starting with an emoji or punctuation gives `<id>--<slug>`
/// with exactly two dashes.
#[test]
fn a_leading_symbol_adds_no_dash_to_the_file_name() {
    let s = setup("bb-slug");
    let id = s.new_rune("\u{1f525} fire", &[]);
    let name = s
        .path(&id)
        .file_name()
        .unwrap()
        .to_string_lossy()
        .to_string();
    assert!(
        name.ends_with("--fire.md") && !name.contains("---"),
        "{name}"
    );
}

/// L4: `new` into a project the store does not have yet starts it, and
/// says so.
#[test]
fn new_into_a_new_project_says_so() {
    let s = setup("bb-newproj");
    s.new_rune("A", &[]);
    let out = s.run(&["new", "--project", "test:projx", "B"]);
    assert!(out.status.success());
    let err = text(&out.stderr);
    assert!(err.contains("new project") && err.contains("proj"), "{err}");
}

/// L5: the missing-project error names the real config key.
#[test]
fn project_not_specified_names_the_config_key() {
    let s = setup("bb-noproj");
    let msg = s.refused(&["new", "A"]);
    assert!(
        msg.contains("defaults.project") && !msg.contains("default_project"),
        "{msg}"
    );
}

/// Flag values are written into KDL frontmatter as plain quoted strings;
/// one that would break the file or split a value is refused before
/// anything is written.
#[test]
fn flag_values_that_would_break_the_frontmatter_are_refused() {
    let s = setup("bb-kdl");
    let id = s.new_rune("A", &[]);
    let path = s.path(&id);
    let before = fs::read_to_string(&path).unwrap();
    for args in [
        vec!["edit", &id, "--label", "x\"y"],
        vec!["edit", &id, "--label", "a\\b"],
        vec!["edit", &id, "--label", "l1\nl2"],
        vec!["edit", &id, "--assignee", "q\"r"],
        vec!["edit", &id, "--status", "wip\""],
    ] {
        let msg = s.refused(&args);
        assert!(msg.contains("cannot hold"), "{args:?}: {msg}");
    }
    assert_eq!(fs::read_to_string(&path).unwrap(), before);
    let msg = s.refused(&["new", "--project", "test:proj", "B", "--label", "x\"y"]);
    assert!(msg.contains("cannot hold"), "{msg}");
}

/// e2e-migration L6: a retitle is recorded as one, not as a body edit.
#[test]
fn a_retitle_is_recorded_as_a_title_change() {
    let s = setup("bb-retitle");
    let id = s.new_rune("Old", &[]);
    s.ok(&["edit", &id, "--title", "New"]);
    let log = s.ok(&["log", &id]);
    let message = log["items"][0]["message"].as_str().unwrap();
    assert!(message.ends_with(": title"), "{message}");
}

/// e2e L6: an archived rune comes back by removing `archived #true` from
/// its file and committing it, as the docs say.
#[test]
fn unarchive_by_hand_as_documented() {
    let s = setup("bb-unarchive");
    let id = s.new_rune("A", &[]);
    s.ok(&["archive", &id]);
    let path = s.path(&id);
    let text = fs::read_to_string(&path).unwrap();
    assert!(text.contains("archived #true"), "{text}");
    fs::write(&path, text.replace("  archived #true\n", "")).unwrap();
    s.ok(&["commit", &id]);
    let shown = s.ok(&["show", &id]);
    assert_eq!(shown["archived"], false, "{shown}");
    assert_eq!(shown["modified"], false, "{shown}");
}

/// M9: a store whose engine database cannot be opened for writing says
/// what to check.
#[cfg(unix)]
#[test]
fn an_unwritable_store_says_what_to_check() {
    use std::os::unix::fs::PermissionsExt;
    let s = setup("bb-readonly");
    s.new_rune("A", &[]);
    let pristine = s.env.runes_home().join("stores/test/.pijul-runes/pristine");
    let db = pristine.join("db");
    let old = fs::metadata(&db).unwrap().permissions();
    fs::set_permissions(&db, fs::Permissions::from_mode(0o444)).unwrap();
    let (out, v) = s.json(&["list", "--all"]);
    fs::set_permissions(&db, old).unwrap();
    if out.status.success() {
        return; // the platform let it open (e.g. running as root)
    }
    let msg = v["error"]["message"].as_str().unwrap_or_default();
    assert!(msg.contains("write access"), "{v}");
}

/// H2 note: `.pijul/runes-conflicts` (files an apply left in conflict) drops
/// a file once it no longer holds a conflict, at the next apply.
#[test]
fn the_conflict_list_forgets_resolved_files() {
    let a = setup("bb-conflicts-a");
    let id = a.new_rune("Shared", &[]);
    let hub = a.env.home().join("hub");
    a.ok(&["store", "remote", "add", "origin", hub.to_str().unwrap()]);
    a.ok(&["store", "publish", "origin"]);
    let b = S {
        env: TestEnv::new("bb-conflicts-b"),
    };
    let bstore = b.env.runes_home().join("stores").join("test");
    b.ok(&[
        "store",
        "clone",
        hub.to_str().unwrap(),
        "--name",
        "test",
        "--path",
        bstore.to_str().unwrap(),
        "--default",
    ]);
    let edit = |s: &S, line: &str| {
        let path = s.path(&id);
        let text = fs::read_to_string(&path).unwrap();
        fs::write(&path, format!("{text}\n{line}\n")).unwrap();
        s.ok(&["commit", &id]);
    };
    edit(&a, "from a");
    a.ok(&["sync"]);
    edit(&b, "from b");
    let (out, v) = b.json(&["sync"]);
    assert_eq!(out.status.code(), Some(3), "{v}");
    let list = bstore.join(".pijul-runes").join("runes-conflicts");
    assert!(fs::read_to_string(&list).unwrap().contains(".md"));
    // b resolves the conflict by hand and records it.
    let path = b.path(&id);
    let resolved: String = fs::read_to_string(&path)
        .unwrap()
        .lines()
        .filter(|l| {
            !l.starts_with(">>>>>>>") && !l.starts_with("=======") && !l.starts_with("<<<<<<<")
        })
        .map(|l| format!("{l}\n"))
        .collect();
    fs::write(&path, resolved).unwrap();
    b.ok(&["commit", &id]);
    b.ok(&["sync"]);
    // The next change b receives prunes the list.
    a.ok(&["sync"]);
    a.new_rune("Another", &[]);
    a.ok(&["sync"]);
    let (out, v) = b.json(&["sync"]);
    assert!(out.status.success(), "{v}");
    let left = fs::read_to_string(&list).unwrap_or_default();
    assert!(!left.contains(".md"), "{left}");
}
