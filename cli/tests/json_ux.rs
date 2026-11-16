//! rn-eg2: one JSON envelope (schema 1) for every `--json` output, errors
//! included; full paths in `show`; `list` fitted to the width with
//! `--columns`; typed relations and backlinks; references that follow a
//! moved rune; loud filters; one time zone for human times.
//!
//! The shapes asserted here are the ones docs/schema.md ("JSON output")
//! documents.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Output;

mod support;
use runes_core::engine::Engine;
use serde_json::Value;
use support::TestEnv;
use unicode_width::UnicodeWidthStr;

struct S {
    env: TestEnv,
    path: PathBuf,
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
    S { env, path }
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).to_string()
}

impl S {
    fn run_env(&self, args: &[&str], env: &[(&str, &str)]) -> Output {
        let mut cmd = self.env.runes();
        for (k, v) in env {
            cmd.env(k, v);
        }
        cmd.args(args).output().unwrap()
    }

    fn run(&self, args: &[&str]) -> Output {
        self.run_env(args, &[])
    }

    fn ok(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert!(
            out.status.success(),
            "runes {} failed:\n{}{}",
            args.join(" "),
            text(&out.stdout),
            text(&out.stderr)
        );
        text(&out.stdout)
    }

    /// `args` with `--json`: exactly one JSON object with `"schema": 1` on
    /// stdout, whatever the outcome.
    fn json(&self, args: &[&str]) -> (bool, Value) {
        let mut all = args.to_vec();
        all.push("--json");
        let out = self.run(&all);
        let stdout = text(&out.stdout);
        let value: Value = serde_json::from_str(&stdout).unwrap_or_else(|e| {
            panic!(
                "runes {}: stdout is not one JSON value ({e}):\n{stdout}",
                all.join(" ")
            )
        });
        assert!(value.is_object(), "{}: {value}", all.join(" "));
        assert_eq!(value["schema"], 1, "{}: {value}", all.join(" "));
        let failed = value.get("error").is_some();
        assert_eq!(
            out.status.success(),
            !failed,
            "{}: exit {:?} with {value}",
            all.join(" "),
            out.status.code()
        );
        (out.status.success(), value)
    }

    fn json_ok(&self, args: &[&str]) -> Value {
        let (ok, value) = self.json(args);
        assert!(ok, "runes {}: {value}", args.join(" "));
        value
    }

    fn new_rune(&self, title: &str, extra: &[&str]) -> String {
        let mut args = vec!["new", "--project", "test:proj", title, "--commit"];
        args.extend_from_slice(extra);
        self.json_ok(&args)["id"].as_str().unwrap().to_string()
    }

    fn file(&self, id: &str) -> PathBuf {
        PathBuf::from(self.json_ok(&["show", id])["path"].as_str().unwrap())
    }
}

fn keys(v: &Value) -> BTreeSet<String> {
    v.as_object()
        .unwrap_or_else(|| panic!("not an object: {v}"))
        .keys()
        .cloned()
        .collect()
}

fn set(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|s| s.to_string()).collect()
}

/// `RuneSummary` (docs/schema.md).
const SUMMARY: &[&str] = &[
    "id", "kind", "status", "title", "assignee", "labels", "store", "project", "path", "relPath",
    "created", "updated", "draft", "modified", "archived", "deleted", "blocked", "conflict",
];
const SHOW_EXTRA: &[&str] = &[
    "milestone",
    "deps",
    "relations",
    "incoming",
    "fields",
    "revision",
    "createdBy",
    "updatedBy",
    "comments",
    "body",
    "superseded",
];
/// What pull, push and sync print (one object; a failure adds `error`).
const EXCHANGE: &[&str] = &[
    "schema",
    "store",
    "remote",
    "pulled",
    "pushed",
    "signed",
    "refused",
    "conflicts",
    "pending",
    "authority",
    "dangling",
    "dependencyCycles",
    "duplicateIds",
    "missingReferences",
    "draftsKept",
    "signatureProblems",
    "repaired",
    "merge",
];
const ENVELOPE: &[&str] = &["schema", "items", "total", "offset", "limit"];

fn with(base: &[&str], extra: &[&str]) -> BTreeSet<String> {
    let mut out = set(base);
    out.extend(extra.iter().map(|s| s.to_string()));
    out
}

fn assert_summary(item: &Value) {
    assert_eq!(keys(item), set(SUMMARY), "{item}");
    assert!(item["status"]["state"].is_string(), "{item}");
    assert!(item["status"].get("substate").is_some(), "{item}");
    assert!(Path::new(item["path"].as_str().unwrap()).is_absolute());
    assert!(!Path::new(item["relPath"].as_str().unwrap()).is_absolute());
}

// ---- golden shapes ----

#[test]
fn json_new() {
    let s = setup("json-new");
    let v = s.json_ok(&["new", "--project", "test:proj", "Shape", "--commit"]);
    assert_eq!(keys(&v), with(SUMMARY, &["schema", "committed"]));
    assert_eq!(v["committed"], true);
    assert!(Path::new(v["path"].as_str().unwrap()).is_file());
    // "schema" comes first in the text an agent reads.
    let raw = s.ok(&["new", "--project", "test:proj", "Order", "--json"]);
    assert!(raw.trim_start().starts_with("{\n  \"schema\": 1"), "{raw}");
}

#[test]
fn json_list() {
    let s = setup("json-list");
    s.new_rune("One", &["--status", "wip:review", "--label", "x"]);
    s.new_rune("Two", &[]);
    let v = s.json_ok(&["list", "--project", "test:proj", "--limit", "1"]);
    assert_eq!(keys(&v), set(ENVELOPE));
    assert_eq!(v["total"], 2);
    assert_eq!(v["limit"], 1);
    let all = s.json_ok(&["list", "--project", "test:proj", "--all"]);
    let items = all["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    for item in items {
        assert_summary(item);
    }
    let review = items.iter().find(|i| i["title"] == "One").unwrap();
    assert_eq!(
        review["status"],
        serde_json::json!({"state": "wip", "substate": "review"})
    );
    // Times are RFC 3339 UTC.
    let created = review["created"].as_str().unwrap();
    assert!(created.ends_with('Z') && created.contains('T'), "{created}");
}

#[test]
fn json_search() {
    let s = setup("json-search");
    s.new_rune("Findable thing", &[]);
    let v = s.json_ok(&["search", "findable", "--project", "proj"]);
    assert_eq!(keys(&v), set(ENVELOPE));
    assert_eq!(v["items"].as_array().unwrap().len(), 1);
    assert_summary(&v["items"][0]);
}

#[test]
fn json_show() {
    let s = setup("json-show");
    let a = s.new_rune("Target", &[]);
    let b = s.new_rune(
        "Source",
        &["--dep", &a, "--relation", &format!("informs:{a}")],
    );
    let v = s.json_ok(&["show", &b]);
    assert_eq!(keys(&v), with(SUMMARY, &[&["schema"], SHOW_EXTRA].concat()));
    assert_eq!(v["superseded"], serde_json::json!([]));
    // The first and last change, attributed and with their signature state
    // (rn-zoy), in the shape `log` items use.
    for by in ["createdBy", "updatedBy"] {
        assert_eq!(
            keys(&v[by]),
            set(&["revision", "time", "authors", "verification"]),
            "{v}"
        );
        assert_eq!(
            v[by]["authors"],
            serde_json::json!([{"name": "Test User", "email": "test@runes.dev"}])
        );
        assert_eq!(v[by]["verification"]["state"], "unsigned");
    }
    let draft = s.json_ok(&["new", "--project", "test:proj", "Draft", "--no-commit"]);
    let draft = s.json_ok(&["show", draft["id"].as_str().unwrap()]);
    assert!(draft["createdBy"].is_null() && draft["updatedBy"].is_null());
    assert_eq!(v["deps"][0]["id"], a.as_str());
    assert_eq!(v["deps"][0]["status"]["state"], "todo");
    assert_eq!(v["relations"][0]["kind"], "informs");
    assert!(v["body"].as_str().unwrap().starts_with("# Source"));
    let target = s.json_ok(&["show", &a]);
    let incoming: Vec<(String, String)> = target["incoming"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r["kind"].as_str().unwrap().to_string(),
                r["id"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(
        incoming,
        vec![
            ("informed-by".to_string(), b.clone()),
            ("required-by".to_string(), b.clone()),
        ]
    );
    // At a revision: that revision's fields, and the revision named.
    s.ok(&["edit", &b, "--title", "Source renamed"]);
    let log = s.json_ok(&["log", &b]);
    let first = log["items"].as_array().unwrap().last().unwrap()["revision"]
        .as_str()
        .unwrap()
        .to_string();
    let old = s.json_ok(&["show", &b, "--revision", &first]);
    assert_eq!(old["title"], "Source");
    assert_eq!(old["revision"].as_str().unwrap().len(), first.len());
    assert_eq!(v["comments"], serde_json::json!([]));
    // Comments, parsed by core, each credited to the change that wrote it.
    s.ok(&["comment", &b, "-m", "first note"]);
    s.ok(&["comment", &b, "-m", "second\n\n```\n---\n```"]);
    s.ok(&["comment", &b, "-m", "not yet", "--no-commit"]);
    let v = s.json_ok(&["show", &b]);
    let comments = v["comments"].as_array().unwrap();
    assert_eq!(comments.len(), 3, "{v}");
    assert_eq!(comments[0]["text"], "first note");
    assert_eq!(comments[1]["text"], "second\n\n```\n---\n```");
    assert_eq!(comments[2]["text"], "not yet");
    let log = s.json_ok(&["log", &b]);
    let revisions: Vec<&str> = log["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["revision"].as_str().unwrap())
        .collect();
    for c in &comments[..2] {
        assert_eq!(
            keys(c),
            set(&["text", "revision", "time", "authors"]),
            "{c}"
        );
        assert!(revisions.contains(&c["revision"].as_str().unwrap()), "{c}");
        assert_eq!(
            c["authors"],
            serde_json::json!([{"name": "Test User", "email": "test@runes.dev"}])
        );
    }
    assert_ne!(comments[0]["revision"], comments[1]["revision"]);
    assert!(comments[2]["revision"].is_null() && comments[2]["authors"].is_null());
}

#[test]
fn json_log() {
    let s = setup("json-log");
    let id = s.new_rune("Logged", &[]);
    s.ok(&["comment", &id, "-m", "hello"]);
    let v = s.json_ok(&["log", &id]);
    assert_eq!(keys(&v), set(ENVELOPE));
    let items = v["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    for item in items {
        assert_eq!(
            keys(item),
            set(&[
                "revision",
                "time",
                "authors",
                "verification",
                "message",
                "runes",
                "superseded"
            ])
        );
        assert_eq!(item["superseded"], serde_json::json!([]));
        assert_eq!(
            item["authors"],
            serde_json::json!([{"name": "Test User", "email": "test@runes.dev"}])
        );
        assert_eq!(
            item["verification"],
            serde_json::json!({"state": "unsigned"})
        );
        assert!(item["time"].as_str().unwrap().ends_with('Z'));
    }
    let section = s.json_ok(&["log", &id, "--section", "Comments"]);
    assert_eq!(
        keys(&section["items"][0]),
        set(&["revision", "time", "message", "diff"])
    );
}

/// pull, push and sync print one object; with no remote it is a failure
/// with code `no-remote` and exit 8 (2 is a usage error), beside the
/// report.
#[test]
fn json_sync() {
    let s = setup("json-sync");
    s.new_rune("Synced", &[]);
    let out = s.run(&["sync", "--json"]);
    assert_eq!(out.status.code(), Some(8), "{}", text(&out.stderr));
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(keys(&v), with(EXCHANGE, &["error"]));
    assert_eq!(v["error"]["code"], "no-remote");
    assert_eq!(v["store"], "test");
    assert!(v["remote"].is_null());
    assert!(v["merge"].is_null(), "nothing was pulled");
    assert!(text(&out.stderr).contains("has no remote"));

    let mirror = s.env.home().join("mirror");
    let mirror = mirror.to_str().unwrap();
    let cloned = s.json_ok(&[
        "store",
        "clone",
        s.path.to_str().unwrap(),
        "--name",
        "mirror",
        "--path",
        mirror,
    ]);
    assert_eq!(
        keys(&cloned),
        set(&["schema", "name", "path", "url", "remote", "fetched", "default", "cloned"])
    );
    assert_eq!(cloned["default"], false);
    let added = s.json_ok(&[
        "store", "remote", "add", "origin", mirror, "--store", "test",
    ]);
    assert_eq!(keys(&added), set(&["schema", "store", "name", "url"]));
    let listed = s.json_ok(&["store", "remote", "list", "--store", "test"]);
    assert_eq!(keys(&listed), set(ENVELOPE));
    assert_eq!(
        listed["items"][0],
        serde_json::json!({"store": "test", "name": "origin", "url": mirror})
    );
    s.new_rune("Pushed", &[]);
    for cmd in ["pull", "push", "sync"] {
        let v = s.json_ok(&[cmd, "--store", "test"]);
        assert_eq!(keys(&v), set(EXCHANGE), "{cmd}: {v}");
        assert_eq!(v["remote"], "origin");
    }
    let removed = s.json_ok(&["store", "remote", "remove", "origin", "--store", "test"]);
    assert_eq!(keys(&removed), set(&["schema", "store", "name", "removed"]));
}

#[test]
fn json_errors_are_json() {
    let s = setup("json-errors");
    let (ok, v) = s.json(&["show", "proj-nosuch"]);
    assert!(!ok);
    assert_eq!(keys(&v), set(&["schema", "error"]));
    assert_eq!(v["error"]["code"], "error");
    assert!(v["error"]["message"].as_str().unwrap().contains("nosuch"));
    // A usage error is JSON too, and exits 2 like clap's.
    let out = s.run(&["list", "--bogus", "--json"]);
    assert_eq!(out.status.code(), Some(2));
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["error"]["code"], "usage");
    assert!(v["error"]["message"].as_str().unwrap().contains("--bogus"));
    // Help is never an error.
    assert!(s.run(&["list", "--help", "--json"]).status.success());
}

/// Every command, with `--json`: one JSON object on stdout and nothing
/// else, `error` exactly when the exit is non-zero.
#[test]
fn every_command_prints_one_json_object() {
    let s = setup("json-walk");
    let a = s.new_rune("Walk A", &[]);
    let b = s.new_rune("Walk B", &["--dep", &a]);
    let revision = s.json_ok(&["log", &a])["items"][0]["revision"]
        .as_str()
        .unwrap()
        .to_string();
    let file = s.file(&a);
    std::fs::write(
        &file,
        std::fs::read_to_string(&file).unwrap() + "\nedited by hand\n",
    )
    .unwrap();
    let other = s.env.home().join("other-store");
    let other = other.to_str().unwrap();
    let mirror = s.env.home().join("walk-mirror");
    let mirror = mirror.to_str().unwrap().to_string();
    let published = s.env.home().join("published");
    let published = published.to_str().unwrap().to_string();
    let ok: Vec<Vec<&str>> = vec![
        vec!["list", "--project", "test:proj"],
        vec!["list", "--project", "test:proj", "--kind", "milestones"],
        vec!["search", "walk", "--project", "proj"],
        vec!["show", &a],
        vec!["diff", &a],
        vec!["diff", &a, "-r", &revision],
        vec!["commit", &a],
        vec!["edit", &a, "--label", "x"],
        vec!["comment", &a, "-m", "note"],
        vec!["log", &a],
        vec!["log", "--all"],
        vec!["restore", &a, "--revision", &revision],
        vec!["archive", &b],
        vec!["move", &b, "--project", "elsewhere"],
        vec![
            "new",
            "--project",
            "test:proj",
            "Doomed draft",
            "--no-commit",
        ],
        vec![
            "store",
            "clone",
            s.path.to_str().unwrap(),
            "--name",
            "walk-mirror",
            "--path",
            &mirror,
        ],
        vec![
            "store", "remote", "add", "origin", &mirror, "--store", "test",
        ],
        vec!["store", "remote", "list", "--store", "test"],
        vec!["pull", "--store", "test"],
        vec!["push", "--store", "test"],
        vec!["sync", "--store", "test"],
        vec![
            "store", "remote", "add", "pub", &published, "--store", "test",
        ],
        vec!["store", "publish", "pub", "--store", "test"],
        vec!["store", "remote", "remove", "pub", "--store", "test"],
        vec!["store", "list"],
        vec!["store", "info", "test"],
        vec!["store", "init", "other", "--path", other],
        vec!["store", "remove", "other"],
        vec!["store", "doctor", "test"],
        vec!["config", "set", "user.name", "Test User", "--global"],
        vec!["config", "get", "user.name", "--global"],
        vec!["config", "list"],
        vec!["config", "unset", "user.name", "--global"],
        vec!["quickstart", "--agent"],
    ];
    for args in &ok {
        s.json_ok(args);
    }
    let draft = s.json_ok(&["list", "--project", "test:proj", "--all"])["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["title"] == "Doomed draft")
        .map(|i| i["id"].as_str().unwrap().to_string())
        .unwrap();
    s.json_ok(&["delete", &draft]);
    let failing: Vec<Vec<&str>> = vec![
        vec!["show", "proj-nosuch"],
        vec!["edit", "proj-nosuch", "--status", "wip"],
        vec!["delete", &a],
        vec!["list", "--project", "test:nowhere"],
        vec!["list", "--project", "test:proj", "--kind", "nope"],
        vec!["new", "x", "--project", "proj", "--relation", "parent-of:x"],
        vec!["init", "--project", "p"],
        vec!["config", "get", "no.such.key", "--global"],
        vec!["edit", &a, "-e"],
    ];
    for args in &failing {
        let (ok, v) = s.json(args);
        assert!(!ok, "runes {} should fail: {v}", args.join(" "));
        assert_eq!(keys(&v), set(&["schema", "error"]));
    }
    // An exchange that fails keeps its report beside `error`.
    let (ok, v) = s.json(&["pull", "--store", "test", "--remote", "nope"]);
    assert!(!ok);
    assert_eq!(keys(&v), with(EXCHANGE, &["error"]));
    assert_eq!(v["error"]["code"], "error");
}

#[test]
fn json_delete() {
    let s = setup("json-delete");
    let a = s.new_rune("Gone", &[]);
    let v = s.json_ok(&["delete", &a, "--force"]);
    assert_eq!(
        keys(&v),
        set(&[
            "schema",
            "id",
            "store",
            "path",
            "relPath",
            "deleted",
            "tombstone",
            "committed"
        ])
    );
    assert_eq!(v["tombstone"], true, "{v}");
    assert_eq!(v["committed"], true, "{v}");
}

/// `commit` with nothing to record says so: `committed` false, `recorded`
/// 0, exit 0, text "Nothing to commit" (e2e retest N3).
#[test]
fn commit_with_nothing_to_record_says_so() {
    let s = setup("json-commit-nothing");
    let a = s.new_rune("Clean", &[]);
    for args in [
        &["commit", "-m", "x"][..],
        &["commit", &a, "-m", "x"],
        &["commit", "--project", "proj", "-m", "x"],
    ] {
        let v = s.json_ok(args);
        assert_eq!(v["committed"], false, "{args:?}: {v}");
        assert_eq!(v["recorded"], 0, "{args:?}: {v}");
        assert_eq!(v["skipped"], serde_json::json!([]), "{args:?}: {v}");
        let out = s.ok(args);
        assert!(out.contains("Nothing to commit"), "{args:?}: {out}");
    }
    let path = s.file(&a);
    let text = std::fs::read_to_string(&path).unwrap();
    std::fs::write(&path, format!("{text}\nMore.\n")).unwrap();
    let v = s.json_ok(&["commit", &a, "-m", "x"]);
    assert_eq!(v["committed"], true, "{v}");
    assert_eq!(v["recorded"], 1, "{v}");
}

#[test]
fn json_write_commands_share_one_shape() {
    let s = setup("json-writes");
    let a = s.new_rune("Writer", &[]);
    for args in [
        vec!["edit", a.as_str(), "--status", "wip"],
        vec!["comment", a.as_str(), "-m", "hi"],
        vec!["archive", a.as_str()],
    ] {
        let v = s.json_ok(&args);
        assert_eq!(
            keys(&v),
            with(SUMMARY, &["schema", "committed", "merge"]),
            "{args:?}"
        );
        assert_eq!(v["committed"], true);
        // Null when nothing was recorded meanwhile and no draft was kept.
        assert!(v["merge"].is_null(), "{v}");
    }
    let v = s.json_ok(&["edit", &a, "--label", "y", "--no-commit"]);
    assert_eq!(v["committed"], false);
    assert_eq!(v["modified"], true);
}

// ---- show ----

#[test]
fn show_prints_absolute_path() {
    let s = setup("show-path");
    let id = s.new_rune("Where am I", &[]);
    let out = s.ok(&["show", &id]);
    let line = out
        .lines()
        .find(|l| l.starts_with("path: "))
        .unwrap_or_else(|| panic!("no path line: {out}"));
    let path = Path::new(line.trim_start_matches("path: "));
    assert!(path.is_absolute() && path.is_file(), "{line}");
    assert!(path.starts_with(&s.path), "{line}");
    // The trailer does not survive a round trip through `edit -f`.
    let copy = s.env.home().join("copy.md");
    std::fs::write(&copy, &out).unwrap();
    s.ok(&["edit", &id, "-f", copy.to_str().unwrap()]);
    assert!(!std::fs::read_to_string(path).unwrap().contains("path: /"));
}

// ---- list width ----

fn long_runes(s: &S) {
    s.new_rune(
        "Fix the login bug that appears after the session expires overnight in Safari",
        &[
            "--status",
            "wip:review",
            "--label",
            "backend",
            "--label",
            "urgent",
            "--assignee",
            "Someone Long <someone.long@example.com>",
        ],
    );
    s.new_rune("Short", &["--kind", "decision"]);
}

fn list_at(s: &S, width: Option<usize>, extra: &[&str]) -> String {
    let mut args = vec!["list", "--project", "test:proj"];
    args.extend_from_slice(extra);
    let w = width.map(|w| w.to_string());
    let env: Vec<(&str, &str)> = w.iter().map(|w| ("RUNES_WIDTH", w.as_str())).collect();
    let out = s.run_env(&args, &env);
    assert!(out.status.success(), "{}", text(&out.stderr));
    text(&out.stdout)
}

fn assert_fits(s: &S, width: usize) {
    let out = list_at(s, Some(width), &[]);
    for line in out.lines() {
        assert!(line.width() <= width, "{width}: {line:?}\n{out}");
    }
    let row = out
        .lines()
        .find(|l| l.contains("Fix the"))
        .unwrap_or_else(|| panic!("{width}: {out}"));
    // The title stays readable: at least its first 23 cells and `…`.
    assert!(
        row.contains("Fix the login bug that "),
        "{width}: title collapsed: {row}"
    );
    assert!(out.contains("Short"), "{width}: {out}");
}

#[test]
fn list_fits_width_60() {
    let s = setup("width-60");
    long_runes(&s);
    assert_fits(&s, 60);
}

#[test]
fn list_fits_width_80() {
    let s = setup("width-80");
    long_runes(&s);
    assert_fits(&s, 80);
}

#[test]
fn list_fits_width_100() {
    let s = setup("width-100");
    long_runes(&s);
    assert_fits(&s, 100);
}

#[test]
fn list_fits_width_120() {
    let s = setup("width-120");
    long_runes(&s);
    assert_fits(&s, 120);
    let out = list_at(&s, Some(120), &[]);
    assert!(out.contains("updated"), "nothing dropped at 120: {out}");
}

#[test]
fn list_fits_width_200() {
    let s = setup("width-200");
    long_runes(&s);
    let out = list_at(&s, Some(200), &[]);
    assert!(out.contains("overnight in Safari"), "{out}");
    assert!(!out.contains('…'), "{out}");
    assert_fits(&s, 200);
}

#[test]
fn list_not_truncated_when_piped() {
    let s = setup("width-pipe");
    long_runes(&s);
    let out = list_at(&s, None, &[]);
    assert!(
        out.contains("expires overnight in Safari"),
        "no TTY: whole title: {out}"
    );
    assert!(out.contains("someone.long@example.com") || out.contains("Someone Long"));
    assert!(!out.contains('…'), "{out}");
}

#[test]
fn columns_option() {
    let s = setup("columns");
    long_runes(&s);
    let out = list_at(&s, None, &["--columns", "id,status,title,created"]);
    let header: Vec<&str> = out.lines().next().unwrap().split_whitespace().collect();
    assert_eq!(header, vec!["id", "status", "title", "created"]);
    // Picked columns stay at any width; the line still fits.
    let narrow = list_at(&s, Some(60), &["--columns", "id,assignee,labels,title"]);
    assert!(
        narrow.lines().next().unwrap().contains("labels"),
        "{narrow}"
    );
    for line in narrow.lines() {
        assert!(line.width() <= 60, "{line}");
    }
    let bad = s.run(&["list", "--project", "test:proj", "--columns", "id,size"]);
    assert!(!bad.status.success());
    assert!(text(&bad.stderr).contains("unknown column 'size'"));
    // search takes the same option.
    let found = s.ok(&[
        "search",
        "short",
        "--project",
        "proj",
        "--columns",
        "id,kind",
    ]);
    assert!(found.lines().next().unwrap().starts_with("id"), "{found}");
}

// ---- relations ----

#[test]
fn relation_supersedes_roundtrip() {
    let s = setup("rel-roundtrip");
    let old = s.new_rune("Old decision", &["--kind", "decision"]);
    let new = s.new_rune(
        "New decision",
        &[
            "--kind",
            "decision",
            "--relation",
            &format!("supersedes:{old}"),
        ],
    );
    let text = std::fs::read_to_string(s.file(&new)).unwrap();
    assert!(
        text.contains(&format!("  relations {{\n    supersedes \"{old}\"\n  }}")),
        "{text}"
    );
    let v = s.json_ok(&["show", &new]);
    assert_eq!(v["relations"][0]["kind"], "supersedes");
    assert_eq!(v["relations"][0]["id"], old.as_str());
    s.ok(&[
        "edit",
        &new,
        "--remove-relation",
        &format!("supersedes:{old}"),
    ]);
    assert!(s.json_ok(&["show", &new])["relations"]
        .as_array()
        .unwrap()
        .is_empty());
    // `related`, the spelling older stores hold, is written as `relates`.
    s.ok(&["edit", &new, "--relation", &format!("related:{old}")]);
    let text = std::fs::read_to_string(s.file(&new)).unwrap();
    assert!(text.contains(&format!("relates \"{old}\"")), "{text}");
}

#[test]
fn incoming_relations_shown() {
    let s = setup("rel-incoming");
    let other_project = s.json_ok(&["new", "--project", "test:ops", "In ops", "--commit"])["id"]
        .as_str()
        .unwrap()
        .to_string();
    let doc = s.new_rune("Guide", &["--kind", "doc"]);
    s.new_rune(
        "Newer guide",
        &["--kind", "doc", "--relation", &format!("supersedes:{doc}")],
    );
    let task = s.new_rune("Task", &["--relation", &format!("informs:{doc}")]);
    // Targets resolve across the store's projects.
    s.ok(&[
        "edit",
        &other_project,
        "--relation",
        &format!("relates:{doc}"),
    ]);
    let out = s.ok(&["show", &doc]);
    assert!(out.contains("superseded-by:\n"), "{out}");
    assert!(
        out.contains(&format!("informed-by:\n  {task} (todo)")),
        "{out}"
    );
    assert!(
        out.contains(&format!("relates:\n  {other_project} (todo)")),
        "{out}"
    );
    let v = s.json_ok(&["show", &doc]);
    let kinds: Vec<&str> = v["incoming"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["kind"].as_str().unwrap())
        .collect();
    assert_eq!(kinds, vec!["informed-by", "relates", "superseded-by"]);
}

#[test]
fn unknown_relation_kind_rejected() {
    let s = setup("rel-unknown");
    let a = s.new_rune("A", &[]);
    for args in [
        vec![
            "new",
            "B",
            "--project",
            "test:proj",
            "--relation",
            "parent-of:x",
        ],
        vec!["edit", a.as_str(), "--relation", "parent-of:x"],
    ] {
        let out = s.run(&args);
        assert!(!out.status.success(), "{args:?}");
        assert!(
            text(&out.stderr).contains("unknown relation kind 'parent-of'"),
            "{}",
            text(&out.stderr)
        );
    }
    // A full doc through -f is checked too.
    let file = s.file(&a);
    let doc = std::fs::read_to_string(&file).unwrap().replace(
        "  status \"todo\"\n",
        "  status \"todo\"\n  relations {\n    mentors \"proj-zzzzz\"\n  }\n",
    );
    let input = s.env.home().join("in.md");
    std::fs::write(&input, doc).unwrap();
    let out = s.run(&["edit", &a, "-f", input.to_str().unwrap()]);
    assert!(text(&out.stderr).contains("unknown relation kind 'mentors'"));
}

#[test]
fn reference_targets_resolve_in_the_store() {
    let s = setup("rel-targets");
    let a = s.new_rune("A", &[]);
    // A bare id must be a rune of this store.
    for args in [
        vec!["edit", a.as_str(), "--dep", "proj-nosuch"],
        vec!["edit", a.as_str(), "--relation", "informs:proj-nosuch"],
        vec!["edit", a.as_str(), "--milestone", "proj-nosuch"],
    ] {
        let out = s.run(&args);
        assert!(!out.status.success(), "{args:?}");
        assert!(
            text(&out.stderr).contains("no rune with that id in store 'test'"),
            "{}",
            text(&out.stderr)
        );
    }
    // This store's own name is dropped: the reference is a plain id.
    let b = s.new_rune("B", &[]);
    s.ok(&["edit", &a, "--dep", &format!("test:{b}")]);
    let text = std::fs::read_to_string(s.file(&a)).unwrap();
    assert!(text.contains(&format!("dep \"{b}\"\n")), "{text}");
    // Another store's rune is free text, never checked.
    s.ok(&[
        "edit",
        &a,
        "--relation",
        "informs:work:ops-abcde",
        "--dep",
        "work:ops-xyz",
    ]);
    let v = s.json_ok(&["show", &a]);
    assert_eq!(v["relations"][0]["id"], "work:ops-abcde");
    assert_eq!(v["deps"][1]["id"], "work:ops-xyz");
    assert_eq!(v["relations"][0]["status"], Value::Null);
}

// ---- references follow the id ----

#[test]
fn move_rewrites_frontmatter_refs_in_same_change() {
    let s = setup("move-refs");
    let target = s.new_rune("Moving", &[]);
    let by_dep = s.new_rune("Needs it", &["--dep", &target]);
    let by_rel = s.new_rune(
        "Supersedes it",
        &["--relation", &format!("supersedes:{target}")],
    );
    let dirty = s.new_rune(
        "Has a pending edit",
        &["--relation", &format!("informs:{target}")],
    );
    let dirty_file = s.file(&dirty);
    let pending = std::fs::read_to_string(&dirty_file).unwrap() + "\npending words\n";
    std::fs::write(&dirty_file, &pending).unwrap();
    let before = Engine::open(&s.path)
        .unwrap()
        .log(1000, false)
        .unwrap()
        .len();

    let v = s.json_ok(&["move", &target, "--project", "ops"]);
    let new_id = v["id"].as_str().unwrap().to_string();
    assert!(new_id.starts_with("ops-"), "{v}");
    assert_eq!(v["previousId"], target.as_str());
    assert_eq!(
        v["rewritten"],
        serde_json::json!([by_dep.clone(), by_rel.clone(), dirty.clone()]
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>())
    );

    // One change holds the move and the clean referrers.
    let engine = Engine::open(&s.path).unwrap();
    let log = engine.log(1000, true).unwrap();
    let after = log.len();
    let paths: BTreeSet<String> = log[0].paths.iter().cloned().collect();
    let rel = |id: &str| {
        s.file(id)
            .strip_prefix(&s.path)
            .unwrap()
            .to_string_lossy()
            .to_string()
    };
    assert!(paths.contains(&rel(&new_id)), "{paths:?}");
    assert!(paths.contains(&rel(&by_dep)), "{paths:?}");
    assert!(paths.contains(&rel(&by_rel)), "{paths:?}");
    // The referrer with pending edits is rewritten on disk, not recorded.
    assert!(!paths.contains(&rel(&dirty)), "{paths:?}");
    let dirty_text = std::fs::read_to_string(s.file(&dirty)).unwrap();
    assert!(dirty_text.contains(&format!("informs \"{new_id}\"")));
    assert!(dirty_text.contains("pending words"));
    // The move's change, plus the new project's fixed-content changes.
    assert!(after > before, "{before} -> {after}");
    assert!(engine
        .modified_paths()
        .unwrap()
        .iter()
        .all(|p| p.to_string_lossy() == rel(&dirty)));

    let dep_text = std::fs::read_to_string(s.file(&by_dep)).unwrap();
    assert!(
        dep_text.contains(&format!("dep \"{new_id}\"")),
        "{dep_text}"
    );
    assert!(!dep_text.contains(&target));
    // Backlinks follow: the moved rune lists its referrers.
    let shown = s.json_ok(&["show", &new_id]);
    assert_eq!(shown["incoming"].as_array().unwrap().len(), 3, "{shown}");
}

#[test]
fn move_to_another_store_writes_store_qualified_refs() {
    let s = setup("move-cross");
    let other = s.env.home().join(".runes").join("stores").join("work");
    s.ok(&["store", "init", "work", "--path", other.to_str().unwrap()]);
    let target = s.new_rune("Leaving", &[]);
    let referrer = s.new_rune("Stays", &["--dep", &target]);
    s.ok(&["move", &target, "--project", "work:ops"]);
    let text = std::fs::read_to_string(s.file(&referrer)).unwrap();
    let short = target.strip_prefix("proj-").unwrap();
    assert!(
        text.contains(&format!("dep \"work:ops-{short}\"")),
        "{text}"
    );
    assert!(Engine::open(&s.path)
        .unwrap()
        .modified_paths()
        .unwrap()
        .is_empty());
}

/// Review M2: a move to another store leaves a tombstone in the source
/// store (an edit, merged like any field) instead of recording the file's
/// deletion, which a concurrent edit elsewhere would render by apply order.
#[test]
fn move_to_another_store_leaves_a_tombstone() {
    let s = setup("move-tomb");
    let other = s.env.home().join(".runes").join("stores").join("work");
    s.ok(&["store", "init", "work", "--path", other.to_str().unwrap()]);
    let target = s.new_rune("Leaving", &[]);
    let rel = s.file(&target).strip_prefix(&s.path).unwrap().to_path_buf();
    s.ok(&["move", &target, "--project", "work:ops"]);
    let engine = Engine::open(&s.path).unwrap();
    assert!(
        engine.is_tracked(&rel).unwrap(),
        "the deletion was recorded"
    );
    let recorded = engine.recorded_text(&rel).unwrap().unwrap();
    assert!(recorded.contains("deleted #true"), "{recorded}");
    assert!(engine.modified_paths().unwrap().is_empty());
    let listed = s.json_ok(&["list", "--project", "test:proj"]);
    assert_eq!(listed["total"], 0, "{listed}");
}

// ---- loud filters ----

#[test]
fn unknown_filters_are_errors() {
    let s = setup("loud-filters");
    s.new_rune("A", &[]);
    for (args, want) in [
        (
            vec!["list", "--project", "test:proj", "--kind", "nope"],
            "unknown kind 'nope'",
        ),
        (
            vec!["list", "--project", "test:nowhere"],
            "no project 'nowhere'",
        ),
        (
            vec!["search", "a", "--project", "nowhere"],
            "no project 'nowhere'",
        ),
        (
            vec!["list", "--project", "test:proj", "--blocks", "proj-nosuch"],
            "no rune with that id",
        ),
    ] {
        let out = s.run(&args);
        assert!(!out.status.success(), "{args:?}");
        assert!(
            text(&out.stderr).contains(want),
            "{args:?}: {}",
            text(&out.stderr)
        );
    }
    // Plurals and custom kinds held by a rune still filter.
    assert!(s
        .ok(&["list", "--project", "test:proj", "--kind", "tasks"])
        .contains("A"));
    let listed = s.json_ok(&["list", "--project", "test:proj"]);
    let file = s.file(listed["items"][0]["id"].as_str().unwrap());
    let custom = std::fs::read_to_string(&file)
        .unwrap()
        .replacen("task \"", "spike \"", 1);
    std::fs::write(&file, custom).unwrap();
    s.ok(&["list", "--project", "test:proj", "--fresh"]);
    let spikes = s.json_ok(&["list", "--project", "test:proj", "--kind", "spikes"]);
    assert_eq!(spikes["total"], 1, "{spikes}");
}

// ---- time zone ----

#[test]
fn human_times_share_the_local_zone() {
    let s = setup("tz");
    let id = s.new_rune("Timed", &[]);
    let created = s.json_ok(&["show", &id])["created"]
        .as_str()
        .unwrap()
        .to_string();
    let ts: jiff::Timestamp = created.parse().unwrap();
    for tz in ["Asia/Kolkata", "America/New_York", "UTC"] {
        let zoned = ts.to_zoned(jiff::tz::TimeZone::get(tz).unwrap());
        let env = [("TZ", tz)];
        let log = text(&s.run_env(&["log", &id, "--no-pager"], &env).stdout);
        let want = zoned.strftime("%Y-%m-%d %H:%M").to_string();
        assert!(log.contains(&want), "{tz}: log {log} lacks {want}");
        let list = text(&s.run_env(&["list", "--project", "test:proj"], &env).stdout);
        let want = zoned.strftime("%b %d %H:%M").to_string();
        assert!(list.contains(&want), "{tz}: list {list} lacks {want}");
        let show = text(&s.run_env(&["show", &id], &env).stdout);
        let want = zoned.strftime("%b %-d at %-I:%M%P").to_string();
        assert!(show.contains(&want), "{tz}: show {show} lacks {want}");
    }
}
