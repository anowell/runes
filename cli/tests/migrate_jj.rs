//! `runes store doctor <store> --from-jj` (rn-uf6) end to end: the dry run,
//! the config rewrite, and recovery after the process is killed at each
//! step of the swap (resume and rollback).
#![cfg(feature = "migrate-jj")]

use runes_core::migrate::testkit::{rune, tree_checksum, JjBuilder};
use std::fs;
use std::path::PathBuf;
use std::process::Output;

mod support;
use support::TestEnv;

/// 2026-03-01T10:00:00Z
const T0: i64 = 1_772_359_200;
const ANN: (&str, &str) = ("Ann", "ann@example.com");
const CLAUDE: (&str, &str) = ("claude@agents.localhost", "claude@agents.localhost");

struct Setup {
    env: TestEnv,
    store: PathBuf,
    config: PathBuf,
}

fn setup(name: &str) -> Setup {
    let env = TestEnv::new(name);
    let home = env.runes_home();
    let store = home.join("stores").join("proj");
    let mut jj = JjBuilder::init(&store).unwrap();
    jj.commit(
        ANN,
        T0,
        "new rn-abc",
        &[("rn/abc--a.md", Some(&rune("task", "rn-abc", "A", "one")))],
    )
    .unwrap();
    jj.commit(
        CLAUDE,
        T0 + 60,
        "edit rn-abc",
        &[("rn/abc--a.md", Some(&rune("task", "rn-abc", "A", "two")))],
    )
    .unwrap();
    jj.commit(
        ANN,
        T0 + 120,
        "new rn-bcd",
        &[("rn/bcd--b.md", Some(&rune("bug", "rn-bcd", "B", "")))],
    )
    .unwrap();
    jj.finish().unwrap();
    let config = home.join("config.kdl");
    fs::write(
        &config,
        format!(
            "user {{\n    email ann@example.com\n}}\nstore proj {{\n    backend jj\n    path \"{}\"\n}}\n",
            store.display()
        ),
    )
    .unwrap();
    Setup { env, store, config }
}

fn run(s: &Setup, args: &[&str], crash: Option<&str>) -> Output {
    let mut cmd = s.env.runes();
    cmd.args(args);
    if let Some(point) = crash {
        cmd.env("RUNES_TEST_CRASH_AT", point);
    }
    cmd.output().unwrap()
}

fn text(out: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

fn backups(s: &Setup) -> PathBuf {
    s.env.runes_home().join("backups")
}

fn backup_store(s: &Setup) -> Option<PathBuf> {
    fs::read_dir(backups(s))
        .ok()?
        .flatten()
        .map(|e| e.path().join("store"))
        .find(|p| p.is_dir())
}

fn migrating(s: &Setup) -> PathBuf {
    s.store.with_file_name(".proj.migrating")
}

/// The state after a finished migration.
fn assert_migrated(s: &Setup) {
    assert!(runes_core::engine::is_store(&s.store));
    assert!(!s.store.join(".jj").exists());
    assert!(!s.store.join("MIGRATION-STATE").exists());
    assert!(!migrating(s).exists());
    let jj = backup_store(s).expect("a backup");
    assert!(jj.join(".jj").is_dir());
    let config = fs::read_to_string(&s.config).unwrap();
    assert!(!config.contains("backend"), "{config}");
    assert!(config.contains("path"), "{config}");
    let out = run(s, &["list", "all", "--project", ""], None);
    assert!(out.status.success(), "{}", text(&out));
    let listed = text(&out);
    assert!(
        listed.contains("rn-abc") && listed.contains("rn-bcd"),
        "{listed}"
    );
}

/// The state after a rollback: the jj store and the old config as before.
fn assert_rolled_back(s: &Setup, before: &str) {
    assert!(s.store.join(".jj").is_dir());
    assert!(!runes_core::engine::is_store(&s.store));
    assert!(!migrating(s).exists());
    assert!(!s.store.join("MIGRATION-STATE").exists());
    assert_eq!(tree_checksum(&s.store.join(".jj")).unwrap(), before);
    assert!(fs::read_to_string(&s.config)
        .unwrap()
        .contains("backend jj"));
}

#[test]
fn cli_migrate_dry_run_then_run() {
    let s = setup("migrate-cli");
    let before = tree_checksum(&s.env.runes_home()).unwrap();
    let out = run(
        &s,
        &["store", "doctor", "proj", "--from-jj", "--dry-run"],
        None,
    );
    assert!(out.status.success(), "{}", text(&out));
    assert!(
        text(&out).contains("commits to replay: 3"),
        "{}",
        text(&out)
    );
    assert!(text(&out).contains("Dry run: nothing was written"));
    assert_eq!(tree_checksum(&s.env.runes_home()).unwrap(), before);

    let out = run(&s, &["store", "doctor", "proj", "--from-jj"], None);
    assert!(out.status.success(), "{}", text(&out));
    let said = text(&out);
    assert!(said.contains("relink"), "{said}");
    assert!(said.contains("Verified: 2 runes"), "{said}");
    assert_migrated(&s);
    // migrate_rewrites_backend_key: the old config is in the backup.
    let backup = backup_store(&s).unwrap();
    let kept = fs::read_to_string(backup.parent().unwrap().join("config.kdl.before")).unwrap();
    assert!(kept.contains("backend jj"));
    // A second run finds a Pijul store.
    let out = run(&s, &["store", "doctor", "proj", "--from-jj"], None);
    assert!(!out.status.success());
    assert!(
        text(&out).contains("already a Pijul store"),
        "{}",
        text(&out)
    );
}

/// `--json` (rn-eg2): stdout carries one object per run, the person's
/// lines go to stderr; a refusal is the error object.
#[test]
fn cli_migrate_json() {
    let s = setup("migrate-json");
    let json = |args: &[&str]| -> (bool, serde_json::Value) {
        let mut all = args.to_vec();
        all.push("--json");
        let out = run(&s, &all, None);
        let value: serde_json::Value =
            serde_json::from_slice(&out.stdout).unwrap_or_else(|e| panic!("{e}: {}", text(&out)));
        assert_eq!(value["schema"], 1, "{value}");
        (out.status.success(), value)
    };
    let (ok, v) = json(&["store", "doctor", "proj", "--from-jj", "--dry-run"]);
    assert!(ok, "{v}");
    assert_eq!(v["action"], "dry-run");
    // The plan is data (e2e-migration M2), as docs/schema.md lists it.
    let plan = &v["plan"];
    assert_eq!(plan["commits"], 3, "{v}");
    assert_eq!(plan["runes"], 2, "{v}");
    let keys: std::collections::BTreeSet<&str> = plan
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    let documented = [
        "opHead",
        "commits",
        "mergeCommits",
        "runes",
        "projects",
        "epochYear",
        "buckets",
        "moves",
        "movesOntoReusedPaths",
        "duplicates",
        "staleCopiesDropped",
        "otherFiles",
        "dsStoreDropped",
        "offLine",
        "uncommitted",
        "config",
        "refusals",
    ];
    assert_eq!(keys, documented.into_iter().collect(), "{plan}");
    assert_eq!(plan["uncommitted"]["choice"], "refuse", "{plan}");
    assert_eq!(plan["refusals"], serde_json::json!([]), "{plan}");
    fs::write(s.store.join("rn/abc--a.md"), "draft").unwrap();
    let (ok, v) = json(&["store", "doctor", "proj", "--from-jj", "--dry-run"]);
    assert!(ok, "{v}");
    let plan = &v["plan"];
    assert_eq!(
        plan["uncommitted"]["files"][0]["path"], "rn/abc--a.md",
        "{plan}"
    );
    assert_eq!(
        plan["uncommitted"]["files"][0]["kind"], "modified",
        "{plan}"
    );
    assert!(
        plan["uncommitted"]["files"][0]["carry"].is_string(),
        "{plan}"
    );
    assert_eq!(plan["refusals"][0]["reason"], "uncommitted", "{plan}");
    let (ok, v) = json(&[
        "store",
        "doctor",
        "proj",
        "--from-jj",
        "--dry-run",
        "--uncommitted",
        "leave",
    ]);
    assert!(ok, "{v}");
    assert_eq!(v["plan"]["uncommitted"]["choice"], "leave", "{v}");
    assert_eq!(v["plan"]["refusals"], serde_json::json!([]), "{v}");
    let (ok, v) = json(&[
        "store",
        "doctor",
        "proj",
        "--from-jj",
        "--uncommitted",
        "leave",
    ]);
    assert!(ok, "{v}");
    assert_eq!(v["action"], "migrated");
    assert_eq!(v["verified"]["runes"], 2, "{v}");
    assert!(PathBuf::from(v["backup"].as_str().unwrap()).is_dir(), "{v}");
    // e2e-migration L2: the report reads as text, not a Rust dump.
    let report = fs::read_to_string(
        PathBuf::from(v["backup"].as_str().unwrap())
            .parent()
            .unwrap()
            .join("MIGRATION-REPORT.txt"),
    )
    .unwrap();
    assert!(
        !report.contains("Report {") && report.contains("stale copies dropped at the last commit"),
        "{report}"
    );
    assert_migrated(&s);
    // After a finished conversion, --rollback undoes it (e2e-migration M7).
    let (ok, v) = json(&["store", "doctor", "proj", "--rollback"]);
    assert!(ok, "{v}");
    assert_eq!(v["action"], "undone", "{v}");
    let (ok, v) = json(&["store", "doctor", "proj", "--rollback"]);
    assert!(!ok);
    assert_eq!(v["error"]["code"], "error", "{v}");
}

#[test]
fn cli_migrate_refuses_uncommitted_edits_by_default() {
    let s = setup("migrate-uncommitted");
    fs::write(s.store.join("rn/abc--a.md"), "draft").unwrap();
    let out = run(&s, &["store", "doctor", "proj", "--from-jj"], None);
    assert!(!out.status.success());
    assert!(text(&out).contains("--uncommitted carry"), "{}", text(&out));
    assert!(s.store.join(".jj").is_dir() && !migrating(&s).exists());
    let out = run(
        &s,
        &[
            "store",
            "doctor",
            "proj",
            "--from-jj",
            "--uncommitted",
            "carry",
        ],
        None,
    );
    assert!(out.status.success(), "{}", text(&out));
    assert_eq!(
        fs::read_to_string(s.store.join("rn/031/abc--a.md")).unwrap(),
        "draft"
    );
}

#[test]
fn cli_migrate_restarts_after_a_crash_while_building() {
    let s = setup("migrate-build-crash");
    // Killed while recording the first replayed change.
    let out = run(
        &s,
        &["store", "doctor", "proj", "--from-jj"],
        Some("after-apply"),
    );
    assert!(!out.status.success());
    assert!(s.store.join(".jj").is_dir());
    assert!(migrating(&s).exists(), "a partial build is left");
    assert!(runes_core::engine::is_store(&migrating(&s)));
    // The partial build is a store on disk, hidden: never listed as one.
    let out = run(&s, &["store", "list"], None);
    assert!(out.status.success(), "{}", text(&out));
    assert!(!text(&out).contains("migrating"), "{}", text(&out));
    assert!(fs::read_to_string(&s.config)
        .unwrap()
        .contains("backend jj"));
    let out = run(&s, &["store", "doctor", "proj", "--from-jj"], None);
    assert!(out.status.success(), "{}", text(&out));
    assert!(text(&out).contains("removing an unfinished build"));
    assert_migrated(&s);
}

const SWAP_POINTS: &[&str] = &[
    "migrate-1",
    "migrate-1-done",
    "migrate-2",
    "migrate-2-done",
    "migrate-3",
    "migrate-3-done",
    "migrate-4",
];

/// migrate_resumes_after_crash_between_renames: killed at each step, then
/// `store doctor` finishes.
#[test]
fn cli_migrate_resumes_after_a_crash_at_each_step() {
    for point in SWAP_POINTS {
        let s = setup(&format!("migrate-resume-{point}"));
        let out = run(&s, &["store", "doctor", "proj", "--from-jj"], Some(point));
        assert!(!out.status.success(), "{point}: not killed");
        // Plain commands name the interrupted swap at every point, never
        // the conversion hint (e2e-migration M6).
        let out = run(&s, &["list", "all", "--project", ""], None);
        assert!(!out.status.success(), "{point}");
        assert!(
            text(&out).contains("interrupted") && !text(&out).contains("uses jj"),
            "{point}: {}",
            text(&out)
        );
        // A new --from-jj refuses while the marker is there.
        let out = run(&s, &["store", "doctor", "proj", "--from-jj"], None);
        assert!(!out.status.success(), "{point}");
        assert!(
            text(&out).contains("interrupted"),
            "{point}: {}",
            text(&out)
        );
        let out = run(&s, &["store", "doctor", "proj"], None);
        assert!(out.status.success(), "{point}: {}", text(&out));
        assert!(
            text(&out).contains("Finished the interrupted migration"),
            "{point}"
        );
        assert_migrated(&s);
    }
}

/// migrate_rollback_from_marker: killed at each step, then `--rollback`
/// restores the jj store and the config; a rollback killed part way
/// finishes when run again.
#[test]
fn cli_migrate_rolls_back_after_a_crash_at_each_step() {
    for point in SWAP_POINTS {
        for rollback_crash in [
            None,
            Some("rollback-1"),
            Some("rollback-2"),
            Some("rollback-3"),
        ] {
            let s = setup(&format!("migrate-rollback-{point}"));
            let before = tree_checksum(&s.store.join(".jj")).unwrap();
            let out = run(&s, &["store", "doctor", "proj", "--from-jj"], Some(point));
            assert!(!out.status.success(), "{point}: not killed");
            if let Some(crash) = rollback_crash {
                let out = run(&s, &["store", "doctor", "proj", "--rollback"], Some(crash));
                assert!(
                    !out.status.success() || crash == "rollback-3",
                    "{point} {crash}"
                );
            }
            if migrating(&s).join("MIGRATION-STATE").exists()
                || s.store.join("MIGRATION-STATE").exists()
            {
                let out = run(&s, &["store", "doctor", "proj", "--rollback"], None);
                assert!(
                    out.status.success(),
                    "{point} {rollback_crash:?}: {}",
                    text(&out)
                );
            }
            assert_rolled_back(&s, &before);
            // And the migration can run again from scratch.
            let out = run(&s, &["store", "doctor", "proj", "--from-jj"], None);
            assert!(
                out.status.success(),
                "{point} {rollback_crash:?}: {}",
                text(&out)
            );
            assert_migrated(&s);
        }
    }
}

#[test]
fn cli_doctor_without_marker_is_unchanged_and_rollback_needs_one() {
    let s = setup("migrate-nomarker");
    let out = run(&s, &["store", "doctor", "proj", "--rollback"], None);
    assert!(!out.status.success());
    assert!(
        text(&out).contains("no interrupted migration"),
        "{}",
        text(&out)
    );
}

/// rn-uf6 review H2: after a kill with the new store in place, commands
/// refuse the store until the swap is finished or rolled back, and a
/// rollback refuses (deleting nothing) when the new store holds changes the
/// migration did not make; `store doctor` still finishes.
#[test]
fn cli_half_swapped_store_is_not_used_and_rollback_keeps_later_work() {
    use runes_core::engine::{Author, ChangeMeta, Engine};
    let s = setup("migrate-later-work");
    let out = run(
        &s,
        &["store", "doctor", "proj", "--from-jj"],
        Some("migrate-4"),
    );
    assert!(!out.status.success(), "not killed");
    assert!(s.store.join("MIGRATION-STATE").exists());
    for args in [
        &["list", "all", "--project", ""][..],
        &["new", "Late", "--project", "rn", "--commit"][..],
    ] {
        let out = run(&s, args, None);
        assert!(!out.status.success(), "{args:?}: {}", text(&out));
        assert!(text(&out).contains("interrupted"), "{}", text(&out));
    }

    // Work recorded some other way (an older binary, by hand).
    let path = "rn/031/zzz--late.md";
    {
        let engine = Engine::open(&s.store).unwrap();
        let lock = engine.lock_write().unwrap();
        runes_core::layout::prepare(&engine, &lock, std::path::Path::new(path)).unwrap();
        fs::write(
            s.store.join(path),
            rune("task", "rn-zzz", "Late", "keep me"),
        )
        .unwrap();
        let meta = ChangeMeta {
            message: "late".into(),
            authors: vec![Author::new("Ann", "ann@example.com")],
            batch: None,
            timestamp: None,
        };
        engine
            .record_dated(&lock, &[PathBuf::from(path)], &meta, T0 + 999)
            .unwrap()
            .expect("recorded");
    }
    let out = run(&s, &["store", "doctor", "proj", "--rollback"], None);
    assert!(!out.status.success(), "{}", text(&out));
    assert!(
        text(&out).contains("made after the migration"),
        "{}",
        text(&out)
    );
    assert!(s.store.join(path).is_file());
    assert!(runes_core::engine::is_store(&s.store));

    let out = run(&s, &["store", "doctor", "proj"], None);
    assert!(out.status.success(), "{}", text(&out));
    assert_migrated(&s);
    assert!(s.store.join(path).is_file());
}

fn find_file(root: &std::path::Path, name: &str) -> Option<PathBuf> {
    for entry in fs::read_dir(root).ok()?.flatten() {
        let p = entry.path();
        if p.file_name().is_some_and(|n| n == name) {
            return Some(p);
        }
        if p.is_dir() && !p.file_name().is_some_and(|n| n == ".pijul-runes") {
            if let Some(found) = find_file(&p, name) {
                return Some(found);
            }
        }
    }
    None
}

/// e2e-migration M5: a rollback after the new store stood in place never
/// deletes edits made there by hand (never recorded): the new store is
/// moved into the backup directory instead.
#[test]
fn cli_rollback_keeps_unrecorded_edits_of_the_new_store() {
    let s = setup("migrate-rollback-hand-edit");
    let before = tree_checksum(&s.store.join(".jj")).unwrap();
    let out = run(
        &s,
        &["store", "doctor", "proj", "--from-jj"],
        Some("migrate-3"),
    );
    assert!(!out.status.success(), "not killed");
    let file = find_file(&s.store, "abc--a.md").expect("migrated rune");
    let mut text_now = fs::read_to_string(&file).unwrap();
    text_now.push_str("\nhand edit, never recorded\n");
    fs::write(&file, &text_now).unwrap();
    let rel = file.strip_prefix(&s.store).unwrap().to_path_buf();
    let out = run(&s, &["store", "doctor", "proj", "--rollback"], None);
    assert!(out.status.success(), "{}", text(&out));
    assert!(text(&out).contains("never recorded"), "{}", text(&out));
    assert_rolled_back(&s, &before);
    let kept = fs::read_dir(backups(&s))
        .unwrap()
        .flatten()
        .map(|e| e.path().join("rolled-back-pijul-store"))
        .find(|p| p.is_dir())
        .expect("the new store kept in the backup directory");
    assert_eq!(fs::read_to_string(kept.join(rel)).unwrap(), text_now);
}

/// e2e-migration M1: the dry run names every uncommitted path with its kind
/// and what each `--uncommitted` choice does with it.
#[test]
fn cli_migrate_dry_run_lists_each_uncommitted_path() {
    let s = setup("migrate-uncommitted-list");
    fs::write(s.store.join("rn/abc--a.md"), "draft").unwrap();
    fs::remove_file(s.store.join("rn/bcd--b.md")).unwrap();
    fs::write(
        s.store.join("rn/cde--c.md"),
        rune("task", "rn-cde", "C", "new"),
    )
    .unwrap();
    let out = run(
        &s,
        &["store", "doctor", "proj", "--from-jj", "--dry-run"],
        None,
    );
    assert!(out.status.success(), "{}", text(&out));
    let t = text(&out);
    for line in [
        "modified rn/abc--a.md: carry: an unrecorded edit",
        "deleted rn/bcd--b.md: carry: absent from the new store",
        "added rn/cde--c.md: carry: an unrecorded file",
    ] {
        assert!(t.contains(line), "{line}\n{t}");
    }
    assert!(
        t.contains("leave: kept in the new store as last committed"),
        "{t}"
    );
}

/// e2e-migration M7: `store doctor <store> --rollback` after a finished
/// conversion puts the jj store and the config back and keeps the Pijul
/// store in the backup directory; refused when the Pijul store holds later
/// changes. The new build's index is not left for the jj-era binary.
#[test]
fn cli_rollback_after_a_finished_conversion() {
    let s = setup("migrate-undo");
    let before = tree_checksum(&s.store.join(".jj")).unwrap();
    let out = run(&s, &["store", "doctor", "proj", "--from-jj"], None);
    assert!(out.status.success(), "{}", text(&out));
    assert_migrated(&s);
    let index = s.env.runes_home().join("cache").join("proj.index.sqlite");
    assert!(index.exists());
    // No leftover of the verification's index (e2e-migration L1).
    let left: Vec<String> = fs::read_dir(s.env.runes_home().join("cache"))
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains("migrating-check"))
        .collect();
    assert!(left.is_empty(), "{left:?}");
    let out = run(&s, &["store", "doctor", "proj", "--rollback"], None);
    assert!(out.status.success(), "{}", text(&out));
    assert_rolled_back(&s, &before);
    assert!(!index.exists());
    let kept = fs::read_dir(backups(&s))
        .unwrap()
        .flatten()
        .map(|e| e.path().join("rolled-back-pijul-store"))
        .find(|p| p.is_dir())
        .expect("the Pijul store kept");
    assert!(runes_core::engine::is_store(&kept));

    // Converted again, then used: the undo is refused and changes nothing.
    let s = setup("migrate-undo-later");
    let out = run(&s, &["store", "doctor", "proj", "--from-jj"], None);
    assert!(out.status.success(), "{}", text(&out));
    let out = run(&s, &["new", "Later", "--project", "rn", "--commit"], None);
    assert!(out.status.success(), "{}", text(&out));
    let out = run(&s, &["store", "doctor", "proj", "--rollback"], None);
    assert!(!out.status.success(), "{}", text(&out));
    assert!(
        text(&out).contains("made after the conversion"),
        "{}",
        text(&out)
    );
    assert_migrated(&s);
}

/// e2e-migration M3: the plan names a config change only when the config
/// defines the store's backend.
#[test]
fn cli_migrate_config_line_follows_the_config() {
    let s = setup("migrate-config-line");
    let out = run(
        &s,
        &["store", "doctor", "proj", "--from-jj", "--dry-run"],
        None,
    );
    assert!(
        text(&out).contains("loses its `backend` key"),
        "{}",
        text(&out)
    );
    fs::write(&s.config, "user {\n    email ann@example.com\n}\n").unwrap();
    let out = run(
        &s,
        &["store", "doctor", "proj", "--from-jj", "--dry-run"],
        None,
    );
    assert!(out.status.success(), "{}", text(&out));
    assert!(
        text(&out).contains("config: unchanged (no `backend` key"),
        "{}",
        text(&out)
    );
}
