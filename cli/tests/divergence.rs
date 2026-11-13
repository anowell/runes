//! Divergences the full CLI sync fuzz found (`sync_merge.rs`,
//! `seeded_sync_fuzz_full`), minimised to scripted commands.
//!
//! The cause of all of them: Pijul labels a conflict's markers by the
//! changes it walks to, and two renderings of one recorded state (the
//! channel's, a fork's with the newest changes undone, a fork's with a
//! command's change applied) can name different changes. A working copy
//! that held the recorded conflict under other labels was taken for a
//! person's draft. The next pull folded it: the marker lines were recorded
//! into the fold's temporary change as text, met the incoming resolution,
//! and the file was left with markers naming `draft (temporary)` that no
//! other replica had. A file that equals the recorded text but for marker
//! labels is not a draft (`docs/merge-protocol.md`, "Drafts").

use std::fs;
use std::path::PathBuf;

mod support;

use runes_core::engine::Engine;
use serde_json::Value;
use support::TestEnv;

struct Machine {
    name: String,
    env: TestEnv,
    user: String,
}

impl Machine {
    fn new(test: &str, name: &str) -> Self {
        Self {
            name: name.to_string(),
            env: TestEnv::new(&format!("{test}-{name}")),
            user: format!("{name}@example.com"),
        }
    }

    fn store(&self) -> PathBuf {
        self.env.runes_home().join("stores").join("s")
    }

    fn run(&self, args: &[&str]) -> std::process::Output {
        let mut cmd = self.env.runes();
        cmd.env("RUNES_USER", &self.user).args(args);
        cmd.output().unwrap()
    }

    fn ok(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert!(
            out.status.success(),
            "{}: runes {} failed:\n{}\n{}",
            self.name,
            args.join(" "),
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }

    fn json(&self, args: &[&str]) -> Value {
        let mut all = args.to_vec();
        all.push("--json");
        serde_json::from_str(&self.ok(&all)).unwrap()
    }

    fn rel(&self, id: &str) -> String {
        self.json(&["show", &format!("s:{id}")])["relPath"]
            .as_str()
            .unwrap()
            .to_string()
    }

    fn read(&self, id: &str) -> String {
        fs::read_to_string(self.store().join(self.rel(id))).unwrap()
    }

    fn recorded(&self, id: &str) -> String {
        Engine::open(&self.store())
            .unwrap()
            .recorded_text(std::path::Path::new(&self.rel(id)))
            .unwrap()
            .unwrap()
    }

    /// `sync --json`; exit 3 (a conflict left for a person) is fine.
    fn sync(&self) -> Value {
        let out = self.run(&["sync", "--store", "s", "--json"]);
        assert!(
            matches!(out.status.code(), Some(0 | 3)),
            "{}: sync: {}",
            self.name,
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    }
}

fn network(test: &str, n: usize) -> (Machine, Vec<Machine>) {
    let hub = Machine::new(test, "hub");
    let store = hub.store();
    hub.ok(&[
        "store",
        "init",
        "s",
        "--path",
        store.to_str().unwrap(),
        "--default",
    ]);
    let ms = (0..n)
        .map(|i| {
            let m = Machine::new(test, &format!("r{i}"));
            m.ok(&[
                "store",
                "clone",
                store.to_str().unwrap(),
                "--name",
                "s",
                "--path",
                m.store().to_str().unwrap(),
                "--default",
            ]);
            m
        })
        .collect();
    (hub, ms)
}

fn has_markers(text: &str) -> bool {
    runes_core::cache::has_conflict_markers(text)
}

/// `text` with every conflict-marker line's label replaced, as another
/// rendering of the same recorded conflict may name another change.
fn relabel(text: &str) -> String {
    text.lines()
        .map(|l| {
            if l.starts_with("=======") || l.starts_with(">>>>>>>") || l.starts_with("<<<<<<<") {
                format!("{} 9 [AAAAAAAA another change]\n", &l[..7])
            } else {
                format!("{l}\n")
            }
        })
        .collect()
}

/// The conflict of concurrent first comments (no comment section yet),
/// left in place on r1 under other marker labels, then resolved by a
/// person on r0: r1 takes the resolution, with no fold and no markers.
#[test]
fn relabelled_conflict_is_not_a_draft() {
    let (_hub, ms) = network("div-relabel", 2);
    let id = ms[0].json(&["new", "--project", "s:other", "Other", "--commit"])["id"]
        .as_str()
        .unwrap()
        .to_string();
    ms[0].sync();
    ms[1].sync();
    let sid = format!("s:{id}");
    ms[0].ok(&["comment", &sid, "-m", "first from r0"]);
    ms[1].ok(&["comment", &sid, "-m", "first from r1"]);
    ms[0].sync();
    ms[1].sync();
    ms[0].sync();
    let conflicted = ms[1].read(&id);
    assert!(has_markers(&conflicted), "{conflicted}");
    // Another rendering of the same recorded state.
    let path = ms[1].store().join(ms[1].rel(&id));
    fs::write(&path, relabel(&conflicted)).unwrap();
    let show = ms[1].json(&["show", &sid]);
    assert_eq!(
        show["modified"], false,
        "a relabelled conflict is no edit: {show}"
    );
    // A person resolves on r0 (keeps both comments, drops the markers).
    let text = ms[0].read(&id);
    let resolved: String = text
        .lines()
        .filter(|l| {
            !(l.starts_with(">>>>>>>") || l.starts_with("=======") || l.starts_with("<<<<<<<"))
        })
        .map(|l| format!("{l}\n"))
        .collect();
    fs::write(ms[0].store().join(ms[0].rel(&id)), &resolved).unwrap();
    ms[0].ok(&["commit", &sid, "-m", "resolve"]);
    ms[0].sync();
    let out = ms[1].sync();
    let after = ms[1].read(&id);
    assert!(
        !after.contains("draft (temporary)") && !has_markers(&after),
        "the relabelled conflict was folded as a draft: {out}\n{after}"
    );
    assert_eq!(after, ms[1].recorded(&id));
    assert_eq!(after, ms[0].read(&id));
}

/// The same through a command: a relabelled conflict on disk is not a
/// draft the command folds, and the command's comment is recorded once.
#[test]
fn relabelled_conflict_is_not_folded_by_a_command() {
    let (_hub, ms) = network("div-relabel-cmd", 2);
    let id = ms[0].json(&["new", "--project", "s:other", "Other", "--commit"])["id"]
        .as_str()
        .unwrap()
        .to_string();
    ms[0].sync();
    ms[1].sync();
    let sid = format!("s:{id}");
    ms[0].ok(&["comment", &sid, "-m", "first from r0"]);
    ms[1].ok(&["comment", &sid, "-m", "first from r1"]);
    ms[0].sync();
    ms[1].sync();
    let conflicted = ms[1].read(&id);
    assert!(has_markers(&conflicted), "{conflicted}");
    fs::write(ms[1].store().join(ms[1].rel(&id)), relabel(&conflicted)).unwrap();
    let v = ms[1].json(&["edit", &sid, "-m", "s", "--status", "wip"]);
    assert_ne!(v["merge"]["draftKept"], true, "{v}");
    let after = ms[1].read(&id);
    assert!(!after.contains("draft (temporary)"), "{after}");
    assert_eq!(after, ms[1].recorded(&id));
}

/// No change in `m`'s log inserts a conflict-marker line as text.
fn assert_no_marker_recorded(m: &Machine) {
    let engine = Engine::open(&m.store()).unwrap();
    for h in runes_core::merge::testing::log(&engine).unwrap() {
        let text = runes_core::merge::testing::change_text(&engine, h).unwrap();
        assert!(
            !text.lines().any(|l| ["+ >>>>>>>", "+ =======", "+ <<<<<<<"]
                .iter()
                .any(|p| l.starts_with(p))),
            "{}: a marker line was recorded as text:\n{text}",
            m.name
        );
    }
}

/// Second mechanism (fuzz 0xf5061): a command that rewrites a conflicted
/// file keeps the marker labels it read; Pijul's record took a marker line
/// whose label is not the one it draws now for a line of text, so the
/// `=======` line became part of the rune on every replica. Runes now gives
/// the markers the channel's labels before recording.
#[test]
fn edit_of_a_relabelled_conflict_records_no_marker_text() {
    let (_hub, ms) = network("div-relabel-rec", 2);
    let id = ms[0].json(&["new", "--project", "s:other", "Other", "--commit"])["id"]
        .as_str()
        .unwrap()
        .to_string();
    ms[0].sync();
    ms[1].sync();
    let sid = format!("s:{id}");
    ms[0].ok(&["comment", &sid, "-m", "first from r0"]);
    ms[1].ok(&["comment", &sid, "-m", "first from r1"]);
    ms[0].sync();
    ms[1].sync();
    let conflicted = ms[1].read(&id);
    assert!(has_markers(&conflicted), "{conflicted}");
    fs::write(ms[1].store().join(ms[1].rel(&id)), relabel(&conflicted)).unwrap();
    ms[1].ok(&["edit", &sid, "-m", "l", "--label", "x"]);
    ms[1].ok(&["comment", &sid, "-m", "second from r1"]);
    // A hand edit of the frontmatter, committed with the stale labels.
    let text = relabel(&ms[1].read(&id)).replace("  labels \"x\"", "  labels \"x\" \"y\"");
    fs::write(ms[1].store().join(ms[1].rel(&id)), text).unwrap();
    ms[1].ok(&["commit", &sid, "-m", "hand"]);
    assert_no_marker_recorded(&ms[1]);
    let after = ms[1].read(&id);
    assert!(after.contains("labels \"x\" \"y\""), "{after}");
    ms[1].sync();
    ms[0].sync();
    // The conflict is still there for a person (its sides drawn in each
    // replica's apply order); its lines are the same.
    let lines = |t: String| {
        let mut v: Vec<String> = t
            .lines()
            .filter(|l| {
                !l.starts_with(">>>>>>>") && !l.starts_with("=======") && !l.starts_with("<<<<<<<")
            })
            .map(String::from)
            .collect();
        v.sort();
        v
    };
    assert_eq!(lines(ms[0].read(&id)), lines(ms[1].read(&id)));
}

/// Fuzz 0xf9019 (DraftLost): a command that rewrites the frontmatter
/// flattened a nested custom node a person recorded (`    k "v"` became
/// `  k "v"`). Lines inside a child's block keep their depth.
#[test]
fn a_rewrite_keeps_a_nested_custom_node_as_written() {
    let (_hub, ms) = network("div-nested", 1);
    let id = ms[0].json(&["new", "--project", "s:other", "Other", "--commit"])["id"]
        .as_str()
        .unwrap()
        .to_string();
    let sid = format!("s:{id}");
    let path = ms[0].store().join(ms[0].rel(&id));
    let text = fs::read_to_string(&path).unwrap().replacen(
        "  status \"todo\"\n",
        "  status \"todo\"\n  meta {\n    k \"v\"\n    inner {\n      deep 1\n    }\n  }\n",
        1,
    );
    fs::write(&path, &text).unwrap();
    ms[0].ok(&["commit", &sid, "-m", "nested"]);
    ms[0].ok(&["comment", &sid, "-m", "hello"]);
    ms[0].ok(&["edit", &sid, "-m", "s", "--status", "wip"]);
    let after = ms[0].read(&id);
    assert!(
        after.contains("  meta {\n    k \"v\"\n    inner {\n      deep 1\n    }\n  }\n"),
        "{after}"
    );
}

/// rn-52k lists `title` among the single values the later change wins;
/// protocol v1 does not do that (review M4, decision 228, left to the
/// user). The title is the body's `# ` heading and the CLI renames the file
/// to the new title's slug, so two replicas retitling a rune concurrently
/// make (1) a prose conflict on the heading line, escalated with a prompt,
/// never resolved by Runes, and (2) two alive names for one file, which
/// each replica keeps under the name it already has on disk (listed as
/// unplaced; rn-c3w case 5 for what a later record under it does). This
/// pins that behaviour; it is not the rule rn-52k states.
#[test]
fn concurrent_title_changes_are_a_prose_conflict_not_last_writer_wins() {
    let (_hub, ms) = network("div-title", 2);
    let id = ms[0].json(&["new", "--project", "s:other", "Shared title", "--commit"])["id"]
        .as_str()
        .unwrap()
        .to_string();
    ms[0].sync();
    ms[1].sync();
    let sid = format!("s:{id}");
    ms[0].ok(&["edit", &sid, "-m", "t0", "--title", "Title from r0"]);
    ms[1].ok(&["edit", &sid, "-m", "t1", "--title", "Title from r1"]);
    ms[0].sync();
    let out = ms[1].sync();
    ms[0].sync();
    let text0 = ms[0].read(&id);
    let text1 = ms[1].read(&id);
    // Each replica keeps one of the two names, not always the same one
    // (seen: r0 under r1's slug and r1 under r0's): Pijul draws a name
    // conflict under either name (merge-protocol.md, "Concurrent renames").
    for m in &ms {
        let rel = m.rel(&id);
        assert!(
            rel.ends_with("--title-from-r0.md") || rel.ends_with("--title-from-r1.md"),
            "{rel}"
        );
    }
    for t in [&text0, &text1] {
        assert!(has_markers(t), "the heading is in conflict:\n{t}");
        assert!(
            t.contains("# Title from r0") && t.contains("# Title from r1"),
            "{t}"
        );
    }
    let conflicts = out["merge"]["conflicts"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    assert!(
        conflicts.iter().any(|c| c["area"] == "prose"),
        "a prose conflict is reported: {out}"
    );
    assert!(
        !conflicts.iter().any(|c| c["area"] == "frontmatter"),
        "the title is not a field: {out}"
    );
}
