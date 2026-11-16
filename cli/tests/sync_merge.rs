//! Merge wired into sync (rn-esd, rn-ghj): replicas that edit one rune
//! concurrently and sync through a hub, in different orders, end with the
//! same bytes and the same `list --json` / `show --json` everywhere; a prose
//! conflict is reported the same way everywhere and converges once a person
//! resolves it; no unrecorded draft is lost; a second sync moves nothing
//! (no resolution ping-pong). Each replica is its own Runes home; the hub
//! is a local path.
//!
//! `seeded_sync_fuzz_converges` runs mixed operations through the real CLI
//! and real sync and judges what does not converge with the replica fuzz's
//! classifier (`core/tests/fuzz_classify`): known rn-c3w cases are counted,
//! unknown ones fail. Environment: `RUNES_SYNC_FUZZ_SEED` (default
//! 0x5eed), `RUNES_SYNC_FUZZ_TRIALS` (default 3), `RUNES_SYNC_FUZZ_ROUNDS`
//! (default 30).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Output;

#[path = "../../core/tests/fuzz_classify/mod.rs"]
mod fuzz_classify;
mod support;
#[path = "../../core/tests/support_merge/mod.rs"]
mod support_merge;

use fuzz_classify::{classify, Failure, FailureKind, Symptom};
use runes_core::engine::Engine;
use runes_core::layout;
use runes_core::merge::testing;
use serde_json::Value;
use support::TestEnv;

thread_local! {
    /// A trial's pinned clock and randomness: (seed, commands run so far).
    static PINNED: std::cell::Cell<Option<(u64, u64)>> = const { std::cell::Cell::new(None) };
}

/// The pinned clock's start (2026-11-06): every command run on this thread
/// after [`pin_clock`] takes the next second, and its randomness (rune ids,
/// store ids, keys) is a function of the seed and its place, so a trial
/// replays exactly from its seed.
const PINNED_EPOCH: u64 = 1_794_000_000;

fn pin_clock(seed: Option<u64>) {
    PINNED.with(|p| p.set(seed.map(|s| (s, 0))));
}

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

    fn run(&self, args: &[&str]) -> Output {
        self.runes().args(args).output().unwrap()
    }

    /// The runes command as this machine's person, on the trial's clock
    /// when one is pinned ([`pin_clock`]).
    fn runes(&self) -> std::process::Command {
        let mut cmd = self.env.runes();
        cmd.env("RUNES_USER", &self.user);
        PINNED.with(|p| {
            if let Some((seed, n)) = p.get() {
                p.set(Some((seed, n + 1)));
                cmd.env("RUNES_TEST_NOW", (PINNED_EPOCH + n).to_string())
                    .env(
                        "RUNES_TEST_RANDOM",
                        (seed.wrapping_mul(0x1_0000_01b3) ^ n).to_string(),
                    );
            }
        });
        cmd
    }

    fn ok(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert!(
            out.status.success(),
            "{}: runes {} failed ({}):\n{}\n{}",
            self.name,
            args.join(" "),
            out.status,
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

    fn new_rune(&self, title: &str) -> String {
        let v = self.json(&["new", "--project", "s:proj", title, "--commit"]);
        v["id"].as_str().unwrap().to_string()
    }

    fn file(&self, id: &str) -> PathBuf {
        let v = self.json(&["show", &format!("s:{id}")]);
        self.store().join(v["relPath"].as_str().unwrap())
    }

    fn read(&self, id: &str) -> String {
        fs::read_to_string(self.file(id)).unwrap()
    }

    /// Replace `old` by `new` in the rune's file; record it unless `draft`.
    fn write(&self, id: &str, old: &str, new: &str, draft: bool) {
        let path = self.file(id);
        let text = fs::read_to_string(&path).unwrap();
        assert!(text.contains(old), "{}: {old:?} not in\n{text}", self.name);
        fs::write(&path, text.replacen(old, new, 1)).unwrap();
        if !draft {
            self.ok(&["commit", &format!("s:{id}"), "-m", "edit"]);
        }
    }

    /// `sync --json`: (exit code, report).
    fn sync(&self) -> (i32, Value) {
        let out = self.run(&["sync", "--store", "s", "--json"]);
        let v: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
            panic!(
                "{}: {e}: {}\n{}",
                self.name,
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            )
        });
        assert!(v.get("error").is_none(), "{}: {v}", self.name);
        (out.status.code().unwrap_or(-1), v)
    }

    fn changes(&self) -> usize {
        Engine::open(&self.store())
            .unwrap()
            .change_set()
            .unwrap()
            .len()
    }

    /// Every file of the store on disk (not `.pijul`), by relative path.
    fn files(&self) -> BTreeMap<String, Vec<u8>> {
        fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
            for e in fs::read_dir(dir).unwrap().flatten() {
                let p = e.path();
                let rel = p.strip_prefix(root).unwrap().to_string_lossy().to_string();
                if rel == ".pijul-runes" {
                    continue;
                }
                if p.is_dir() {
                    walk(root, &p, out);
                } else {
                    out.insert(rel, fs::read(&p).unwrap());
                }
            }
        }
        let mut out = BTreeMap::new();
        walk(&self.store(), &self.store(), &mut out);
        out
    }

    /// `list --json` and `show --json` of every rune, without the absolute
    /// `path` (each replica lives elsewhere).
    fn views(&self) -> Value {
        let list = strip(self.json(&["list", "--store", "s", "--all"]));
        let mut shows = Vec::new();
        for item in list["items"].as_array().unwrap() {
            let id = item["id"].as_str().unwrap();
            shows.push(strip(self.json(&["show", &format!("s:{id}")])));
        }
        serde_json::json!({"list": list, "show": shows})
    }
}

fn strip(mut v: Value) -> Value {
    match &mut v {
        Value::Object(m) => {
            m.remove("path");
            for x in m.values_mut() {
                *x = strip(x.take());
            }
        }
        Value::Array(a) => {
            for x in a.iter_mut() {
                *x = strip(x.take());
            }
        }
        _ => {}
    }
    v
}

/// A hub with store `s` holding one rune with a prose paragraph, and `n`
/// replicas cloned from it over a local path.
fn network(test: &str, n: usize) -> (Machine, Vec<Machine>, String) {
    network_with(test, n, "Shared rune", "\nThe plan is unchanged.\n")
}

/// [`network`] with the rune's title and the text added to its body.
fn network_with(test: &str, n: usize, title: &str, body: &str) -> (Machine, Vec<Machine>, String) {
    let hub = Machine::new(test, "hub");
    hub.ok(&[
        "store",
        "init",
        "s",
        "--path",
        hub.store().to_str().unwrap(),
        "--default",
    ]);
    let id = hub.new_rune(title);
    let path = hub.file(&id);
    let text = fs::read_to_string(&path).unwrap();
    fs::write(&path, format!("{text}{body}")).unwrap();
    hub.ok(&["commit", &format!("s:{id}"), "-m", "body"]);
    // The comment section exists before anyone comments concurrently (see
    // `first_comments_made_concurrently_conflict_on_the_heading`).
    hub.ok(&["comment", &format!("s:{id}"), "-m", "opened"]);
    let mut out = Vec::new();
    for i in 0..n {
        let m = Machine::new(test, &format!("r{i}"));
        m.ok(&[
            "store",
            "clone",
            hub.store().to_str().unwrap(),
            "--name",
            "s",
            "--path",
            m.store().to_str().unwrap(),
            "--default",
        ]);
        out.push(m);
    }
    (hub, out, id)
}

fn moved(v: &Value) -> bool {
    v["pulled"].as_u64() != Some(0) || v["pushed"].as_u64() != Some(0)
}

/// Sync the replicas in `order`, round after round, until a whole round
/// moves nothing; returns every report. At most 8 rounds.
fn sync_until_quiet(ms: &[Machine], order: &[usize]) -> Vec<(usize, i32, Value)> {
    let mut all = Vec::new();
    for _ in 0..8 {
        let mut any = false;
        for &i in order {
            let (code, v) = ms[i].sync();
            any |= moved(&v);
            all.push((i, code, v));
        }
        if !any {
            return all;
        }
    }
    panic!("syncing did not settle in 8 rounds");
}

/// Same bytes and the same views on every replica and the hub.
fn assert_converged(hub: &Machine, ms: &[Machine]) {
    let files = hub.files();
    let views = hub.views();
    for m in ms {
        assert_eq!(m.files(), files, "{} differs from the hub", m.name);
        assert_eq!(m.views(), views, "{}'s views differ", m.name);
    }
}

/// A second sync on every replica moves nothing, builds no resolution and
/// changes no change count.
fn assert_second_sync_is_noop(ms: &[Machine]) {
    let before: Vec<usize> = ms.iter().map(Machine::changes).collect();
    for m in ms {
        let (code, v) = m.sync();
        assert!(!moved(&v), "{}: {v}", m.name);
        assert!(v["merge"].is_null(), "{}: {v}", m.name);
        assert_ne!(code, 1, "{v}");
    }
    let after: Vec<usize> = ms.iter().map(Machine::changes).collect();
    assert_eq!(before, after, "a quiet sync made changes");
}

fn field_case(test: &str, edits: &[(usize, &[&str])], order: &[usize]) -> (Vec<Machine>, String) {
    let (hub, ms, id) = network(test, 3);
    for (i, args) in edits {
        let mut all = vec!["edit", &id, "-m", "field edit"];
        all.extend_from_slice(args);
        // `edit` takes `s:<id>`.
        let sid = format!("s:{id}");
        all[1] = &sid;
        ms[*i].ok(&all);
    }
    let reports = sync_until_quiet(&ms, order);
    for (_, code, v) in &reports {
        assert_eq!(*code, 0, "{v}");
        assert!(v["merge"]["conflicts"]
            .as_array()
            .is_none_or(|c| c.is_empty()));
    }
    assert_converged(&hub, &ms);
    assert_second_sync_is_noop(&ms);
    (ms, id)
}

#[test]
fn different_fields_converge() {
    let (ms, id) = field_case(
        "sm-fields",
        &[(0, &["--label", "alpha"]), (1, &["--status", "wip"])],
        &[2, 0, 1],
    );
    let v = ms[2].json(&["show", &format!("s:{id}")]);
    assert_eq!(v["status"]["state"], "wip", "{v}");
    assert!(v["labels"].to_string().contains("alpha"), "{v}");
}

#[test]
fn status_and_assignee_pair_converges() {
    let (ms, id) = field_case(
        "sm-pair",
        &[
            (0, &["--status", "closed"]),
            (1, &["--assignee", "r1@example.com"]),
        ],
        &[1, 2, 0],
    );
    // One change set the whole pair: closed and unassigned, or open and
    // r1's; never closed and r1's.
    let v = ms[0].json(&["show", &format!("s:{id}")]);
    let closed = v["status"]["state"] == "closed";
    let assigned = v["assignee"].as_str().is_some_and(|a| a.contains("r1"));
    assert!(closed != assigned, "{v}");
}

#[test]
fn label_and_dep_sets_merge_per_element() {
    let (hub, ms, id) = network("sm-sets", 3);
    let d: Vec<String> = (0..3).map(|i| hub.new_rune(&format!("Dep {i}"))).collect();
    let sid = format!("s:{id}");
    hub.ok(&[
        "edit", &sid, "-m", "sets", "--label", "x", "--label", "y", "--dep", &d[0], "--dep", &d[1],
    ]);
    for m in &ms {
        m.sync();
    }
    ms[0].ok(&[
        "edit",
        &sid,
        "-m",
        "a",
        "--label",
        "a",
        "--remove-label",
        "x",
        "--dep",
        &d[2],
        "--remove-dep",
        &d[0],
    ]);
    ms[1].ok(&[
        "edit",
        &sid,
        "-m",
        "b",
        "--label",
        "b",
        "--remove-label",
        "y",
        "--remove-dep",
        &d[1],
    ]);
    sync_until_quiet(&ms, &[0, 2, 1]);
    assert_converged(&hub, &ms);
    assert_second_sync_is_noop(&ms);
    let v = ms[2].json(&["show", &sid]);
    let labels: BTreeSet<String> = v["labels"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l.as_str().unwrap().to_string())
        .collect();
    assert_eq!(labels, ["a", "b"].map(String::from).into(), "{v}");
    let deps: Vec<&str> = v["deps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["id"].as_str().unwrap())
        .collect();
    assert_eq!(deps.len(), 1, "{v}");
    assert!(
        d[2].ends_with(deps[0]) || deps[0].ends_with(d[2].as_str()),
        "{v}"
    );
}

/// Three comments made concurrently end in one order everywhere, and a
/// replica's unrecorded draft of the same rune survives every sync.
#[test]
fn concurrent_comments_converge_and_keep_a_draft() {
    let (hub, ms, id) = network("sm-comments", 3);
    let sid = format!("s:{id}");
    for (i, m) in ms.iter().enumerate() {
        m.ok(&["comment", &sid, "-m", &format!("comment from r{i}")]);
    }
    // r2 also has an unrecorded edit of the title line.
    ms[2].write(&id, "# Shared rune", "# Shared rune (draft of r2)", true);
    for _ in 0..4 {
        for i in [2, 1, 0] {
            let (code, v) = ms[i].sync();
            assert_eq!(code, 0, "{v}");
            assert!(
                ms[2].read(&id).contains("(draft of r2)"),
                "the draft was lost:\n{}",
                ms[2].read(&id)
            );
        }
    }
    let text = ms[2].read(&id);
    for i in 0..3 {
        assert_eq!(
            text.matches(&format!("comment from r{i}")).count(),
            1,
            "{text}"
        );
    }
    // Recorded, the draft travels like any edit.
    ms[2].ok(&["commit", &sid, "-m", "draft"]);
    sync_until_quiet(&ms, &[2, 0, 1]);
    assert_converged(&hub, &ms);
    assert_second_sync_is_noop(&ms);
}

/// The lines of `text` outside fenced code blocks that are exactly
/// `## Comments`.
fn comment_headings(text: &str) -> Vec<usize> {
    let mut fenced = false;
    let mut out = Vec::new();
    for (i, line) in text.lines().enumerate() {
        if line.starts_with("```") {
            fenced = !fenced;
        } else if !fenced && line == "## Comments" {
            out.push(i);
        }
    }
    out
}

/// A rune whose title, body or code mentions "Comments" still gets its own
/// `## Comments` section, and concurrent comments on it merge without a
/// prose conflict (e2e retest N2).
#[test]
fn comments_section_is_the_level_two_heading_whatever_the_title() {
    let cases = [
        ("title", "Comments", "\nPlain body.\n"),
        ("lower", "comments", "\nPlain body.\n"),
        ("hashes", "## Comments", "\nPlain body.\n"),
        ("level3", "Notes", "\n### Comments\n\nOld notes.\n"),
        ("fenced", "Fenced", "\n```\n## Comments\n```\n"),
    ];
    for (tag, title, body) in cases {
        let (hub, ms, id) = network_with(&format!("sm-cmt-{tag}"), 2, title, body);
        let sid = format!("s:{id}");
        let text = hub.read(&id);
        let heads = comment_headings(&text);
        assert_eq!(heads.len(), 1, "{tag}:\n{text}");
        assert!(
            text.lines().nth(heads[0] + 2) == Some("opened"),
            "{tag}: the first comment is not under the section:\n{text}"
        );
        assert!(text.contains(body.trim_start()), "{tag}:\n{text}");
        // Twice on one replica, then concurrently on both.
        ms[0].ok(&["comment", &sid, "-m", "second"]);
        ms[0].ok(&["comment", &sid, "-m", "from r0"]);
        ms[1].ok(&["comment", &sid, "-m", "from r1"]);
        for (i, code, v) in sync_until_quiet(&ms, &[0, 1]) {
            assert_eq!(code, 0, "{tag}: r{i}: {v}");
        }
        let text = ms[1].read(&id);
        assert_eq!(comment_headings(&text).len(), 1, "{tag}:\n{text}");
        let section = &text[text.find("\n## Comments\n").unwrap()..];
        for c in ["opened", "second", "from r0", "from r1"] {
            assert_eq!(section.matches(c).count(), 1, "{tag}: {c}:\n{text}");
        }
        assert_eq!(ms[0].files(), ms[1].files(), "{tag}");
    }
}

/// Two replicas rewrite the same paragraph: every replica reports the same
/// conflict (same prompt), exits 3, and all converge after one resolves it.
#[test]
fn prose_conflict_is_reported_alike_and_converges_after_a_resolution() {
    let (hub, ms, id) = network("sm-prose", 3);
    ms[0].write(&id, "The plan is unchanged.", "The plan is A.", false);
    ms[1].write(&id, "The plan is unchanged.", "The plan is B.", false);
    let reports = sync_until_quiet(&ms, &[0, 1, 2]);
    // The first prose prompt each replica was given.
    let mut prompts: BTreeMap<usize, String> = BTreeMap::new();
    for (i, _, v) in &reports {
        for c in v["merge"]["conflicts"].as_array().into_iter().flatten() {
            if c["area"] == "prose" {
                prompts
                    .entry(*i)
                    .or_insert_with(|| c["prompt"].as_str().unwrap().to_string());
            }
        }
    }
    assert_eq!(
        prompts.keys().copied().collect::<Vec<_>>(),
        vec![0, 1, 2],
        "{reports:?}"
    );
    let first = prompts[&0].clone();
    assert!(first.contains("To resolve"), "{first}");
    for p in prompts.values() {
        assert_eq!(p, &first, "the reports differ");
    }
    for m in &ms {
        let (code, v) = m.sync();
        assert_eq!(code, 3, "{v}");
        assert!(v["conflicts"].to_string().contains(&id), "{v}");
    }
    // r2 resolves: both sentences, no markers.
    let text = ms[2].read(&id);
    let resolved: String = text
        .lines()
        .filter(|l| {
            !(l.starts_with(">>>>>>>") || l.starts_with("=======") || l.starts_with("<<<<<<<"))
        })
        .map(|l| format!("{l}\n"))
        .collect();
    assert!(resolved.contains("The plan is A.") && resolved.contains("The plan is B."));
    fs::write(ms[2].file(&id), &resolved).unwrap();
    ms[2].ok(&["commit", &format!("s:{id}"), "-m", "resolve"]);
    let reports = sync_until_quiet(&ms, &[2, 0, 1]);
    assert!(reports.iter().rev().take(3).all(|(_, code, _)| *code == 0));
    assert_converged(&hub, &ms);
    assert_eq!(ms[0].read(&id), resolved);
    assert_second_sync_is_noop(&ms);
}

// --- seeded randomized version --------------------------------------------

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| match v.strip_prefix("0x") {
            Some(hex) => u64::from_str_radix(hex, 16).ok(),
            None => v.parse().ok(),
        })
        .unwrap_or(default)
}

fn has_markers(text: &str) -> bool {
    text.lines()
        .any(|l| l.starts_with(">>>>>>>") || l.starts_with("<<<<<<<"))
}

fn unmark(text: &str) -> String {
    let lines: Vec<&str> = text
        .lines()
        .filter(|l| {
            !(l.starts_with(">>>>>>>") || l.starts_with("=======") || l.starts_with("<<<<<<<"))
        })
        .collect();
    // In the frontmatter, as a person would: one root line, first (a move
    // rewrites it, so pijul can order a concurrent field line above it:
    // keeping lines in that order makes a frontmatter whose first node is a
    // field), and one closing brace, last. Moves go to `other`, so its root
    // line is the newer one.
    let end = (lines.first() == Some(&"---"))
        .then(|| {
            lines
                .iter()
                .skip(1)
                .position(|l| *l == "---")
                .map(|p| p + 1)
        })
        .flatten();
    let mut out: Vec<&str> = lines.clone();
    if let Some(end) = end {
        let fm = &lines[1..end];
        let is_root = |l: &str| !l.starts_with(' ') && l.ends_with(" {");
        let roots: Vec<&str> = fm.iter().copied().filter(|l| is_root(l)).collect();
        let root = roots
            .iter()
            .find(|l| l.contains("\"other-"))
            .or(roots.first())
            .copied();
        if let Some(root) = root {
            out = vec!["---", root];
            out.extend(fm.iter().copied().filter(|l| !is_root(l) && *l != "}"));
            out.push("}");
            out.extend(&lines[end..]);
        }
    }
    out.iter().map(|l| format!("{l}\n")).collect()
}

/// What one trial ended with: converged, or a failure the classifier knows
/// (its id), or not.
fn sync_trial(seed: u64, rounds: usize) -> Result<(), Failure> {
    let mut rng = Rng(seed);
    let (hub, ms, first) = network(&format!("sm-fuzz-{seed:x}"), 3);
    let mut ids = vec![first];
    // Per replica: the marker text of its unrecorded draft, if any.
    let mut drafts: Vec<Option<(String, String)>> = vec![None; ms.len()];
    let mut prose_resolved: BTreeSet<String> = BTreeSet::new();
    for round in 0..rounds {
        let r = rng.below(ms.len());
        let m = &ms[r];
        // A rune this replica has.
        let mine: Vec<String> = m.json(&["list", "--store", "s", "--all"])["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| i["id"].as_str().unwrap().to_string())
            .collect();
        let id = mine[rng.below(mine.len())].clone();
        let sid = format!("s:{id}");
        let has_conflict = has_markers(&m.read(&id));
        match rng.below(10) {
            0 => {
                let new = m.new_rune(&format!("Rune {round}"));
                let path = m.file(&new);
                let text = fs::read_to_string(&path).unwrap();
                fs::write(&path, format!("{text}\nThe plan is new.\n")).unwrap();
                m.ok(&["commit", &format!("s:{new}"), "-m", "body"]);
                m.ok(&["comment", &format!("s:{new}"), "-m", "opened"]);
                ids.push(new);
            }
            1 => {
                let st = ["todo", "wip", "closed"][rng.below(3)];
                m.ok(&["edit", &sid, "-m", "s", "--status", st]);
            }
            2 => {
                let who = format!("r{}@example.com", rng.below(3));
                m.ok(&["edit", &sid, "-m", "a", "--assignee", &who]);
            }
            3 => {
                let l = format!("l{}", rng.below(3));
                let flag = if rng.below(2) == 0 {
                    "--label"
                } else {
                    "--remove-label"
                };
                m.ok(&["edit", &sid, "-m", "l", flag, &l]);
            }
            4 | 5 => {
                m.ok(&["comment", &sid, "-m", &format!("c{round} by r{r}")]);
            }
            6 if drafts[r].is_none() && !has_conflict => {
                // An unrecorded edit of the title line.
                let mark = format!("(draft {round})");
                let text = m.read(&id);
                if let Some(line) = text.lines().find(|l| l.starts_with("# ")) {
                    let line = line.to_string();
                    m.write(&id, &line, &format!("{line} {mark}"), true);
                    drafts[r] = Some((id.clone(), mark));
                }
            }
            7 if !has_conflict && drafts[r].as_ref().is_none_or(|(d, _)| *d != id) => {
                let text = m.read(&id);
                if let Some(line) = text.lines().find(|l| l.starts_with("The plan")) {
                    let line = line.to_string();
                    m.write(&id, &line, &format!("The plan is {round} (r{r})."), false);
                }
            }
            _ => {
                m.sync();
            }
        }
        for (i, d) in drafts.iter().enumerate() {
            if let Some((id, mark)) = d {
                let text = ms[i].read(id);
                assert!(
                    text.contains(mark.as_str()),
                    "r{i} lost its draft {mark}:\n{text}"
                );
            }
        }
    }
    // Record the drafts, then a person resolves what conflicts, then sync.
    for (i, d) in drafts.iter().enumerate() {
        if let Some((id, _)) = d {
            ms[i].ok(&["commit", &format!("s:{id}"), "-m", "draft"]);
        }
    }
    for attempt in 0..3 {
        let order: Vec<usize> = (0..ms.len()).collect();
        let quiet = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            sync_until_quiet(&ms, &order);
        }));
        if quiet.is_err() {
            return Err(failure(
                FailureKind::NotConverged,
                BTreeSet::new(),
                &prose_resolved,
                &ms,
            ));
        }
        let mut any = false;
        for id in &ids {
            let text = ms[0].read(id);
            if has_markers(&text) {
                any = true;
                fs::write(ms[0].file(id), unmark(&text)).unwrap();
                ms[0].ok(&["commit", &format!("s:{id}"), "-m", "resolve"]);
                prose_resolved.insert(id.clone());
            }
        }
        if !any || attempt == 2 {
            break;
        }
    }
    let hub_files = hub.files();
    let mut differ = BTreeSet::new();
    for m in &ms {
        for (k, v) in m.files() {
            if hub_files.get(&k) != Some(&v) {
                differ.insert(layout::path_id(Path::new(&k)).unwrap_or(k));
            }
        }
    }
    if differ.is_empty() {
        let views = hub.views();
        for m in &ms {
            let mine = m.views();
            if mine != views {
                let mut f = failure(
                    FailureKind::NotSettled,
                    BTreeSet::new(),
                    &prose_resolved,
                    &ms,
                );
                f.detail = format!("{}:\n{mine}\nhub:\n{views}", m.name);
                return Err(f);
            }
        }
        return Ok(());
    }
    Err(failure(
        FailureKind::Divergence,
        differ,
        &prose_resolved,
        &ms,
    ))
}

/// A failure with the rn-c3w symptoms the replicas' renderings show.
fn failure(
    kind: FailureKind,
    files: BTreeSet<String>,
    prose_resolved: &BTreeSet<String>,
    ms: &[Machine],
) -> Failure {
    let mut symptoms: BTreeMap<String, BTreeSet<Symptom>> = BTreeMap::new();
    for f in &files {
        let (mut zombie, mut cycle, mut clean, mut visible) = (false, false, false, true);
        for m in ms {
            let engine = Engine::open(&m.store()).unwrap();
            let Ok(path) = m
                .json(&["show", &format!("s:{f}")])
                .get("relPath")
                .and_then(|p| p.as_str().map(PathBuf::from))
                .ok_or(())
            else {
                continue;
            };
            let kinds = testing::conflict_kinds(&engine, &path).unwrap_or_default();
            zombie |= kinds.contains(&1);
            cycle |= kinds.contains(&2);
            let text = fs::read_to_string(m.store().join(&path)).unwrap_or_default();
            clean |= !has_markers(&text);
            visible &= has_markers(&text);
        }
        let e = symptoms.entry(f.clone()).or_default();
        if zombie && clean {
            e.insert(Symptom::PullOrderDeletionConflict);
        }
        if zombie && visible {
            e.insert(Symptom::VisibleDeletionConflictByOrder);
        }
        if cycle {
            e.insert(Symptom::CycleOrReorder);
        }
    }
    Failure {
        kind,
        files,
        prose_resolved: prose_resolved.clone(),
        symptoms,
        detail: String::new(),
    }
}

#[test]
fn seeded_sync_fuzz_converges() {
    let seed = env_u64("RUNES_SYNC_FUZZ_SEED", 0x5eed);
    let trials = env_u64("RUNES_SYNC_FUZZ_TRIALS", 3);
    let rounds = env_u64("RUNES_SYNC_FUZZ_ROUNDS", 30) as usize;
    eprintln!("sync fuzz: seed {seed:#x}, {trials} trials of {rounds} rounds");
    let (mut known, mut unknown) = (0, Vec::new());
    for t in 0..trials {
        match sync_trial(seed + t, rounds) {
            Ok(()) => {}
            Err(f) => match classify(&f) {
                Some(bug) => {
                    eprintln!("trial {:#x}: known {}", seed + t, bug.id);
                    known += 1;
                }
                None => unknown.push((seed + t, f)),
            },
        }
    }
    eprintln!("sync fuzz: known={known} unknown={}", unknown.len());
    assert!(unknown.is_empty(), "unknown failures: {unknown:?}");
}

// --- the extended sync fuzz (review T1) -------------------------------------
//
// `seeded_sync_fuzz_full` adds what the replica fuzz and the trial above
// never do: unrecorded drafts that edit both the body and the frontmatter
// (and stay drafts across other commands and pulls), merge on save (an
// `edit -e` whose replica syncs while the editor is open), pulls through
// the real exchange (`apply_incoming`'s placement and fold), non-canonical
// frontmatter (unknown fields, odd spacing, bare identifiers, a child
// block), tombstones and archives. At the end it compares the files on
// disk byte for byte on every replica and the hub, checks after every
// operation that every line a person wrote in a draft is still in its
// file, and that the index after catch-up equals a cold rebuild
// (`runes store doctor`). Environment: `RUNES_SYNC_FUZZ_FULL_SEED`
// (default 0xf011), `..._TRIALS` (default 2), `..._ROUNDS` (default 24).
// Timestamps are the wall clock (the CLI has no test clock), so a trial
// replays its operations but not its change hashes.

/// The frontmatter's closing `}` line index.
fn fm_close(text: &str) -> Option<usize> {
    let lines: Vec<&str> = text.lines().collect();
    if lines.first() != Some(&"---") {
        return None;
    }
    let end = lines.iter().skip(1).position(|l| *l == "---")? + 1;
    lines[..end].iter().rposition(|l| *l == "}")
}

/// `text` with `add` inserted before the frontmatter's closing `}`.
fn with_field_lines(text: &str, add: &[String]) -> Option<String> {
    let at = fm_close(text)?;
    let mut lines: Vec<String> = text.lines().map(String::from).collect();
    for (i, l) in add.iter().enumerate() {
        lines.insert(at + i, l.clone());
    }
    Some(lines.join("\n") + "\n")
}

/// `text` with `add` inserted after the title line.
fn with_body_line(text: &str, add: &str) -> Option<String> {
    let at = text.lines().position(|l| l.starts_with("# "))?;
    let mut lines: Vec<String> = text.lines().map(String::from).collect();
    lines.insert(at + 1, String::new());
    lines.insert(at + 2, add.to_string());
    Some(lines.join("\n") + "\n")
}

/// Non-canonical frontmatter lines.
fn odd_fields(rng: &mut Rng, tag: &str) -> Vec<String> {
    match rng.below(4) {
        0 => vec![format!("  note{tag}    \"odd spacing\"")],
        1 => vec![format!("  prio{tag} high")],
        2 => vec![
            format!("  meta{tag} {{"),
            "    k \"v\"".to_string(),
            "  }".to_string(),
        ],
        _ => vec![format!("  zz{tag} \"unknown\" 3")],
    }
}

/// An `edit -e` whose editor waits for `go`, then inserts `line` after the
/// title: started, the replica syncs, then the editor saves (merge on save
/// when the sync brought a change to the rune).
fn edit_with_sync_meanwhile(m: &Machine, sid: &str, line: &str, n: usize) -> Output {
    let dir = m.env.home().join(format!("ed-{n}"));
    fs::create_dir_all(&dir).unwrap();
    let (script, started, go) = (dir.join("ed.sh"), dir.join("started"), dir.join("go"));
    fs::write(
        &script,
        format!(
            "#!/bin/sh\ntouch '{}'\nn=0\nwhile [ ! -e '{}' ] && [ $n -lt 1500 ]; do sleep 0.02; n=$((n+1)); done\n\
             awk 'BEGIN{{d=0}} {{print}} d==0 && index($0, \"# \") == 1 {{print \"\"; print \"{line}\"; d=1}}' \"$1\" > \"$1.new\" && mv \"$1.new\" \"$1\"\n",
            started.display(),
            go.display()
        ),
    )
    .unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let child = m
        .runes()
        .env("EDITOR", &script)
        .args(["edit", sid, "-e", "-m", "editor"])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let t = std::time::Instant::now();
    while !started.exists() && t.elapsed() < std::time::Duration::from_secs(20) {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    m.sync();
    fs::write(&go, "").unwrap();
    child.wait_with_output().unwrap()
}

/// A draft: (replica, rune id, lines the person wrote).
type Draft = (usize, String, Vec<String>);

fn full_failure(kind: FailureKind, files: BTreeSet<String>, detail: String) -> Failure {
    Failure {
        kind,
        files,
        prose_resolved: BTreeSet::new(),
        symptoms: BTreeMap::new(),
        detail,
    }
}

/// The text of rune `id` on `m`, following a move to the other project
/// (the short id stays).
fn text_following_moves(m: &Machine, id: &str) -> String {
    let short = id.rsplit('-').next().unwrap_or(id);
    for cand in [
        id.to_string(),
        format!("proj-{short}"),
        format!("other-{short}"),
    ] {
        let out = m.run(&["show", &format!("s:{cand}"), "--json"]);
        if out.status.success() {
            let v: Value = serde_json::from_slice(&out.stdout).unwrap();
            if let Some(rel) = v["relPath"].as_str() {
                return fs::read_to_string(m.store().join(rel)).unwrap_or_default();
            }
        }
    }
    String::new()
}

fn check_drafts(ms: &[Machine], drafts: &[Draft]) -> Result<(), Failure> {
    for (r, id, lines) in drafts {
        let text = text_following_moves(&ms[*r], id);
        for l in lines {
            if !text.lines().any(|x| x == l) {
                return Err(full_failure(
                    FailureKind::DraftLost,
                    BTreeSet::from([id.clone()]),
                    format!("r{r} lost draft line {l:?}:\n{text}"),
                ));
            }
        }
    }
    Ok(())
}

/// No change on any channel is a draft fold's temporary change, and none
/// inserts a conflict-marker line as text (`merge::relabel_markers`). The
/// person in this fuzz never writes a marker line, so any is Runes'.
fn check_recorded_changes<'a>(ms: impl Iterator<Item = &'a Machine>) -> Result<(), Failure> {
    for m in ms {
        let engine = Engine::open(&m.store()).unwrap();
        for h in testing::log(&engine).unwrap() {
            let text = testing::change_text(&engine, h).unwrap();
            let bad = text.lines().find(|l| {
                l.contains(runes_core::merge::DRAFT_AUTHOR)
                    || ["+ >>>>>>>", "+ =======", "+ <<<<<<<"]
                        .iter()
                        .any(|p| l.starts_with(p))
            });
            if let Some(line) = bad {
                return Err(full_failure(
                    FailureKind::MarkersRecorded,
                    BTreeSet::new(),
                    format!("{}: change {h:?} has {line:?}:\n{text}", m.name),
                ));
            }
        }
    }
    Ok(())
}

fn check_index(ms: &[Machine]) -> Result<(), Failure> {
    for m in ms {
        let caught_up = m.views();
        m.ok(&["store", "doctor", "s"]);
        let cold = m.views();
        if caught_up != cold {
            return Err(full_failure(
                FailureKind::IndexDiffersFromRebuild,
                BTreeSet::new(),
                format!(
                    "{}: after catch-up\n{caught_up}\ncold rebuild\n{cold}",
                    m.name
                ),
            ));
        }
    }
    Ok(())
}

fn sync_trial_full(seed: u64, rounds: usize, log: &mut Vec<String>) -> Result<(), Failure> {
    pin_clock(Some(seed));
    let res = sync_trial_full_pinned(seed, rounds, log);
    pin_clock(None);
    res
}

fn sync_trial_full_pinned(seed: u64, rounds: usize, log: &mut Vec<String>) -> Result<(), Failure> {
    let mut rng = Rng(seed);
    let (hub, ms, first) = network(&format!("smf-{seed:x}"), 3);
    // A second project to move runes to.
    let seeded = ms[0].json(&["new", "--project", "s:other", "Other", "--commit"]);
    let mut ids = vec![first, seeded["id"].as_str().unwrap().to_string()];
    for m in &ms {
        m.sync();
    }
    let mut drafts: Vec<Draft> = Vec::new();
    let mut prose_resolved: BTreeSet<String> = BTreeSet::new();
    // Runes whose person-recorded text came back as a cycle (rn-c3w bug 3).
    let mut came_back: BTreeSet<String> = BTreeSet::new();
    for round in 0..rounds {
        let r = rng.below(ms.len());
        let m = &ms[r];
        // By id: the default order is by file time, which a replay does
        // not repeat.
        let mut mine: Vec<String> = m.json(&["list", "--store", "s", "--all", "--sort", "id"])
            ["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| i["id"].as_str().unwrap().to_string())
            .collect();
        mine.sort();
        if mine.is_empty() {
            continue;
        }
        if let Some(bad) = mine.iter().find(|i| !i.contains('-')) {
            let files: String = m
                .files()
                .into_iter()
                .filter(|(p, _)| p.ends_with(".md"))
                .map(|(p, b)| format!("--- {p}\n{}", String::from_utf8_lossy(&b)))
                .collect();
            return Err(full_failure(
                FailureKind::CommandFailed,
                BTreeSet::new(),
                format!("r{r} lists a rune with id {bad:?}:\n{files}"),
            ));
        }
        let id = mine[rng.below(mine.len())].clone();
        let sid = format!("s:{id}");
        let text = m.read(&id);
        let has_conflict = has_markers(&text);
        let drafted = drafts.iter().any(|(dr, d, _)| *dr == r && *d == id);
        let tag = format!("{round}r{r}");
        let mut op = rng.below(17);
        log.push(format!("{round}: r{r} op {op} on {id}"));
        if has_conflict
            && fm_close(&text)
                .is_none_or(|c| text.lines().take(c).any(|l| l.starts_with(">>>>>>>")))
        {
            // An escalated frontmatter conflict: commands refuse the rune
            // until a person resolves it (done at the end); sync instead.
            log.push("  [escalated frontmatter]".into());
            op = 16;
        }
        match op {
            0 => {
                let new = m.new_rune(&format!("Rune {round}"));
                ids.push(new);
            }
            1 => {
                let st = ["todo", "wip", "closed", "wip:review"][rng.below(4)];
                m.ok(&["edit", &sid, "-m", "s", "--status", st]);
            }
            2 => {
                let who = format!("r{}@example.com", rng.below(3));
                m.ok(&["edit", &sid, "-m", "a", "--assignee", &who]);
            }
            3 => {
                let l = format!("l{}", rng.below(3));
                let flag = ["--label", "--remove-label"][rng.below(2)];
                m.ok(&["edit", &sid, "-m", "l", flag, &l]);
            }
            4 | 5 => {
                m.ok(&["comment", &sid, "-m", &format!("c{tag}")]);
            }
            6 | 7 if !drafted && !has_conflict => {
                // A draft: a body line and frontmatter lines, unrecorded.
                let body = format!("Draft line {tag}.");
                let mut fields = vec![format!("  draft{tag} \"x\"")];
                if rng.below(2) == 0 {
                    fields.extend(odd_fields(&mut rng, &tag));
                }
                let new = with_body_line(&text, &body).and_then(|t| with_field_lines(&t, &fields));
                if let Some(new) = new {
                    fs::write(m.file(&id), new).unwrap();
                    let mut lines = vec![body];
                    lines.extend(fields);
                    drafts.push((r, id.clone(), lines));
                    log.push("  [draft]".into());
                }
            }
            8 if !drafted && !has_conflict => {
                // Recorded non-canonical frontmatter.
                let fields = odd_fields(&mut rng, &tag);
                if let Some(new) = with_field_lines(&text, &fields) {
                    fs::write(m.file(&id), new).unwrap();
                    m.ok(&["commit", &sid, "-m", "odd"]);
                    log.push("  [odd frontmatter]".into());
                }
            }
            9 if !drafted && !has_conflict => {
                let line = format!("Editor line {tag}.");
                // Decision 163: a session that began on a draft (here, a
                // draft this replica keeps under the rune's id before a
                // move) is refused when the sync changes the file, and kept
                // in its draft file. Only that refusal is expected.
                let on_draft = m.json(&["show", &sid])["modified"] == true;
                let out = edit_with_sync_meanwhile(m, &sid, &line, round);
                let stderr = String::from_utf8_lossy(&out.stderr);
                if !out.status.success()
                    && on_draft
                    && stderr.contains("changed while the editor was open")
                    && stderr.contains("Your edits are saved in")
                {
                    log.push("  [editor refused: began on a draft]".into());
                } else if !out.status.success() {
                    return Err(full_failure(
                        FailureKind::CommandFailed,
                        BTreeSet::from([id.clone()]),
                        format!(
                            "edit -e: {}\n{}",
                            out.status,
                            String::from_utf8_lossy(&out.stderr)
                        ),
                    ));
                }
                let notes = stderr.to_string();
                log.push(format!(
                    "  [editor{}]",
                    if notes.contains("merged") {
                        " merged"
                    } else {
                        ""
                    }
                ));
                // A refused session's text is in the file the refusal
                // names, not in the rune.
                let kept = match stderr
                    .lines()
                    .find_map(|l| l.strip_prefix("Your edits are saved in: "))
                {
                    Some(saved) if !out.status.success() => {
                        fs::read_to_string(saved.trim()).unwrap_or_default()
                    }
                    _ => m.read(&id),
                };
                if !kept.lines().any(|l| l == line) {
                    return Err(full_failure(
                        FailureKind::DraftLost,
                        BTreeSet::from([id.clone()]),
                        format!("editor line {line:?} lost:\n{kept}"),
                    ));
                }
            }
            10 if !drafted && !has_conflict => {
                let line = text
                    .lines()
                    .find(|l| l.starts_with("The plan"))
                    .map(String::from);
                if let Some(line) = line {
                    m.write(&id, &line, &format!("The plan is {tag}."), false);
                }
            }
            12 if !drafted && !has_conflict && !id.starts_with("other-") => {
                let v = m.json(&["move", &sid, "--project", "s:other"]);
                if let Some(new) = v["id"].as_str().or(v["newId"].as_str()) {
                    ids.push(new.to_string());
                }
                // The old id still finds the rune (`show` follows a move),
                // but the final sweep reads each rune once.
                ids.retain(|x| *x != id);
                log.push("  [move]".into());
                if std::env::var("RUNES_SYNC_FUZZ_TRACE").is_ok() {
                    log.push(format!("    move json {v}"));
                }
            }
            11 if !drafted => {
                if rng.below(3) == 0 {
                    m.ok(&["delete", &sid, "--force", "-m", "tombstone"]);
                    log.push("  [tombstone]".into());
                } else {
                    m.ok(&["archive", &sid, "-m", "archive"]);
                    log.push("  [archive]".into());
                }
            }
            _ => {
                let (_, v) = m.sync();
                let folded = v["merge"]["draftKept"].as_bool() == Some(true);
                log.push(format!(
                    "  [sync pulled={} {}]",
                    v["pulled"],
                    if folded { "fold" } else { "" }
                ));
            }
        }
        check_drafts(&ms, &drafts)?;
    }
    // Record the drafts, sync, a person resolves what conflicts, sync. A
    // draft a fold left markers in is resolved first: `commit` refuses
    // markers that are not a recorded conflict.
    for (r, id, _) in &drafts {
        let text = text_following_moves(&ms[*r], id);
        if has_markers(&text) {
            let short = id.rsplit('-').next().unwrap_or(id);
            let path = ms[*r].files().into_keys().find(|k| {
                Path::new(k)
                    .file_name()
                    .is_some_and(|f| f.to_string_lossy().starts_with(&format!("{short}--")))
            });
            if let Some(path) = path {
                fs::write(ms[*r].store().join(&path), unmark(&text)).unwrap();
                // The markers can be the store's own conflict too: this is
                // a person's prose resolution (of the rune where it is now).
                prose_resolved.insert(layout::path_id(Path::new(&path)).unwrap_or(id.clone()));
            }
        }
        let out = ms[*r].run(&["commit", &format!("s:{id}"), "-m", "draft"]);
        if out.status.success() {
            note_came_back_as_cycle(&ms[*r], id, &mut came_back);
        }
        if !out.status.success() {
            return Err(full_failure(
                FailureKind::CommandFailed,
                BTreeSet::from([id.clone()]),
                String::from_utf8_lossy(&out.stderr).into_owned(),
            ));
        }
        // A commit leaves the file recorded: the working copy is what the
        // store draws (else the next pull takes it for a draft).
        let v = ms[*r].json(&["show", &format!("s:{id}")]);
        if v["modified"] != false {
            let rel = v["relPath"].as_str().unwrap_or_default().to_string();
            let engine = Engine::open(&ms[*r].store()).unwrap();
            let recorded = engine.recorded_text(Path::new(&rel)).ok().flatten();
            let written = fs::read_to_string(ms[*r].store().join(&rel)).unwrap_or_default();
            let mut f = full_failure(
                FailureKind::CommandFailed,
                BTreeSet::from([id.clone()]),
                format!(
                    "r{r}: {id} still modified after commit\n--- disk\n{}\n--- recorded\n{}",
                    written,
                    recorded.as_deref().unwrap_or_default()
                ),
            );
            // A truthful recorded hash exposes bug 3 here, before the next
            // sync folds this mismatch as a draft. Keep that observed failure,
            // with replay proof; unrelated command failures remain unknown.
            if prose_resolved.contains(id) && came_back.contains(id) {
                let replayed = testing::log(&engine)
                    .and_then(|log| testing::text_replayed(&engine, Path::new(&rel), &log));
                if let (Some(recorded), Ok(replayed)) = (&recorded, replayed) {
                    if recorded == &replayed && same_cycle_payload(&written, &replayed) {
                        f.kind = FailureKind::NotSettled;
                        f.prose_resolved.insert(id.clone());
                        f.symptoms
                            .insert(id.clone(), BTreeSet::from([Symptom::CycleOrReorder]));
                        f.detail.push_str("\nFresh replay reproduces the native cycle with every written payload line.\n");
                    }
                }
            }
            return Err(f);
        }
    }
    for attempt in 0..3 {
        let order: Vec<usize> = (0..ms.len()).collect();
        let quiet = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            sync_until_quiet(&ms, &order);
        }));
        if let Err(p) = quiet {
            let mut f = failure(
                FailureKind::NotConverged,
                BTreeSet::new(),
                &prose_resolved,
                &ms,
            );
            f.detail = p
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_default();
            return Err(f);
        }
        let mut any = false;
        for id in &ids {
            let text = ms[0].read(id);
            if has_markers(&text) {
                any = true;
                fs::write(ms[0].file(id), unmark(&text)).unwrap();
                ms[0].ok(&["commit", &format!("s:{id}"), "-m", "resolve"]);
                note_came_back_as_cycle(&ms[0], id, &mut came_back);
                prose_resolved.insert(id.clone());
            }
        }
        if !any || attempt == 2 {
            break;
        }
    }
    check_recorded_changes(std::iter::once(&hub).chain(&ms))?;
    let hub_files = hub.files();
    let mut differ = BTreeSet::new();
    for m in &ms {
        let mine = m.files();
        for k in mine.keys().chain(hub_files.keys()) {
            if hub_files.get(k) != mine.get(k) {
                differ.insert(layout::path_id(Path::new(k)).unwrap_or(k.clone()));
            }
        }
    }
    if !differ.is_empty() {
        let mut f = failure(
            FailureKind::Divergence,
            differ.clone(),
            &prose_resolved,
            &ms,
        );
        // rn-c3w bug 3 seen through drafts (0xf6042): a person's record
        // came back as a cycle, so the working copy holding their text no
        // longer matches any drawing of the recorded state, and the next
        // pull folds it as a draft. Only when the recorded states agree
        // everywhere and only working copies differ.
        for id in differ.intersection(&came_back) {
            if recorded_states_agree(std::iter::once(&hub).chain(&ms), id) {
                f.symptoms
                    .entry(id.clone())
                    .or_default()
                    .insert(Symptom::CycleOrReorder);
            }
        }
        for m in std::iter::once(&hub).chain(&ms) {
            for (k, v) in m.files() {
                if layout::path_id(Path::new(&k)).is_some_and(|i| differ.contains(&i)) {
                    f.detail.push_str(&format!(
                        "--- {} {k}\n{}",
                        m.name,
                        String::from_utf8_lossy(&v)
                    ));
                }
            }
        }
        return Err(f);
    }
    // Every line a person wrote is in the recorded rune, on every replica.
    for i in 0..ms.len() {
        let all: Vec<Draft> = drafts
            .iter()
            .map(|(_, id, l)| (i, id.clone(), l.clone()))
            .collect();
        check_drafts(&ms, &all)?;
    }
    check_index(&ms)?;
    let views = hub.views();
    for m in &ms {
        if m.views() != views {
            let mut f = failure(
                FailureKind::NotSettled,
                BTreeSet::new(),
                &prose_resolved,
                &ms,
            );
            f.detail = format!("{}'s views differ from the hub's", m.name);
            return Err(f);
        }
    }
    Ok(())
}

/// After `m` recorded the rune `id` from a person's text: whether that
/// record comes back as a cycle (a `>>>>>>> 0` block, the unlabelled
/// markers of rn-c3w bug 3) when the store's changes are replayed in the
/// replica's order on a fresh channel. If so, `id` goes in `came_back`.
fn note_came_back_as_cycle(m: &Machine, id: &str, came_back: &mut BTreeSet<String>) {
    let v = m.json(&["show", &format!("s:{id}")]);
    let Some(rel) = v["relPath"].as_str() else {
        return;
    };
    let Ok(engine) = Engine::open(&m.store()) else {
        return;
    };
    let Ok(log) = testing::log(&engine) else {
        return;
    };
    let rel = Path::new(rel);
    let written = fs::read_to_string(m.store().join(rel)).unwrap_or_default();
    if let Ok(t) = testing::text_replayed(&engine, rel, &log) {
        if !has_markers(&written) && t.lines().any(|l| l == ">>>>>>> 0") {
            came_back.insert(layout::path_id(rel).unwrap_or_else(|| id.to_string()));
        }
    }
}

/// A cycle may reorder lines; it must not excuse losing or duplicating one.
fn same_cycle_payload(written: &str, replayed: &str) -> bool {
    if has_markers(written) || !replayed.lines().any(|line| line == ">>>>>>> 0") {
        return false;
    }
    let mut expected: Vec<_> = written.lines().collect();
    let mut actual: Vec<_> = replayed
        .lines()
        .filter(|line| {
            !line.starts_with(">>>>>>>")
                && !line.starts_with("=======")
                && !line.starts_with("<<<<<<<")
        })
        .collect();
    expected.sort_unstable();
    actual.sort_unstable();
    expected == actual
}

/// Whether every machine's recorded text of rune `id` is the same.
fn recorded_states_agree<'a>(ms: impl Iterator<Item = &'a Machine>, id: &str) -> bool {
    let mut seen: BTreeSet<Option<String>> = BTreeSet::new();
    for m in ms {
        let rel = m.json(&["show", &format!("s:{id}")])["relPath"]
            .as_str()
            .map(PathBuf::from);
        let text = rel.and_then(|rel| {
            Engine::open(&m.store())
                .ok()?
                .recorded_text(&rel)
                .ok()
                .flatten()
        });
        seen.insert(text);
    }
    seen.len() == 1 && !seen.contains(&None)
}

/// 0xf6042 (40 rounds, 1 in 400 trials): rn-c3w bug 3 reached through an
/// escalated frontmatter conflict. A move of the rune rewrote its root line
/// while another replica recorded a nested block the field resolver does
/// not read (`meta6r0 { k "v" }`) under the old root line; the frontmatter
/// conflict holds that unread block and the root line, so the protocol
/// escalates it (it never deletes a line it does not read). A person
/// removes the markers in their draft and records it; replayed, that
/// record draws as a cycle (`>>>>>>> 0`). Graph-derived recorded hashes
/// now expose that mismatch immediately: it is still modified after commit.
/// Fresh replay reproduces the native cycle without losing payload lines.
/// Classified rn-c3w/3; replays exactly (pinned clock and randomness).
/// Not minimised further.
#[test]
fn full_fuzz_f6042_is_bug3_through_an_escalated_frontmatter_conflict() {
    let mut log = Vec::new();
    match sync_trial_full(0xf6042, 40, &mut log) {
        Ok(()) => panic!("0xf6042 converged: bug 3 no longer reached; update the pin"),
        Err(f) => {
            assert_eq!(f.kind, FailureKind::NotSettled, "{f:?}");
            assert_eq!(classify(&f).map(|b| b.id), Some("rn-c3w/3"), "{f:?}");
            // The same symptom never excuses a command error or comment loss.
            for kind in [FailureKind::CommandFailed, FailureKind::CommentsLost] {
                let mut unrelated = f.clone();
                unrelated.kind = kind;
                assert!(classify(&unrelated).is_none(), "{unrelated:?}");
            }
            assert!(same_cycle_payload(
                "kept\n\ncomment\n",
                ">>>>>>> 0\ncomment\n\nkept\n<<<<<<< 0\n"
            ));
            assert!(!same_cycle_payload(
                "kept\n\ncomment\n",
                ">>>>>>> 0\nkept\n\n<<<<<<< 0\n"
            ));
            assert!(!same_cycle_payload(
                "kept\n\ncomment\n",
                ">>>>>>> 0\nkept\n\ncomment\ncomment\n<<<<<<< 0\n"
            ));
        }
    }
}

/// Full fuzz seeds that failed on review second pass, replayed (operations
/// replay exactly; change hashes and timings do not, the CLI has no test
/// clock). In one run before the fix all five failed, and 0xf400d in four
/// of seven: a frontmatter line this resolver does not read (`prio3r0
/// high`), drawn after the closing brace by a conflict, was left out of the
/// field region, so a resolution was built around it, drew a conflict with
/// it, failed its own check, and every pull and push errored. It escalates
/// now (none of them in two runs).
#[test]
fn full_fuzz_unread_stray_line_escalates() {
    for seed in [0xf3029_u64, 0xf302c, 0xf3092, 0xf4061, 0xf400d] {
        let mut log = Vec::new();
        if let Err(f) = sync_trial_full(seed, 40, &mut log) {
            // Other unknowns of these seeds (see the report) are not this.
            assert!(
                !f.detail.contains("did not produce its block"),
                "0x{seed:x}: {:?} in {:?}\n{}\n{}",
                f.kind,
                f.files,
                f.detail,
                log.join("\n")
            );
        }
    }
}

#[test]
fn seeded_sync_fuzz_full() {
    let seed = env_u64("RUNES_SYNC_FUZZ_FULL_SEED", 0xf011);
    let trials = env_u64("RUNES_SYNC_FUZZ_FULL_TRIALS", 2);
    let rounds = env_u64("RUNES_SYNC_FUZZ_FULL_ROUNDS", 24) as usize;
    eprintln!("full sync fuzz: seed {seed:#x}, {trials} trials of {rounds} rounds");
    let (mut known, mut unknown) = (0, Vec::new());
    let mut tally: BTreeMap<String, usize> = BTreeMap::new();
    for t in 0..trials {
        let mut log = Vec::new();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            sync_trial_full(seed + t, rounds, &mut log)
        }));
        let res = res.unwrap_or_else(|p| {
            let msg = p
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_default();
            Err(full_failure(
                FailureKind::CommandFailed,
                BTreeSet::new(),
                msg,
            ))
        });
        for l in &log {
            if let Some(k) = l.trim().strip_prefix('[') {
                let k = k.trim_end_matches(']');
                let k = if k.starts_with("sync") {
                    if k.ends_with("fold") {
                        "sync fold"
                    } else if k.contains("pulled=0") {
                        "sync quiet"
                    } else {
                        "sync pulled"
                    }
                } else {
                    k
                };
                *tally.entry(k.to_string()).or_default() += 1;
            }
        }
        if std::env::var("RUNES_SYNC_FUZZ_TRACE").is_ok() {
            eprintln!("trial {:#x} ops:\n{}", seed + t, log.join("\n"));
        }
        match res {
            Ok(()) => {}
            Err(f) => match classify(&f) {
                Some(bug) => {
                    eprintln!("trial {:#x}: known {}", seed + t, bug.id);
                    known += 1;
                }
                None => {
                    eprintln!(
                        "trial {:#x}: UNKNOWN {:?} in {:?}\n{}\nops:\n{}",
                        seed + t,
                        f.kind,
                        f.files,
                        f.detail,
                        log.join("\n")
                    );
                    unknown.push((seed + t, f.kind));
                }
            },
        }
    }
    eprintln!(
        "full sync fuzz: trials={trials} known={known} unknown={} ops {tally:?}",
        unknown.len()
    );
    assert!(unknown.is_empty(), "unknown failures: {unknown:?}");
}

/// Known limit, not a defect of the wiring: a rune's first comment adds
/// the `## Comments` heading, so two first comments made concurrently both
/// insert it, and the heading is outside the comment section the resolver
/// orders: a prose conflict, reported alike on every replica (exit 3).
#[test]
fn first_comments_made_concurrently_conflict_on_the_heading() {
    let hub = Machine::new("sm-heading", "hub");
    hub.ok(&[
        "store",
        "init",
        "s",
        "--path",
        hub.store().to_str().unwrap(),
        "--default",
    ]);
    let id = hub.new_rune("No comments yet");
    let ms: Vec<Machine> = (0..2)
        .map(|i| {
            let m = Machine::new("sm-heading", &format!("r{i}"));
            m.ok(&[
                "store",
                "clone",
                hub.store().to_str().unwrap(),
                "--name",
                "s",
                "--path",
                m.store().to_str().unwrap(),
                "--default",
            ]);
            m
        })
        .collect();
    for (i, m) in ms.iter().enumerate() {
        m.ok(&[
            "comment",
            &format!("s:{id}"),
            "-m",
            &format!("first from r{i}"),
        ]);
    }
    let reports = sync_until_quiet(&ms, &[0, 1]);
    let prose = reports.iter().any(|(_, _, v)| {
        v["merge"]["conflicts"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|c| c["area"] == "prose")
    });
    assert!(prose, "{reports:?}");
    for m in &ms {
        assert_eq!(m.sync().0, 3);
    }
}

/// A pull killed between applying its batch and merge's post-apply step:
/// the draft is still on disk, and the next command that takes the write
/// lock (here `commit`) finishes the step first, so recording the draft
/// keeps the pulled change.
#[test]
fn a_pull_killed_before_the_merge_step_is_finished_by_the_next_write() {
    let (_hub, ms, id) = network("sm-kill", 2);
    let sid = format!("s:{id}");
    ms[0].ok(&["edit", &sid, "-m", "s", "--status", "wip"]);
    ms[0].sync();
    ms[1].write(&id, "# Shared rune", "# Shared rune (my draft)", true);
    let out = ms[1]
        .env
        .runes()
        .env("RUNES_USER", &ms[1].user)
        .env("RUNES_TEST_CRASH_AT", "exchange-after-commit")
        .args(["pull", "--store", "s"])
        .output()
        .unwrap();
    assert!(!out.status.success(), "the pull was not killed");
    assert!(ms[1].store().join(".pijul-runes/runes-applying").exists());
    assert!(ms[1].read(&id).contains("(my draft)"));
    ms[1].ok(&["commit", &sid, "-m", "mine"]);
    assert!(!ms[1].store().join(".pijul-runes/runes-applying").exists());
    let text = ms[1].read(&id);
    assert!(
        text.contains("(my draft)") && text.contains("status \"wip\""),
        "{text}"
    );
    ms[1].sync();
    ms[0].sync();
    assert_eq!(ms[0].read(&id), text);
}

#[test]
fn indexed_pull_keeps_a_prose_draft_with_preserved_size_and_mtime() {
    let (hub, ms, id) = network("sm-cached-draft", 1);
    let local = &ms[0];
    let path = local.file(&id); // Normal show primes the configured index.
    let before = fs::read_to_string(&path).unwrap();
    let mtime = fs::metadata(&path).unwrap().modified().unwrap();
    let draft = before.replace("The plan is unchanged.", "The plan is UNCHANGED.");
    assert_ne!(draft, before);
    assert_eq!(draft.len(), before.len());
    fs::write(&path, &draft).unwrap();
    fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(mtime)
        .unwrap();
    hub.ok(&[
        "comment",
        &format!("s:{id}"),
        "-m",
        "incoming cached-index comment",
    ]);
    local.ok(&["pull", "--store", "s"]);
    let disk = fs::read_to_string(&path).unwrap();
    assert!(disk.contains("The plan is UNCHANGED."), "{disk}");
    assert!(disk.contains("incoming cached-index comment"), "{disk}");
    let engine = Engine::open(&local.store()).unwrap();
    let rel = path.strip_prefix(local.store()).unwrap();
    let recorded = engine.recorded_text(rel).unwrap().unwrap();
    assert!(recorded.contains("The plan is unchanged."));
    assert!(engine.is_modified(rel).unwrap());
}

/// A draft that edits a frontmatter field, on a rune that already had a
/// field merge, survives a pull that folds it (review C1: the fold's
/// temporary change was authored `runes`, so the field resolver dropped
/// the draft's field edits).
#[test]
fn draft_field_edit_survives_a_pull_after_a_field_merge() {
    let (_hub, ms, id) = network("sm-c1", 3);
    let sid = format!("s:{id}");
    ms[0].ok(&["edit", &sid, "-m", "s", "--status", "closed"]);
    ms[1].ok(&["edit", &sid, "-m", "a", "--assignee", "r1@example.com"]);
    sync_until_quiet(&ms, &[0, 1, 2]);
    let text = ms[2].read(&id);
    let line = text
        .lines()
        .find(|l| l.trim_start().starts_with("status "))
        .unwrap()
        .to_string();
    ms[2].write(&id, &line, "  status \"wip\"", true);
    ms[0].ok(&["comment", &sid, "-m", "after the merge"]);
    ms[0].sync();
    let (code, v) = ms[2].sync();
    assert_eq!(code, 0, "{v}");
    let text = ms[2].read(&id);
    assert!(text.contains("after the merge"), "{text}");
    assert!(
        text.contains("status \"wip\""),
        "C1: the draft's field edit was lost:\n{text}"
    );
}

/// Review C1 through a pull: each kind of draft (status, a label, a custom
/// field, the title) survives a pull that folds it, before and after a
/// field merge in the rune's history.
#[test]
fn draft_field_edits_survive_pulls() {
    let (_hub, ms, id) = network("sm-c1-kinds", 3);
    let sid = format!("s:{id}");
    for prior in [false, true] {
        if prior {
            ms[0].ok(&["edit", &sid, "-m", "s", "--status", "closed"]);
            ms[1].ok(&["edit", &sid, "-m", "a", "--assignee", "r1@example.com"]);
            sync_until_quiet(&ms, &[0, 1, 2]);
        }
        let r = u8::from(prior);
        let title = ms[2]
            .read(&id)
            .lines()
            .find(|l| l.starts_with("# "))
            .unwrap()
            .to_string();
        let kinds: [(&str, &str, String); 4] = [
            (
                "status",
                "  status ",
                format!("  status \"wip:r{r}\"\n  ZZstatus "),
            ),
            (
                "labels",
                "\n}\n",
                format!("\n  labels \"drafted{r}\"\n}}\n"),
            ),
            ("custom", "\n}\n", format!("\n  priority{r} \"high\"\n}}\n")),
            ("title", &title, format!("# Drafted title {r}")),
        ];
        for (n, (kind, old, new)) in kinds.iter().enumerate() {
            let (kind, old, new) = (*kind, *old, new.as_str());
            let text = ms[2].read(&id);
            let mut draft = text.replacen(old, new, 1);
            if kind == "status" {
                // Drop the old status line (now prefixed ZZ).
                draft = draft
                    .lines()
                    .filter(|l| !l.starts_with("  ZZstatus "))
                    .map(|l| format!("{l}\n"))
                    .collect();
            }
            assert_ne!(draft, text, "{kind}");
            fs::write(ms[2].file(&id), &draft).unwrap();
            let comment = format!("pulled {prior} {n}");
            ms[0].ok(&["comment", &sid, "-m", &comment]);
            ms[0].sync();
            let (code, v) = ms[2].sync();
            assert_eq!(code, 0, "{v}");
            let text = ms[2].read(&id);
            let kept = new.lines().next().unwrap().trim_start_matches('\n');
            assert!(
                text.contains(&comment) && text.contains(kept.trim()),
                "{kind} (prior merge {prior}) lost by a pull:\n{text}"
            );
            assert!(!runes_core::cache::has_conflict_markers(&text), "{text}");
            ms[2].ok(&["commit", &sid, "-m", "draft"]);
            sync_until_quiet(&ms, &[2, 0, 1]);
        }
    }
}

/// Black-box C1 matrix (pulled): a person on r1 hand-edits labels, a dep
/// or the milestone (unrecorded); r0 edits a field of the same rune and
/// syncs; r1 pulls. Every hand edit is still in r1's file.
#[test]
fn hand_edited_fields_survive_pulled_field_edits() {
    let (_hub, ms, _) = network("sm-c1-matrix", 2);
    let ops: [&[&str]; 4] = [
        &["--status", "wip"],
        &["--assignee", "cy@example.com"],
        &["--label", "agentlabel"],
        &["--title", "Retitled"],
    ];
    for field in ["labels", "dep", "milestone"] {
        for op in ops {
            let id = ms[0].json(&[
                "new",
                "--project",
                "s:proj",
                "Matrix",
                "--commit",
                "--label",
                "base",
            ])["id"]
                .as_str()
                .unwrap()
                .to_string();
            sync_until_quiet(&ms, &[0, 1]);
            let hand = match field {
                "labels" => "  labels \"base\" \"draftlabel\"\n",
                "dep" => "  labels \"base\"\n  dep \"proj-hand1\"\n",
                _ => "  labels \"base\"\n  milestone \"m-hand\"\n",
            };
            ms[1].write(&id, "  labels \"base\"\n", hand, true);
            let sid = format!("s:{id}");
            let mut args = vec!["edit", sid.as_str(), "-m", "op"];
            args.extend_from_slice(op);
            ms[0].ok(&args);
            ms[0].sync();
            let (code, v) = ms[1].sync();
            assert_eq!(code, 0, "{v}");
            let text = ms[1].read(&id);
            let kept = match field {
                "labels" => "\"draftlabel\"",
                "dep" => "  dep \"proj-hand1\"\n",
                _ => "  milestone \"m-hand\"\n",
            };
            assert!(
                text.contains(kept) && !runes_core::cache::has_conflict_markers(&text),
                "{field} × {op:?}: hand edit lost by a pull:\n{text}"
            );
            ms[1].ok(&["commit", &sid, "-m", "hand"]);
            sync_until_quiet(&ms, &[1, 0]);
        }
    }
}

/// Found by `seeded_sync_fuzz_full`: a move (which rewrites the root
/// line) on one replica and a recorded non-canonical frontmatter line on
/// another merge without a conflict, keeping the line.
#[test]
fn move_and_a_recorded_odd_field_line_merge() {
    for odd in [
        "  prio high",
        "  note    \"odd spacing\"",
        "  zz \"unknown\" 3",
    ] {
        let (_hub, ms, id) = network("sm-move-odd", 2);
        let text = ms[1].read(&id);
        let new = with_field_lines(&text, &[odd.to_string()]).unwrap();
        fs::write(ms[1].file(&id), new).unwrap();
        ms[1].ok(&["commit", &format!("s:{id}"), "-m", "odd"]);
        ms[0].json(&["move", &format!("s:{id}"), "--project", "s:other"]);
        sync_until_quiet(&ms, &[0, 1]);
        let short = id.rsplit('-').next().unwrap();
        let moved = format!("other-{short}");
        for m in &ms {
            let t = m.read(&moved);
            assert!(
                !has_markers(&t) && t.contains(odd),
                "{odd:?}: {}:\n{t}",
                m.name
            );
        }
    }
}

// --- an authority hub (rn-zzo) ----------------------------------------------

/// Make the hub its store's authority (`exchange::AUTHORITY_MARKER`).
fn make_authority(hub: &Machine) {
    fs::write(
        hub.store()
            .join(runes_core::engine::DOT_DIR)
            .join(runes_core::exchange::AUTHORITY_MARKER),
        "",
    )
    .unwrap();
}

#[test]
fn authority_later_push_preserves_prose_and_reports_recorded_authors() {
    let (hub, ms, id) = network("sm-auth-prose", 2);
    make_authority(&hub);
    ms[0].write(&id, "The plan is unchanged.", "The plan is A.", false);
    ms[1].write(&id, "The plan is unchanged.", "The plan is B.", false);
    let first = ms[0].run(&["push", "--store", "s", "--json"]);
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stdout)
    );
    let later = ms[1].run(&["push", "--store", "s", "--json"]);
    assert_eq!(later.status.code(), Some(3));
    let report: Value = serde_json::from_slice(&later.stdout).unwrap();
    assert_eq!(report["pending"], serde_json::json!([]), "{report}");
    assert!(report["conflicts"].to_string().contains(&id), "{report}");
    let details = report["merge"]["conflicts"].to_string();
    for expected in [
        ms[0].user.as_str(),
        ms[1].user.as_str(),
        "The plan is A.",
        "The plan is B.",
    ] {
        assert!(details.contains(expected), "{expected:?}: {report}");
    }
    let text = hub.read(&id);
    assert!(
        has_markers(&text) && text.contains("The plan is A.") && text.contains("The plan is B."),
        "{text}"
    );
    assert_eq!(
        hub.json(&["show", &format!("s:{id}")])["superseded"],
        serde_json::json!([])
    );
    let human = ms[1].run(&["push", "--store", "s"]);
    assert_eq!(human.status.code(), Some(3));
    let prompt = String::from_utf8_lossy(&human.stderr);
    assert!(
        prompt.contains(&ms[0].user) && prompt.contains(&ms[1].user),
        "{prompt}"
    );
    let reports = sync_until_quiet(&ms, &[1, 0]);
    assert!(reports.iter().all(|(_, code, _)| *code == 3), "{reports:?}");
    for machine in &ms {
        assert_eq!(
            support_merge::canonical(&machine.read(&id)),
            support_merge::canonical(&hub.read(&id))
        );
        let before = machine.changes();
        let (code, report) = machine.sync();
        assert_eq!(code, 3, "{report}");
        assert!(!moved(&report), "{report}");
        assert_eq!(machine.changes(), before);
        let prompts = report["merge"]["conflicts"].to_string();
        assert!(
            prompts.contains(&ms[0].user) && prompts.contains(&ms[1].user),
            "{report}"
        );
    }
    let resolved: String = ms[0]
        .read(&id)
        .lines()
        .filter(|line| {
            !line.starts_with(">>>>>>>")
                && !line.starts_with("=======")
                && !line.starts_with("<<<<<<<")
        })
        .map(|line| format!("{line}\n"))
        .collect();
    fs::write(ms[0].file(&id), resolved).unwrap();
    ms[0].ok(&["commit", &format!("s:{id}"), "-m", "resolve both plans"]);
    sync_until_quiet(&ms, &[0, 1]);
    assert_converged(&hub, &ms);
    assert_second_sync_is_noop(&ms);
    let fresh = Machine::new("sm-auth-prose", "fresh");
    fresh.ok(&[
        "store",
        "clone",
        hub.store().to_str().unwrap(),
        "--name",
        "s",
        "--path",
        fresh.store().to_str().unwrap(),
        "--default",
    ]);
    assert_eq!(fresh.read(&id), hub.read(&id));
}

#[test]
fn without_an_authority_a_prose_conflict_still_exits_3() {
    let (_hub, ms, id) = network("sm-auth-none", 2);
    ms[0].write(&id, "The plan is unchanged.", "The plan is A.", false);
    ms[1].write(&id, "The plan is unchanged.", "The plan is B.", false);
    ms[0].sync();
    let (code, v) = ms[1].sync();
    assert_eq!(code, 3, "{v}");
    assert_eq!(v["authority"], false, "{v}");
    assert_eq!(v["pending"], serde_json::json!([]), "{v}");
    assert!(v["conflicts"].to_string().contains(&id), "{v}");
}

#[test]
fn awaiting_hub_a_pulled_conflict_is_pending_and_the_rune_stays_editable() {
    let (hub, ms, id) = network("sm-auth-pending", 2);
    make_authority(&hub);
    ms[0].write(&id, "The plan is unchanged.", "The plan is A.", false);
    ms[1].write(&id, "The plan is unchanged.", "The plan is B.", false);
    ms[0].sync();
    // A pull alone: r1's conflict waits for the hub.
    let out = ms[1].run(&["pull", "--store", "s", "--json"]);
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(out.status.code(), Some(0), "{v}");
    assert!(v["pending"].to_string().contains(&id), "{v}");
    assert_eq!(v["conflicts"], serde_json::json!([]), "{v}");
    // Reads and edits work meanwhile, on the conflicted file as drawn.
    let show = ms[1].json(&["show", &format!("s:{id}")]);
    assert_eq!(show["conflict"], "markers", "{show}");
    ms[1].ok(&[
        "edit",
        &format!("s:{id}"),
        "--title",
        "Renamed",
        "-m",
        "retitle",
    ]);
    ms[1].ok(&["comment", &format!("s:{id}"), "-m", "meanwhile"]);
    let (code, v) = ms[1].sync();
    assert_eq!(code, 3, "{v}");
    assert_eq!(v["pending"], serde_json::json!([]), "{v}");
    let reports = sync_until_quiet(&ms, &[1, 0]);
    assert!(reports.iter().all(|(_, code, _)| *code == 3), "{reports:?}");
    for machine in &ms {
        assert_eq!(
            support_merge::canonical(&machine.read(&id)),
            support_merge::canonical(&hub.read(&id))
        );
    }
    let text = ms[0].read(&id);
    assert!(has_markers(&text), "{text}");
    for expected in ["# Renamed", "meanwhile", "The plan is A.", "The plan is B."] {
        assert!(text.contains(expected), "{text}");
    }
}

/// What an authority does not settle (here a conflict in a file that is
/// not a rune; likewise a conflict only this replica draws, rn-c3w case 4)
/// is not left `pending` after a whole sync: the authority holds every
/// change already, so waiting would never end. It is a conflict, exit 3,
/// as without an authority.
#[test]
fn after_a_whole_sync_what_the_authority_left_is_a_conflict() {
    let (hub, ms, _id) = network("sm-auth-left", 2);
    make_authority(&hub);
    let path = ".kinds/task.md";
    // `runes commit` does not record `.kinds/` (docs/schema.md): the
    // engine does.
    let record = |m: &Machine, text: &str| {
        fs::create_dir_all(m.store().join(".kinds")).unwrap();
        fs::write(m.store().join(path), text).unwrap();
        let e = Engine::open(&m.store()).unwrap();
        let lock = e.lock_write().unwrap();
        let meta = runes_core::engine::ChangeMeta::new(
            "template".to_string(),
            runes_core::engine::Author::new(&m.user, m.user.clone()),
        );
        e.record(&lock, &[PathBuf::from(path)], &meta).unwrap();
    };
    record(&ms[0], "# Template\n\nline\n");
    ms[0].sync();
    ms[1].sync();
    record(&ms[0], "# Template\n\nmine\n");
    record(&ms[1], "# Template\n\nyours\n");
    ms[0].sync();
    // A pull alone: it waits for the hub.
    let out = ms[1].run(&["pull", "--store", "s", "--json"]);
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(out.status.code(), Some(0), "{v}");
    assert!(v["pending"].to_string().contains("task.md"), "{v}");
    // A whole sync: the hub has it and leaves it; a person resolves.
    let (code, v) = ms[1].sync();
    assert_eq!(code, 3, "{v}");
    assert_eq!(v["pending"], serde_json::json!([]), "{v}");
    assert!(v["conflicts"].to_string().contains("task.md"), "{v}");
}

#[test]
fn authority_reports_missing_dependencies_after_a_clean_push() {
    let (hub, ms, id) = network("sm-auth-dangling", 1);
    make_authority(&hub);
    ms[0].write(
        &id,
        "}\n---",
        "  dep \"proj-missing\"\n  dep \"elsewhere:proj-external\"\n}\n---",
        false,
    );
    let (code, report) = ms[0].sync();
    assert_eq!(code, 3, "{report}");
    assert_eq!(
        report["dangling"],
        serde_json::json!([{"id": id, "target": "proj-missing"}]),
        "{report}"
    );
    assert!(hub.read(&id).contains("dep \"proj-missing\""));
    let state = ms[0].changes();
    let (code, again) = ms[0].sync();
    assert_eq!(code, 3, "{again}");
    assert_eq!(again["dangling"], report["dangling"]);
    assert_eq!(ms[0].changes(), state);
    ms[0].write(&id, "  dep \"proj-missing\"\n", "", false);
    for _ in 0..2 {
        let (code, fixed) = ms[0].sync();
        assert_eq!(code, 0, "{fixed}");
        assert_eq!(fixed["dangling"], serde_json::json!([]));
    }
}

#[test]
fn authority_reports_missing_milestones_on_push_and_noop() {
    let (hub, ms, id) = network("sm-auth-milestone", 1);
    make_authority(&hub);
    ms[0].write(&id, "}\n---", "  milestone \"proj-missing\"\n}\n---", false);
    let expected = serde_json::json!([{"id": id, "kind":"milestone", "target":"proj-missing"}]);
    for _ in 0..2 {
        let out = ms[0].run(&["push", "--store", "s", "--json"]);
        let report: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(out.status.code(), Some(3), "{report}");
        assert_eq!(report["missingReferences"], expected);
    }
    let out = ms[0].run(&["push", "--store", "s"]);
    assert_eq!(out.status.code(), Some(3));
    assert!(String::from_utf8_lossy(&out.stderr).contains("milestone target proj-missing"));
    assert!(hub.read(&id).contains("milestone \"proj-missing\""));
    ms[0].write(&id, "  milestone \"proj-missing\"\n", "", false);
    assert_eq!(ms[0].sync().0, 0);
}

#[test]
fn authority_pull_reports_duplicate_draft_id_even_while_awaiting_hub() {
    let (hub, clients, base_id) = network("sm-duplicate-draft", 1);
    make_authority(&hub);
    let client = &clients[0];
    let base = client.file(&base_id);
    let dir = base.strip_prefix(client.store()).unwrap().parent().unwrap();
    let ours = dir.join("collision--ours.md");
    let theirs = dir.join("collision--theirs.md");
    let text = |title: &str| {
        format!("---\ntask \"proj-collision\" {{\n  status \"todo\"\n}}\n---\n\n# {title}\n")
    };
    fs::write(client.store().join(&ours), text("Our draft")).unwrap();
    fs::write(hub.store().join(&theirs), text("Their recorded rune")).unwrap();
    {
        use runes_core::engine::{Author, ChangeMeta};
        let engine = Engine::open(&hub.store()).unwrap();
        let lock = engine.lock_write().unwrap();
        engine
            .record(
                &lock,
                std::slice::from_ref(&theirs),
                &ChangeMeta::new("new rune", Author::new("them", "them@x")),
            )
            .unwrap();
    }
    let out = client.run(&["pull", "--store", "s", "--json"]);
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(out.status.code(), Some(3), "{report}");
    assert_eq!(
        report["duplicateIds"],
        serde_json::json!([{
            "id":"proj-collision", "paths":[client.store().join(&ours), client.store().join(&theirs)]
        }])
    );
    assert_eq!(
        fs::read_to_string(client.store().join(&ours)).unwrap(),
        text("Our draft")
    );
    assert_eq!(
        fs::read_to_string(client.store().join(&theirs)).unwrap(),
        text("Their recorded rune")
    );
}
