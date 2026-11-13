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

use fuzz_classify::{classify, Failure, FailureKind, Symptom};
use runes_core::engine::Engine;
use runes_core::layout;
use runes_core::merge::testing;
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

    fn run(&self, args: &[&str]) -> Output {
        self.env
            .runes()
            .env("RUNES_USER", &self.user)
            .args(args)
            .output()
            .unwrap()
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
                if rel == ".pijul" {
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
    let hub = Machine::new(test, "hub");
    hub.ok(&[
        "store",
        "init",
        "s",
        "--path",
        hub.store().to_str().unwrap(),
        "--default",
    ]);
    let id = hub.new_rune("Shared rune");
    let path = hub.file(&id);
    let text = fs::read_to_string(&path).unwrap();
    fs::write(&path, format!("{text}\nThe plan is unchanged.\n")).unwrap();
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
    text.lines()
        .filter(|l| {
            !(l.starts_with(">>>>>>>") || l.starts_with("=======") || l.starts_with("<<<<<<<"))
        })
        .map(|l| format!("{l}\n"))
        .collect()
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
    assert!(ms[1].store().join(".pijul/runes-applying").exists());
    assert!(ms[1].read(&id).contains("(my draft)"));
    ms[1].ok(&["commit", &sid, "-m", "mine"]);
    assert!(!ms[1].store().join(".pijul/runes-applying").exists());
    let text = ms[1].read(&id);
    assert!(
        text.contains("(my draft)") && text.contains("status \"wip\""),
        "{text}"
    );
    ms[1].sync();
    ms[0].sync();
    assert_eq!(ms[0].read(&id), text);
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
