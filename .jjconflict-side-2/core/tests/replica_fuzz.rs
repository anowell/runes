//! The replica fuzz gate (rn-j5m condition 3, rn-zzo).
//!
//! Each trial runs 3 or 4 replicas of one store as real engine stores,
//! makes random rune operations on them (field and pair edits, label and
//! dep adds, removes and re-adds, comments including several in a row,
//! prose edits, new runes, renames, deletes, new buckets), exchanges
//! changes between random pairs in random orders (sometimes delivering
//! twice), and runs the merge resolvers after a pull, mostly at once and
//! sometimes later. A simulated person resolves escalated prose conflicts
//! by editing the file and recording it. Then every pair syncs until
//! nothing moves, and the trial checks:
//!
//! - every replica holds the same changes and channel state;
//! - every file renders the same on every replica (conflicted prose up to
//!   the order Pijul lists the sides in, which follows local apply order);
//! - no conflict markers in a frontmatter or comment section, except in a
//!   rune someone deleted (a delete-versus-edit conflict escalates);
//! - running the resolvers again builds nothing, and every replica reports
//!   the same conflicts;
//! - a fresh replica applying every change in a random order matches;
//! - every comment made is in its rune exactly once;
//! - every `runes`-authored change rebuilds to its own hash.
//!
//! A failure is a known rn-c3w failure only when all of these hold: (a) a
//! person recorded a prose resolution in the trial; (b) every file the
//! failure involves is a file of such a resolution; (c) one of those files
//! shows the bug's symptom: bug 1, the recorded resolution re-outputs with
//! conflict markers on the replica that recorded it; bug 2, replicas with
//! the same changes render a file differently and one has a deletion
//! conflict in it (rn-c3w shows one clean, the other conflicted; the fuzz
//! also sees two conflicted renderings that differ); bug 3, the re-output holds a cycle conflict, or the
//! recorded lines in another order. Anything else fails the run. Known
//! failures are capped per bug at `max(1, 2 × baseline_rate × trials)`
//! with the rates in `replica_fuzz.baseline.kdl`.
//!
//! Environment:
//! - `RUNES_FUZZ_SEED`: base seed (decimal or 0x-hex); printed on every run.
//!   Trial `n` uses seed + n, so a failing trial replays alone with
//!   `RUNES_FUZZ_SEED=<its seed> RUNES_FUZZ_TRIALS=1`.
//! - `RUNES_FUZZ_TRIALS`: trial count (default 200).
//! - `RUNES_FUZZ_BUDGET_SECS`: wall-clock budget (default 60); the run
//!   stops starting trials once it is spent. Raise both for a soak.
//! - `RUNES_FUZZ_REPLICAS`: 3 or 4; unset alternates.
//! - `RUNES_FUZZ_STEPS`: operations and pulls per trial (default 40).

mod support_merge;

use runes_core::engine::{set_test_clock, Author, ChangeMeta, Engine};
use runes_core::layout;
use runes_core::merge::{self, testing};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use support_merge::{
    add_dep, canonical, comment, has_markers, labels_of, remove_field, rm_dep, set_field,
    set_labels, Replica, T0,
};

// --- deterministic RNG ---------------------------------------------------

/// SplitMix64: small, seedable, good enough to pick orders and edits.
#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }
    fn chance(&mut self, pct: usize) -> bool {
        self.below(100) < pct
    }
    fn pick<'a>(&mut self, xs: &[&'a str]) -> &'a str {
        xs[self.below(xs.len())]
    }
    fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            items.swap(i, self.below(i + 1));
        }
    }
}

// --- failures and the known-bug classifier -------------------------------

/// What went wrong in one trial.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FailureKind {
    /// Same changes, a file renders differently on two replicas.
    Divergence,
    /// A fresh replica applying every change renders a file differently.
    FreshDiffers,
    /// Conflict markers in a frontmatter or comment section.
    MarkersOutsideProse,
    /// The resolvers build something on a converged store, or replicas
    /// report different conflicts.
    NotSettled,
    /// Syncing every pair did not stop moving changes.
    NotConverged,
    /// A comment was lost or duplicated.
    CommentsLost,
    /// A `runes` change does not rebuild to its own hash.
    RebuildMismatch,
    /// The engine or a resolver errored.
    Error,
}

/// An rn-c3w symptom seen on a file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Symptom {
    /// Bug 1: a recorded prose resolution re-outputs with markers (not a
    /// cycle) on the replica that recorded it.
    RecordComesBackWithMarkers,
    /// Bug 2: same changes, the file renders differently by pull order,
    /// and a replica has a deletion conflict in it.
    PullOrderDeletionConflict,
    /// Bug 3: a cycle conflict, or the recorded lines in another order.
    CycleOrReorder,
    /// A recorded resolution re-outputs differently in no known way.
    RecordOther,
}

#[derive(Clone, Debug)]
struct Failure {
    kind: FailureKind,
    /// Files the failure shows in.
    files: BTreeSet<String>,
    /// Files a person resolved prose in, this trial.
    prose_resolved: BTreeSet<String>,
    /// rn-c3w symptoms per file.
    symptoms: BTreeMap<String, BTreeSet<Symptom>>,
    detail: String,
}

struct KnownBug {
    id: &'static str,
    summary: &'static str,
    symptom: Symptom,
    /// Failure kinds the bug can show as.
    kinds: &'static [FailureKind],
}

const ANY_STATE: &[FailureKind] = &[
    FailureKind::Divergence,
    FailureKind::FreshDiffers,
    FailureKind::MarkersOutsideProse,
    FailureKind::NotSettled,
    FailureKind::NotConverged,
    FailureKind::CommentsLost,
];

/// rn-c3w: three pijul-core bugs after a recorded prose resolution.
const KNOWN_BUGS: &[KnownBug] = &[
    KnownBug {
        id: "rn-c3w/2",
        summary: "same changes, different rendering by pull order, a deletion conflict",
        symptom: Symptom::PullOrderDeletionConflict,
        kinds: &[FailureKind::Divergence, FailureKind::FreshDiffers],
    },
    KnownBug {
        id: "rn-c3w/1",
        summary: "recorded resolution comes back with conflict markers",
        symptom: Symptom::RecordComesBackWithMarkers,
        kinds: ANY_STATE,
    },
    KnownBug {
        id: "rn-c3w/3",
        summary: "recorded resolution comes back as a cycle or reordered",
        symptom: Symptom::CycleOrReorder,
        kinds: ANY_STATE,
    },
];

/// The known bug a failure is, if (a) a person recorded a prose resolution,
/// (b) every file involved is one they resolved, and (c) one of those files
/// shows the bug's symptom. Never for errors or rebuild mismatches.
fn classify(f: &Failure) -> Option<&'static KnownBug> {
    if f.prose_resolved.is_empty() || f.files.is_empty() || !f.files.is_subset(&f.prose_resolved) {
        return None;
    }
    KNOWN_BUGS.iter().find(|bug| {
        bug.kinds.contains(&f.kind)
            && f.files.iter().any(|file| {
                f.symptoms
                    .get(file)
                    .is_some_and(|s| s.contains(&bug.symptom))
            })
    })
}

// --- configuration, baseline and gate -------------------------------------

struct Config {
    seed: u64,
    trials: usize,
    budget: Duration,
    replicas: Option<usize>,
    steps: usize,
}

impl Config {
    fn from_env() -> Self {
        let var = |k: &str| std::env::var(k).ok();
        Self {
            seed: var("RUNES_FUZZ_SEED")
                .and_then(|s| parse_u64(&s))
                .unwrap_or(0x5eed_0001),
            trials: var("RUNES_FUZZ_TRIALS")
                .and_then(|s| s.parse().ok())
                .unwrap_or(200),
            budget: Duration::from_secs(
                var("RUNES_FUZZ_BUDGET_SECS")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(60),
            ),
            replicas: var("RUNES_FUZZ_REPLICAS").and_then(|s| s.parse().ok()),
            steps: var("RUNES_FUZZ_STEPS")
                .and_then(|s| s.parse().ok())
                .unwrap_or(40),
        }
    }
}

fn parse_u64(s: &str) -> Option<u64> {
    match s.strip_prefix("0x") {
        Some(hex) => u64::from_str_radix(hex, 16).ok(),
        None => s.parse().ok(),
    }
}

/// Known-failure baseline rates (`replica_fuzz.baseline.kdl`), per bug id.
fn parse_baseline(text: &str) -> BTreeMap<String, f64> {
    let mut out = BTreeMap::new();
    for line in text.lines().map(str::trim) {
        let Some(rest) = line.strip_prefix("known ") else {
            continue;
        };
        let id = rest.split('"').nth(1).expect("known \"<id>\" rate=<f>");
        let rate = rest
            .split("rate=")
            .nth(1)
            .and_then(|r| r.split_whitespace().next())
            .and_then(|r| r.parse::<f64>().ok())
            .expect("known entry needs rate=<float>");
        out.insert(id.to_string(), rate);
    }
    out
}

fn baseline() -> BTreeMap<String, f64> {
    let rates = parse_baseline(include_str!("replica_fuzz.baseline.kdl"));
    for bug in KNOWN_BUGS {
        assert!(rates.contains_key(bug.id), "baseline misses {}", bug.id);
    }
    rates
}

/// Most known failures of one bug a run of `trials` may have.
fn cap(rate: f64, trials: usize) -> usize {
    ((2.0 * rate * trials as f64).ceil() as usize).max(1)
}

#[derive(Default, Debug)]
struct Report {
    trials: usize,
    replicas: BTreeMap<usize, usize>,
    /// Trial seeds of each known bug's hits.
    known: BTreeMap<&'static str, Vec<u64>>,
    unknown: Vec<String>,
    stats: BTreeMap<&'static str, u64>,
}

impl Report {
    fn print(&self, seed: u64, elapsed: Duration) {
        let known: usize = self.known.values().map(Vec::len).sum();
        eprintln!(
            "replica fuzz: seed=0x{seed:x} trials={} by-replicas={:?} known={known} unknown={} t={:.1}s",
            self.trials,
            self.replicas,
            self.unknown.len(),
            elapsed.as_secs_f64(),
        );
        eprintln!("  stats {:?}", self.stats);
        for bug in KNOWN_BUGS {
            if let Some(seeds) = self.known.get(bug.id) {
                let shown: Vec<String> =
                    seeds.iter().take(10).map(|s| format!("0x{s:x}")).collect();
                eprintln!(
                    "  KNOWN {} ({}): {} trial(s), seeds {}",
                    bug.id,
                    bug.summary,
                    seeds.len(),
                    shown.join(" ")
                );
            }
        }
        for line in self.unknown.iter().take(5) {
            eprintln!("  UNKNOWN {line}");
        }
    }
}

/// Pass unless a failure matched no known bug, or a known bug happened more
/// often than its cap allows.
fn gate(report: &Report, seed: u64, rates: &BTreeMap<String, f64>) -> Result<(), String> {
    if !report.unknown.is_empty() {
        return Err(format!(
            "{} unknown convergence failure(s) (seed 0x{seed:x}):\n{}",
            report.unknown.len(),
            report.unknown.join("\n")
        ));
    }
    for (id, seeds) in &report.known {
        let rate = rates.get(*id).copied().unwrap_or(0.0);
        let limit = cap(rate, report.trials);
        if seeds.len() > limit {
            return Err(format!(
                "{id}: {} known failures in {} trials exceeds the cap {limit} \
                 (baseline rate {rate}, seed 0x{seed:x})",
                seeds.len(),
                report.trials
            ));
        }
    }
    Ok(())
}

// --- rune text edits ------------------------------------------------------

const BUCKETS: &[&str] = &["0bc", "0bd", "0c1"];

fn rune_text(id: &str, comments: bool) -> String {
    let mut t = format!(
        "---\ntask \"{id}\" {{\n  status \"todo\"\n  assignee \"a\"\n  labels \"l1\" \"l2\"\n  dep \"rn-d1\"\n}}\n---\n\n# Rune {id}\n\n## Description\n\nParagraph one of {id}.\n\nParagraph two\nhas two lines.\n\nParagraph three.\n\n## Comments\n"
    );
    if comments {
        t = comment(&t, "first comment");
    }
    t
}

/// Whether the frontmatter or the comment section holds conflict markers.
/// A comment section starts at a `## Comments` heading outside any
/// conflict: when the heading sits in one, the conflict started in the
/// prose (Pijul draws a side to the end of the file when a line's down
/// context is gone) and is a prose conflict.
fn markers_outside_prose(text: &str) -> bool {
    let fm_end = text.find("\n}\n---\n").map(|i| i + 7).unwrap_or(0);
    if has_markers(&text[..fm_end]) {
        return true;
    }
    let mut depth = 0usize;
    let mut offset = 0;
    for l in text.split_inclusive('\n') {
        if l.starts_with(">>>>>>>") {
            depth += 1;
        } else if l.starts_with("<<<<<<<") {
            depth = depth.saturating_sub(1);
        } else if l == "## Comments\n" && depth == 0 {
            return has_markers(&text[offset..]);
        }
        offset += l.len();
    }
    false
}

/// The text a person writes to resolve a conflicted file: each conflict
/// replaced by its first side, its last side, or every side in turn.
fn person_resolves(text: &str, policy: usize) -> String {
    let mut out = String::new();
    let mut sides: Vec<String> = Vec::new();
    let mut depth = 0;
    for l in text.split_inclusive('\n') {
        if l.starts_with(">>>>>>>") {
            depth += 1;
            if depth == 1 {
                sides = vec![String::new()];
            }
            continue;
        }
        if l.starts_with("<<<<<<<") {
            depth -= 1;
            if depth == 0 {
                // A side holding the comment section is always kept, after
                // the others: a person does not drop comments.
                let (comments, prose): (Vec<String>, Vec<String>) = sides
                    .iter()
                    .cloned()
                    .partition(|s| s.contains("## Comments\n"));
                let kept = match policy {
                    _ if !comments.is_empty() => prose.concat(),
                    0 => sides.first().cloned().unwrap_or_default(),
                    1 => sides.last().cloned().unwrap_or_default(),
                    _ => sides.concat(),
                };
                out.push_str(&kept);
                out.push_str(&comments.concat());
            }
            continue;
        }
        if l.starts_with("=======") {
            if depth == 1 {
                sides.push(String::new());
            }
            continue;
        }
        if depth > 0 {
            sides.last_mut().expect("a side").push_str(l);
        } else {
            out.push_str(l);
        }
    }
    out
}

/// Rewrite, split, insert, remove or extend one description paragraph.
fn prose_edit(text: &str, rng: &mut Rng, tag: &str) -> Option<String> {
    let (head, rest) = text.split_once("## Description\n\n")?;
    let i = rest.find("\n## Comments")?;
    let (desc, tail) = (&rest[..i], &rest[i..]);
    let mut paras: Vec<String> = desc
        .trim_end_matches('\n')
        .split("\n\n")
        .map(String::from)
        .collect();
    let k = rng.below(paras.len());
    match rng.below(5) {
        0 => paras[k] = format!("{tag} rewrote this."),
        1 => paras[k] = format!("{tag} rewrote\nthis on two lines."),
        2 => paras.insert(k + 1, format!("{tag} added a paragraph.")),
        3 if paras.len() > 1 => {
            paras.remove(k);
        }
        _ => paras[k].push_str(&format!(" {tag} appended.")),
    }
    Some(format!(
        "{head}## Description\n\n{}\n{tail}",
        paras.join("\n\n")
    ))
}

// --- the trial -----------------------------------------------------------

type Res<T> = Result<T, String>;

fn err<E: std::fmt::Display>(what: &'static str) -> impl FnOnce(E) -> String {
    move |e| format!("{what}: {e}")
}

/// How failures name a file: its rune id, which a rename keeps, else its
/// path.
fn file_key(path: &str) -> String {
    layout::path_id(Path::new(path)).unwrap_or_else(|| path.to_string())
}

fn checkout(r: &Replica) -> Res<BTreeMap<String, String>> {
    Ok(r.engine
        .checkout()
        .map_err(err("checkout"))?
        .into_iter()
        .map(|(p, b)| (p, String::from_utf8_lossy(&b).into_owned()))
        .collect())
}

/// Files rendering differently across `rs` (conflict sides in any order),
/// noting the rn-c3w bug 2 symptom where a replica has a deletion conflict
/// in the file. A rune in `renamed` is compared by id, not path: renamed
/// concurrently, it is output under either name at random (see
/// `known_concurrent_rename_name_is_nondeterministic`). A rune in
/// `unsure` (renamed and deleted) may be present on some replicas only:
/// the same random choice between a live and a deleted name.
fn compare(
    rs: &[&Replica],
    renamed: &BTreeSet<String>,
    unsure: &BTreeSet<String>,
    symptoms: &mut BTreeMap<String, BTreeSet<Symptom>>,
) -> Res<(BTreeSet<String>, String)> {
    let mut outs: Vec<BTreeMap<String, String>> = Vec::new();
    let mut paths: Vec<BTreeMap<String, String>> = Vec::new();
    for r in rs {
        let (mut o, mut p) = (BTreeMap::new(), BTreeMap::new());
        for (path, text) in checkout(r)? {
            let key = match layout::path_id(Path::new(&path)) {
                Some(id) if renamed.contains(&id) => format!("id {id}"),
                _ => path.clone(),
            };
            p.insert(key.clone(), path);
            if o.insert(key.clone(), text).is_some() {
                return Err(format!("{}: two files for {key}", r.name));
            }
        }
        outs.push(o);
        paths.push(p);
    }
    let files: BTreeSet<&String> = outs.iter().flat_map(|o| o.keys()).collect();
    let mut differ = BTreeSet::new();
    let mut detail = String::new();
    for f in files {
        let texts: Vec<Option<&String>> = outs.iter().map(|o| o.get(f)).collect();
        if texts.iter().any(Option::is_none)
            && f.strip_prefix("id ").is_some_and(|id| unsure.contains(id))
        {
            continue;
        }
        let canon: BTreeSet<Option<String>> =
            texts.iter().map(|t| t.map(|t| canonical(t))).collect();
        if canon.len() < 2 {
            continue;
        }
        let mut zombie = false;
        for (r, p) in rs.iter().zip(&paths) {
            if let Some(path) = p.get(f) {
                zombie |= testing::conflict_kinds(&r.engine, Path::new(path))
                    .map_err(err("conflict kinds"))?
                    .contains(&1);
            }
        }
        let actual = paths
            .iter()
            .find_map(|p| p.get(f))
            .cloned()
            .unwrap_or(f.clone());
        let key = file_key(&actual);
        if zombie {
            symptoms
                .entry(key.clone())
                .or_default()
                .insert(Symptom::PullOrderDeletionConflict);
        }
        if detail.is_empty() {
            for (r, t) in rs.iter().zip(&texts) {
                detail.push_str(&format!(
                    "--- {} {f}\n{}",
                    r.name,
                    t.map_or("(absent)\n", |t| t)
                ));
            }
        }
        differ.insert(key);
    }
    Ok((differ, detail))
}

struct Trial {
    rng: Rng,
    seed: u64,
    rs: Vec<Replica>,
    /// Touched paths whose resolution was postponed, per replica.
    pending: Vec<BTreeSet<PathBuf>>,
    /// Comments made: (rune id, text).
    comments: Vec<(String, String)>,
    deleted: BTreeSet<String>,
    /// Ids of renamed runes.
    renamed: BTreeSet<String>,
    prose_resolved: BTreeSet<String>,
    symptoms: BTreeMap<String, BTreeSet<Symptom>>,
    log: Vec<String>,
    stats: BTreeMap<&'static str, u64>,
    step: i64,
    opn: usize,
}

impl Trial {
    fn new(seed: u64, k: usize) -> Res<Self> {
        let mut t = Self {
            rng: Rng::new(seed),
            seed,
            pending: vec![BTreeSet::new(); k],
            rs: (0..k)
                .map(|i| Replica::new(&format!("fuzz{seed:x}"), &format!("r{i}")))
                .collect(),
            comments: Vec::new(),
            deleted: BTreeSet::new(),
            renamed: BTreeSet::new(),
            prose_resolved: BTreeSet::new(),
            symptoms: BTreeMap::new(),
            log: Vec::new(),
            stats: BTreeMap::new(),
            step: 0,
            opn: 0,
        };
        for n in 0..2 {
            let with_comment = t.rng.chance(70);
            if with_comment {
                t.comments
                    .push((format!("rn-b{n}"), "first comment".to_string()));
            }
            let text = rune_text(&format!("rn-b{n}"), with_comment);
            t.record(
                0,
                &format!("rn/0bc/b{n}--base-{n}.md"),
                &text,
                "origin",
                T0 - 86_400,
            )?;
        }
        for i in 1..k {
            let lock = t.rs[i].engine.lock_write().map_err(err("lock"))?;
            testing::pull(&t.rs[i].engine, &lock, &t.rs[0].engine, &mut |_| {})
                .map_err(err("pull"))?;
        }
        Ok(t)
    }

    fn stat(&mut self, k: &'static str) {
        *self.stats.entry(k).or_default() += 1;
    }

    fn engine(&self, r: usize) -> &Engine {
        &self.rs[r].engine
    }

    fn meta(&self, who: &str) -> ChangeMeta {
        ChangeMeta::new(
            format!("op {}", self.opn),
            Author::new(who, format!("{who}@x")),
        )
    }

    /// Write `text` at `path` on replica `r` and record it.
    fn record(&mut self, r: usize, path: &str, text: &str, who: &str, secs: i64) -> Res<bool> {
        let full = self.rs[r].root.join(path);
        std::fs::create_dir_all(full.parent().expect("a parent")).map_err(err("mkdir"))?;
        std::fs::write(&full, text).map_err(err("write"))?;
        let e = self.engine(r);
        let lock = e.lock_write().map_err(err("lock"))?;
        layout::prepare(e, &lock, Path::new(path)).map_err(err("prepare"))?;
        set_test_clock(Some(secs));
        let h = e.record(&lock, &[PathBuf::from(path)], &self.meta(who));
        set_test_clock(None);
        Ok(h.map_err(err("record"))?.is_some())
    }

    /// Replica `r`'s clock: skewed per replica, sometimes stuck at `T0` so
    /// equal timestamps happen.
    fn clock(&mut self, r: usize) -> i64 {
        let skew = [0i64, -3600, 900, -60][r % 4];
        if self.rng.chance(15) {
            T0
        } else {
            T0 + self.step * 60 + skew
        }
    }

    /// Rune files tracked on replica `r` and present on its disk.
    fn runes(&self, r: usize) -> Res<Vec<String>> {
        let mut out = Vec::new();
        for p in self
            .engine(r)
            .tracked_files()
            .map_err(err("tracked files"))?
        {
            let s = p.to_string_lossy().to_string();
            if s.ends_with(".md") && self.rs[r].root.join(&p).is_file() {
                out.push(s);
            }
        }
        out.sort();
        Ok(out)
    }

    fn resolve(&mut self, r: usize, paths: &[PathBuf]) -> Res<merge::Report> {
        let e = self.engine(r);
        let lock = e.lock_write().map_err(err("lock"))?;
        let rep = merge::resolve(e, &lock, paths).map_err(err("resolve"))?;
        if std::env::var("RUNES_FUZZ_TRACE").is_ok() && !rep.is_quiet() {
            eprintln!("=== r{r} resolve {paths:?}: {rep:#?}");
        }
        for res in &rep.resolutions {
            self.stat(match res.kind {
                merge::ResolutionKind::Fields => "field_resolutions",
                merge::ResolutionKind::Comments => "comment_resolutions",
            });
        }
        Ok(rep)
    }

    fn flush(&mut self, r: usize) -> Res<()> {
        let pending: Vec<PathBuf> = std::mem::take(&mut self.pending[r]).into_iter().collect();
        if !pending.is_empty() {
            self.resolve(r, &pending)?;
        }
        Ok(())
    }

    /// `a` pulls from `b` in a random order; resolves now or later.
    fn pull(&mut self, a: usize, b: usize, eager: bool) -> Res<usize> {
        let mut rng = self.rng.clone();
        let mut moved = 0;
        let touched = {
            let lock = self.engine(a).lock_write().map_err(err("lock"))?;
            testing::pull(self.engine(a), &lock, self.engine(b), &mut |v| {
                rng.shuffle(v);
                moved = v.len();
            })
            .map_err(err("pull"))?
        };
        self.rng = rng;
        if moved > 0 && self.rng.chance(15) {
            // Deliver everything again: nothing new must happen.
            let lock = self.engine(a).lock_write().map_err(err("lock"))?;
            // (The tracked paths may change: a rune renamed concurrently
            // to two names is output under either, see the report.)
            let state = self.rs[a].state();
            let log = testing::log(self.engine(b)).map_err(err("log"))?;
            testing::apply(self.engine(a), &lock, self.engine(b), &log)
                .map_err(err("apply again"))?;
            drop(lock);
            if self.rs[a].state() != state {
                return Err("a repeated delivery changed the channel state".into());
            }
            self.stat("repeat_deliveries");
        }
        if moved > 0 {
            self.log
                .push(format!("{}: r{a} <- r{b} ({moved} changes)", self.step));
        }
        self.pending[a].extend(touched);
        if eager || self.rng.chance(80) {
            self.flush(a)?;
        } else if !self.pending[a].is_empty() {
            self.stat("postponed_resolves");
        }
        Ok(moved)
    }

    fn op(&mut self, r: usize) -> Res<()> {
        if self.rng.chance(90) {
            self.flush(r)?;
        }
        self.opn += 1;
        let secs = self.clock(r);
        let who = format!("u{r}");
        let tag = format!("r{r}o{}", self.opn);
        let kind = self.rng.below(100);
        if kind < 5 {
            // A new rune, usually in the current bucket.
            let bucket = if self.rng.chance(50) {
                "0bc"
            } else {
                self.rng.pick(BUCKETS)
            };
            let name = format!("n{r}x{}", self.opn);
            let path = format!("rn/{bucket}/{name}--new.md");
            let with_comment = self.rng.chance(50);
            if with_comment {
                self.comments
                    .push((format!("rn-{name}"), "first comment".to_string()));
            }
            let text = rune_text(&format!("rn-{name}"), with_comment);
            self.record(r, &path, &text, &who, secs)?;
            self.stat("new_runes");
            self.log.push(format!("{}: r{r} new {path}", self.step));
            return Ok(());
        }
        let runes = self.runes(r)?;
        if runes.is_empty() {
            return Ok(());
        }
        let path = runes[self.rng.below(runes.len())].clone();
        let id = layout::path_id(Path::new(&path)).unwrap_or_default();
        let mut text = std::fs::read_to_string(self.rs[r].root.join(&path)).map_err(err("read"))?;
        if markers_outside_prose(&text) && !self.pending[r].is_empty() {
            // A postponed resolution: `runes` resolves before an edit.
            self.flush(r)?;
            text = std::fs::read_to_string(self.rs[r].root.join(&path)).map_err(err("read"))?;
        }
        if has_markers(&text) {
            if markers_outside_prose(&text) && !self.deleted.contains(&id) {
                return Err(format!("r{r}: {path} has markers outside prose:\n{text}"));
            }
            return self.resolve_prose(r, &path, &text, &who, secs);
        }
        let new = match kind {
            5..=6 => {
                // Rename within the bucket (ids and buckets never change).
                let stem = path.split("--").next().unwrap_or(&path);
                let to = format!("{stem}--renamed-{}.md", self.opn);
                {
                    let e = self.engine(r);
                    let lock = e.lock_write().map_err(err("lock"))?;
                    e.move_path(&lock, Path::new(&path), Path::new(&to))
                        .map_err(err("move"))?;
                }
                self.record(r, &to, &text, &who, secs)?;
                self.stat("renames");
                self.renamed.insert(id);
                self.log
                    .push(format!("{}: r{r} rename {path} -> {to}", self.step));
                return Ok(());
            }
            7 => {
                {
                    let e = self.engine(r);
                    let lock = e.lock_write().map_err(err("lock"))?;
                    set_test_clock(Some(secs));
                    let h = e.delete_path(&lock, Path::new(&path), &self.meta(&who));
                    set_test_clock(None);
                    h.map_err(err("delete"))?;
                }
                self.deleted.insert(id);
                self.stat("deletes");
                self.log.push(format!("{}: r{r} delete {path}", self.step));
                return Ok(());
            }
            8..=19 => set_field(
                &text,
                "status",
                self.rng
                    .pick(&["todo", "wip", "closed", "wip:review", "closed:done"]),
            ),
            20..=28 => {
                if self.rng.chance(15) {
                    remove_field(&text, "assignee")
                } else {
                    set_field(&text, "assignee", self.rng.pick(&["a", "b", "c", "x"]))
                }
            }
            29..=36 => {
                let s = self.rng.pick(&["todo", "wip", "closed"]);
                let a = self.rng.pick(&["a", "b", "c", "x"]);
                set_field(&set_field(&text, "status", s), "assignee", a)
            }
            37..=45 => {
                let mut l = labels_of(&text);
                let v = self.rng.pick(&["l1", "l2", "l3", "l4"]).to_string();
                if l.contains(&v) {
                    l.retain(|x| *x != v);
                } else {
                    l.push(v);
                }
                let refs: Vec<&str> = l.iter().map(String::as_str).collect();
                set_labels(&text, &refs)
            }
            46..=52 => {
                let v = self.rng.pick(&["rn-d1", "rn-d2", "rn-d3"]);
                if text.contains(&format!("  dep \"{v}\"\n")) {
                    rm_dep(&text, v)
                } else {
                    add_dep(&text, v)
                }
            }
            53..=56 => set_field(&text, "milestone", self.rng.pick(&["m1", "m2", "m3"])),
            57..=79 => {
                // One to three comments in a row, each recorded.
                let n = 1 + self.rng.below(3);
                let mut now = text;
                for c in 0..n {
                    let body = format!("{tag} comment {c}");
                    now = comment(&now, &body);
                    self.record(r, &path, &now, &who, secs + c as i64)?;
                    self.comments.push((id.clone(), body));
                }
                self.stat("comment_ops");
                self.log
                    .push(format!("{}: r{r} {n} comment(s) on {path}", self.step));
                return Ok(());
            }
            _ => match prose_edit(&text, &mut self.rng, &tag) {
                Some(t) => t,
                None => return Ok(()),
            },
        };
        if new != text && self.record(r, &path, &new, &who, secs)? {
            self.log
                .push(format!("{}: r{r} edit {path} (op {kind})", self.step));
        }
        Ok(())
    }

    /// A person resolves the conflicts in `path` by editing the file and
    /// recording it; the rn-c3w symptoms are checked right away.
    fn resolve_prose(&mut self, r: usize, path: &str, text: &str, who: &str, secs: i64) -> Res<()> {
        let written = person_resolves(text, self.rng.below(3));
        self.record(r, path, &written, who, secs)?;
        self.prose_resolved.insert(file_key(path));
        self.stat("prose_resolutions");
        self.log
            .push(format!("{}: r{r} person resolves {path}", self.step));
        let back = checkout(&self.rs[r])?.remove(path).unwrap_or_default();
        if back != written {
            let kinds = testing::conflict_kinds(self.engine(r), Path::new(path))
                .map_err(err("conflict kinds"))?;
            let sorted = |t: &str| {
                let mut v: Vec<String> = t
                    .lines()
                    .filter(|l| !l.is_empty() && !has_markers(l))
                    .map(String::from)
                    .collect();
                v.sort();
                v
            };
            let symptom = if kinds.contains(&2) || sorted(&back) == sorted(&written) {
                Symptom::CycleOrReorder
            } else if has_markers(&back) {
                Symptom::RecordComesBackWithMarkers
            } else {
                Symptom::RecordOther
            };
            self.stat("record_not_reproduced");
            self.log
                .push(format!("    record not reproduced: {symptom:?}"));
            self.symptoms
                .entry(file_key(path))
                .or_default()
                .insert(symptom);
        }
        Ok(())
    }

    fn run(&mut self, steps: usize) -> Res<()> {
        let k = self.rs.len();
        for step in 0..steps {
            self.step = step as i64;
            if self.rng.chance(55) {
                let r = self.rng.below(k);
                self.op(r)?;
            } else {
                let a = self.rng.below(k);
                let b = (a + 1 + self.rng.below(k - 1)) % k;
                self.pull(a, b, false)?;
            }
            self.trace()?;
        }
        Ok(())
    }

    /// With `RUNES_FUZZ_TRACE=<path part>`, print the matching files on
    /// every replica after each step (to debug one trial).
    fn trace(&self) -> Res<()> {
        let Ok(part) = std::env::var("RUNES_FUZZ_TRACE") else {
            return Ok(());
        };
        eprintln!(
            "=== after step {}: {}",
            self.step,
            self.log.last().map_or("", |l| l.as_str())
        );
        for r in &self.rs {
            for (path, text) in checkout(r)? {
                if path.contains(&part) {
                    eprintln!("--- {} {path}\n{text}", r.name);
                }
            }
        }
        Ok(())
    }

    /// Resolve what is pending, then sync every pair in a random order,
    /// resolving after each pull, until a pass moves nothing.
    fn converge(&mut self) -> Res<Option<usize>> {
        let k = self.rs.len();
        for r in 0..k {
            self.flush(r)?;
        }
        for round in 1..=10 {
            let mut pairs: Vec<(usize, usize)> = (0..k)
                .flat_map(|a| (0..k).map(move |b| (a, b)))
                .filter(|(a, b)| a != b)
                .collect();
            self.rng.shuffle(&mut pairs);
            let mut moved = 0;
            for (a, b) in pairs {
                moved += self.pull(a, b, true)?;
            }
            if moved == 0 {
                return Ok(Some(round));
            }
        }
        Ok(None)
    }

    /// Runes both renamed and deleted: their presence is a random choice.
    fn unsure(&self) -> BTreeSet<String> {
        self.renamed.intersection(&self.deleted).cloned().collect()
    }

    fn failure(&self, kind: FailureKind, files: BTreeSet<String>, detail: String) -> Failure {
        Failure {
            kind,
            files,
            prose_resolved: self.prose_resolved.clone(),
            symptoms: self.symptoms.clone(),
            detail,
        }
    }

    /// The trial's final checks; the first failure found.
    fn check(&mut self) -> Res<Option<Failure>> {
        let Some(rounds) = self.converge()? else {
            return Ok(Some(self.failure(
                FailureKind::NotConverged,
                self.prose_resolved.clone(),
                "not converged after 10 passes".into(),
            )));
        };
        let m = self.stats.entry("max_converge_passes").or_default();
        *m = (*m).max(rounds as u64);
        let k = self.rs.len();
        let logs: BTreeSet<BTreeSet<String>> = self
            .rs
            .iter()
            .map(|r| r.log().iter().map(|h| h.to_string()).collect())
            .collect();
        let states: BTreeSet<String> = self.rs.iter().map(|r| r.state()).collect();
        if logs.len() != 1 || states.len() != 1 {
            return Ok(Some(self.failure(
                FailureKind::Divergence,
                BTreeSet::new(),
                format!("{} change sets, {} states", logs.len(), states.len()),
            )));
        }
        let (differ, detail) = {
            let rs: Vec<&Replica> = self.rs.iter().collect();
            compare(&rs, &self.renamed, &self.unsure(), &mut self.symptoms)?
        };
        if !differ.is_empty() {
            return Ok(Some(self.failure(FailureKind::Divergence, differ, detail)));
        }
        let out = checkout(&self.rs[0])?;
        let marked: BTreeSet<String> = out
            .iter()
            .filter(|(f, t)| {
                f.ends_with(".md")
                    && markers_outside_prose(t)
                    && !layout::path_id(Path::new(f)).is_some_and(|id| self.deleted.contains(&id))
            })
            .map(|(f, _)| f.clone())
            .collect();
        if !marked.is_empty() {
            let detail = marked
                .iter()
                .map(|f| format!("--- {f}\n{}", out[f]))
                .collect();
            let files = marked.iter().map(|f| file_key(f)).collect();
            return Ok(Some(self.failure(
                FailureKind::MarkersOutsideProse,
                files,
                detail,
            )));
        }
        // The resolvers settle, and every replica reports the same (a
        // renamed rune's conflicts by its id).
        let mut reports = Vec::new();
        for r in 0..k {
            let paths: Vec<PathBuf> = checkout(&self.rs[r])?.keys().map(PathBuf::from).collect();
            let rep = self.resolve(r, &paths)?;
            if !rep.resolutions.is_empty() {
                let files = rep
                    .resolutions
                    .iter()
                    .map(|x| file_key(&x.path.to_string_lossy()))
                    .collect();
                return Ok(Some(self.failure(
                    FailureKind::NotSettled,
                    files,
                    format!("r{r} still resolves: {:?}", rep.resolutions),
                )));
            }
            let unsure = self.unsure();
            let summary: Vec<(String, String, String, String)> = rep
                .conflicts
                .iter()
                .filter(|c| !unsure.contains(&file_key(&c.path.to_string_lossy())))
                .map(|c| {
                    let path = c.path.to_string_lossy().to_string();
                    let key = file_key(&path);
                    let prompt = c.prompt.replace(&path, &key);
                    (key, format!("{:?}", c.area), c.reason.clone(), prompt)
                })
                .collect();
            reports.push(summary);
        }
        if reports.windows(2).any(|w| w[0] != w[1]) {
            let files = reports.iter().flatten().map(|c| c.0.clone()).collect();
            return Ok(Some(self.failure(
                FailureKind::NotSettled,
                files,
                format!("conflict reports differ: {reports:#?}"),
            )));
        }
        *self.stats.entry("escalated_at_end").or_default() += reports[0].len() as u64;
        // A fresh replica, every change in a random order.
        let fresh = Replica::new(&format!("fuzz{:x}", self.seed), "fresh");
        let mut log = self.rs[0].log();
        self.rng.shuffle(&mut log);
        {
            let lock = fresh.engine.lock_write().map_err(err("lock"))?;
            testing::apply(&fresh.engine, &lock, &self.rs[0].engine, &log)
                .map_err(err("fresh apply"))?;
            let paths: Vec<PathBuf> = checkout(&fresh)?.keys().map(PathBuf::from).collect();
            let rep = merge::resolve(&fresh.engine, &lock, &paths).map_err(err("fresh resolve"))?;
            if !rep.resolutions.is_empty() {
                let files = rep
                    .resolutions
                    .iter()
                    .map(|x| file_key(&x.path.to_string_lossy()))
                    .collect();
                return Ok(Some(self.failure(
                    FailureKind::NotSettled,
                    files,
                    format!("a fresh replica resolves: {:?}", rep.resolutions),
                )));
            }
        }
        let (differ, detail) = compare(
            &[&self.rs[0], &fresh],
            &self.renamed,
            &self.unsure(),
            &mut self.symptoms,
        )?;
        if !differ.is_empty() {
            return Ok(Some(self.failure(
                FailureKind::FreshDiffers,
                differ,
                detail,
            )));
        }
        // Each comment made is in its rune exactly once.
        let mut lost = BTreeSet::new();
        for (id, body) in &self.comments {
            if self.deleted.contains(id) {
                continue;
            }
            let file = out
                .iter()
                .find(|(p, _)| layout::path_id(Path::new(p)).as_deref() == Some(id.as_str()));
            let Some((p, t)) = file else {
                lost.insert(format!("(no file for {id})"));
                continue;
            };
            if t.lines().filter(|l| l == body).count() != 1 {
                lost.insert(file_key(p));
            }
        }
        if !lost.is_empty() {
            let detail = out
                .iter()
                .filter(|(p, _)| lost.contains(&file_key(p)))
                .map(|(p, t)| format!("--- {p}\n{t}"))
                .collect();
            return Ok(Some(self.failure(FailureKind::CommentsLost, lost, detail)));
        }
        // Every runes change rebuilds to itself.
        for h in self.rs[0].log() {
            let info = self.rs[0]
                .engine
                .change_shape(h)
                .map_err(err("change shape"))?
                .info;
            if info.message.starts_with("runes: ") {
                self.stat("rebuilt");
                if let Err(e) = merge::verify(&self.rs[0].engine, h) {
                    return Ok(Some(self.failure(
                        FailureKind::RebuildMismatch,
                        BTreeSet::new(),
                        format!("{}: {e}", info.message),
                    )));
                }
            }
        }
        Ok(None)
    }
}

/// A trial's operations log.
type Ops = Vec<String>;

/// One trial: `Ok(None)` when it passes; `Err` holds the error and the ops.
fn trial(
    seed: u64,
    k: usize,
    steps: usize,
    stats: &mut BTreeMap<&'static str, u64>,
) -> Result<Option<(Failure, Ops)>, (String, Ops)> {
    let mut t = Trial::new(seed, k).map_err(|e| (e, Vec::new()))?;
    let res = t.run(steps).and_then(|_| t.check());
    for (key, v) in &t.stats {
        let e = stats.entry(key).or_default();
        if *key == "max_converge_passes" {
            *e = (*e).max(*v);
        } else {
            *e += v;
        }
    }
    match res {
        Ok(f) => Ok(f.map(|f| (f, t.log.clone()))),
        Err(e) => Err((e, t.log.clone())),
    }
}

fn run(config: &Config) -> Report {
    let started = Instant::now();
    let mut report = Report::default();
    for n in 0..config.trials {
        if started.elapsed() > config.budget {
            break;
        }
        let seed = config.seed.wrapping_add(n as u64);
        let k = config.replicas.unwrap_or(3 + (seed % 2) as usize);
        report.trials += 1;
        *report.replicas.entry(k).or_default() += 1;
        match trial(seed, k, config.steps, &mut report.stats) {
            Ok(None) => {}
            Ok(Some((f, log))) => match classify(&f) {
                Some(bug) => report.known.entry(bug.id).or_default().push(seed),
                None => report.unknown.push(format!(
                    "trial seed=0x{seed:x} replicas={k}: {:?} in {:?} (prose resolved in {:?}, symptoms {:?})\n  ops:\n    {}\n{}",
                    f.kind,
                    f.files,
                    f.prose_resolved,
                    f.symptoms,
                    log.join("\n    "),
                    f.detail
                )),
            },
            Err((e, log)) => report.unknown.push(format!(
                "trial seed=0x{seed:x} replicas={k}: {:?}: {e}\n  ops:\n    {}",
                FailureKind::Error,
                log.join("\n    ")
            )),
        }
    }
    report
}

/// The suite's convergence gate.
#[test]
fn replica_fuzz() {
    let config = Config::from_env();
    let started = Instant::now();
    let report = run(&config);
    report.print(config.seed, started.elapsed());
    assert!(report.trials > 0);
    if let Err(e) = gate(&report, config.seed, &baseline()) {
        panic!("{e}");
    }
}

// --- the classifier, the gate, the person ---------------------------------

fn failure(
    kind: FailureKind,
    files: &[&str],
    resolved: &[&str],
    symptoms: &[(&str, Symptom)],
) -> Failure {
    let mut s: BTreeMap<String, BTreeSet<Symptom>> = BTreeMap::new();
    for (f, x) in symptoms {
        s.entry(f.to_string()).or_default().insert(*x);
    }
    Failure {
        kind,
        files: files.iter().map(|f| f.to_string()).collect(),
        prose_resolved: resolved.iter().map(|f| f.to_string()).collect(),
        symptoms: s,
        detail: String::new(),
    }
}

#[test]
fn known_failure_predicate_matches_each_bug() {
    use FailureKind::*;
    use Symptom::*;
    let f = failure(
        Divergence,
        &["a.md"],
        &["a.md"],
        &[("a.md", PullOrderDeletionConflict)],
    );
    assert_eq!(classify(&f).map(|b| b.id), Some("rn-c3w/2"));
    let f = failure(
        MarkersOutsideProse,
        &["a.md"],
        &["a.md"],
        &[("a.md", RecordComesBackWithMarkers)],
    );
    assert_eq!(classify(&f).map(|b| b.id), Some("rn-c3w/1"));
    let f = failure(
        NotSettled,
        &["a.md"],
        &["a.md", "b.md"],
        &[("a.md", CycleOrReorder)],
    );
    assert_eq!(classify(&f).map(|b| b.id), Some("rn-c3w/3"));
}

#[test]
fn known_failure_predicate_rejects_divergence_outside_resolved_file() {
    use FailureKind::*;
    use Symptom::*;
    // (b): b.md diverges too, but only a.md had a recorded prose resolution.
    let f = failure(
        Divergence,
        &["a.md", "b.md"],
        &["a.md"],
        &[("a.md", PullOrderDeletionConflict)],
    );
    assert!(classify(&f).is_none());
    // (a): no prose resolution recorded at all.
    let f = failure(
        Divergence,
        &["a.md"],
        &[],
        &[("a.md", PullOrderDeletionConflict)],
    );
    assert!(classify(&f).is_none());
    // (c): a resolved file, but no bug's symptom.
    let f = failure(Divergence, &["a.md"], &["a.md"], &[("a.md", RecordOther)]);
    assert!(classify(&f).is_none());
    // The symptom is on another file than the one diverging.
    let f = failure(
        Divergence,
        &["a.md"],
        &["a.md", "b.md"],
        &[("b.md", PullOrderDeletionConflict)],
    );
    assert!(classify(&f).is_none());
    // Bug 2's symptom with a kind bug 2 cannot cause.
    let f = failure(
        MarkersOutsideProse,
        &["a.md"],
        &["a.md"],
        &[("a.md", PullOrderDeletionConflict)],
    );
    assert!(classify(&f).is_none());
    // Errors and rebuild mismatches are never known.
    for kind in [Error, RebuildMismatch] {
        let f = failure(
            kind,
            &["a.md"],
            &["a.md"],
            &[("a.md", RecordComesBackWithMarkers)],
        );
        assert!(classify(&f).is_none(), "{kind:?}");
    }
    // A failure naming no file is never confined to a resolved one.
    let f = failure(Divergence, &[], &["a.md"], &[("a.md", CycleOrReorder)]);
    assert!(classify(&f).is_none());
}

#[test]
fn known_failure_cap_enforced() {
    let mut report = Report {
        trials: 1000,
        ..Default::default()
    };
    report.known.insert("rn-c3w/1", (0..5).collect());
    // Rate 0: one known failure per run at most.
    let zero: BTreeMap<String, f64> = KNOWN_BUGS.iter().map(|b| (b.id.to_string(), 0.0)).collect();
    let e = gate(&report, 1, &zero).unwrap_err();
    assert!(e.contains("exceeds the cap 1"), "{e}");
    // 5 in 1000 at a baseline of 0.002: the cap is 4.
    let mut rates = zero.clone();
    rates.insert("rn-c3w/1".into(), 0.002);
    assert!(gate(&report, 1, &rates).unwrap_err().contains("cap 4"));
    rates.insert("rn-c3w/1".into(), 0.0025);
    assert_eq!(gate(&report, 1, &rates), Ok(()));
    // Unknown failures always fail.
    report.unknown.push("x".into());
    assert!(gate(&report, 1, &rates).is_err());
    assert_eq!(cap(0.0, 10), 1);
    assert_eq!(cap(0.012, 1000), 24);
}

#[test]
fn fuzz_baseline_lists_every_known_bug() {
    assert_eq!(baseline().len(), KNOWN_BUGS.len());
}

#[test]
fn person_resolution_policies() {
    let t = "a\n>>>>>>> 1 [X]\nb\n======= 1 [Y]\nc\n<<<<<<< 1\nd\n";
    assert_eq!(person_resolves(t, 0), "a\nb\nd\n");
    assert_eq!(person_resolves(t, 1), "a\nc\nd\n");
    assert_eq!(person_resolves(t, 2), "a\nb\nc\nd\n");
    assert!(!markers_outside_prose(&rune_text("rn-x", true)));
    let fm =
        rune_text("rn-x", true).replace("  assignee \"a\"\n", "  assignee \"a\"\n>>>>>>> 1 [X]\n");
    assert!(markers_outside_prose(&fm));
    let comments = format!("{}>>>>>>> 1 [X]\n", comment(&rune_text("rn-x", true), "c"));
    assert!(markers_outside_prose(&comments));
    // A prose side running past the comment heading is a prose conflict;
    // the person keeps the comments, after the other sides.
    let t = "p\n>>>>>>> 1 [X]\nmine\n\n## Comments\n\nc\n======= 1 [Y]\ntheirs\n<<<<<<< 1\n";
    assert!(!markers_outside_prose(t));
    assert_eq!(
        person_resolves(t, 0),
        "p\ntheirs\nmine\n\n## Comments\n\nc\n"
    );
}

/// The engine version the fuzz baseline and the rn-c3w predicates were
/// measured against. A pijul-core upgrade must re-measure them.
#[test]
fn engine_version_pinned() {
    let lock = include_str!("../../Cargo.lock");
    let i = lock
        .find("name = \"pijul-core\"")
        .expect("pijul-core in Cargo.lock");
    let version = lock[i..].lines().nth(1).unwrap_or("");
    assert_eq!(version, "version = \"1.0.0-beta.26\"");
    let manifest = include_str!("../Cargo.toml");
    assert!(
        manifest.contains("\"=1.0.0-beta.26\""),
        "core/Cargo.toml must pin pijul-core with ="
    );
}

/// Expected failure, outside the merge protocol: a rune renamed
/// concurrently to two names is output under one name or the other at
/// random (the same changes in the same order give either), so replicas
/// with the same changes and state show different paths, with the same id
/// and text. The fuzz compares renamed runes by id. When this test fails,
/// the engine picks one name: compare by path again.
#[test]
fn known_concurrent_rename_name_is_nondeterministic() {
    let rs = support_merge::replicas("rename", 3);
    let base = support_merge::PATH;
    let rename = |r: &Replica, to: &str, secs: i64| {
        let lock = r.engine.lock_write().unwrap();
        r.engine
            .move_path(&lock, Path::new(base), Path::new(to))
            .unwrap();
        drop(lock);
        r.write(to, &r.read(to), &r.name, secs);
    };
    rename(&rs[1], "rn/0bc/x--one.md", T0);
    rename(&rs[2], "rn/0bc/x--two.md", T0 + 1);
    let mut names = BTreeSet::new();
    let mut texts = BTreeSet::new();
    let mut states = BTreeSet::new();
    // 24 tries: both names show up unless the odds are under 1 in 10^6.
    for k in 0..24 {
        let to = Replica::new("rename", &format!("t{k}"));
        to.pull(&rs[0], false);
        to.pull(&rs[1], false);
        to.pull(&rs[2], false);
        for (path, text) in to.checkout() {
            names.insert(path);
            texts.insert(text);
        }
        states.insert(to.state());
    }
    assert_eq!(states.len(), 1);
    assert_eq!(texts.len(), 1);
    assert_eq!(
        names.len(),
        2,
        "the engine now picks one name: drop the by-id comparison in the fuzz"
    );
}

// --- rn-c3w, pinned ---------------------------------------------------------
//
// Expected failures: each test asserts the bug is still there, ported from
// the rn-c3w repro scripts (`pijul-b26/repro-*.sh`). When one fails, the
// engine no longer has that bug: lower its baseline rate and drop it from
// `KNOWN_BUGS` if it is gone.

const F: &str = "f.md";

fn paras(ps: &[&str]) -> String {
    ps.iter().map(|p| format!("{p}\n\n")).collect()
}

/// A replica holding `base` at `f.md`, plus clones that pull it.
fn c3w_replicas(tag: &str, base: &[&str], n: usize) -> Vec<Replica> {
    let rs: Vec<Replica> = (0..n)
        .map(|i| Replica::new(tag, &format!("c{i}")))
        .collect();
    rs[0].write(F, &paras(base), "base", T0).unwrap();
    for r in &rs[1..] {
        r.pull(&rs[0], false);
    }
    rs
}

fn rendered(r: &Replica) -> String {
    r.checkout()
        .remove(F)
        .map(|b| String::from_utf8_lossy(&b).into_owned())
        .unwrap_or_default()
}

/// A fresh replica that pulls `base`, then each of `from` in turn.
fn merged(tag: &str, base: &Replica, from: &[&Replica]) -> Replica {
    let r = Replica::new(tag, "m");
    r.pull(base, false);
    for f in from {
        r.pull(f, false);
    }
    r
}

#[test]
fn known_c3w_bug1_recorded_resolution_not_reproduced() {
    let rs = c3w_replicas("c3w1", &["Paragraph 1.", "Paragraph 2.", "Paragraph 4."], 3);
    let (base, a, c) = (&rs[0], &rs[1], &rs[2]);
    a.write(
        F,
        &paras(&["A0 edits p0.", "Paragraph 2.", "Paragraph 4."]),
        "a",
        T0 + 1,
    );
    c.write(
        F,
        &paras(&[
            "C0 inserted at 1.",
            "C0 inserted at 2.",
            "Paragraph 1.",
            "Paragraph 2.",
        ]),
        "c",
        T0 + 2,
    );
    let resolved = paras(&["Resolved.", "Paragraph 4."]);
    let mut shown = Vec::new();
    for order in [[a, c], [c, a]] {
        let m = merged("c3w1", base, &order);
        assert!(has_markers(&rendered(&m)), "the merge conflicts");
        m.write(F, &resolved, "u", T0 + 3).unwrap();
        let back = rendered(&m);
        if back != resolved && has_markers(&back) {
            shown.push(back);
        }
    }
    assert!(
        !shown.is_empty(),
        "rn-c3w bug 1 is gone: a recorded resolution comes back as recorded in both orders"
    );
}

#[test]
fn known_c3w_bug2_pull_order_divergence() {
    let rs = c3w_replicas("c3w2", &["Paragraph 1.", "Paragraph 2.", "Paragraph 3."], 3);
    let (base, b, c) = (&rs[0], &rs[1], &rs[2]);
    b.write(
        F,
        &paras(&["Paragraph 2.", "B0 inserted at 2.", "Paragraph 3."]),
        "b",
        T0 + 1,
    );
    b.write(
        F,
        &paras(&["B1 edits p1.", "B0 inserted at 2.", "Paragraph 3."]),
        "b",
        T0 + 2,
    );
    c.write(F, &paras(&["Paragraph 1.", "Paragraph 2."]), "c", T0 + 3);
    let resolved = paras(&["Resolved.", "Paragraph 3."]);
    let mut shown = 0;
    for (first, other) in [([b, c], [c, b]), ([c, b], [b, c])] {
        let resolver = merged("c3w2", base, &first);
        resolver.write(F, &resolved, "u", T0 + 4).unwrap();
        let puller = merged("c3w2", base, &other);
        puller.pull(&resolver, false);
        assert_eq!(resolver.state(), puller.state(), "same changes");
        let (x, y) = (rendered(&resolver), rendered(&puller));
        let zombie = |r: &Replica| {
            testing::conflict_kinds(&r.engine, Path::new(F))
                .unwrap()
                .contains(&1)
        };
        if x != y
            && (!has_markers(&x) || !has_markers(&y))
            && (zombie(&resolver) || zombie(&puller))
        {
            shown += 1;
        }
    }
    assert!(
        shown > 0,
        "rn-c3w bug 2 is gone: the same changes render the same in both pull orders"
    );
}

#[test]
fn known_c3w_bug3_resolution_as_cycle() {
    let rs = c3w_replicas("c3w3", &["Paragraph 2.", "Paragraph 3.", "Paragraph 4."], 3);
    let (base, b, c) = (&rs[0], &rs[1], &rs[2]);
    b.write(F, &paras(&["Paragraph 2.", "Paragraph 3."]), "b", T0 + 1);
    c.write(
        F,
        &paras(&["Paragraph 2.", "C0 edits p3.", "C0 edits p4."]),
        "c",
        T0 + 2,
    );
    c.write(
        F,
        &paras(&[
            "Paragraph 2.",
            "C0 edits p3.",
            "C1 inserted at 4.",
            "C0 edits p4.",
        ]),
        "c",
        T0 + 3,
    );
    let resolved = paras(&["Resolved.", "Paragraph 4."]);
    let mut shown = 0;
    for order in [[b, c], [c, b]] {
        let m = merged("c3w3", base, &order);
        m.write(F, &resolved, "u", T0 + 4).unwrap();
        let back = rendered(&m);
        let cycle = testing::conflict_kinds(&m.engine, Path::new(F))
            .unwrap()
            .contains(&2);
        if back != resolved && (cycle || back.contains(">>>>>>> 0")) {
            shown += 1;
        }
    }
    assert!(
        shown > 0,
        "rn-c3w bug 3 is gone: no recorded resolution comes back as a cycle"
    );
}

/// Expected failure: trials of the rn-zzo soak (seed 0xc0ffee00, 2,400
/// trials) that failed outside the known-bug predicate, 15 in all (0.6%).
/// Two shapes: pull-order divergence with a deletion conflict where no
/// person recorded a resolution (the rn-c3w bug 2 mechanism, reached
/// through Runes' own resolutions and rune deletes), and replicas whose
/// conflict reports differ. Not fixed in rn-zzo. When this test fails,
/// none of them fails any more: re-run the soak.
#[test]
fn known_soak_failures_outside_the_predicate() {
    const SEEDS: &[u64] = &[
        0xc0ffee1b, 0xc0ffef65, 0xc0ffef7b, 0xc0ffefef, 0xc0fff127, 0xc0fff167, 0xc0fff16e,
        0xc0fff17d, 0xc0fff26d, 0xc0fff340, 0xc0fff421, 0xc0fff5d4, 0xc0fff5d7, 0xc0fff66b,
        0xc0fff685,
    ];
    let mut failing = Vec::new();
    let mut stats = BTreeMap::new();
    for &seed in SEEDS {
        let k = 3 + (seed % 2) as usize;
        let fails = match trial(seed, k, 40, &mut stats) {
            Ok(None) => false,
            Ok(Some((f, _))) => classify(&f).is_none(),
            Err(_) => true,
        };
        if fails {
            failing.push(format!("0x{seed:x}"));
        }
    }
    eprintln!("soak failures still failing: {}", failing.join(" "));
    assert!(
        !failing.is_empty(),
        "none of the soak's unknown failures fails any more: re-run the soak"
    );
}
