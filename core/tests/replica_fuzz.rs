//! The replica fuzz gate (rn-j5m condition 3, rn-zzo).
//!
//! Each trial runs 3 or 4 replicas of one store as real engine stores,
//! makes random rune operations on them (field and pair edits, label and
//! dep adds, removes and re-adds, comments including several in a row,
//! prose edits, new runes, renames, deletes, new buckets, and every 12th
//! operation an amended change that the receiver must refuse), exchanges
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
//! the same changes render a file differently, one clean and another with
//! a deletion conflict; bug 3, the re-output (or another replica's
//! rendering) holds a cycle conflict, or the recorded lines in another
//! order. A symptom counts only while the file still shows it when the
//! trial ends (bug 1: markers on some replica; bug 3: a cycle on some
//! replica, or the file's last record came back reordered); a later record
//! that comes back as written clears it. A lost or duplicated comment is
//! never bug 1 or 3 (rn-c3w documents no comment loss).
//!
//! Case 4 (rn-zzo) needs no prose resolution: replicas with the same
//! changes draw a deletion conflict differently by apply order, the
//! conflict is visible (markers) on every replica, every file involved
//! shows it, the renderings differ only inside the deletion conflict
//! (outside it, only by lines another replica draws inside), and every
//! replica reports the same conflicts (reports come
//! from a canonical replay). Anything else fails the run. Known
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
//! - `RUNES_FUZZ_ESCALATED=1`: print each trial escalated to a person
//!   (`=log`: with its operations).

mod fuzz_classify;
mod support_merge;

use fuzz_classify::{classify, Failure, FailureKind, Symptom, KNOWN_BUGS};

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

// --- configuration, baseline and gate -------------------------------------

struct Config {
    seed: u64,
    trials: usize,
    budget: Duration,
    replicas: Option<usize>,
    steps: usize,
    file_deletes: bool,
    /// One authority (replica 0, the hub) and clients that only sync with
    /// it; the hub settles what the clients' resolvers leave
    /// (`merge::resolve_as_authority`), and nobody resolves by hand.
    authority: bool,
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
            file_deletes: file_deletes_from_env(),
            steps: var("RUNES_FUZZ_STEPS")
                .and_then(|s| s.parse().ok())
                .unwrap_or(40),
            authority: var("RUNES_FUZZ_TOPOLOGY").is_some_and(|t| t == "authority"),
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

/// A rune with no comment section yet (the authority topology's runes
/// without a first comment).
fn rune_text_bare(id: &str) -> String {
    rune_text(id, false).replace("\n## Comments\n", "")
}

/// Append a comment as `runes comment` does: under `## Comments`, made
/// when the rune has none.
fn add_comment(text: &str, body: &str) -> String {
    if merge::comments_heading(text.lines()).is_some() {
        comment(text, body)
    } else {
        format!("{}\n\n## Comments\n\n{body}\n", text.trim_end())
    }
}

/// Replace the `# ` title line.
fn retitle(text: &str, tag: &str) -> Option<String> {
    let line = text.lines().find(|l| l.starts_with("# "))?;
    Some(text.replacen(&format!("{line}\n"), &format!("# Title by {tag}\n"), 1))
}

/// `runes delete` of a committed rune: `archived #true` and `deleted #true`.
fn tombstone(text: &str) -> String {
    let mut t = text.to_string();
    for flag in ["  archived #true\n", "  deleted #true\n"] {
        if !t.contains(flag) {
            t = t.replacen("\n}\n---\n", &format!("\n{flag}}}\n---\n"), 1);
        }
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
/// `bare`: the rune may have no comment section (authority topology).
fn prose_edit(text: &str, rng: &mut Rng, tag: &str, bare: bool) -> Option<String> {
    let (head, rest) = text.split_once("## Description\n\n")?;
    // An empty description: the comments start right away (0xa0c301e4:
    // without this the person "rewrote" a comment as prose).
    let at = if rest.starts_with("## Comments") {
        Some(0)
    } else {
        rest.find("\n## Comments")
    };
    let i = match at {
        Some(0) => return None,
        Some(i) => i,
        None if bare => rest.len(),
        None => return None,
    };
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

/// `RUNES_FUZZ_FILE_DELETES=1`: delete runes by deleting their file, as
/// `runes delete` does today, instead of the tombstone flag. The file's
/// lines that concurrent edits (Runes' field resolutions among them) keep
/// alive render by apply order (`known_file_deletes_diverge`).
fn file_deletes_from_env() -> bool {
    std::env::var("RUNES_FUZZ_FILE_DELETES").is_ok_and(|v| v == "1")
}

type Res<T> = Result<T, String>;

fn err<E: std::fmt::Display>(what: &'static str) -> impl FnOnce(E) -> String {
    move |e| format!("{what}: {e}")
}

/// How failures name a file: its rune id, which a rename keeps, else its
/// path.
fn file_key(path: &str) -> String {
    layout::path_id(Path::new(path)).unwrap_or_else(|| path.to_string())
}

/// The conflict marker lines of `text`, in order (labels dropped).
fn marker_lines(text: &str) -> Vec<&str> {
    text.lines()
        .filter(|l| {
            l.starts_with(">>>>>>>") || l.starts_with("=======") || l.starts_with("<<<<<<<")
        })
        .map(|l| &l[..7])
        .collect()
}

fn checkout(r: &Replica) -> Res<BTreeMap<String, String>> {
    Ok(r.engine
        .checkout()
        .map_err(err("checkout"))?
        .into_iter()
        .map(|(p, b)| (p, String::from_utf8_lossy(&b).into_owned()))
        .collect())
}

/// What `r` renders, renamed runes keyed `id <id>` (see [`compare`]).
fn by_id(r: &Replica, renamed: &BTreeSet<String>) -> Res<BTreeMap<String, String>> {
    Ok(checkout(r)?
        .into_iter()
        .map(|(path, text)| match layout::path_id(Path::new(&path)) {
            Some(id) if renamed.contains(&id) => (format!("id {id}"), text),
            _ => (path, text),
        })
        .collect())
}

/// Every file under `root` outside the engine's directory, by relative path.
fn disk(root: &Path) -> Res<BTreeMap<String, Vec<u8>>> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) -> Res<()> {
        for entry in std::fs::read_dir(dir).map_err(err("read dir"))? {
            let path = entry.map_err(err("dir entry"))?.path();
            let rel = path.strip_prefix(root).expect("under root");
            if rel.starts_with(runes_core::engine::DOT_DIR) {
                continue;
            }
            if path.is_dir() {
                walk(root, &path, out)?;
            } else {
                let bytes = std::fs::read(&path).map_err(err("read"))?;
                out.insert(rel.to_string_lossy().into_owned(), bytes);
            }
        }
        Ok(())
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out)?;
    Ok(out)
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
        let (mut zombie, mut cycle) = (false, false);
        for (r, p) in rs.iter().zip(&paths) {
            if let Some(path) = p.get(f) {
                let kinds = testing::conflict_kinds(&r.engine, Path::new(path))
                    .map_err(err("conflict kinds"))?;
                zombie |= kinds.contains(&1);
                cycle |= kinds.contains(&2);
            }
        }
        let visible = texts.iter().all(|t| t.is_some_and(|t| has_markers(t)));
        let actual = paths
            .iter()
            .find_map(|p| p.get(f))
            .cloned()
            .unwrap_or(f.clone());
        let key = file_key(&actual);
        let entry = symptoms.entry(key.clone()).or_default();
        let clean = texts.iter().any(|t| t.is_some_and(|t| !has_markers(t)));
        if zombie && clean {
            entry.insert(Symptom::PullOrderDeletionConflict);
        }
        let all: Vec<&str> = texts.iter().flatten().map(|t| t.as_str()).collect();
        if zombie && visible && fuzz_classify::differs_only_inside_conflicts(&all) {
            entry.insert(Symptom::VisibleDeletionConflictByOrder);
        }
        if cycle {
            // rn-c3w bug 3: a replica that pulled in another order shows
            // the recorded resolution as a cycle too.
            entry.insert(Symptom::CycleOrReorder);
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
    /// The hub drew a conflict its canonical replay does not (rn-c3w case 7
    /// on the authority): the trial ends with this failure.
    hub_drawn: Option<Failure>,
    escalated: Option<String>,
    reported_prose: bool,
    /// The fresh replica's random order (for `RUNES_FUZZ_DUMP`).
    fresh_order: Vec<runes_core::engine::ChangeHash>,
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
    /// Files whose last recorded prose resolution came back reordered.
    reordered: BTreeSet<String>,
    log: Vec<String>,
    stats: BTreeMap<&'static str, u64>,
    step: i64,
    opn: usize,
    /// Delete runes by deleting their file (else by tombstone).
    file_deletes: bool,
    /// The authority replica (authority topology), else every replica
    /// pulls from every other.
    hub: Option<usize>,
    /// Files the hub resolved as the authority.
    authority_resolved: BTreeSet<String>,
}

impl Trial {
    fn new(seed: u64, k: usize, file_deletes: bool, authority: bool) -> Res<Self> {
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
            hub_drawn: None,
            escalated: None,
            reported_prose: false,
            fresh_order: Vec::new(),
            reordered: BTreeSet::new(),
            log: Vec::new(),
            stats: BTreeMap::new(),
            step: 0,
            opn: 0,
            file_deletes,
            hub: authority.then_some(0),
            authority_resolved: BTreeSet::new(),
        };
        for n in 0..2 {
            let with_comment = t.rng.chance(70);
            if with_comment {
                t.comments
                    .push((format!("rn-b{n}"), "first comment".to_string()));
            }
            let text = if authority && !with_comment {
                rune_text_bare(&format!("rn-b{n}"))
            } else {
                rune_text(&format!("rn-b{n}"), with_comment)
            };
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
        if self.hub == Some(r) {
            self.hub_shapes(r, paths)?;
        }
        let e = self.engine(r);
        let lock = e.lock_write().map_err(err("lock"))?;
        let rep = if self.hub == Some(r) {
            merge::resolve_as_authority(e, &lock, paths).map_err(err("authority resolve"))?
        } else {
            merge::resolve(e, &lock, paths).map_err(err("resolve"))?
        };
        if std::env::var("RUNES_FUZZ_TRACE").is_ok() && !rep.is_quiet() {
            eprintln!("=== r{r} resolve {paths:?}: {rep:#?}");
        }
        for res in &rep.resolutions {
            self.stat(match res.kind {
                merge::ResolutionKind::Fields => "field_resolutions",
                merge::ResolutionKind::Comments => "comment_resolutions",
                merge::ResolutionKind::Mailmap => "mailmap_resolutions",
                merge::ResolutionKind::Authority => "authority_resolutions",
            });
        }
        *self
            .stats
            .entry("dependency_cycle_edges_reported")
            .or_default() += rep.cycles.len() as u64;
        let superseded = rep.superseded.len() as u64;
        *self.stats.entry("superseded_texts").or_default() += superseded;
        for res in &rep.resolutions {
            if res.kind == merge::ResolutionKind::Authority {
                self.authority_resolved
                    .insert(file_key(&res.path.to_string_lossy()));
            }
        }
        Ok(rep)
    }

    /// What the hub is about to settle, counted by shape (stats only).
    fn hub_shapes(&mut self, r: usize, paths: &[PathBuf]) -> Res<()> {
        for p in paths {
            let Ok(text) = std::fs::read_to_string(self.rs[r].root.join(p)) else {
                continue;
            };
            if !has_markers(&text) {
                continue;
            }
            self.stat("hub_conflicted_files");
            let kinds =
                testing::conflict_kinds(self.engine(r), p).map_err(err("conflict kinds"))?;
            if kinds.contains(&0) {
                self.stat("hub_order_conflicts");
            }
            if kinds.contains(&1) {
                self.stat("hub_deletion_conflicts");
            }
            if kinds.contains(&2) {
                self.stat("hub_cycle_conflicts");
            }
            let (_, inside) = fuzz_classify::split_conflicts(&text);
            if inside.iter().any(|l| l.starts_with("# ")) {
                self.stat("hub_title_conflicts");
            }
            if inside.iter().filter(|l| *l == "## Comments").count() >= 2 {
                self.stat("hub_first_comment_conflicts");
            }
            if inside.iter().any(|l| l.contains(" comment ")) {
                self.stat("hub_conflicts_holding_comments");
            }
            if self
                .authority_resolved
                .contains(&file_key(&p.to_string_lossy()))
            {
                // A conflict again after an earlier authority resolution of
                // the file (a client edit raced it).
                self.stat("hub_conflicts_after_a_resolution");
            }
        }
        Ok(())
    }

    fn flush(&mut self, r: usize) -> Res<()> {
        let pending: Vec<PathBuf> = std::mem::take(&mut self.pending[r]).into_iter().collect();
        if !pending.is_empty() {
            // By id, under the current name: a later delivery can output a
            // rune renamed concurrently under its other name.
            let ids: BTreeSet<String> = pending.iter().filter_map(|p| layout::path_id(p)).collect();
            let tracked = self
                .engine(r)
                .tracked_files()
                .map_err(err("tracked files"))?;
            let pending: Vec<PathBuf> = tracked
                .into_iter()
                .filter(|p| layout::path_id(p).is_some_and(|id| ids.contains(&id)))
                .chain(pending.into_iter().filter(|p| layout::path_id(p).is_none()))
                .collect();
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

    /// Client `c` pushes to the hub: the hub applies what it lacks and
    /// resolves at once, as the authority. The hub is then never left in
    /// a conflict (outside a frontmatter the field resolver escalates).
    fn push(&mut self, c: usize) -> Res<usize> {
        let hub = self.hub.expect("authority topology");
        let moved = self.pull(hub, c, true)?;
        let rounds = self.stats.entry("authority_rounds").or_default();
        *rounds += u64::from(moved > 0);
        for (path, text) in checkout(&self.rs[hub])? {
            if has_markers(&text) {
                let id = layout::path_id(Path::new(&path)).unwrap_or_default();
                // Its resolver found nothing left (on the canonical
                // replay), and the people's changes alone, in the hub's
                // order, draw the conflict: rn-c3w case 7 on the hub.
                let left = {
                    let e = self.engine(hub);
                    let lock = e.lock_write().map_err(err("lock"))?;
                    merge::resolve_as_authority(e, &lock, &[PathBuf::from(&path)])
                        .map_err(err("authority resolve"))?
                };
                if left.resolutions.is_empty()
                    && left.conflicts.is_empty()
                    && self.people_alone_marked(hub, &id)?
                {
                    self.symptoms
                        .entry(id)
                        .or_default()
                        .insert(Symptom::DrawnByApplyOrderAlone);
                    self.hub_drawn = Some(self.failure(
                        FailureKind::NotSettled,
                        BTreeSet::from([file_key(&path)]),
                        format!(
                            "the hub draws {path} in conflict, its canonical replay clean:\n{text}"
                        ),
                    ));
                    return Err("hub drawn by apply order".to_string());
                }
                if !left.conflicts.is_empty() {
                    let prose_only = left.conflicts.iter().all(|c| c.area == merge::Area::Prose);
                    // Escalated to a person, alike everywhere (the report is
                    // built on the canonical replay).
                    let areas: Vec<String> = left
                        .conflicts
                        .iter()
                        .map(|c| format!("{:?}: {}", c.area, c.reason))
                        .collect();
                    if std::env::var("RUNES_FUZZ_ESCALATED").is_ok_and(|v| v == "log") {
                        eprintln!("the hub's {path}:\n{text}");
                    }
                    self.escalated = Some(areas.join(","));
                    if prose_only {
                        self.reported_prose = true;
                        continue;
                    }
                    return Err("escalated to a person".to_string());
                }
                return Err(format!(
                    "the hub is left in a conflict after resolving {path}:\n{text}"
                ));
            }
        }
        Ok(moved)
    }

    fn op(&mut self, r: usize) -> Res<()> {
        if self.rng.chance(90) {
            self.flush(r)?;
        }
        self.opn += 1;
        if self.opn.is_multiple_of(12) {
            // Off the random stream, so the soak baseline is unchanged.
            self.amend_attempt(r)?;
        }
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
            let text = if self.hub.is_some() && !with_comment {
                rune_text_bare(&format!("rn-{name}"))
            } else {
                rune_text(&format!("rn-{name}"), with_comment)
            };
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
        // With an authority a client never resolves: it keeps editing the
        // rune as drawn (fields, title, prose, comments), markers kept, and
        // the hub settles the result.
        let awaiting = has_markers(&text) && self.hub.is_some();
        if awaiting {
            self.stat("edits_while_awaiting_hub");
        }
        if has_markers(&text) && !awaiting {
            if markers_outside_prose(&text)
                && !self.deleted.contains(&id)
                && self.people_alone_draw_outside_prose(r, &id)?
            {
                // rn-c3w case 7 (0x80a20155): the people's changes alone,
                // in this replica's order with no Runes change, draw a
                // deletion conflict there (around an untouched comment);
                // a person resolves it like prose.
                self.symptoms
                    .entry(id.clone())
                    .or_default()
                    .insert(Symptom::DrawnByApplyOrderAlone);
                self.stat("people-drawn conflicts outside prose");
                return self.resolve_prose(r, &path, &text, &who, secs);
            }
            if markers_outside_prose(&text) && !self.deleted.contains(&id) {
                let tracked = self.engine(r).tracked_files().unwrap_or_default();
                let tracked: Vec<_> = tracked
                    .iter()
                    .filter(|p| layout::path_id(p).as_deref() == Some(id.as_str()))
                    .collect();
                return Err(format!(
                    "r{r}: {path} has markers outside prose (tracked as {tracked:?}):\n{text}"
                ));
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
            7 if !self.file_deletes => {
                // `runes delete` as a tombstone: a frontmatter flag, merged
                // like any single value (see `file_deletes`).
                self.stat("tombstones");
                tombstone(&text)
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
                // With an authority, deps between the store's runes too, so
                // cycles form (the hub reports them without removing edges).
                let v = if self.hub.is_some() {
                    self.rng.pick(&["rn-d1", "rn-d2", "rn-b0", "rn-b1"])
                } else {
                    self.rng.pick(&["rn-d1", "rn-d2", "rn-d3"])
                };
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
                let mut now = text.clone();
                for c in 0..n {
                    let body = format!("{tag} comment {c}");
                    now = add_comment(&now, &body);
                    if awaiting && marker_lines(&now) != marker_lines(&text) {
                        self.stat("edits_that_would_touch_markers");
                        return Ok(());
                    }
                    self.record(r, &path, &now, &who, secs + c as i64)?;
                    self.comments.push((id.clone(), body));
                }
                self.stat("comment_ops");
                self.log
                    .push(format!("{}: r{r} {n} comment(s) on {path}", self.step));
                return Ok(());
            }
            _ if self.hub.is_some() && self.rng.chance(30) => {
                self.stat("retitles");
                match retitle(&text, &tag) {
                    Some(t) => t,
                    None => return Ok(()),
                }
            }
            _ => match prose_edit(&text, &mut self.rng, &tag, self.hub.is_some()) {
                Some(t) => t,
                None => return Ok(()),
            },
        };
        if awaiting && marker_lines(&new) != marker_lines(&text) {
            // That edit would remove or move a marker: a resolution.
            self.stat("edits_that_would_touch_markers");
            return Ok(());
        }
        if new != text && self.record(r, &path, &new, &who, secs)? {
            self.log
                .push(format!("{}: r{r} edit {path} (op {kind})", self.step));
        }
        Ok(())
    }

    /// An amended change (beta.26 `replaces`, what `pijul record --amend`
    /// makes) of `r`'s latest change, delivered to the next replica: Runes
    /// leaves it out of the batch (rn-ghj, review M7), and the receiver's
    /// channel and files stay as they were.
    fn amend_attempt(&mut self, r: usize) -> Res<()> {
        let runes = self.runes(r)?;
        let (Some(path), Some(last)) = (
            runes.first().cloned(),
            testing::log(self.engine(r))
                .map_err(err("log"))?
                .last()
                .copied(),
        ) else {
            return Ok(());
        };
        let Ok(amend) = testing::amend(
            self.engine(r),
            last,
            |t| comment(t, &format!("amended o{}", self.opn)),
            &path,
        ) else {
            return Ok(());
        };
        let to = (r + 1) % self.rs.len();
        let state = self.rs[to].state();
        let before = (
            by_id(&self.rs[to], &self.renamed)?,
            disk(&self.rs[to].root)?,
        );
        let refused = {
            let e = self.engine(to);
            let lock = e.lock_write().map_err(err("lock"))?;
            testing::copy_changes(e, self.engine(r), &[amend]).map_err(err("copy"))?;
            merge::apply_incoming(e, &lock, &[amend])
                .map_err(err("apply"))?
                .refused
                .iter()
                .any(|(h, _)| *h == amend)
        };
        for e in [self.engine(r), self.engine(to)] {
            let _ = std::fs::remove_file(testing::change_file(e, amend));
        }
        if !refused {
            return Err(format!("r{to} applied an amended change"));
        }
        // Renamed runes by id: pijul-core draws the name of a rune renamed
        // concurrently anew on each rendering (soak unknown 0xc1a55028).
        let after = (
            by_id(&self.rs[to], &self.renamed)?,
            disk(&self.rs[to].root)?,
        );
        if self.rs[to].state() != state || after != before {
            return Err(format!("r{to}: a refused amend changed the store"));
        }
        self.stat("amends_refused");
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
        if back == written {
            // A record that re-outputs as written supersedes an earlier
            // record's symptom in this file (review T2: a symptom seen once
            // does not excuse the file for the rest of the trial).
            if let Some(s) = self.symptoms.get_mut(&file_key(path)) {
                s.remove(&Symptom::RecordComesBackWithMarkers);
                s.remove(&Symptom::CycleOrReorder);
                s.remove(&Symptom::RecordOther);
            }
            self.reordered.remove(&file_key(path));
        } else {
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
            if symptom == Symptom::CycleOrReorder && !kinds.contains(&2) {
                self.reordered.insert(file_key(path));
            }
            self.symptoms
                .entry(file_key(path))
                .or_default()
                .insert(symptom);
        }
        Ok(())
    }

    /// Keep a recorded-resolution symptom only while the file still shows
    /// it at the end (review T2): bug 1, markers on some replica; bug 3, a
    /// cycle on some replica, or the file's last record came back
    /// reordered.
    fn current_symptoms(&mut self) -> Res<()> {
        let mut markers: BTreeSet<String> = BTreeSet::new();
        let mut cycles: BTreeSet<String> = BTreeSet::new();
        for r in &self.rs {
            for (path, text) in checkout(r)? {
                let key = file_key(&path);
                if !self.symptoms.contains_key(&key) {
                    continue;
                }
                if has_markers(&text) {
                    markers.insert(key.clone());
                }
                let kinds = testing::conflict_kinds(&r.engine, Path::new(&path))
                    .map_err(err("conflict kinds"))?;
                if kinds.contains(&2) {
                    cycles.insert(key);
                }
            }
        }
        for (key, s) in self.symptoms.iter_mut() {
            if !markers.contains(key) {
                s.remove(&Symptom::RecordComesBackWithMarkers);
            }
            if !cycles.contains(key) && !self.reordered.contains(key) {
                s.remove(&Symptom::CycleOrReorder);
            }
        }
        Ok(())
    }

    fn run(&mut self, steps: usize) -> Res<()> {
        let k = self.rs.len();
        for step in 0..steps {
            self.step = step as i64;
            if self.hub.is_some() {
                // Clients 1..k edit; a client syncs with the hub (push,
                // pull or both).
                let c = 1 + self.rng.below(k - 1);
                if self.rng.chance(55) {
                    self.op(c)?;
                } else {
                    match self.rng.below(3) {
                        0 => self.push(c)?,
                        1 => self.pull(c, 0, false)?,
                        _ => self.push(c)? + self.pull(c, 0, false)?,
                    };
                }
                self.trace()?;
                continue;
            }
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
        if let Some(hub) = self.hub {
            // Every client pushes, then every client pulls, until a round
            // moves nothing.
            for round in 1..=10 {
                let mut clients: Vec<usize> = (0..k).filter(|c| *c != hub).collect();
                self.rng.shuffle(&mut clients);
                let mut moved = 0;
                for &c in &clients {
                    moved += self.push(c)?;
                }
                self.rng.shuffle(&mut clients);
                for &c in &clients {
                    moved += self.pull(c, hub, true)?;
                }
                if moved == 0 {
                    return Ok(Some(round));
                }
            }
            return Ok(None);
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

    /// rn-c3w case 7: replaying each replica's own log, in its order, on a
    /// fresh store with no resolver run reproduces that replica's rendering
    /// of every diverging file: the changes alone draw the file
    /// differently by apply order, whatever built them.
    fn order_alone(&mut self, differ: &BTreeSet<String>) -> Res<()> {
        let keyed = |r: &Replica| -> Res<BTreeMap<String, String>> {
            Ok(checkout(r)?
                .into_iter()
                .map(|(p, t)| (file_key(&p), canonical(&t)))
                .collect())
        };
        let mut all = true;
        for r in &self.rs {
            let fresh = Replica::new(&format!("order{:x}", self.seed), "replay");
            {
                let lock = fresh.engine.lock_write().map_err(err("lock"))?;
                testing::apply(&fresh.engine, &lock, &r.engine, &r.log())
                    .map_err(err("replay apply"))?;
            }
            let (mine, again) = (keyed(r)?, keyed(&fresh)?);
            all &= differ.iter().all(|f| mine.get(f) == again.get(f));
        }
        if all {
            for f in differ {
                self.symptoms
                    .entry(f.clone())
                    .or_default()
                    .insert(Symptom::DrawnByApplyOrderAlone);
            }
        }
        Ok(())
    }

    /// Whether replica `r`'s log without Runes' resolutions (people's
    /// changes and Runes' fixed-content store, project and bucket changes
    /// only), applied in `r`'s order to a fresh store, draws rune `id` with
    /// markers outside the prose: then pijul-core draws them from the
    /// people's changes alone and no Runes change is involved.
    fn people_alone_draw_outside_prose(&self, r: usize, id: &str) -> Res<bool> {
        let src = &self.rs[r];
        let mut people = Vec::new();
        for h in src.log() {
            let text = testing::change_text(&src.engine, h).map_err(err("change text"))?;
            if !text.contains("message = \"runes: resolve") {
                people.push(h);
            }
        }
        let fresh = Replica::new(&format!("people{:x}", self.seed), "replay");
        {
            let lock = fresh.engine.lock_write().map_err(err("lock"))?;
            testing::apply(&fresh.engine, &lock, &src.engine, &people)
                .map_err(err("replay apply"))?;
        }
        Ok(checkout(&fresh)?.into_iter().any(|(p, t)| {
            layout::path_id(Path::new(&p)).as_deref() == Some(id) && markers_outside_prose(&t)
        }))
    }

    /// Whether replica `r`'s changes by people (and what they depend on),
    /// replayed in `r`'s order with no other Runes change, draw markers in
    /// rune `id`.
    fn people_alone_marked(&self, r: usize, id: &str) -> Res<bool> {
        let src = &self.rs[r];
        let mut people = Vec::new();
        for h in src.log() {
            let text = testing::change_text(&src.engine, h).map_err(err("change text"))?;
            if !text.contains("message = \"runes: resolve") {
                people.push(h);
            }
        }
        let fresh = Replica::new(&format!("people{:x}", self.seed), "alone");
        {
            let lock = fresh.engine.lock_write().map_err(err("lock"))?;
            testing::apply(&fresh.engine, &lock, &src.engine, &people)
                .map_err(err("replay apply"))?;
        }
        Ok(checkout(&fresh)?
            .into_iter()
            .any(|(p, t)| layout::path_id(Path::new(&p)).as_deref() == Some(id) && has_markers(&t)))
    }

    /// An authority change that writes or deletes a comment line (rn-52k:
    /// a comment is never rewritten, so it keeps its author and is never
    /// lost): its failure.
    fn authority_touches_comments(&self) -> Res<Option<Failure>> {
        let Some(hub) = self.hub else {
            return Ok(None);
        };
        let e = &self.rs[hub].engine;
        let mut bodies: BTreeSet<&str> = self.comments.iter().map(|(_, b)| b.as_str()).collect();
        bodies.insert("first comment");
        for h in self.rs[hub].log() {
            let text = testing::change_text(e, h).map_err(err("change text"))?;
            if !text.contains("message = \"runes: resolve authority") {
                continue;
            }
            let (written, deleted) = testing::written_and_deleted(e, h).map_err(err("lines"))?;
            let hit: Vec<&String> = written
                .iter()
                .chain(&deleted)
                .filter(|l| bodies.contains(l.as_str()))
                .collect();
            if !hit.is_empty() {
                return Ok(Some(self.failure(
                    FailureKind::CommentsLost,
                    BTreeSet::new(),
                    format!("authority change {h} writes or deletes comment lines {hit:?}"),
                )));
            }
        }
        Ok(None)
    }

    // Generated edits never add marker lines, so any recorded marker is a defect.
    fn markers_recorded(&self) -> Res<Option<Failure>> {
        let mut seen = BTreeSet::new();
        for r in &self.rs {
            for h in r.log() {
                if !seen.insert(h) {
                    continue;
                }
                let text = testing::change_text(&r.engine, h).map_err(err("change text"))?;
                let bad = text.lines().find(|l| {
                    ["+ >>>>>>>", "+ =======", "+ <<<<<<<"]
                        .iter()
                        .any(|p| l.starts_with(p))
                });
                if let Some(line) = bad {
                    return Ok(Some(self.failure(
                        FailureKind::MarkersRecorded,
                        BTreeSet::new(),
                        format!("change {h} records {line:?} as text"),
                    )));
                }
            }
        }
        Ok(None)
    }

    /// Copy every replica (and the orders) to `dir`, to reduce a failure.
    fn dump(&self, dir: &str) {
        let d = PathBuf::from(dir).join(format!("0x{:x}", self.seed));
        let _ = std::fs::create_dir_all(&d);
        for (i, r) in self.rs.iter().enumerate() {
            let _ = std::process::Command::new("cp")
                .arg("-R")
                .arg(&r.root)
                .arg(d.join(format!("r{i}")))
                .status();
            let o: String = r.log().iter().map(|h| format!("{h}\n")).collect();
            let _ = std::fs::write(d.join(format!("r{i}.order")), o);
        }
        let o: String = self.fresh_order.iter().map(|h| format!("{h}\n")).collect();
        let _ = std::fs::write(d.join("fresh.order"), o);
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
            self.current_symptoms()?;
            return Ok(Some(self.failure(
                FailureKind::NotConverged,
                self.prose_resolved.clone(),
                "not converged after 10 passes".into(),
            )));
        };
        let m = self.stats.entry("max_converge_passes").or_default();
        *m = (*m).max(rounds as u64);
        self.current_symptoms()?;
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
        if !differ.is_empty() && std::env::var("RUNES_FUZZ_MINIMIZE").is_ok() {
            let rs: Vec<&Replica> = self.rs.iter().collect();
            let key = differ.iter().next().cloned().unwrap_or_default();
            eprintln!("{}", minimize(&rs, &key, self.seed)?);
        }
        if !differ.is_empty() {
            self.order_alone(&differ)?;
        }
        // A divergence fails the trial, but only after the reports are
        // compared: case 4 is known only when they agree.
        let diverged = (!differ.is_empty())
            .then(|| self.failure(FailureKind::Divergence, differ.clone(), detail));
        let out = checkout(&self.rs[0])?;
        if self.hub.is_some() && diverged.is_none() {
            let hub = self.hub.expect("authority topology");
            // Checkout can draw another concurrent rename; resolve requires tracked names.
            let paths = self.engine(hub).tracked_files().map_err(err("tracked"))?;
            let domain = self.resolve(hub, &paths)?;
            let expected = dep_cycle(&out);
            let reported = match &expected {
                Some(cycle) => cycle.iter().enumerate().all(|(i, id)| {
                    domain
                        .cycles
                        .contains(&(id.clone(), cycle[(i + 1) % cycle.len()].clone()))
                }),
                None => domain.cycles.is_empty(),
            };
            if !domain.resolutions.is_empty() || !reported {
                return Ok(Some(self.failure(
                    FailureKind::NotSettled,
                    BTreeSet::new(),
                    format!(
                        "dependency cycle {expected:?} was not preserved and reported: {domain:?}"
                    ),
                )));
            }
            if expected.is_some() {
                self.stat("trials_with_reported_dependency_cycles");
            }
            let allowed: BTreeSet<_> = domain
                .conflicts
                .iter()
                .filter(|c| self.reported_prose && c.area == merge::Area::Prose)
                .map(|c| file_key(&c.path.to_string_lossy()))
                .collect();
            for r in &self.rs {
                let marked: BTreeMap<String, String> = checkout(r)?
                    .into_iter()
                    .filter(|(p, t)| has_markers(t) && !allowed.contains(&file_key(p)))
                    .collect();
                if !marked.is_empty() {
                    let files = marked.keys().map(|f| file_key(f)).collect();
                    let detail = marked
                        .iter()
                        .map(|(f, t)| format!("--- {} {f}\n{t}", r.name))
                        .collect();
                    return Ok(Some(self.failure(FailureKind::NotSettled, files, detail)));
                }
            }
        }
        let marked: BTreeSet<String> = out
            .iter()
            .filter(|(f, t)| {
                f.ends_with(".md")
                    && !differ.contains(&file_key(f))
                    && markers_outside_prose(t)
                    && !layout::path_id(Path::new(f)).is_some_and(|id| self.deleted.contains(&id))
            })
            .map(|(f, _)| f.clone())
            .collect();
        if !marked.is_empty() {
            // rn-c3w bug 3 shows as a cycle the resolvers cannot clear,
            // wherever in the file it lands.
            for f in &marked {
                let kinds = testing::conflict_kinds(&self.rs[0].engine, Path::new(f))
                    .map_err(err("conflict kinds"))?;
                if kinds.contains(&2) {
                    self.symptoms
                        .entry(file_key(f))
                        .or_default()
                        .insert(Symptom::CycleOrReorder);
                }
            }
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
            // The working copy's names, as `runes` passes them (a rune
            // renamed concurrently can be named differently in a checkout).
            let paths = self
                .engine(r)
                .tracked_files()
                .map_err(err("tracked files"))?;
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
            reports.push(summarize(&rep, &self.unsure()));
        }
        if reports.windows(2).any(|w| w[0] != w[1]) {
            // The files the replicas report differently (soak unknown
            // 0x70a10171: a prose conflict every replica reports alike is
            // not part of the failure).
            let files: BTreeSet<String> = reports
                .iter()
                .flatten()
                .map(|c| c.0.clone())
                .filter(|f| {
                    let of = |r: &Vec<(String, String, String, String)>| {
                        r.iter().filter(|c| c.0 == *f).cloned().collect::<Vec<_>>()
                    };
                    reports.windows(2).any(|w| of(&w[0]) != of(&w[1]))
                })
                .collect();
            // Replicas whose bytes differ report differently: that is the
            // divergence, not a second failure. Case 4 needs agreeing
            // reports, so it is ruled out here.
            if let Some(mut f) = diverged.filter(|d| files.is_subset(&d.files)) {
                for s in f.symptoms.values_mut() {
                    s.remove(&Symptom::VisibleDeletionConflictByOrder);
                }
                f.detail
                    .push_str(&format!("conflict reports differ: {reports:#?}"));
                return Ok(Some(f));
            }
            return Ok(Some(self.failure(
                FailureKind::NotSettled,
                files,
                format!("conflict reports differ: {reports:#?}"),
            )));
        }
        if let Some(f) = diverged {
            return Ok(Some(f));
        }
        *self.stats.entry("escalated_at_end").or_default() += reports[0].len() as u64;
        // A fresh replica, every change in a random order.
        let fresh = Replica::new(&format!("fuzz{:x}", self.seed), "fresh");
        let mut log = self.rs[0].log();
        self.rng.shuffle(&mut log);
        self.fresh_order = log.clone();
        {
            let lock = fresh.engine.lock_write().map_err(err("lock"))?;
            testing::apply(&fresh.engine, &lock, &self.rs[0].engine, &log)
                .map_err(err("fresh apply"))?;
            let paths = fresh.engine.tracked_files().map_err(err("tracked files"))?;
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
            let fresh_report = summarize(&rep, &self.unsure());
            if fresh_report != reports[0] {
                // A fresh replica whose bytes differ reports differently:
                // that is the divergence (as between replicas, above).
                let (differ, detail) = compare(
                    &[&self.rs[0], &fresh],
                    &self.renamed,
                    &self.unsure(),
                    &mut self.symptoms,
                )?;
                let files: BTreeSet<String> = fresh_report
                    .iter()
                    .chain(&reports[0])
                    .map(|c| c.0.clone())
                    .collect();
                if !differ.is_empty() && files.is_subset(&differ) {
                    for s in self.symptoms.values_mut() {
                        s.remove(&Symptom::VisibleDeletionConflictByOrder);
                    }
                    return Ok(Some(self.failure(
                        FailureKind::FreshDiffers,
                        differ,
                        format!(
                            "{detail}a fresh replica reports {fresh_report:#?}\nr0 reports {:#?}",
                            reports[0]
                        ),
                    )));
                }
                let files = fresh_report
                    .iter()
                    .chain(&reports[0])
                    .map(|c| c.0.clone())
                    .collect();
                return Ok(Some(self.failure(
                    FailureKind::NotSettled,
                    files,
                    format!(
                        "a fresh replica reports {fresh_report:#?}\nr0 reports {:#?}",
                        reports[0]
                    ),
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
        if let Some(f) = self.markers_recorded()? {
            return Ok(Some(f));
        }
        if let Some(f) = self.authority_touches_comments()? {
            return Ok(Some(f));
        }
        if let Some(hub) = self.hub {
            // A new clone of the hub (every change in the hub's order, as
            // a pull from it applies them) is the hub, byte for byte.
            let clone = Replica::new(&format!("fuzz{:x}", self.seed), "clone");
            {
                let lock = clone.engine.lock_write().map_err(err("lock"))?;
                testing::apply(
                    &clone.engine,
                    &lock,
                    &self.rs[hub].engine,
                    &self.rs[hub].log(),
                )
                .map_err(err("clone apply"))?;
            }
            // Renamed runes by id: a rune renamed concurrently is output
            // under either name (`known_concurrent_rename_name_is_nondeterministic`).
            let (a, b) = (
                by_id(&self.rs[hub], &self.renamed)?,
                by_id(&clone, &self.renamed)?,
            );
            let forbidden =
                |t: &str| has_markers(t) && (!self.reported_prose || markers_outside_prose(t));
            let same = |left: &str, right: &str| {
                left == right || (self.reported_prose && canonical(left) == canonical(right))
            };
            if a.len() != b.len()
                || a.iter()
                    .any(|(p, t)| b.get(p).is_none_or(|other| !same(t, other)))
                || b.values().any(|t| forbidden(t))
            {
                let files: BTreeSet<String> = a
                    .keys()
                    .chain(b.keys())
                    .filter(|k| match (a.get(*k), b.get(*k)) {
                        (Some(left), Some(right)) => !same(left, right) || forbidden(right),
                        _ => true,
                    })
                    .map(|k| file_key(k))
                    .collect();
                let detail = files
                    .iter()
                    .filter_map(|f| b.iter().find(|(p, _)| file_key(p) == *f))
                    .map(|(p, t)| {
                        format!(
                            "--- clone {p}\n{t}--- hub {p}\n{}",
                            a.get(p).map_or("(none)", String::as_str)
                        )
                    })
                    .collect();
                return Ok(Some(self.failure(FailureKind::FreshDiffers, files, detail)));
            }
            // Every comment line is credited to the change that wrote it,
            // never to a Runes resolution (rn-52k).
            let mut miscredited = BTreeSet::new();
            let mut why = String::new();
            for e in self
                .rs
                .iter()
                .map(|r| &r.engine)
                .chain([&clone.engine, &fresh.engine])
            {
                for (p, _) in out.iter().filter(|(p, _)| p.ends_with(".md")) {
                    let Some(ann) = e.annotate(Path::new(p), None).map_err(err("annotate"))? else {
                        continue;
                    };
                    let lines: Vec<&str> = ann.text.lines().collect();
                    let Some(at) = lines.iter().position(|l| *l == "## Comments") else {
                        continue;
                    };
                    for (n, l) in lines.iter().enumerate().skip(at + 1) {
                        if l.trim().is_empty() || *l == "---" {
                            continue;
                        }
                        let Some(c) = ann.credits.iter().find(|c| c.lines.contains(&n)) else {
                            continue;
                        };
                        let text = testing::change_text(e, c.change).map_err(err("change text"))?;
                        let runes = text
                            .lines()
                            .any(|t| t.starts_with("message = \"runes: resolve "));
                        if runes || !text.contains(&format!("+ {l}\n")) {
                            miscredited.insert(file_key(p));
                            why.push_str(&format!(
                                "{p} line {n} {l:?} credited to {}\n",
                                text.lines()
                                    .find(|t| t.starts_with("message"))
                                    .unwrap_or("")
                            ));
                        }
                    }
                }
            }
            if !miscredited.is_empty() {
                return Ok(Some(self.failure(
                    FailureKind::CommentsLost,
                    miscredited,
                    format!("a comment line credited to another change:\n{why}"),
                )));
            }
        }
        // Each comment made is in its rune exactly once.
        let mut lost = BTreeSet::new();
        let mut which = String::new();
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
            let n = t.lines().filter(|l| l == body).count();
            if n != 1 {
                lost.insert(file_key(p));
                which.push_str(&format!("{id}: {body:?} appears {n} times\n"));
            }
        }
        if !lost.is_empty() {
            let detail: String = out
                .iter()
                .filter(|(p, _)| lost.contains(&file_key(p)))
                .map(|(p, t)| format!("--- {p}\n{t}"))
                .collect();
            return Ok(Some(self.failure(
                FailureKind::CommentsLost,
                lost,
                format!("{which}{detail}"),
            )));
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
                    let files: BTreeSet<String> = info.paths.iter().map(|p| file_key(p)).collect();
                    return Ok(Some(self.failure(
                        FailureKind::RebuildMismatch,
                        files,
                        format!("{}: {e}", info.message),
                    )));
                }
            }
        }
        Ok(None)
    }
}

/// A dependency cycle among the live runes of a checkout, if any.
fn dep_cycle(files: &BTreeMap<String, String>) -> Option<Vec<String>> {
    let mut graph: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (path, text) in files {
        let Some(id) = layout::path_id(Path::new(path)) else {
            continue;
        };
        if text.contains("\n  deleted #true\n") {
            continue;
        }
        let deps = text
            .lines()
            .take_while(|l| *l != "}")
            .filter_map(|l| l.strip_prefix("  dep \""))
            .map(|d| d.trim_end_matches('"').to_string())
            .collect();
        graph.insert(id, deps);
    }
    fn visit(
        g: &BTreeMap<String, Vec<String>>,
        v: &str,
        path: &mut Vec<String>,
        done: &mut BTreeSet<String>,
    ) -> Option<Vec<String>> {
        if let Some(i) = path.iter().position(|p| p == v) {
            return Some(path[i..].to_vec());
        }
        if !done.insert(v.to_string()) {
            return None;
        }
        path.push(v.to_string());
        for d in g.get(v).into_iter().flatten() {
            if let Some(c) = visit(g, d, path, done) {
                return Some(c);
            }
        }
        path.pop();
        None
    }
    let mut done = BTreeSet::new();
    for v in graph.keys() {
        if let Some(c) = visit(&graph, v, &mut Vec::new(), &mut done) {
            return Some(c);
        }
    }
    None
}

/// A report's conflicts by rune id (paths differ under concurrent renames),
/// leaving out runes both renamed and deleted.
fn summarize(
    rep: &merge::Report,
    unsure: &BTreeSet<String>,
) -> Vec<(String, String, String, String)> {
    rep.conflicts
        .iter()
        .filter(|c| !unsure.contains(&file_key(&c.path.to_string_lossy())))
        .map(|c| {
            let path = c.path.to_string_lossy().to_string();
            let key = file_key(&path);
            let prompt = c.prompt.replace(&path, &key);
            (key, format!("{:?}", c.area), c.reason.clone(), prompt)
        })
        .collect()
}

/// A trial's operations log.
type Ops = Vec<String>;

/// One trial: `Ok(None)` when it passes; `Err` holds the error and the ops.
fn trial(
    seed: u64,
    k: usize,
    steps: usize,
    file_deletes: bool,
    authority: bool,
    stats: &mut BTreeMap<&'static str, u64>,
) -> Result<Option<(Failure, Ops)>, (String, Ops)> {
    let mut t = Trial::new(seed, k, file_deletes, authority).map_err(|e| (e, Vec::new()))?;
    let res = t.run(steps).and_then(|_| t.check());
    if let Some(areas) = &t.escalated {
        if std::env::var("RUNES_FUZZ_ESCALATED").is_ok() {
            eprintln!("escalated: trial seed=0x{:x} ({areas})", t.seed);
            if std::env::var("RUNES_FUZZ_ESCALATED").is_ok_and(|v| v == "log") {
                for line in &t.log {
                    eprintln!("    {line}");
                }
            }
        }
        *stats.entry("escalated_to_person").or_default() += 1;
        *stats
            .entry(if areas.contains("Comments") {
                "escalated_comments"
            } else {
                "escalated_prose"
            })
            .or_default() += 1;
    }
    for (key, v) in &t.stats {
        let e = stats.entry(key).or_default();
        if *key == "max_converge_passes" {
            *e = (*e).max(*v);
        } else {
            *e += v;
        }
    }
    let failed = !matches!(res, Ok(None));
    if failed {
        if let Ok(dir) = std::env::var("RUNES_FUZZ_DUMP") {
            t.dump(&dir);
        }
    }
    match res {
        Ok(f) => Ok(f.map(|f| (f, t.log.clone()))),
        Err(_) if t.hub_drawn.is_some() => Ok(t.hub_drawn.take().map(|f| (f, t.log.clone()))),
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
        match trial(
            seed,
            k,
            config.steps,
            config.file_deletes,
            config.authority,
            &mut report.stats,
        ) {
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

/// The authority topology (one hub, 2 or 3 clients that only sync with
/// it, nobody resolving by hand): after everyone syncs to quiescence, every
/// replica holds the same bytes and no conflict remains. Its own seed, so
/// it never shifts the main gate's trials.
#[test]
fn replica_fuzz_authority() {
    let mut config = Config::from_env();
    config.authority = true;
    if std::env::var("RUNES_FUZZ_SEED").is_err() {
        config.seed = 0xa07_0001;
    }
    let started = Instant::now();
    let report = run(&config);
    report.print(config.seed, started.elapsed());
    assert!(report.trials > 0);
    if let Err(e) = gate(&report, config.seed, &baseline()) {
        panic!("{e}");
    }
}

#[test]
fn authority_comment_and_stale_marker_regressions_converge() {
    for seed in [
        0xa0d0_0045,
        0xa0d0_0147,
        0xa0d1_00e1,
        0xa0d2_0740,
        0xa0d3_0528,
    ] {
        let mut stats = BTreeMap::new();
        let outcome = trial(seed, 3 + (seed % 2) as usize, 40, false, true, &mut stats);
        assert!(matches!(outcome, Ok(None)), "0x{seed:x}: {outcome:?}");
        assert_eq!(
            stats.get("escalated_comments").copied().unwrap_or(0),
            0,
            "0x{seed:x}"
        );
    }
}

#[test]
fn authority_reports_cycles_after_concurrent_renames() {
    let mut stats = BTreeMap::new();
    let outcome = trial(0xa0f0_008f, 4, 40, false, true, &mut stats);
    assert!(matches!(outcome, Ok(None)), "{outcome:?}");
    assert_eq!(
        stats.get("trials_with_reported_dependency_cycles"),
        Some(&1)
    );
    assert_eq!(stats.get("escalated_comments").copied().unwrap_or(0), 0);
}

#[test]
fn authority_prose_escalation_preserves_clone_reports_and_comments() {
    let mut stats = BTreeMap::new();
    let outcome = trial(0xa0e1_007b, 4, 40, false, true, &mut stats);
    assert!(matches!(outcome, Ok(None)), "{outcome:?}");
    assert_eq!(stats.get("escalated_prose"), Some(&1));
    assert!(stats.get("escalated_at_end").copied().unwrap_or(0) > 0);
    assert!(stats.get("rebuilt").copied().unwrap_or(0) > 0);
}

/// What a trial produced: its op log, its outcome, every change on every
/// replica (message, time, authors) and every file every replica renders
/// (by id for renamed runes, see [`compare`]); then the change hashes; and
/// whether one rune was renamed on two replicas.
fn fingerprint(seed: u64, steps: usize) -> (String, String, bool) {
    let k = 3 + (seed % 2) as usize;
    let mut t = Trial::new(seed, k, false, false).expect("a trial");
    let res = t.run(steps).and_then(|_| t.check());
    // A renamed rune's path by id: the name a name conflict is output
    // under is pijul-core's draw (see the test below).
    let by_id_path = |w: &str| match layout::path_id(Path::new(w)) {
        Some(id) if w.ends_with(".md") && t.renamed.contains(&id) => format!("id:{id}"),
        _ => w.to_string(),
    };
    let mut out: String = t
        .log
        .iter()
        .map(|l| l.split(' ').map(by_id_path).collect::<Vec<_>>().join(" ") + "\n")
        .collect();
    let mut hashes = String::new();
    for r in &t.rs {
        out.push_str(&format!("\n== {}\n", r.name));
        hashes.push_str(&format!("== {} {}\n", r.name, r.state()));
        for h in r.log() {
            let info = r.engine.change_shape(h).expect("change").info;
            out.push_str(&format!(
                "{} {} {:?}\n",
                info.message, info.timestamp, info.authors
            ));
            hashes.push_str(&format!("{h}\n"));
        }
        for (key, text) in by_id(r, &t.renamed).expect("checkout") {
            out.push_str(&format!("--- {key}\n{}", canonical(&text)));
        }
    }
    out.push_str(&format!(
        "\noutcome {:?}",
        res.map(|f| f.map(|f| (f.kind, f.files)))
    ));
    let mut renames: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for l in &t.log {
        if let Some((who, rest)) = l.split_once(" rename ") {
            let id = layout::path_id(Path::new(rest.split(' ').next().unwrap_or("")));
            let r = who.rsplit(' ').next().unwrap_or("").to_string();
            renames.entry(id.unwrap_or_default()).or_default().insert(r);
        }
    }
    let concurrent = renames.values().any(|rs| rs.len() > 1);
    (out, hashes, concurrent)
}

fn first_difference(a: &str, b: &str) -> String {
    let line = a
        .lines()
        .zip(b.lines())
        .position(|(x, y)| x != y)
        .unwrap_or(0);
    let around = |t: &str| {
        t.lines()
            .skip(line.saturating_sub(3))
            .take(12)
            .collect::<Vec<_>>()
            .join("\n")
    };
    format!(
        "from line {line}:\n{}\n---- vs ----\n{}",
        around(a),
        around(b)
    )
}

/// A trial replays exactly (review of the soak's four unknowns): the same
/// seed gives the same op log, outcome, change metadata and bytes, so
/// `RUNES_FUZZ_SEED=<trial seed> RUNES_FUZZ_TRIALS=1` reproduces a failure.
/// The change hashes are the same too, except in a trial where one rune
/// was renamed on two replicas: pijul-core 1.0.0-beta.26 outputs a name
/// conflict under a name drawn from a randomly seeded hash map
/// (`known_concurrent_rename_name_is_nondeterministic`), and a record of
/// the file lists its name edges in hash-map order
/// (`known_record_under_name_conflict_is_nondeterministic`), so the same
/// edit there gets another hash in another process. The fuzz has no hook
/// into those seeds. More seeds: `RUNES_FUZZ_REPLAY_SEEDS=0x1,0x2`.
#[test]
fn trial_replays_identically() {
    let seeds: Vec<u64> = match std::env::var("RUNES_FUZZ_REPLAY_SEEDS") {
        Ok(s) => s.split(',').filter_map(parse_u64).collect(),
        Err(_) => vec![0xc1a5_5028, 0xc1a5_5054, 0x50a2_0074, 0x5eed_0001],
    };
    for seed in seeds {
        let (a, ha, concurrent) = fingerprint(seed, 40);
        for _ in 0..2 {
            let (b, hb, _) = fingerprint(seed, 40);
            if a != b {
                if let Ok(dir) = std::env::var("RUNES_FUZZ_REPLAY_DUMP") {
                    let _ = std::fs::write(format!("{dir}/0x{seed:x}.a"), &a);
                    let _ = std::fs::write(format!("{dir}/0x{seed:x}.b"), &b);
                }
                panic!(
                    "trial 0x{seed:x} replayed differently {}",
                    first_difference(&a, &b)
                );
            }
            if !concurrent && ha != hb {
                panic!(
                    "trial 0x{seed:x}: other change hashes {}",
                    first_difference(&ha, &hb)
                );
            }
        }
    }
}

/// The soak's unknowns (rn-ghj review), replayed: 0xc1a55028 ("a refused
/// amend changed the store", a re-rendered name conflict) now passes;
/// 0x50a20074 (NotSettled: a fresh replica reported a deletion conflict
/// the replicas did not have) is rn-c3w bug 2, judged on the bytes before
/// the reports; 0xc1a55165 (RebuildMismatch, once rn-c3w "case 6")
/// converges since resolutions are built on the canonical replay;
/// 0x70a10171 (NotSettled) is bug 2 once a prose conflict every replica
/// reports alike is left out of the failure's files.
#[test]
fn soak_unknowns_replay_as_classified() {
    for (seed, want) in [
        (0xc1a5_5028u64, None),
        // Converges on the integrated tip (the person now resolves a
        // conflict that people's changes alone draw); a known failure
        // would still be accepted, never an unknown one.
        (0x50a2_0074, None),
        (0xc1a5_5165, None),
        (0x60a3_018b, Some("rn-c3w/7")),
        (0x70a1_0171, Some("rn-c3w/2")),
        // A comment-section deletion conflict around an untouched comment,
        // drawn by three replicas' apply orders and not by the fourth's
        // from people's changes alone (no Runes change; the deleting
        // change never saw the comment): case 7's drawing, met mid-trial.
        // A person resolves it like prose. With resolutions built on the
        // canonical replay the trial ends as case 4 (before: bug 2); both
        // are pijul-core apply-order drawings.
        (0x80a2_0155, Some("rn-c3w/4")),
    ] {
        let mut stats = BTreeMap::new();
        let k = 3 + (seed % 2) as usize;
        let got = match trial(seed, k, 40, false, false, &mut stats) {
            Ok(None) => None,
            Ok(Some((f, _))) => Some(classify(&f).map_or_else(
                || format!("unknown {:?} {:?}: {}", f.kind, f.files, f.detail),
                |b| b.id.to_string(),
            )),
            Err((e, _)) => Some(format!("error {e}")),
        };
        // 0xc1a55028 renames concurrently: a known failure is acceptable
        // there, never an unknown one.
        if want.is_none() {
            if let Some(g) = &got {
                assert!(g.starts_with("rn-c3w/"), "0x{seed:x}: {g}");
            }
        } else {
            assert_eq!(got.as_deref(), want, "0x{seed:x}");
        }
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
    // Case 4 needs no prose resolution.
    let f = failure(
        Divergence,
        &["a.md"],
        &[],
        &[("a.md", VisibleDeletionConflictByOrder)],
    );
    assert_eq!(classify(&f).map(|b| b.id), Some("rn-c3w/4"));
}

/// Review T2: a lost comment is never excused as bug 1 or bug 3, even in
/// a file whose recorded resolution came back reordered.
#[test]
fn classify_rejects_comment_loss_in_reordered_file() {
    use FailureKind::*;
    use Symptom::*;
    for s in [CycleOrReorder, RecordComesBackWithMarkers] {
        let f = failure(CommentsLost, &["a.md"], &["a.md"], &[("a.md", s)]);
        assert_eq!(classify(&f).map(|b| b.id), None, "{s:?}");
    }
}

/// Review T2: case 4 holds only when the renderings differ inside the
/// deletion conflict (a line drawn inside on one replica may be outside
/// on another); a difference elsewhere in the file is not case 4.
#[test]
fn classify_case4_requires_divergence_inside_deletion_conflict() {
    use fuzz_classify::differs_only_inside_conflicts as inside_only;
    let a = "head\n>>>>>>> 1 [X]\nside a\n======= 1\n<<<<<<< 1\ncomment c\ntail\n";
    let b = "head\n>>>>>>> 1 [X]\nside a\ncomment c\n======= 1\n<<<<<<< 1\ntail\n";
    assert!(inside_only(&[a, b]));
    let c = "head\n>>>>>>> 1 [X]\nside a\ncomment c\n======= 1\n<<<<<<< 1\ntail changed\n";
    assert!(!inside_only(&[a, c]));
    let d = "head\nstatus wip\n>>>>>>> 1 [X]\nside a\n======= 1\n<<<<<<< 1\ncomment c\ntail\n";
    assert!(!inside_only(&[a, d]));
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
    // Case 4: every diverging file must show it, and only as a divergence.
    let f = failure(
        Divergence,
        &["a.md", "b.md"],
        &[],
        &[("a.md", VisibleDeletionConflictByOrder)],
    );
    assert!(classify(&f).is_none());
    let f = failure(
        NotSettled,
        &["a.md"],
        &[],
        &[("a.md", VisibleDeletionConflictByOrder)],
    );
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

/// Expected failure, outside the merge protocol (rn-c3w case 5): the same
/// edit recorded on a file under a name conflict, in the same state, gets
/// different change bytes, and the store renders differently afterwards
/// (the edit under one name; or under one name with the old text under
/// the other; or the old text plus a `<name>.<hash>` copy holding the
/// edit). The output name is drawn from a randomly seeded `HashMap`
/// (`known_concurrent_rename_name_is_nondeterministic`), and pijul-core's
/// `collect_moved_edges` (`record.rs`) lists the name edges from
/// `HashMap`s too. Not shown which of the two (or the engine's record
/// path) splits the file. Replicas still converge on the changes they
/// share, but a fuzz trial that records there does not replay to the same
/// hashes (`trial_replays_identically`). When this test fails, records are
/// deterministic: assert identical hashes in every trial again.
#[test]
fn known_record_under_name_conflict_is_nondeterministic() {
    let rs = support_merge::replicas("recname", 3);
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
    let mut hashes = BTreeSet::new();
    let mut texts = BTreeSet::new();
    for k in 0..24 {
        let to = Replica::new("recname", &format!("t{k}"));
        to.pull(&rs[0], false);
        to.pull(&rs[1], false);
        to.pull(&rs[2], false);
        // The same edit under the name it was output as, whichever.
        let (path, text) = to.checkout().into_iter().next().expect("one file");
        let text = String::from_utf8(text).unwrap();
        let h = to
            .write(&path, &comment(&text, "same edit"), "u", T0 + 9)
            .expect("a change");
        hashes.insert(h);
        texts.insert(
            to.checkout()
                .into_iter()
                .map(|(p, t)| format!("{p}: {}", String::from_utf8_lossy(&t).contains("same edit")))
                .collect::<Vec<_>>(),
        );
    }
    // Seen: the edit under the one name; the edit under one name and the
    // old text under the other; the old text plus a `<name>.<hash>` copy
    // holding the edit.
    assert!(
        hashes.len() > 1 && texts.len() > 1,
        "the same record gives the same change and rendering ({texts:?}): \
         records under a name conflict are deterministic"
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

/// Expected failure, a construction Runes avoids: `runes delete` as a file
/// deletion. Edits made concurrently with the deletion (people's, and Runes'
/// own field resolutions) keep some of the deleted file's lines alive, and
/// those fragments render by apply order, without a deletion conflict
/// marker on either side. Rune deletion is a tombstone flag instead (the
/// fuzz's default); with file deletion these four trials of the rn-zzo soak
/// (seed 0xc0ffee00) diverge, with the tombstone they pass. Replayed by
/// seed: their minimised change sets (12-21 changes, see
/// `RUNES_FUZZ_MINIMIZE`) are too large to port by hand. Since rn-c3w case
/// 7 (each replica's rendering reproduced by replaying its log alone) these
/// divergences classify as that case: the same apply-order drawing.
#[test]
fn known_file_deletes_diverge() {
    const SEEDS: &[u64] = &[0xc0ffef7b, 0xc0fff340, 0xc0fff5d7, 0xc0fff66b];
    let mut stats = BTreeMap::new();
    let mut diverged = Vec::new();
    for &seed in SEEDS {
        let k = 3 + (seed % 2) as usize;
        if let Ok(Some((f, _))) = trial(seed, k, 40, true, false, &mut stats) {
            // Rendered by apply order alone: rn-c3w case 7 names it now.
            if f.kind == FailureKind::Divergence && classify(&f).is_none_or(|b| b.id == "rn-c3w/7")
            {
                diverged.push(seed);
            }
        }
        let tomb = trial(seed, k, 40, false, false, &mut stats);
        assert!(
            matches!(tomb, Ok(None)),
            "0x{seed:x} with tombstones: {:?}",
            tomb.map(|f| f.map(|f| f.0.kind))
        );
    }
    assert!(
        !diverged.is_empty(),
        "file deletion no longer diverges in these trials: re-run the soak with RUNES_FUZZ_FILE_DELETES=1"
    );
}

// --- shrinking a divergence ---------------------------------------------------

/// The text of the rune `key` (an id or a path) in `r`'s checkout.
fn text_of(r: &Replica, key: &str) -> Res<Option<String>> {
    Ok(checkout(r)?
        .into_iter()
        .find(|(p, _)| file_key(p) == key)
        .map(|(_, t)| t))
}

/// Shrink a divergence of `key` between two replicas to the fewest changes
/// that still diverge when applied in each replica's order (`RUNES_FUZZ_MINIMIZE`).
fn minimize(rs: &[&Replica], key: &str, seed: u64) -> Res<String> {
    let mut pair = None;
    'find: for a in 0..rs.len() {
        for b in a + 1..rs.len() {
            let (x, y) = (text_of(rs[a], key)?, text_of(rs[b], key)?);
            if x.map(|t| canonical(&t)) != y.map(|t| canonical(&t)) {
                pair = Some((a, b));
                break 'find;
            }
        }
    }
    let Some((a, b)) = pair else {
        return Ok(format!("minimize {key}: no differing pair"));
    };
    let (oa, ob) = (rs[a].log(), rs[b].log());
    let src = &rs[a].engine;
    let mut deps: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for h in &oa {
        let info = src.change_shape(*h).map_err(err("shape"))?.info;
        deps.insert(
            h.to_string(),
            info.deps.iter().map(|d| d.to_string()).collect(),
        );
    }
    let replay = |keep: &BTreeSet<String>,
                  n: usize|
     -> Res<(Option<String>, Option<String>, Replica, Replica)> {
        let x = Replica::new(&format!("min{seed:x}"), &format!("x{n}"));
        let y = Replica::new(&format!("min{seed:x}"), &format!("y{n}"));
        for (r, order) in [(&x, &oa), (&y, &ob)] {
            let hs: Vec<_> = order
                .iter()
                .filter(|h| keep.contains(&h.to_string()))
                .copied()
                .collect();
            let lock = r.engine.lock_write().map_err(err("lock"))?;
            testing::apply(&r.engine, &lock, src, &hs).map_err(err("apply"))?;
        }
        let (tx, ty) = (text_of(&x, key)?, text_of(&y, key)?);
        Ok((tx, ty, x, y))
    };
    let diverges = |t: &(Option<String>, Option<String>, Replica, Replica)| {
        t.0.as_ref().map(|t| canonical(t)) != t.1.as_ref().map(|t| canonical(t))
    };
    let mut keep: BTreeSet<String> = oa.iter().map(|h| h.to_string()).collect();
    if !diverges(&replay(&keep, 0)?) {
        return Ok(format!(
            "minimize {key}: r{a}/r{b} orders do not reproduce by plain apply"
        ));
    }
    let mut n = 1;
    loop {
        let mut shrunk = false;
        for h in oa.iter().rev().map(|h| h.to_string()) {
            if !keep.contains(&h) {
                continue;
            }
            // Drop h and everything depending on it.
            let mut drop = BTreeSet::from([h.clone()]);
            loop {
                let more: Vec<String> = keep
                    .iter()
                    .filter(|c| !drop.contains(*c) && deps[*c].iter().any(|d| drop.contains(d)))
                    .cloned()
                    .collect();
                if more.is_empty() {
                    break;
                }
                drop.extend(more);
            }
            let trial: BTreeSet<String> = keep.difference(&drop).cloned().collect();
            n += 1;
            if diverges(&replay(&trial, n)?) {
                keep = trial;
                shrunk = true;
            }
        }
        if !shrunk {
            break;
        }
    }
    let (tx, ty, x, y) = replay(&keep, n + 1)?;
    let mut out = format!(
        "=== minimized {key}: {} changes (r{a} order vs r{b} order)\n",
        keep.len()
    );
    for (name, order) in [("A", &oa), ("B", &ob)] {
        let hs: Vec<String> = order
            .iter()
            .map(|h| h.to_string())
            .filter(|h| keep.contains(h))
            .collect();
        out.push_str(&format!(
            "order {name}: {}\n",
            hs.iter().map(|h| &h[..8]).collect::<Vec<_>>().join(" ")
        ));
    }
    for h in oa.iter().filter(|h| keep.contains(&h.to_string())) {
        out.push_str(&format!(
            "--- change {}\n{}\n",
            &h.to_string()[..8],
            testing::change_text(src, *h).map_err(err("text"))?
        ));
    }
    let kinds = |r: &Replica| -> Vec<u8> {
        checkout(r)
            .ok()
            .and_then(|o| o.keys().find(|p| file_key(p) == key).cloned())
            .and_then(|p| testing::conflict_kinds(&r.engine, Path::new(&p)).ok())
            .unwrap_or_default()
    };
    out.push_str(&format!(
        "--- A renders (kinds {:?}):\n{}\n--- B renders (kinds {:?}):\n{}\n",
        kinds(&x),
        tx.unwrap_or_default(),
        kinds(&y),
        ty.unwrap_or_default()
    ));
    Ok(out)
}

/// rn-c3w case 4 (found by the rn-zzo soak, seed 0xc0fff127, minimised):
/// four plain edits, no resolution recorded by anyone, no Runes change.
/// u0 rewrites paragraph two; u1 comments; u2 (who has u0's rewrite)
/// deletes paragraph three with the blank line before it; u3 deletes
/// paragraph two with the blank line after it (the same blank line). Applied in two orders,
/// the same changes draw the deletion conflict differently: one replica
/// also shows the untouched comment inside a deletion conflict. Both
/// replicas show a conflict, and Runes reports the same on both (it
/// describes a canonical replay).
#[test]
fn known_c3w_case4_prose_deletes_drawn_by_apply_order() {
    let base = rune_text("rn-x", true);
    let rs: Vec<Replica> = (0..4)
        .map(|i| Replica::new("c3w4", &format!("u{i}")))
        .collect();
    let path = "rn/0bc/x--case4.md";
    rs[0].write(path, &base, "origin", T0).unwrap();
    for r in &rs[1..] {
        r.pull(&rs[0], false);
    }
    let edit = |r: &Replica, f: &dyn Fn(&str) -> String, secs: i64| {
        let t = f(&r.read(path));
        r.write(path, &t, &r.name, secs).unwrap()
    };
    let q = edit(
        &rs[0],
        &|t| t.replace("Paragraph two\nhas two lines.", "u0 rewrote this."),
        T0 + 10,
    );
    let c = edit(&rs[1], &|t| comment(t, "u1 comment"), T0 + 20);
    rs[2].pull(&rs[0], false);
    let d3 = edit(&rs[2], &|t| t.replace("\nParagraph three.\n", ""), T0 + 30);
    let d2 = edit(
        &rs[3],
        &|t| t.replace("Paragraph two\nhas two lines.\n\n", ""),
        T0 + 40,
    );
    let base_log = rs[0].log();
    let mut seen = BTreeSet::new();
    let mut reports = BTreeSet::new();
    for order in [[q, c, d3, d2], [c, d2, q, d3]] {
        let m = Replica::new("c3w4", "m");
        m.apply(&rs[0], &base_log[..base_log.len() - 1]);
        for h in order {
            let from = rs.iter().find(|r| r.log().contains(&h)).unwrap();
            m.apply(from, &[h]);
        }
        let text = String::from_utf8(m.checkout().remove(path).unwrap()).unwrap();
        assert!(has_markers(&text), "a conflict is visible:\n{text}");
        let lock = m.engine.lock_write().unwrap();
        let rep = merge::resolve(&m.engine, &lock, &[PathBuf::from(path)]).unwrap();
        assert!(rep.resolutions.is_empty(), "{rep:?}");
        reports.insert(format!("{:?}", rep.conflicts));
        if std::env::var("RUNES_C3W4_DUMP").is_ok() {
            eprintln!(
                "=== order {:?}\n{text}",
                order
                    .iter()
                    .map(|h| h.to_string()[..8].to_string())
                    .collect::<Vec<_>>()
            );
            for e in testing::graph_edges(&m.engine, Path::new(path)).unwrap() {
                eprintln!("  {e}");
            }
        }
        seen.insert(canonical(&text));
    }
    assert_eq!(
        reports.len(),
        1,
        "both replicas report the same: {reports:#?}"
    );
    assert_eq!(
        seen.len(),
        2,
        "rn-c3w case 4 is gone: both apply orders draw the same conflict"
    );
}
