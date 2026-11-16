//! Benchmark scenarios, ported from the rn-rwl probes (`latency.sh`,
//! `list-scale.sh`, `scale.sh`). Each is one runes invocation, timed as a
//! fresh process, with optional untimed preparation before every run.

use crate::fixture::{self, Spec, PROJECT, STORE_NAME};
use crate::targets::Outcome;
use runes_core::engine::Engine;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// Every scenario `targets.kdl` may name, in run order.
pub const NAMES: &[&str] = &[
    "startup",
    "engine.open",
    "resolve.nocache",
    "list.page",
    "list.fresh",
    "list.all",
    "show.one",
    "search.one-match",
    "search.page-all-match",
    "log.one",
    "cache.catch-up-1000",
    "cache.recover-current-1000",
    "diff.one",
    "diff.revision",
    "show.revision",
    "show.deep",
    "new.one",
    "comment.one",
    "commit.one",
    "commit.100",
    "commit.store-100",
    "restore.one",
    "move.rewrite-refs",
    "bulk.1000",
    "cache.cold-rebuild",
    "list.all.after-rebuild",
    "list.fresh.after-touch",
    "fold.detect-1000",
    "fold.detect-clean-1000",
    "fold.one",
    "apply.place-new",
    "merge.comment-resolve",
    "merge.field-resolve",
    "commit.merge-clean",
    "commit.merge-conflict",
    "pull.100",
    "pull.500",
    "push.100",
    "sync.noop",
    "sync.authority-noop",
    "clone",
];

pub const WARMUP_RUNS: usize = 3;
pub const MEASURED_RUNS: usize = 30;
/// Stop measuring a scenario once its runs (warm-ups included) have taken
/// this long; at least one measured run is always taken.
pub const SCENARIO_BUDGET: Duration = Duration::from_secs(60);
/// A warm-up slower than this ends the warm-up phase early.
pub const SLOW_RUN: Duration = Duration::from_secs(5);
/// A single run slower than this is killed and the scenario reported as
/// timed out (a miss for any target).
pub const RUN_TIMEOUT: Duration = Duration::from_secs(120);

/// Scenarios that change the store; each is followed by a reset to the
/// steady state (everything recorded, mtimes aged) so later scenarios see
/// the same store.
pub fn mutates(name: &str) -> bool {
    matches!(
        name,
        "new.one"
            | "comment.one"
            | "commit.one"
            | "commit.100"
            | "commit.store-100"
            | "diff.one"
            | "restore.one"
            | "move.rewrite-refs"
            | "bulk.1000"
            | "cache.catch-up-1000"
            | "fold.one"
            | "apply.place-new"
            | "list.all.after-rebuild"
            | "list.fresh.after-touch"
            | "pull.100"
            | "pull.500"
            | "push.100"
    )
}

/// Scenarios after which the store is restored rather than committed:
/// Bulk and catch-up add history that must not change later scenarios'
/// workload (the cold rebuild reads one header per change).
pub fn restores(name: &str) -> bool {
    matches!(name, "bulk.1000" | "cache.catch-up-1000")
}

/// Untimed work before each run.
enum Prep {
    None,
    /// Append a line to these runes (1-based indices), leaving them unrecorded.
    Touch(Vec<usize>),
    /// Delete the store's cache.
    DropCache,
    /// Make sure the store has remote `origin`, a replica of it (rn-esd).
    Mirror,
    AuthorityMirror,
    /// Record this many new runes, one change each, in the mirror
    /// (`true`) or in the store (`false`), after making sure of the mirror.
    Add(usize, bool),
    /// Make sure of a copy of the fixture to clone from; remove the last
    /// run's clone and its store definition, so `store clone` clones again.
    FreshClone,
    /// Delete the store's cache and set every rune's mtime to now (a
    /// checkout, clone or migration: files newer than their changes).
    DropCacheTouchAll,
    /// Set every rune's mtime to now, content unchanged (a touch, a copy).
    TouchAll,
    /// Move the index's checkpoint this many changes back.
    RewindIndex(u64),
    /// Restore a complete index from before these distinct body edits.
    StaleIndex(usize),
    /// Before the first run only: give [`MOVED_RUNE`] these referrers (a
    /// `dep` from each).
    Referrers(Vec<usize>),
}

/// The rune `move.rewrite-refs` moves back and forth between [`PROJECT`]
/// and [`MOVE_PROJECT`]: steady, used by no other scenario.
pub const MOVED_RUNE: usize = 11;
pub const MOVE_PROJECT: &str = "mv";
/// Placeholders the runner fills per round: the moved rune's current id,
/// and the project it goes to.
const MOVED_ID: &str = "{moved-id}";
const MOVE_TO: &str = "{move-to}";
/// A label of the round's own (`bulk.1000`), so every run changes each rune.
const ROUND_LABEL: &str = "{round-label}";

/// An argument that `REVISION` stands in for: the deep rune's change this
/// many changes back in its own history.
pub const REVISIONS_BACK: usize = 100;
const REVISION: &str = "{revision}";
/// Arguments standing in for the mirror's path, a clone's source and a
/// clone's target.
const MIRROR: &str = "{mirror}";
const CLONE_SOURCE: &str = "{clone-source}";
const CLONE_TARGET: &str = "{clone}";
const CLONE_NAME: &str = "bclone";

enum Plan {
    Run {
        args: Vec<String>,
        prep: Prep,
    },
    /// `Engine::open` on the store, timed in this process.
    Open,
    DetectDrafts(usize),
    /// `layout::resolve` of a steady rune from the bucket listings alone (no
    /// cache), timed in this process.
    Resolve,
    /// `merge::resolve` after concurrent edits, timed in this process.
    Merge(crate::merge::Kind),
    /// `merge::apply_incoming` on the tier's store, timed in this process.
    Incoming(crate::incoming::Kind),
    /// Not runnable against today's binary; the reason names the package.
    Unsupported(&'static str),
}

fn full(i: usize) -> String {
    format!("{STORE_NAME}:{PROJECT}-{}", fixture::short_id(i))
}

fn plan(name: &str, spec: &Spec) -> Plan {
    let args = |a: &[&str]| a.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    // Steady runes: old enough to sit outside the hot set edits go to.
    let (a, b, c) = (7, 8, 9);
    match name {
        // `list` is a page of 50 rows (rn-xzr).
        "startup" => Plan::Run {
            args: args(&["--version"]),
            prep: Prep::None,
        },
        "engine.open" => Plan::Open,
        "resolve.nocache" => Plan::Resolve,
        "list.fresh" => Plan::Run {
            args: args(&["list", "--fresh"]),
            prep: Prep::None,
        },
        // Revision reads on the deep rune, `REVISIONS_BACK` changes back.
        "diff.revision" => Plan::Run {
            args: vec![
                "diff".into(),
                full(fixture::DEEP_RUNE),
                "-r".into(),
                REVISION.into(),
            ],
            prep: Prep::None,
        },
        "show.revision" => Plan::Run {
            args: vec![
                "show".into(),
                full(fixture::DEEP_RUNE),
                "--revision".into(),
                REVISION.into(),
            ],
            prep: Prep::None,
        },
        // Plain `show` of the rune with a long history (its attribution).
        "show.deep" => Plan::Run {
            args: vec!["show".into(), full(fixture::DEEP_RUNE)],
            prep: Prep::None,
        },
        "restore.one" => Plan::Run {
            args: vec![
                "restore".into(),
                full(fixture::DEEP_RUNE),
                "--revision".into(),
                REVISION.into(),
            ],
            prep: Prep::None,
        },
        "list.page" => Plan::Run {
            args: args(&["list"]),
            prep: Prep::None,
        },
        "list.all" => Plan::Run {
            args: args(&["list", "--all"]),
            prep: Prep::None,
        },
        "show.one" => Plan::Run {
            args: vec!["show".into(), full(a)],
            prep: Prep::None,
        },
        "search.one-match" => Plan::Run {
            args: vec!["search".into(), fixture::token(spec.runes / 2)],
            prep: Prep::None,
        },
        "search.page-all-match" => Plan::Run {
            args: args(&["search", "ordinary"]),
            prep: Prep::None,
        },
        "log.one" => Plan::Run {
            args: vec!["log".into(), full(a)],
            prep: Prep::None,
        },
        // An unrecorded edit against the recorded text, in process.
        "diff.one" => Plan::Run {
            args: vec!["diff".into(), full(c)],
            prep: Prep::Touch(vec![c]),
        },
        "new.one" => Plan::Run {
            args: vec![
                "new".into(),
                "--project".into(),
                format!("{STORE_NAME}:{PROJECT}"),
                "Bench rune".into(),
                "--commit".into(),
            ],
            prep: Prep::None,
        },
        "comment.one" => Plan::Run {
            args: vec!["comment".into(), full(b), "-m".into(), "hello".into()],
            prep: Prep::None,
        },
        "commit.one" => Plan::Run {
            args: vec!["commit".into(), full(c)],
            prep: Prep::Touch(vec![c]),
        },
        // 100 named runes, one change each.
        "commit.100" => Plan::Run {
            args: std::iter::once("commit".to_string())
                .chain((100..200).map(full))
                .collect(),
            prep: Prep::Touch((100..200).collect()),
        },
        // The same edits found by scanning the store (`commit --store`).
        "commit.store-100" => Plan::Run {
            args: vec!["commit".into(), "--store".into(), STORE_NAME.into()],
            prep: Prep::Touch((100..200).collect()),
        },
        // A rune with 10 referrers moves to another project and back: the
        // move rewrites their `dep` and records them in its change.
        "move.rewrite-refs" => Plan::Run {
            args: args(&["move", MOVED_ID, "--project", MOVE_TO]),
            prep: Prep::Referrers((21..31).collect()),
        },
        "cache.cold-rebuild" => Plan::Run {
            args: args(&["list"]),
            prep: Prep::DropCache,
        },
        // The first full listing after a rebuild, every file newer than its
        // last change: each row's recorded content is read (rn-xzr review
        // H3). Every run pays it; there is no warm state.
        "list.all.after-rebuild" => Plan::Run {
            args: args(&["list", "--all"]),
            prep: Prep::DropCacheTouchAll,
        },
        // Every file's mtime moved, no content changed: the fresh read
        // stats, reads and hashes each one.
        "list.fresh.after-touch" => Plan::Run {
            args: args(&["list", "--fresh"]),
            prep: Prep::TouchAll,
        },
        // One field on 1000 runes in one invocation: one change per rune,
        // one transaction (rn-ghj). Each round adds a label of its own.
        "bulk.1000" => Plan::Run {
            args: ["edit".to_string()]
                .into_iter()
                .chain((1000..2000).map(full))
                .chain(["--label".to_string(), ROUND_LABEL.to_string()])
                .collect(),
            prep: Prep::None,
        },
        "cache.catch-up-1000" => Plan::Run {
            args: args(&["list"]),
            prep: Prep::StaleIndex(1000),
        },
        "cache.recover-current-1000" => Plan::Run {
            args: args(&["list"]),
            prep: Prep::RewindIndex(1000),
        },
        "fold.detect-1000" => Plan::DetectDrafts(10),
        "fold.detect-clean-1000" => Plan::DetectDrafts(0),
        "fold.one" => Plan::Incoming(crate::incoming::Kind::Fold),
        "apply.place-new" => Plan::Incoming(crate::incoming::Kind::PlaceNew),
        "commit.merge-clean" => Plan::Merge(crate::merge::Kind::SaveClean),
        "commit.merge-conflict" => Plan::Merge(crate::merge::Kind::SaveConflict),
        "merge.comment-resolve" => Plan::Merge(crate::merge::Kind::Comments),
        "merge.field-resolve" => Plan::Merge(crate::merge::Kind::Fields),
        // Local-path remote `origin`, a copy of the store (rn-esd).
        "pull.100" => Plan::Run {
            args: args(&["pull"]),
            prep: Prep::Add(100, true),
        },
        // A bucket-sized pull (review finding 12): 500 new runes, mostly in
        // one bucket.
        "pull.500" => Plan::Run {
            args: args(&["pull"]),
            prep: Prep::Add(500, true),
        },
        "push.100" => Plan::Run {
            args: args(&["push"]),
            prep: Prep::Add(100, false),
        },
        // A whole-store clone over a local path, of a copy of the fixture
        // (so its size does not depend on the scenarios run before it).
        "clone" => Plan::Run {
            args: args(&[
                "store",
                "clone",
                CLONE_SOURCE,
                "--name",
                CLONE_NAME,
                "--path",
                CLONE_TARGET,
            ]),
            prep: Prep::FreshClone,
        },
        "sync.noop" => Plan::Run {
            args: args(&["sync"]),
            prep: Prep::Mirror,
        },
        "sync.authority-noop" => Plan::Run {
            args: args(&["sync"]),
            prep: Prep::AuthorityMirror,
        },
        _ => Plan::Unsupported("unknown scenario"),
    }
}

/// Where the runner works: a copied store under an isolated home.
pub struct Bench {
    pub binary: PathBuf,
    pub home: PathBuf,
    pub work: PathBuf,
    pub store: PathBuf,
    /// The tier's cached fixture store (never written).
    pub fixture: PathBuf,
    pub spec: Spec,
}

impl Bench {
    fn command(&self) -> Command {
        let mut cmd = Command::new(&self.binary);
        cmd.current_dir(&self.work)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        cmd
    }

    /// Run runes once, untimed; errors carry stderr.
    pub fn runes(&self, args: &[&str]) -> Result<(), String> {
        let out = self
            .command()
            .args(args)
            .output()
            .map_err(|e| e.to_string())?;
        if out.status.success() {
            Ok(())
        } else {
            Err(format!(
                "runes {} exited {:?}: {}",
                args.join(" "),
                out.status.code(),
                String::from_utf8_lossy(&out.stderr).trim()
            ))
        }
    }

    fn prepare(&self, prep: &Prep, round: usize) -> Result<(), String> {
        match prep {
            Prep::None => Ok(()),
            Prep::Touch(runes) => {
                for &i in runes {
                    let path = self.store.join(fixture::relpath(i));
                    let mut text = fs::read_to_string(&path).map_err(|e| e.to_string())?;
                    text.push_str(&format!("\nbench touch {round}\n"));
                    fs::write(&path, text).map_err(|e| e.to_string())?;
                }
                Ok(())
            }
            Prep::Referrers(referrers) => {
                if round != 1 {
                    return Ok(());
                }
                let target = full(MOVED_RUNE);
                for &i in referrers {
                    self.runes(&["edit", &full(i), "--dep", &target])?;
                }
                Ok(())
            }
            Prep::RewindIndex(n) => {
                let db = self
                    .home
                    .join(".runes")
                    .join("cache")
                    .join(format!("{STORE_NAME}.index.sqlite"));
                runes_core::index::rewind_checkpoint(&db, &self.store, *n)
                    .map_err(|e| e.to_string())
            }
            Prep::StaleIndex(n) => {
                let db = self
                    .home
                    .join(".runes/cache")
                    .join(format!("{STORE_NAME}.index.sqlite"));
                let snapshot = self.home.join("catch-up-stale.index.sqlite");
                if round == 1 {
                    crate::catchup::prepare(&self.store, &db, &snapshot, *n)?;
                }
                crate::catchup::restore(&db, &snapshot)
            }
            Prep::DropCacheTouchAll => {
                self.prepare(&Prep::DropCache, round)?;
                set_rune_mtimes(&self.store, std::time::SystemTime::now()).map(|_| ())
            }
            Prep::TouchAll => {
                set_rune_mtimes(&self.store, std::time::SystemTime::now()).map(|_| ())
            }
            Prep::Mirror => self.ensure_mirror(),
            Prep::AuthorityMirror => {
                self.ensure_mirror()?;
                if round == 1 {
                    fs::write(
                        self.mirror()
                            .join(runes_core::engine::DOT_DIR)
                            .join(runes_core::exchange::AUTHORITY_MARKER),
                        "",
                    )
                    .map_err(|e| e.to_string())?;
                    self.runes(&["sync"])?;
                }
                Ok(())
            }
            Prep::FreshClone => {
                let source = self.clone_source();
                if !source.exists() {
                    copy_tree(&self.fixture, &source)
                        .map_err(|e| format!("copy clone source: {e}"))?;
                }
                let target = self.clone_target();
                if target.exists() {
                    fs::remove_dir_all(&target).map_err(|e| e.to_string())?;
                }
                forget_store(&self.home.join(".runes").join("config.kdl"), CLONE_NAME)
            }
            Prep::Add(n, in_mirror) => {
                self.ensure_mirror()?;
                let root = if *in_mirror {
                    self.mirror()
                } else {
                    self.store.clone()
                };
                // Distinct ids per side and round, past the fixture's.
                let base = if *in_mirror { 20_000_000 } else { 30_000_000 };
                add_runes(&root, base + round * 1000, *n)
            }
            Prep::DropCache => {
                let cache = self.home.join(".runes").join("cache");
                for entry in fs::read_dir(&cache).into_iter().flatten().flatten() {
                    let name = entry.file_name().to_string_lossy().to_string();
                    if name.starts_with(&format!("{STORE_NAME}.index.sqlite")) {
                        fs::remove_file(entry.path()).map_err(|e| e.to_string())?;
                    }
                }
                Ok(())
            }
        }
    }

    fn timed(&self, args: &[String]) -> Result<f64, RunError> {
        let started = Instant::now();
        let mut child = self
            .command()
            .args(args)
            .spawn()
            .map_err(|e| RunError::Failed(e.to_string()))?;
        let status = loop {
            if let Some(status) = child
                .try_wait()
                .map_err(|e| RunError::Failed(e.to_string()))?
            {
                break status;
            }
            if started.elapsed() > RUN_TIMEOUT {
                let _ = child.kill();
                let _ = child.wait();
                return Err(RunError::TimedOut);
            }
            std::thread::sleep(Duration::from_micros(200));
        };
        let ms = started.elapsed().as_secs_f64() * 1000.0;
        if status.success() {
            return Ok(ms);
        }
        let mut stderr = String::new();
        if let Some(mut pipe) = child.stderr.take() {
            use std::io::Read;
            let _ = pipe.read_to_string(&mut stderr);
        }
        Err(RunError::Failed(format!(
            "exit {:?}: {}",
            status.code(),
            stderr.lines().next().unwrap_or("").trim()
        )))
    }

    /// Back to the steady state after a mutating scenario: record whatever
    /// it left unrecorded and age every rune's mtime. A scenario that
    /// records thousands of changes ([`restores`]) gets the store as it was
    /// before any scenario ran, so later scenarios measure the tier's store
    /// and not one grown by it.
    pub fn reset(&self, name: &str) -> Result<(), String> {
        if !restores(name) {
            self.runes(&["commit", "--store", STORE_NAME])?;
            return age_runes(&self.store).map(|_| ());
        }
        fs::remove_dir_all(&self.store).map_err(|e| format!("drop store: {e}"))?;
        copy_tree(&self.steady(), &self.store).map_err(|e| format!("restore store: {e}"))?;
        age_runes(&self.store)?;
        self.prepare(&Prep::DropCache, 0)?;
        self.runes(&["list", "--all"]).map(|_| ())
    }

    /// Keep a copy of the steady-state store for [`Bench::reset`].
    pub fn snapshot(&self) -> Result<(), String> {
        let _ = fs::remove_dir_all(self.steady());
        copy_tree(&self.store, &self.steady()).map_err(|e| format!("snapshot store: {e}"))
    }

    fn steady(&self) -> PathBuf {
        self.home.join("steady-store")
    }

    /// Time `name`. A `gated` scenario always takes [`MEASURED_RUNS`] runs;
    /// others stop at [`SCENARIO_BUDGET`].
    pub fn run(&self, name: &str, gated: bool) -> Outcome {
        let (args, prep) = match plan(name, &self.spec) {
            Plan::Unsupported(why) => return Outcome::Unsupported(why.to_string()),
            Plan::Open => return self.run_open(),
            Plan::DetectDrafts(dirty) => {
                return crate::detection::run(
                    &self.store,
                    &self
                        .home
                        .join(".runes/cache")
                        .join(format!("{STORE_NAME}.index.sqlite")),
                    dirty,
                )
            }
            Plan::Resolve => return self.run_resolve(),
            Plan::Merge(kind) => return crate::merge::run(&self.work, kind),
            Plan::Incoming(kind) => return crate::incoming::run(&self.store, &self.spec, kind),
            Plan::Run { args, prep } => (args, prep),
        };
        let args: Vec<String> = args
            .into_iter()
            .map(|a| match a.as_str() {
                // As a `file://` URL: the store's own `origin` names the
                // bare path, and a URL a store has is pulled, not cloned.
                MIRROR => format!("file://{}", self.mirror().display()),
                CLONE_SOURCE => format!("file://{}", self.clone_source().display()),
                CLONE_TARGET => self.clone_target().to_string_lossy().to_string(),
                _ => a,
            })
            .collect();
        let revisions = if args.iter().any(|a| a == REVISION) {
            match self.deep_revisions() {
                Ok(revs) => revs,
                Err(why) => return Outcome::Errored(why),
            }
        } else {
            Vec::new()
        };
        // A scenario that changes the store alternates between two
        // revisions: restoring the text a rune already has records nothing.
        let alternate = mutates(name);
        let args_at = |round: usize| -> Vec<String> {
            let revision = revisions
                .get(if alternate { round % 2 } else { 0 })
                .cloned()
                .unwrap_or_default();
            // Round r moves the rune for the r-th time: odd rounds leave
            // the fixture's project, even rounds come back.
            let (from, to) = if round % 2 == 1 {
                (PROJECT, MOVE_PROJECT)
            } else {
                (MOVE_PROJECT, PROJECT)
            };
            args.iter()
                .map(|a| match a.as_str() {
                    REVISION => revision.clone(),
                    MOVED_ID => format!("{STORE_NAME}:{from}-{}", fixture::short_id(MOVED_RUNE)),
                    MOVE_TO => format!("{STORE_NAME}:{to}"),
                    ROUND_LABEL => format!("bulk-{round}"),
                    _ => a.clone(),
                })
                .collect()
        };
        let mut round = 0;
        let once = |round: usize| -> Result<f64, RunError> {
            self.prepare(&prep, round).map_err(RunError::Failed)?;
            self.timed(&args_at(round))
        };
        let failed = |e: RunError| match e {
            RunError::Failed(why) => Outcome::Errored(why),
            RunError::TimedOut => Outcome::TimedOut {
                after_ms: RUN_TIMEOUT.as_millis() as f64,
            },
        };
        let started = Instant::now();
        for _ in 0..WARMUP_RUNS {
            round += 1;
            match once(round) {
                Ok(ms) if ms > SLOW_RUN.as_millis() as f64 => break,
                Ok(_) => {}
                Err(e) => return failed(e),
            }
        }
        let mut samples = Vec::with_capacity(MEASURED_RUNS);
        for _ in 0..MEASURED_RUNS {
            round += 1;
            match once(round) {
                Ok(ms) => samples.push(ms),
                Err(e) => return failed(e),
            }
            if !gated && started.elapsed() > SCENARIO_BUDGET {
                break;
            }
        }
        Outcome::Measured {
            p50_ms: percentile(&samples, 50.0),
            p95_ms: percentile(&samples, 95.0),
            runs: samples.len(),
        }
    }
}

impl Bench {
    fn mirror(&self) -> PathBuf {
        self.home.join("mirror")
    }

    fn clone_source(&self) -> PathBuf {
        self.home.join("clone-source")
    }

    fn clone_target(&self) -> PathBuf {
        self.home.join("clone-target")
    }

    /// A replica of the store at `<home>/mirror`, the store's remote
    /// `origin`: made once, by copying the store.
    fn ensure_mirror(&self) -> Result<(), String> {
        let mirror = self.mirror();
        if mirror.exists() {
            return Ok(());
        }
        copy_tree(&self.store, &mirror).map_err(|e| format!("copy mirror: {e}"))?;
        self.runes(&[
            "store",
            "remote",
            "add",
            "origin",
            &mirror.to_string_lossy(),
            "--store",
            STORE_NAME,
        ])
    }

    /// The deep rune's changes `REVISIONS_BACK` and `REVISIONS_BACK - 1`
    /// back in its history.
    fn deep_revisions(&self) -> Result<Vec<String>, String> {
        let engine = Engine::open(&self.store).map_err(|e| e.to_string())?;
        let history = engine
            .history(&fixture::relpath(fixture::DEEP_RUNE), REVISIONS_BACK + 1)
            .map_err(|e| e.to_string())?;
        if history.len() <= REVISIONS_BACK {
            return Err(format!(
                "the deep rune has {} changes, fewer than {}",
                history.len(),
                REVISIONS_BACK + 1
            ));
        }
        Ok(vec![
            history[REVISIONS_BACK].hash.to_string(),
            history[REVISIONS_BACK - 1].hash.to_string(),
        ])
    }

    /// `Engine::open` alone, in process: what every command pays before its
    /// first read.
    fn run_open(&self) -> Outcome {
        let mut samples = Vec::with_capacity(MEASURED_RUNS);
        for run in 0..WARMUP_RUNS + MEASURED_RUNS {
            let started = Instant::now();
            if let Err(e) = Engine::open(&self.store) {
                return Outcome::Errored(e.to_string());
            }
            if run >= WARMUP_RUNS {
                samples.push(started.elapsed().as_secs_f64() * 1000.0);
            }
        }
        Outcome::Measured {
            p50_ms: percentile(&samples, 50.0),
            p95_ms: percentile(&samples, 95.0),
            runs: samples.len(),
        }
    }
}

impl Bench {
    /// Id → path from directory listings only: what a command pays when
    /// there is no cache to ask.
    fn run_resolve(&self) -> Outcome {
        let id = format!("{PROJECT}-{}", fixture::short_id(7));
        let want = vec![fixture::relpath(7)];
        let mut samples = Vec::with_capacity(MEASURED_RUNS);
        for run in 0..WARMUP_RUNS + MEASURED_RUNS {
            let started = Instant::now();
            match runes_core::layout::resolve(&self.store, &id) {
                Ok(found) if found == want => {}
                Ok(found) => return Outcome::Errored(format!("{id} resolved to {found:?}")),
                Err(e) => return Outcome::Errored(e.to_string()),
            }
            if run >= WARMUP_RUNS {
                samples.push(started.elapsed().as_secs_f64() * 1000.0);
            }
        }
        Outcome::Measured {
            p50_ms: percentile(&samples, 50.0),
            p95_ms: percentile(&samples, 95.0),
            runs: samples.len(),
        }
    }
}

enum RunError {
    Failed(String),
    TimedOut,
}

/// Nearest-rank percentile.
pub fn percentile(samples: &[f64], pct: f64) -> f64 {
    let mut sorted = samples.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let rank = ((pct / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

/// Record `n` new runes in the store at `root`, one change each, with ids
/// from `first`.
fn add_runes(root: &Path, first: usize, n: usize) -> Result<(), String> {
    use runes_core::engine::{Author, ChangeMeta};
    use runes_core::model::{new_rune_doc, render_doc};
    let err = |e: runes_core::Error| e.to_string();
    let engine = Engine::open(root).map_err(err)?;
    let lock = engine.lock_write().map_err(err)?;
    let author = Author::new("Bench", "bench@runes.dev");
    for i in first..first + n {
        let id = format!("{PROJECT}-{}", fixture::short_id(i));
        let rel = fixture::relpath(i);
        runes_core::layout::prepare(&engine, &lock, &rel).map_err(err)?;
        let doc = new_rune_doc(&id, "task", &fixture::title(i), "Pulled.\n", None);
        fs::write(root.join(&rel), render_doc(&doc)).map_err(|e| e.to_string())?;
        engine
            .record(
                &lock,
                &[rel],
                &ChangeMeta::new(format!("Add {id}"), author.clone()),
            )
            .map_err(err)?;
    }
    Ok(())
}

/// Copy a directory tree (the cached fixture is never run against directly).
pub fn copy_tree(from: &Path, to: &Path) -> std::io::Result<()> {
    fs::create_dir_all(to)?;
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        let dst = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_tree(&entry.path(), &dst)?;
        } else {
            fs::copy(entry.path(), &dst)?;
        }
    }
    Ok(())
}

/// Set every rune's mtime an hour back: the steady state of runes nobody
/// touched lately (as `list-scale.sh` did). Without it, files written in the
/// same second as their commit look modified to today's cache. Walks the
/// whole project, so bucketed layouts are aged too; aging nothing is an error.
pub fn age_runes(store: &Path) -> Result<usize, String> {
    set_rune_mtimes(
        store,
        std::time::SystemTime::now() - Duration::from_secs(3600),
    )
}

/// Set every rune's mtime to `when`; how many were set.
fn set_rune_mtimes(store: &Path, when: std::time::SystemTime) -> Result<usize, String> {
    let mut aged = 0;
    let mut dirs = vec![store.join(PROJECT)];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(&dir).map_err(|e| format!("{}: {e}", dir.display()))? {
            let entry = entry.map_err(|e| e.to_string())?;
            let kind = entry.file_type().map_err(|e| e.to_string())?;
            if kind.is_dir() {
                dirs.push(entry.path());
            } else if kind.is_file() && entry.path().extension().is_some_and(|e| e == "md") {
                fs::File::options()
                    .write(true)
                    .open(entry.path())
                    .and_then(|f| f.set_modified(when))
                    .map_err(|e| e.to_string())?;
                aged += 1;
            }
        }
    }
    if aged == 0 {
        return Err(format!("no runes to age under {}", store.display()));
    }
    Ok(aged)
}

/// Drop `store "<name>"` from the config file at `path`.
fn forget_store(path: &Path, name: &str) -> Result<(), String> {
    let Ok(text) = fs::read_to_string(path) else {
        return Ok(());
    };
    let mut doc: kdl::KdlDocument = text.parse().map_err(|e| format!("{e}"))?;
    doc.nodes_mut().retain(|n| {
        !(n.name().value() == "store"
            && n.entries().first().and_then(|e| e.value().as_string()) == Some(name))
    });
    fs::write(path, doc.to_string()).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentile_is_nearest_rank() {
        let samples: Vec<f64> = (1..=30).map(f64::from).collect();
        assert_eq!(percentile(&samples, 50.0), 15.0);
        assert_eq!(percentile(&samples, 95.0), 29.0);
        assert_eq!(percentile(&[4.0], 95.0), 4.0);
    }

    #[test]
    fn age_runes_walks_buckets_and_refuses_an_empty_store() {
        let root = std::env::temp_dir().join(format!("runes-age-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let bucket = root.join(PROJECT).join("0bc");
        fs::create_dir_all(&bucket).unwrap();
        assert!(age_runes(&root).is_err());
        fs::write(bucket.join("r1--a.md"), "x").unwrap();
        fs::write(root.join(PROJECT).join("r2--b.md"), "x").unwrap();
        assert_eq!(age_runes(&root), Ok(2));
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn every_scenario_has_a_plan() {
        let spec = Spec::new(10, 0);
        for name in NAMES {
            if let Plan::Unsupported(why) = plan(name, &spec) {
                assert_ne!(why, "unknown scenario", "{name}");
            }
        }
    }
}
