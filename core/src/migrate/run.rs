//! The whole migration of one store: checks, plan (the dry run stops
//! there), build beside the jj store, verify, swap.

use super::cutover::{self, Swap};
use super::jj::{History, JjStore};
use super::plan::{self, DuplicateClass, Plan};
use super::replay::{self, Replayer};
use super::verify::{self, Expect};
use super::{disk_digest, working_copy_changes, Change, Uncommitted, WithDisk};
use crate::engine::ChangeHash;
use crate::identity::Identity;
use crate::{Error, Result};
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;

/// What to migrate and how.
pub struct Params<'a> {
    pub name: &'a str,
    pub store: &'a Path,
    /// Where backups go (`<runes home>/backups`).
    pub backups: &'a Path,
    /// The global config file.
    pub config: Option<&'a Path>,
    /// The person running the migration (for agent commits that name nobody).
    pub person: Option<Identity>,
    pub uncommitted: Uncommitted,
    pub dry_run: bool,
    /// Commits to compare snapshots at.
    pub samples: usize,
}

/// What the caller provides.
pub struct Hooks<'a> {
    /// Progress and report lines.
    pub say: &'a mut dyn FnMut(&str),
    /// Drop the store's `backend` key from the global config.
    pub rewrite_config: &'a dyn Fn(&Path) -> Result<()>,
    /// Rebuild the index of the store at a path and count its runes.
    pub index_count: &'a dyn Fn(&Path) -> Result<usize>,
    /// Called just before the jj store is checked for changes and swapped
    /// (tests change it here).
    pub before_swap: &'a mut dyn FnMut(),
    /// New ids for distinct runes sharing an id (default: random).
    pub alloc: Option<plan::Allocator<'a>>,
}

/// What the migration did.
pub struct Outcome {
    pub plan_text: String,
    /// The same plan as data (`store doctor --from-jj --json`, docs/schema.md).
    pub plan: serde_json::Value,
    pub verify: Option<verify::Report>,
    pub swap: Option<Swap>,
    pub seconds: f64,
}

fn today() -> String {
    crate::layout::today_utc().to_string()
}

/// A backup directory name not taken yet: `<name>-jj-<date>[-n]`.
fn backup_dir(backups: &Path, name: &str) -> PathBuf {
    let base = format!("{name}-jj-{}", today());
    let mut dir = backups.join(&base);
    let mut n = 2;
    while dir.exists() {
        dir = backups.join(format!("{base}-{n}"));
        n += 1;
    }
    dir
}

#[cfg(unix)]
fn device(path: &Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    let mut p = Some(path);
    while let Some(dir) = p {
        if let Ok(meta) = fs::metadata(dir) {
            return Some(meta.dev());
        }
        p = dir.parent();
    }
    None
}

#[cfg(not(unix))]
fn device(_: &Path) -> Option<u64> {
    None
}

/// The plan as the dry run prints it (counts and ids, no rune content).
pub fn describe(
    history: &History,
    plan: &Plan,
    wc: &[Change],
    stale_before: &[String],
    params: &Params,
    refused: &[String],
) -> String {
    let mut out = String::new();
    let projects: std::collections::BTreeSet<&str> =
        plan.buckets.iter().map(|(p, _, _)| p.as_str()).collect();
    let _ = writeln!(
        out,
        "jj operation head: {}",
        &history.op_head[..history.op_head.len().min(16)]
    );
    let _ = writeln!(
        out,
        "commits to replay: {} (main line, oldest first; {} merge commit(s) diffed against their first parent)",
        history.main.len(),
        history.merges
    );
    let _ = writeln!(
        out,
        "runes: {} in {} project(s)",
        plan.runes(),
        projects.len()
    );
    let _ = writeln!(out, "epoch year: {}", plan.epoch_year);
    for (project, bucket, n) in &plan.buckets {
        let _ = writeln!(
            out,
            "  bucket {project}/{bucket}: {n} rune(s) or container(s)"
        );
    }
    let _ = writeln!(out, "moves: {}", plan.moves);
    if plan.reused_paths > 0 {
        let _ = writeln!(
            out,
            "moves onto a path another rune left in the same commit, recorded as edits: {}",
            plan.reused_paths
        );
    }
    let stale: Vec<_> = plan
        .duplicates
        .iter()
        .filter(|d| d.class == DuplicateClass::StaleCopy)
        .collect();
    let distinct: Vec<_> = plan
        .duplicates
        .iter()
        .filter(|d| matches!(d.class, DuplicateClass::Distinct { .. }))
        .collect();
    let _ = writeln!(
        out,
        "duplicate ids: {} stale copies (one rune at two paths; the copy edited later is kept), {} distinct runes (given new ids)",
        stale.len(),
        distinct.len()
    );
    for d in &stale {
        let _ = writeln!(out, "  stale copy: {} (from commit {})", d.id, d.commit + 1);
    }
    for d in &distinct {
        if let DuplicateClass::Distinct { new_id } = &d.class {
            let _ = writeln!(
                out,
                "  distinct: {} -> {} (from commit {})",
                d.id,
                new_id,
                d.commit + 1
            );
        }
    }
    let stale_now = plan.stale_paths();
    let _ = writeln!(
        out,
        "stale copies in the last commit, dropped: {}",
        stale_now.len()
    );
    let _ = writeln!(
        out,
        "other files (kept at their paths): {}",
        plan.other_files.len()
    );
    let _ = writeln!(out, ".DS_Store files dropped: {}", plan.junk.len());
    let _ = writeln!(
        out,
        "commits off the main line, left in the backup: {}",
        history.off_line.len()
    );
    for c in &history.off_line {
        let _ = writeln!(
            out,
            "  {} (change {}){}",
            &c.commit[..12.min(c.commit.len())],
            &c.change[..12.min(c.change.len())],
            if c.merged {
                ", merged: its content comes with the merge commit, its author, date and message do not"
            } else {
                ""
            }
        );
    }
    let _ = writeln!(
        out,
        "uncommitted changes in the jj working copy: {} file(s){}",
        wc.len(),
        match (wc.is_empty(), params.uncommitted) {
            (true, _) => "",
            (false, Uncommitted::Refuse) =>
                " (the run refuses; choose --uncommitted carry or leave)",
            (false, Uncommitted::Carry) => " (carried over as unrecorded edits)",
            (false, Uncommitted::Leave) => " (left in the backup only)",
        }
    );
    out.push_str(&uncommitted_lines(history, wc, stale_before));
    let _ = match params.config {
        Some(config) if defines_backend(config, params.name) => writeln!(
            out,
            "config: the definition of store '{}' loses its `backend` key ({})",
            params.name,
            config.display()
        ),
        Some(config) => writeln!(
            out,
            "config: unchanged (no `backend` key for store '{}' in {})",
            params.name,
            config.display()
        ),
        None => writeln!(out, "config: unchanged (no global config)"),
    };
    if let Some(dir) = unwritable(params.backups) {
        let _ = writeln!(
            out,
            "backups: {} is not writable (the run refuses; the jj store is moved there)",
            dir.display()
        );
    }
    if !refused.is_empty() {
        let _ = writeln!(
            out,
            "paths a rune store may not hold: {} (the run refuses; rename or remove them in jj first)",
            refused.len()
        );
        for path in refused {
            let _ = writeln!(out, "  {}", crate::authorship::escape(path));
        }
    }
    out
}

/// Whether the config file defines a `backend` for store `name`
/// (e2e-migration M3: a discovered store may have no definition at all).
fn defines_backend(config: &Path, name: &str) -> bool {
    let Ok(text) = fs::read_to_string(config) else {
        return false;
    };
    let Ok(doc) = text.parse::<kdl::KdlDocument>() else {
        return true;
    };
    doc.nodes().iter().any(|node| {
        node.name().value() == "store"
            && node.entries().first().and_then(|e| e.value().as_string()) == Some(name)
            && node
                .children()
                .is_some_and(|c| c.nodes().iter().any(|n| n.name().value() == "backend"))
    })
}

/// One line per uncommitted path, with its kind and what each
/// `--uncommitted` choice does with it (e2e-migration M1).
fn uncommitted_lines(history: &History, wc: &[Change], stale_before: &[String]) -> String {
    let mut out = String::new();
    for c in wc {
        let path = crate::authorship::escape(&c.path);
        let (kind, carry, leave) = uncommitted_kind(history, c, stale_before);
        let _ = writeln!(out, "  {kind} {path}: carry: {carry}; leave: {leave}");
    }
    out
}

/// One uncommitted path: its kind (`modified`, `added`, `deleted`) and what
/// `--uncommitted carry` and `leave` do with it.
fn uncommitted_kind(
    history: &History,
    c: &Change,
    stale_before: &[String],
) -> (&'static str, &'static str, &'static str) {
    {
        match (&c.after, history.head_tree.contains_key(&c.path)) {
            (None, _) if stale_before.contains(&c.path) => (
                "deleted",
                "a stale duplicate copy: dropped",
                "a stale duplicate copy: dropped",
            ),
            (None, _) => (
                "deleted",
                "absent from the new store (Runes never records a file deletion: `runes delete <id>` makes it a tombstone; `runes commit` writes it back)",
                "kept in the new store as last committed",
            ),
            (Some(_), true) => (
                "modified",
                "an unrecorded edit in the new store",
                "the new store holds the last committed text; the edit stays in the backup",
            ),
            (Some(_), false) => (
                "added",
                "an unrecorded file in the new store (a new rune is placed in a bucket)",
                "only in the backup",
            ),
        }
    }
}

/// [`describe`] as data: counts, paths with their kinds, what each
/// `--uncommitted` choice does, and what makes a real run refuse.
pub fn describe_json(
    history: &History,
    plan: &Plan,
    wc: &[Change],
    stale_before: &[String],
    params: &Params,
    refused: &[String],
) -> serde_json::Value {
    use serde_json::json;
    let projects: std::collections::BTreeSet<&str> =
        plan.buckets.iter().map(|(p, _, _)| p.as_str()).collect();
    let mut stale = Vec::new();
    let mut distinct = Vec::new();
    for d in &plan.duplicates {
        match &d.class {
            DuplicateClass::StaleCopy => stale.push(json!({"id": d.id, "commit": d.commit + 1})),
            DuplicateClass::Distinct { new_id } => {
                distinct.push(json!({"id": d.id, "newId": new_id, "commit": d.commit + 1}))
            }
        }
    }
    let files: Vec<serde_json::Value> = wc
        .iter()
        .map(|c| {
            let (kind, carry, leave) = uncommitted_kind(history, c, stale_before);
            json!({"path": c.path, "kind": kind, "carry": carry, "leave": leave})
        })
        .collect();
    let choice = match params.uncommitted {
        Uncommitted::Refuse => "refuse",
        Uncommitted::Carry => "carry",
        Uncommitted::Leave => "leave",
    };
    let mut refusals = Vec::new();
    if !wc.is_empty() && params.uncommitted == Uncommitted::Refuse {
        refusals.push(json!({
            "reason": "uncommitted",
            "message": "the jj working copy has uncommitted files; choose --uncommitted carry or leave",
        }));
    }
    if !refused.is_empty() {
        refusals.push(json!({
            "reason": "paths",
            "message": "paths a rune store may not hold; rename or remove them in jj first",
            "paths": refused,
        }));
    }
    if let Some(dir) = unwritable(params.backups) {
        refusals.push(json!({
            "reason": "backups",
            "message": format!("cannot write the backup under {}", dir.display()),
        }));
    }
    let config = match params.config {
        Some(config) => json!({
            "path": config.display().to_string(),
            "dropsBackend": defines_backend(config, params.name),
        }),
        None => json!({"path": null, "dropsBackend": false}),
    };
    json!({
        "opHead": history.op_head,
        "commits": history.main.len(),
        "mergeCommits": history.merges,
        "runes": plan.runes(),
        "projects": projects.len(),
        "epochYear": plan.epoch_year,
        "buckets": plan.buckets.iter().map(|(project, bucket, n)| {
            json!({"project": project, "bucket": bucket, "entries": n})
        }).collect::<Vec<_>>(),
        "moves": plan.moves,
        "movesOntoReusedPaths": plan.reused_paths,
        "duplicates": {"staleCopies": stale, "distinct": distinct},
        "staleCopiesDropped": plan.stale_paths(),
        "otherFiles": plan.other_files.len(),
        "dsStoreDropped": plan.junk.len(),
        "offLine": history.off_line.iter().map(|c| {
            json!({"commit": c.commit, "change": c.change, "merged": c.merged})
        }).collect::<Vec<_>>(),
        "uncommitted": {"choice": choice, "files": files},
        "config": config,
        "refusals": refusals,
    })
}

/// Migrate one store (or, with `dry_run`, report what would happen).
pub fn migrate(params: &Params, hooks: &mut Hooks) -> Result<Outcome> {
    let started = Instant::now();
    let store = params.store;
    if crate::engine::is_store(store) {
        return Err(Error::new(format!(
            "{} is already a Pijul store",
            store.display()
        )));
    }
    if !store.join(".jj").is_dir() {
        return Err(Error::new(format!("{} is not a jj store", store.display())));
    }
    // One run at a time per store (review M2); a dry run writes nothing.
    let _lock = if params.dry_run {
        None
    } else {
        Some(cutover::lock_run(store)?)
    };
    if let Some(marker) = cutover::find_marker(store) {
        return Err(Error::new(format!(
            "a migration of this store was interrupted ({}); run `runes store doctor {}` to finish it, or add --rollback to undo it",
            marker.display(),
            params.name
        )));
    }
    if device(store) != device(params.backups) {
        return Err(Error::new(format!(
            "{} and {} are on different filesystems; the swap needs renames",
            store.display(),
            params.backups.display()
        )));
    }
    let jj = JjStore::open(store)?;
    let history = jj.history()?;
    let wc = working_copy_changes(store, &history.head_tree, &jj)?;
    if !wc.is_empty() && params.uncommitted == Uncommitted::Refuse && !params.dry_run {
        let shown: Vec<&str> = wc.iter().take(10).map(|c| c.path.as_str()).collect();
        return Err(Error::new(format!(
            "the jj working copy has {} uncommitted file(s) ({}{}). Choose --uncommitted carry (keep them as unrecorded edits in the new store) or --uncommitted leave (keep them only in the backup); `--dry-run --uncommitted carry` lists each file and what each choice does with it",
            wc.len(),
            shown.join(", "),
            if wc.len() > shown.len() { ", …" } else { "" }
        )));
    }
    let mut random = plan::random_allocator;
    let alloc: plan::Allocator = match hooks.alloc.take() {
        Some(a) => a,
        None => &mut random,
    };
    (hooks.say)(&format!("planning {} commits", history.main.len()));
    let mut plan = plan::plan(&history.main, &jj, alloc)?;
    let disk = WithDisk {
        jj: &jj,
        root: store,
    };
    let stale_before = plan.stale_paths();
    let wc_step = if params.uncommitted == Uncommitted::Carry && !wc.is_empty() {
        Some(plan::working_copy(
            &mut plan,
            &wc,
            jiff::Timestamp::now().as_second(),
            &disk,
            alloc,
        )?)
    } else {
        None
    };
    let refused = plan.refused_paths(wc_step.as_ref());
    let plan_text = describe(&history, &plan, &wc, &stale_before, params, &refused);
    let plan_json = describe_json(&history, &plan, &wc, &stale_before, params, &refused);
    if !refused.is_empty() && !params.dry_run {
        let shown: Vec<String> = refused
            .iter()
            .take(10)
            .map(|p| crate::authorship::escape(p))
            .collect();
        return Err(Error::new(format!(
            "{} path(s) in the jj history are ones a rune store may not hold, so the new store could not be cloned or pushed: {}{}; rename or remove them in jj, then run again (--dry-run lists them all)",
            refused.len(),
            shown.join(", "),
            if refused.len() > 10 { ", ..." } else { "" }
        )));
    }
    if params.dry_run {
        return Ok(Outcome {
            plan_text,
            plan: plan_json,
            verify: None,
            swap: None,
            seconds: started.elapsed().as_secs_f64(),
        });
    }
    // The backups directory must take the backup before anything is built
    // (review M1), not fail after a long build.
    let made_backups = !params.backups.exists();
    check_writable(params.backups)?;
    let outcome = build_and_swap(
        params,
        hooks,
        &jj,
        &history,
        &plan,
        wc_step.as_ref(),
        &disk,
        (plan_text, plan_json),
        started,
    );
    if outcome.is_err() && made_backups {
        // Only if still empty: nothing was backed up.
        let _ = fs::remove_dir(params.backups);
    }
    outcome
}

/// Build, verify and swap (the part of [`migrate`] after the plan).
#[allow(clippy::too_many_arguments)]
fn build_and_swap(
    params: &Params,
    hooks: &mut Hooks,
    jj: &JjStore,
    history: &History,
    plan: &Plan,
    wc_step: Option<&plan::Step>,
    disk: &WithDisk,
    (plan_text, plan_json): (String, serde_json::Value),
    started: Instant,
) -> Result<Outcome> {
    let store = params.store;
    let digest = disk_digest(store)?;
    let migrating = cutover::migrating_path(store);
    if migrating.exists() {
        (hooks.say)(&format!(
            "removing an unfinished build at {}",
            migrating.display()
        ));
        fs::remove_dir_all(&migrating)?;
    }
    let built = build_and_check(params, hooks, jj, history, plan, wc_step, disk, &migrating);
    let (changes, report) = match built {
        Ok(x) => x,
        Err(e) => {
            let _ = fs::remove_dir_all(&migrating);
            return Err(e);
        }
    };
    // Last check: nothing changed the jj store while it was read.
    (hooks.before_swap)();
    if jj.current_op_heads()? != [history.op_head.clone()] || disk_digest(store)? != digest {
        let _ = fs::remove_dir_all(&migrating);
        return Err(Error::new(
            "the store changed during the migration; stop all agents and run it again",
        ));
    }
    let swap = Swap {
        name: params.name.to_string(),
        store: store.to_path_buf(),
        migrating: migrating.clone(),
        backup: backup_dir(params.backups, params.name),
        config: params.config.map(Path::to_path_buf),
    };
    let notes = fs::create_dir_all(&swap.backup)
        .map_err(Error::from)
        .and_then(|()| write_backup_notes(&swap.backup, history, &changes, &plan_text, &report));
    if let Err(e) = notes {
        // Nothing is swapped yet: leave no build and no half backup behind.
        let _ = fs::remove_dir_all(&migrating);
        let _ = fs::remove_dir_all(&swap.backup);
        return Err(e);
    }
    (hooks.say)(&format!(
        "swapping; the jj store goes to {}",
        swap.backup_store().display()
    ));
    cutover::run(&swap, hooks.rewrite_config)?;
    Ok(Outcome {
        plan_text,
        plan: plan_json,
        verify: Some(report),
        swap: Some(swap),
        seconds: started.elapsed().as_secs_f64(),
    })
}

/// The directory, `dir` or its nearest existing ancestor, whose permissions
/// would stop the backup being written there; read without writing (for a
/// dry run).
fn unwritable(dir: &Path) -> Option<PathBuf> {
    let existing = dir.ancestors().find(|p| p.exists())?;
    let meta = fs::metadata(existing).ok()?;
    meta.permissions()
        .readonly()
        .then(|| existing.to_path_buf())
        .or_else(|| {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                (meta.permissions().mode() & 0o200 == 0).then(|| existing.to_path_buf())
            }
            #[cfg(not(unix))]
            None
        })
}

/// Create `dir` if needed and check a file can be written in it.
fn check_writable(dir: &Path) -> Result<()> {
    let probe = dir.join(format!(".runes-write-check-{}", std::process::id()));
    let result = fs::create_dir_all(dir).and_then(|()| fs::write(&probe, b""));
    let _ = fs::remove_file(&probe);
    result.map_err(|e| {
        Error::new(format!(
            "cannot write the backup to {} ({e}); nothing was built",
            dir.display()
        ))
    })
}

#[allow(clippy::too_many_arguments)]
fn build_and_check(
    params: &Params,
    hooks: &mut Hooks,
    jj: &JjStore,
    history: &History,
    plan: &Plan,
    wc_step: Option<&plan::Step>,
    disk: &WithDisk,
    migrating: &Path,
) -> Result<(Vec<Option<ChangeHash>>, verify::Report)> {
    let engine = replay::init(migrating, plan)?;
    let t0 = Instant::now();
    let total = history.main.len();
    let every = (total / 20).max(100);
    let say = &mut *hooks.say;
    let changes = replay::replay(
        &engine,
        &history.main,
        plan,
        jj,
        params.person.as_ref(),
        &mut |done, total| {
            if done % every == 0 || done == total {
                say(&format!(
                    "replayed {done}/{total} commits ({:.1}s)",
                    t0.elapsed().as_secs_f64()
                ));
            }
        },
    )?;
    if let Some(step) = wc_step {
        let mut replayer = Replayer::new(&engine)?;
        replayer.apply(step, disk)?;
        (hooks.say)(&format!(
            "carried {} uncommitted edit(s) over, unrecorded",
            step.ops.len()
        ));
    }
    (hooks.say)("verifying against jj");
    let report = verify::verify(
        jj,
        &engine,
        &Expect {
            changes: &changes,
            reids: &plan.reids,
            carried: wc_step.is_some(),
            samples: params.samples,
        },
    )?;
    let indexed = (hooks.index_count)(migrating)?;
    let mut report = report;
    if indexed != report.disk_runes {
        report.failures.push(format!(
            "the index holds {indexed} runes, the files {}",
            report.disk_runes
        ));
    }
    if !report.failures.is_empty() {
        return Err(Error::new(format!(
            "verification failed; the jj store is untouched:\n  {}",
            report.failures.join("\n  ")
        )));
    }
    Ok((changes, report))
}

fn write_backup_notes(
    backup: &Path,
    history: &History,
    changes: &[Option<ChangeHash>],
    plan_text: &str,
    report: &verify::Report,
) -> Result<()> {
    let mut map =
        String::from("# jj commit\tjj change\tpijul change (- when nothing was carried over)\n");
    for (commit, hash) in history.main.iter().zip(changes) {
        let _ = writeln!(
            map,
            "{}\t{}\t{}",
            commit.id,
            commit.change_id,
            hash.map_or("-".to_string(), |h| h.to_string())
        );
    }
    fs::write(backup.join(cutover::CHANGE_MAP), map)?;
    let mut text = String::from("runes store doctor --from-jj\n\n");
    text.push_str(plan_text);
    let _ = writeln!(text, "\nverified:");
    let _ = writeln!(
        text,
        "  runes: {} ({} rune documents on disk parse)",
        report.runes, report.disk_runes
    );
    let _ = writeln!(text, "  other files: {}", report.other_files);
    let _ = writeln!(
        text,
        "  changes: {} (+{} directory changes)",
        report.changes, report.fixed_changes
    );
    let _ = writeln!(
        text,
        "  stale copies dropped at the last commit: {}",
        report.dropped_copies
    );
    let _ = writeln!(
        text,
        "  runes whose history was compared: {}",
        report.history_checked
    );
    let _ = writeln!(
        text,
        "  of those, runes with fewer changes than jj commits: {} (a rune that had duplicate copies: commits that touched only a dropped copy carry nothing over)",
        report.history_shorter
    );
    let _ = writeln!(
        text,
        "  texts compared at {} sampled commits: {}",
        report.samples, report.sampled_texts
    );
    let _ = writeln!(text, "  clone equal: yes");
    fs::write(backup.join("MIGRATION-REPORT.txt"), text)?;
    Ok(())
}
