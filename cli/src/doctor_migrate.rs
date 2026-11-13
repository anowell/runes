//! `runes store doctor <store> --from-jj` (rn-uf6): the one-time conversion
//! of a jj store, its recovery (`store doctor <store>` with a marker left
//! by an interrupted swap) and `--rollback`. Deleted with the `migrate-jj`
//! feature once the user's stores are converted.

#[cfg(feature = "migrate-jj")]
use crate::output;
use runes_core::paths::runes_home;
use runes_core::{Error, Result};
use std::path::{Path, PathBuf};

/// The recovery marker's name (as `runes_core::migrate::cutover::MARKER`).
const MARKER: &str = "MIGRATION-STATE";

/// Where store `name` lives: its definition, else `<home>/stores/<name>`
/// (a store mid-swap may be missing from discovery).
fn store_path(name: &str) -> Result<PathBuf> {
    if let Ok((stores, _, _)) = super::load_context() {
        if let Some(store) = stores.iter().find(|s| s.name == name) {
            return Ok(store.path.clone());
        }
    }
    Ok(runes_home()?.join("stores").join(name))
}

fn marker_of(store: &Path) -> Option<PathBuf> {
    let name = store.file_name()?.to_string_lossy().to_string();
    [
        store.join(MARKER),
        store
            .with_file_name(format!(".{name}.migrating"))
            .join(MARKER),
    ]
    .into_iter()
    .find(|p| p.is_file())
}

/// Whether a swap of `store` is under way or was interrupted: its marker
/// in the store or in the store being built (e2e-migration M6).
pub fn swap_under_way(store: &Path) -> bool {
    marker_of(store).is_some()
}

/// Whether a migration of `name` was interrupted.
pub fn interrupted(name: &str) -> Result<bool> {
    Ok(marker_of(&store_path(name)?).is_some())
}

#[cfg(not(feature = "migrate-jj"))]
pub fn run(_: &str, _: bool, _: bool, _: bool, _: &str) -> Result<()> {
    Err(Error::new(
        "this runes was built without jj migration; build it with `cargo build --release --features migrate-jj`",
    ))
}

/// A line for the person: on stdout, or on stderr under `--json` (stdout
/// then carries one object).
#[cfg(feature = "migrate-jj")]
fn tell(line: &str) {
    if output::json() {
        eprintln!("{line}");
    } else {
        println!("{line}");
    }
}

/// `store doctor --from-jj | --rollback`, and finishing an interrupted
/// swap. `--json` (docs/schema.md): `{store, action, ...}`, `action` one of
/// `dry-run`, `migrated`, `resumed`, `rolled-back`, `undone`.
#[cfg(feature = "migrate-jj")]
pub fn run(
    name: &str,
    from_jj: bool,
    dry_run: bool,
    rollback: bool,
    uncommitted: &str,
) -> Result<()> {
    use runes_core::migrate::{cutover, run as migration, Uncommitted};

    let store = store_path(name)?;
    let rewrite =
        |config: &Path| super::user_config::config_unset(config, &format!("store.{name}.backend"));
    if let Some(marker) = marker_of(&store) {
        if from_jj && !rollback {
            return Err(Error::new(format!(
                "a migration of '{name}' was interrupted; run `runes store doctor {name}` to finish it or add --rollback to undo it"
            )));
        }
        if rollback {
            let done = cutover::rollback(&marker)?;
            let swap = &done.swap;
            tell(&format!(
                "Rolled back: the jj store is at {} again and the config is restored.",
                swap.store.display()
            ));
            if let Some(kept) = &done.kept_new_store {
                tell(&format!(
                    "The Pijul store held edits that were never recorded; it is kept at {} (delete it once nothing there is needed).",
                    kept.display()
                ));
            }
            if output::json() {
                output::object(serde_json::json!({
                    "store": name,
                    "action": "rolled-back",
                    "path": swap.store.display().to_string(),
                    "keptNewStore": done.kept_new_store.as_ref().map(|p| p.display().to_string()),
                }));
            }
            return Ok(());
        }
        let swap = cutover::resume(&marker, &rewrite)?;
        tell(&format!("Finished the interrupted migration of '{name}'."));
        after_swap(&swap);
        if output::json() {
            output::object(serde_json::json!({
                "store": name,
                "action": "resumed",
                "backup": swap.backup_store().display().to_string(),
            }));
        }
        return Ok(());
    }
    if rollback {
        return undo_finished(name, &store);
    }
    let uncommitted = Uncommitted::parse(uncommitted)?;
    let home = runes_home()?;
    let config = super::user_config::global_config_path()?;
    let person = super::load_context()
        .ok()
        .and_then(|(_, cfg, _)| super::resolve_commit_author(&cfg, None).ok())
        .map(|a| a.person());
    let index_count = |path: &Path| -> Result<usize> {
        let check = runes_core::config::Store {
            name: format!("{name}.migrating-check"),
            path: path.to_path_buf(),
        };
        let db = runes_core::cache::cache_path(&check)?;
        let result = (|| {
            runes_core::cache::rebuild_cache(&check)?;
            let filter = runes_core::cache::CacheFilter {
                archived: Some(runes_core::cache::ArchivedMode::Include),
                ..Default::default()
            };
            // The index also keeps a row for a file that does not parse
            // (marked unparsable or fragment); the count compared with the
            // files is of the runes that parse.
            Ok(runes_core::cache::query_cache(&check, &filter)?
                .iter()
                .filter(|row| row.conflict < 2)
                .count())
        })();
        // The lock too (e2e-migration L1): nothing else uses this index.
        for suffix in ["", "-wal", "-shm", ".lock"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", db.display()));
        }
        result
    };
    let mut say = |line: &str| eprintln!("{line}");
    let mut nothing = || {};
    let params = migration::Params {
        name,
        store: &store,
        backups: &home.join("backups"),
        config: config.is_file().then_some(config.as_path()),
        person,
        uncommitted,
        dry_run,
        samples: 20,
    };
    let mut hooks = migration::Hooks {
        say: &mut say,
        rewrite_config: &rewrite,
        index_count: &index_count,
        before_swap: &mut nothing,
        alloc: None,
    };
    let outcome = migration::migrate(&params, &mut hooks)?;
    tell(outcome.plan_text.trim_end());
    if dry_run {
        tell("Dry run: nothing was written. Run again without --dry-run to migrate.");
        if output::json() {
            output::object(serde_json::json!({
                "store": name,
                "action": "dry-run",
                "plan": outcome.plan,
            }));
        }
        return Ok(());
    }
    if let Some(report) = &outcome.verify {
        tell(&format!(
            "Verified: {} runes, {} other files, {} changes (+{} directory changes), {} stale copies dropped at the last commit, history of {} runes, {} texts at {} sampled commits, clone equal.",
            report.runes,
            report.other_files,
            report.changes,
            report.fixed_changes,
            report.dropped_copies,
            report.history_checked,
            report.sampled_texts,
            report.samples
        ));
    }
    tell(&format!("Migrated in {:.1}s.", outcome.seconds));
    if let Some(swap) = &outcome.swap {
        after_swap(swap);
    }
    if output::json() {
        output::object(serde_json::json!({
            "store": name,
            "action": "migrated",
            "plan": outcome.plan,
            "seconds": outcome.seconds,
            "verified": outcome.verify.as_ref().map(|r| serde_json::json!({
                "runes": r.runes,
                "otherFiles": r.other_files,
                "changes": r.changes,
                "directoryChanges": r.fixed_changes,
                "droppedCopies": r.dropped_copies,
                "historyChecked": r.history_checked,
                "sampledTexts": r.sampled_texts,
                "samples": r.samples,
            })),
            "backup": outcome.swap.as_ref().map(|s| s.backup_store().display().to_string()),
        }));
    }
    Ok(())
}

#[cfg(feature = "migrate-jj")]
fn after_swap(swap: &runes_core::migrate::cutover::Swap) {
    let store = super::load_context()
        .and_then(|(stores, _, _)| runes_core::config::get_store(&stores, &swap.name));
    if let Ok(store) = store {
        if let Err(e) = runes_core::cache::rebuild_cache(&store) {
            eprintln!("warning: rebuilding the index failed: {e}");
        }
    }
    tell(&format!(
        "The jj store is kept at {} (with jj-to-pijul.tsv and MIGRATION-REPORT.txt beside it).",
        swap.backup_store().display()
    ));
    tell("Next, before any agent runs again:");
    tell("  1. keep every agent stopped: the previous (jj-era) runes binary is NOT locked out. It still lists the store, writes edits it cannot record, and creates new runes outside the buckets. This build never records those new runes (`runes store doctor` lists them) and keeps its own index file, but an edit the old binary wrote stays in the file as an unrecorded edit;");
    tell("  2. relink the installed runes (e.g. ~/bin/runes) to this build;");
    tell("  3. then resume agents. To undo: `runes store doctor <store> --rollback` (refused once the store holds new changes).");
}

/// `store doctor <store> --rollback` after a finished conversion: undo it
/// from the latest backup of the store (e2e-migration M7).
#[cfg(feature = "migrate-jj")]
fn undo_finished(name: &str, store: &Path) -> Result<()> {
    use runes_core::migrate::cutover;
    let home = runes_home()?;
    let backups = home.join("backups");
    let prefix = format!("{name}-jj-");
    let backup = std::fs::read_dir(&backups)
        .ok()
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with(&prefix))
        .map(|e| e.path())
        .filter(|p| p.join("store").join(".jj").is_dir() && p.join(cutover::CHANGE_MAP).is_file())
        .max_by_key(|p| {
            std::fs::metadata(p.join(cutover::CHANGE_MAP))
                .and_then(|m| m.modified())
                .ok()
        });
    let Some(backup) = backup else {
        return Err(Error::new(format!(
            "no interrupted migration of '{name}', and no jj backup of it in {} to go back to",
            backups.display()
        )));
    };
    let config = super::user_config::global_config_path()?;
    let swap = cutover::Swap {
        name: name.to_string(),
        store: store.to_path_buf(),
        migrating: cutover::migrating_path(store),
        backup,
        config: config.is_file().then_some(config),
    };
    let done = cutover::undo(&swap)?;
    // The new build's index of the store would describe the Pijul store.
    let cache = home.join("cache");
    for suffix in ["", "-wal", "-shm", ".lock"] {
        let _ = std::fs::remove_file(cache.join(format!("{name}.index.sqlite{suffix}")));
    }
    let kept = done
        .kept_new_store
        .as_ref()
        .map(|p| p.display().to_string());
    tell(&format!(
        "Undone: the jj store is at {} again and the config is restored; the Pijul store is kept at {}. Relink the jj-era runes before agents resume.",
        store.display(),
        kept.as_deref().unwrap_or("?")
    ));
    if output::json() {
        output::object(serde_json::json!({
            "store": name,
            "action": "undone",
            "path": store.display().to_string(),
            "keptNewStore": kept,
        }));
    }
    Ok(())
}
