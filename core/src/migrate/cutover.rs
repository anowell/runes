//! Swapping the jj store for the migrated one behind a recovery marker.
//!
//! The marker (`MIGRATION-STATE`, in the new store's root) records each
//! step before it is done:
//!
//! 1. the jj store is renamed to `<backup>/store` (outside `stores/`, where
//!    a directory with `.jj` would be found as a store);
//! 2. the new store is renamed into the jj store's place (the marker moves
//!    with it);
//! 3. the global config's store definition is rewritten;
//! 4. the marker is removed.
//!
//! Each step checks the filesystem before acting, so running it again after
//! a crash is safe: [`resume`] finishes from the recorded step and
//! [`rollback`] puts the jj store and the old config back. Nothing here
//! deletes the jj store.

use crate::{Error, Result};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

/// The recovery marker's file name.
pub const MARKER: &str = "MIGRATION-STATE";
/// The map of jj commits to the changes the migration recorded, in the
/// backup.
pub const CHANGE_MAP: &str = "jj-to-pijul.tsv";
/// The copy of the global config taken before step 3, in the backup.
pub const CONFIG_BEFORE: &str = "config.kdl.before";
const MAGIC: &str = "runes-migration 1";

/// The paths of one swap.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Swap {
    pub name: String,
    /// The jj store, and afterwards the new store.
    pub store: PathBuf,
    /// Where the new store is built: `.<store>.migrating`.
    pub migrating: PathBuf,
    /// The backup directory; the jj store goes to `<backup>/store`.
    pub backup: PathBuf,
    /// The global config file, if there is one.
    pub config: Option<PathBuf>,
}

/// Where the new store for `store` is built: a hidden sibling, so store
/// discovery never lists it (hidden directories are builds in progress,
/// see [`crate::config::discover_stores`]) and no store name, which never
/// starts with a dot, can be the same directory.
pub fn migrating_path(store: &Path) -> PathBuf {
    let name = store
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_default();
    store.with_file_name(format!(".{name}.migrating"))
}

impl Swap {
    pub fn backup_store(&self) -> PathBuf {
        self.backup.join("store")
    }

    fn render(&self, step: u32) -> Result<String> {
        let mut out = format!("{MAGIC}\nstep {step}\nname {}\n", self.name);
        let mut line = |key: &str, path: &Path| -> Result<()> {
            let text = path.to_string_lossy();
            if text.contains('\n') {
                return Err(Error::new(format!("a path with a newline: {text:?}")));
            }
            out.push_str(&format!("{key} {text}\n"));
            Ok(())
        };
        line("store", &self.store)?;
        line("migrating", &self.migrating)?;
        line("backup", &self.backup)?;
        if let Some(config) = &self.config {
            line("config", config)?;
        }
        Ok(out)
    }

    fn parse(text: &str) -> Result<(Self, u32)> {
        let mut lines = text.lines();
        if lines.next() != Some(MAGIC) {
            return Err(Error::new(format!("not a {MARKER} file")));
        }
        let mut step = None;
        let mut swap = Swap {
            name: String::new(),
            store: PathBuf::new(),
            migrating: PathBuf::new(),
            backup: PathBuf::new(),
            config: None,
        };
        for line in lines {
            let (key, value) = line.split_once(' ').unwrap_or((line, ""));
            match key {
                "step" => step = value.parse().ok(),
                "name" => swap.name = value.to_string(),
                "store" => swap.store = value.into(),
                "migrating" => swap.migrating = value.into(),
                "backup" => swap.backup = value.into(),
                "config" => swap.config = Some(value.into()),
                _ => {}
            }
        }
        match step {
            Some(step @ 1..=4) if !swap.store.as_os_str().is_empty() => Ok((swap, step)),
            _ => Err(Error::new(format!("{MARKER} is incomplete"))),
        }
    }
}

/// The marker for `store`, if a swap is under way: in the new store once
/// it is in place, else in the store being built.
pub fn find_marker(store: &Path) -> Option<PathBuf> {
    [store.join(MARKER), migrating_path(store).join(MARKER)]
        .into_iter()
        .find(|p| p.is_file())
}

/// Held for a whole migration, resume or rollback, so two runs never act
/// on one store at once (rn-uf6 review M2). Released when dropped (or when
/// the process dies).
#[derive(Debug)]
pub struct RunLock(#[allow(dead_code)] fs::File);

/// Take the run lock for `store`: an exclusive lock on the directory that
/// holds it (it never moves, unlike the store, and no file is left
/// behind), so one run at a time per stores directory; or say another run
/// holds it.
pub fn lock_run(store: &Path) -> Result<RunLock> {
    let dir = match store.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let file = fs::File::open(dir)?;
    match file.try_lock() {
        Ok(()) => Ok(RunLock(file)),
        Err(fs::TryLockError::WouldBlock) => Err(Error::new(format!(
            "another migration, resume or rollback in {} is running; wait for it to finish",
            dir.display()
        ))),
        Err(fs::TryLockError::Error(e)) => Err(e.into()),
    }
}

/// Read a marker: the swap and the step it records.
pub fn read_marker(path: &Path) -> Result<(Swap, u32)> {
    Swap::parse(&fs::read_to_string(path)?)
}

/// Write `text` to `path` durably: a temporary file, synced, renamed.
fn write_durably(path: &Path, text: &str) -> Result<()> {
    let tmp = path.with_extension("tmp");
    {
        let mut file = fs::File::create(&tmp)?;
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    if let Some(dir) = path.parent() {
        if let Ok(d) = fs::File::open(dir) {
            let _ = d.sync_all();
        }
    }
    Ok(())
}

/// Kill this process at `point` when `RUNES_TEST_CRASH_AT` names it (tests
/// of recovery).
pub fn crash_point(point: &str) {
    if std::env::var("RUNES_TEST_CRASH_AT").as_deref() == Ok(point) {
        #[cfg(unix)]
        // SAFETY: sending a signal to this process.
        unsafe {
            libc::kill(libc::getpid(), libc::SIGKILL);
        }
    }
}

/// Where the marker is now: the new store's root, wherever that is.
fn marker_now(swap: &Swap) -> PathBuf {
    if swap.migrating.is_dir() {
        swap.migrating.join(MARKER)
    } else {
        swap.store.join(MARKER)
    }
}

fn record_step(swap: &Swap, step: u32) -> Result<()> {
    write_durably(&marker_now(swap), &swap.render(step)?)
}

fn is_new_store(path: &Path) -> bool {
    crate::engine::is_store(path)
}

fn step1(swap: &Swap) -> Result<()> {
    let target = swap.backup_store();
    if swap.store.exists() && !is_new_store(&swap.store) && !target.exists() {
        fs::rename(&swap.store, &target)?;
    } else if !target.exists() {
        return Err(Error::new(format!(
            "neither {} nor {} holds the jj store",
            swap.store.display(),
            target.display()
        )));
    }
    Ok(())
}

fn step2(swap: &Swap) -> Result<()> {
    if swap.migrating.exists() && !swap.store.exists() {
        fs::rename(&swap.migrating, &swap.store)?;
    } else if !(is_new_store(&swap.store) && !swap.migrating.exists()) {
        return Err(Error::new(format!(
            "cannot put {} in place of {}",
            swap.migrating.display(),
            swap.store.display()
        )));
    }
    Ok(())
}

/// Run the swap from the start. `rewrite_config` drops the store's
/// `backend` key from the global config (must be safe to run twice).
pub fn run(swap: &Swap, rewrite_config: &dyn Fn(&Path) -> Result<()>) -> Result<()> {
    fs::create_dir_all(&swap.backup)?;
    if let Some(config) = &swap.config {
        if config.is_file() && !swap.backup.join(CONFIG_BEFORE).exists() {
            fs::copy(config, swap.backup.join(CONFIG_BEFORE))?;
        }
    }
    record_step(swap, 1)?;
    finish(swap, 1, rewrite_config)
}

/// Do steps `from`..4.
fn finish(swap: &Swap, from: u32, rewrite_config: &dyn Fn(&Path) -> Result<()>) -> Result<()> {
    if from <= 1 {
        crash_point("migrate-1");
        step1(swap)?;
        crash_point("migrate-1-done");
        record_step(swap, 2)?;
    }
    if from <= 2 {
        crash_point("migrate-2");
        step2(swap)?;
        crash_point("migrate-2-done");
        record_step(swap, 3)?;
    }
    if from <= 3 {
        crash_point("migrate-3");
        if let Some(config) = &swap.config {
            rewrite_config(config)?;
        }
        crash_point("migrate-3-done");
        record_step(swap, 4)?;
    }
    crash_point("migrate-4");
    let marker = marker_now(swap);
    if marker.exists() {
        fs::remove_file(marker)?;
    }
    Ok(())
}

/// Finish an interrupted swap from its marker.
pub fn resume(marker: &Path, rewrite_config: &dyn Fn(&Path) -> Result<()>) -> Result<Swap> {
    let (swap, _) = read_marker(marker)?;
    let _lock = lock_run(&swap.store)?;
    // Read again under the lock: another run may have moved on.
    let (swap, step) = read_marker(marker)?;
    finish(&swap, step, rewrite_config)?;
    Ok(swap)
}

/// The changes in the new store at `root` that the migration did not make:
/// neither in the backup's [`CHANGE_MAP`] nor Runes' own bookkeeping.
fn changes_since(swap: &Swap, root: &Path) -> Result<Vec<crate::engine::ChangeHash>> {
    let map = fs::read_to_string(swap.backup.join(CHANGE_MAP)).map_err(|e| {
        Error::new(format!(
            "cannot read {} ({e}), so cannot tell whether the new store holds later work",
            swap.backup.join(CHANGE_MAP).display()
        ))
    })?;
    let made: std::collections::HashSet<&str> = map
        .lines()
        .filter(|l| !l.starts_with('#'))
        .filter_map(|l| l.split('\t').nth(2))
        .collect();
    let engine = crate::engine::Engine::open(root)?;
    let mut out = Vec::new();
    for hash in engine.change_set()? {
        if !made.contains(hash.to_string().as_str()) && !engine.is_bookkeeping(hash)? {
            out.push(hash);
        }
    }
    Ok(out)
}

/// Undo an interrupted (or finished but still marked) swap: the old config
/// back, the jj store back in place, the new store deleted (or, when it
/// stood in place and holds unrecorded edits, moved to
/// `<backup>/`[`ROLLED_BACK`]). Refused when
/// the new store holds changes the migration did not make (rn-uf6 review
/// H2): work recorded after a crash is never deleted by a rollback.
pub fn rollback(marker: &Path) -> Result<RolledBack> {
    let (swap, _) = read_marker(marker)?;
    let _lock = lock_run(&swap.store)?;
    let (swap, _) = read_marker(marker)?;
    // Until the jj store is back, the new store may have been used.
    let was_in_place = !swap.store.join(".jj").is_dir();
    // Unrecorded edits in a new store that stood in place (a person or
    // agent edits files directly) are kept: the store is moved into the
    // backup directory instead of deleted (e2e-migration M5).
    let mut keep_new = false;
    if was_in_place {
        let new_store = [&swap.store, &swap.migrating]
            .into_iter()
            .find(|p| is_new_store(p));
        if let Some(root) = new_store {
            keep_new = !crate::engine::Engine::open(root)?
                .modified_paths()?
                .is_empty();
        }
    }
    if was_in_place {
        let new_store = [&swap.store, &swap.migrating]
            .into_iter()
            .find(|p| is_new_store(p));
        if let Some(root) = new_store {
            let later = changes_since(&swap, root)?;
            if !later.is_empty() {
                return Err(Error::new(format!(
                    "the new store at {} holds {} change(s) made after the migration (first {}); a rollback would delete them, so it is refused. Run `runes store doctor {}` to finish the migration instead",
                    root.display(),
                    later.len(),
                    later[0],
                    swap.name
                )));
            }
        }
    }
    if let Some(config) = &swap.config {
        let before = swap.backup.join(CONFIG_BEFORE);
        if before.is_file() {
            fs::copy(&before, config)?;
        }
    }
    crash_point("rollback-1");
    if is_new_store(&swap.store) && !swap.migrating.exists() {
        fs::rename(&swap.store, &swap.migrating)?;
    }
    crash_point("rollback-2");
    let jj = swap.backup_store();
    if jj.exists() && !swap.store.exists() {
        fs::rename(&jj, &swap.store)?;
    }
    if !swap.store.join(".jj").is_dir() {
        return Err(Error::new(format!(
            "the jj store is not back at {}; it should be at {}",
            swap.store.display(),
            jj.display()
        )));
    }
    let kept = swap.backup.join(ROLLED_BACK);
    if keep_new && swap.migrating.exists() && !kept.exists() {
        fs::create_dir_all(&swap.backup)?;
        fs::rename(&swap.migrating, &kept)?;
    }
    // The notes and config copy have nothing to back up any more.
    if !jj.exists() && !kept.exists() && swap.backup.is_dir() {
        fs::remove_dir_all(&swap.backup)?;
    }
    crash_point("rollback-3");
    if swap.migrating.exists() {
        fs::remove_dir_all(&swap.migrating)?;
    }
    Ok(RolledBack {
        kept_new_store: kept.exists().then_some(kept),
        swap,
    })
}

/// Undo a finished conversion (e2e-migration M7): the old config back, the
/// jj store from `swap`'s backup back in place, and the Pijul store moved
/// into the backup directory (`<backup>/`[`ROLLED_BACK`]), never deleted.
/// Refused, changing nothing, when the Pijul store holds changes the
/// migration did not make (they would not be carried back).
pub fn undo(swap: &Swap) -> Result<RolledBack> {
    let _lock = lock_run(&swap.store)?;
    let jj = swap.backup_store();
    if !is_new_store(&swap.store) || !jj.join(".jj").is_dir() {
        return Err(Error::new(format!(
            "{} is not a converted store with its jj backup at {}",
            swap.store.display(),
            jj.display()
        )));
    }
    let later = changes_since(swap, &swap.store)?;
    if !later.is_empty() {
        return Err(Error::new(format!(
            "the Pijul store at {} holds {} change(s) made after the conversion (first {}); undoing it would leave them behind, so it is refused",
            swap.store.display(),
            later.len(),
            later[0]
        )));
    }
    let kept = swap.backup.join(ROLLED_BACK);
    if kept.exists() {
        return Err(Error::new(format!("{} already exists", kept.display())));
    }
    if let Some(config) = &swap.config {
        let before = swap.backup.join(CONFIG_BEFORE);
        if before.is_file() {
            fs::copy(&before, config)?;
        }
    }
    fs::rename(&swap.store, &kept)?;
    fs::rename(&jj, &swap.store)?;
    Ok(RolledBack {
        swap: swap.clone(),
        kept_new_store: Some(kept),
    })
}

/// Where a rollback keeps a new store that held unrecorded edits, in the
/// backup directory.
pub const ROLLED_BACK: &str = "rolled-back-pijul-store";

/// What [`rollback`] did.
#[derive(Debug)]
pub struct RolledBack {
    pub swap: Swap,
    /// The new store, kept because it held unrecorded edits.
    pub kept_new_store: Option<PathBuf>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marker_round_trips() {
        let swap = Swap {
            name: "proj".into(),
            store: "/h/stores/proj".into(),
            migrating: "/h/stores/.proj.migrating".into(),
            backup: "/h/backups/proj-jj-2026-11-13".into(),
            config: Some("/h/config.kdl".into()),
        };
        for step in 1..=4 {
            assert_eq!(
                Swap::parse(&swap.render(step).unwrap()).unwrap(),
                (swap.clone(), step)
            );
        }
        assert!(Swap::parse("runes-migration 1\nstep 9\nstore /x\n").is_err());
        assert!(Swap::parse("hello\n").is_err());
        let bad = Swap {
            store: "/a\nb".into(),
            ..swap
        };
        assert!(bad.render(1).is_err());
    }

    #[test]
    fn migrating_is_a_sibling() {
        assert_eq!(
            migrating_path(Path::new("/h/stores/proj")),
            PathBuf::from("/h/stores/.proj.migrating")
        );
    }
}
