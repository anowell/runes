use crate::{Error, Result};
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug)]
pub struct Store {
    pub name: String,
    pub path: PathBuf,
}

/// Whether `path` looks like a store: a Runes store, or a jj store awaiting
/// migration (opening one names `runes store doctor --from-jj`).
pub fn is_store_dir(path: &Path) -> bool {
    crate::engine::is_store(path) || path.join(".jj").is_dir()
}

/// Discover stores by scanning `<runes home>/stores/`.
/// Each non-hidden subdirectory that holds a store becomes one; a jj store is listed
/// too, so using it reports the migration path.
pub fn discover_stores() -> Result<Vec<Store>> {
    let stores_dir = crate::paths::runes_home()?.join("stores");
    if !stores_dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut stores = Vec::new();
    let mut entries: Vec<_> = fs::read_dir(&stores_dir)?.filter_map(|e| e.ok()).collect();
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().to_string();
        // Hidden directories are builds in progress (a clone, rn-esd; a
        // migration from jj, rn-uf6), never stores.
        if !name.starts_with('.') && is_store_dir(&path) {
            stores.push(Store { name, path });
        }
    }
    Ok(stores)
}

/// Look up a store by name from a list of stores.
pub fn get_store(stores: &[Store], name: &str) -> Result<Store> {
    stores
        .iter()
        .find(|s| s.name == name)
        .cloned()
        .ok_or_else(|| {
            Error::new(format!(
                "Unknown store '{name}' (`runes store list` shows the stores)"
            ))
        })
}

pub fn ensure_dir(path: &Path) -> Result<()> {
    fs::create_dir_all(path)?;
    Ok(())
}
