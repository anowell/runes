use crate::{Error, Result};
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug)]
pub struct Store {
    pub name: String,
    pub path: PathBuf,
    /// The store's index file. `None`: `<runes home>/cache/<name>.index.sqlite`
    /// ([`crate::index::cache_path`]); an embedder sets it to keep the index
    /// where it likes, with no `RUNES_HOME`.
    pub index: Option<PathBuf>,
}

impl Store {
    /// A store named `name` at `path`, its index in the Runes home.
    pub fn new(name: impl Into<String>, path: impl Into<PathBuf>) -> Self {
        Self {
            name: name.into(),
            path: path.into(),
            index: None,
        }
    }

    /// This store with its index file at `index`.
    pub fn with_index(mut self, index: impl Into<PathBuf>) -> Self {
        self.index = Some(index.into());
        self
    }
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
            stores.push(Store::new(name, path));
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

/// The store-name rule: what a store (and a remote) may be called in config
/// and on a server. 1 to 64 characters from `[A-Za-z0-9._-]`, not starting
/// with `.` (hidden names are builds in progress). `what` names the thing
/// in the error (`store name`, `remote name`).
pub fn check_store_name(what: &str, name: &str) -> Result<()> {
    let ok = !name.is_empty()
        && !name.starts_with('.')
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b));
    if ok {
        Ok(())
    } else {
        Err(Error::new(format!(
            "{what} '{name}' must be 1 to 64 characters from [A-Za-z0-9._-], not starting with '.'"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::check_store_name;

    #[test]
    fn store_names() {
        for ok in ["a", "proj", "a.b", "A-9_z", &"x".repeat(64)] {
            assert!(check_store_name("store name", ok).is_ok(), "{ok}");
        }
        for bad in ["", ".hidden", "a/b", "a b", "../x", "é", &"x".repeat(65)] {
            let err = check_store_name("store name", bad).unwrap_err().to_string();
            assert!(err.starts_with("store name '"), "{err}");
        }
    }
}
