//! Read-only evidence for incoming draft detection. Never catch up here: the
//! required snapshot is the native state before the incoming batch.

use super::SCHEMA_VERSION;
use crate::config::Store;
use crate::engine::{LogPosition, RecordedFile, RecordedHashSource};
use crate::Result;
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

struct Source {
    root: PathBuf,
    path: PathBuf,
}

/// Use this configured store's existing index as optional graph-hash evidence.
/// Does not build, refresh or write the index; missing/stale caches fall back to
/// native rendering. The caller, not the remote peer, chooses the store.
pub fn recorded_hash_source(store: &Store) -> Result<Arc<dyn RecordedHashSource>> {
    let path = match &store.index {
        Some(path) => path.clone(),
        None => crate::paths::runes_home()?
            .join("cache")
            .join(format!("{}.index.sqlite", store.name)),
    };
    Ok(Arc::new(Source {
        root: store.path.clone(),
        path,
    }))
}

impl RecordedHashSource for Source {
    fn snapshot(
        &self,
        root: &Path,
        position: &LogPosition,
        files: &[RecordedFile],
    ) -> Result<BTreeMap<RecordedFile, String>> {
        let mut out = BTreeMap::new();
        if root != self.root {
            return Ok(out);
        }
        let mut conn = Connection::open_with_flags(&self.path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let tx = conn.transaction()?;
        let version: i64 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if version != SCHEMA_VERSION {
            return Ok(out);
        }
        let meta = |key: &str| -> rusqlite::Result<Option<String>> {
            tx.query_row("SELECT value FROM meta WHERE key = ?1", [key], |r| r.get(0))
                .optional()
        };
        if meta("root")?.as_deref() != Some(&root.to_string_lossy())
            || meta("changes")?.as_deref() != Some(position.changes.to_string().as_str())
            || meta("state")?.as_deref() != Some(position.state.as_str())
        {
            return Ok(out);
        }
        let mut stmt =
            tx.prepare_cached("SELECT recorded FROM runes WHERE path = ?1 AND vertex = ?2")?;
        for file in files {
            let hash: Option<String> = stmt
                .query_row([&file.path, &file.key], |r| r.get(0))
                .optional()?
                .flatten();
            if let Some(hash) = hash {
                out.insert(file.clone(), hash);
            }
        }
        Ok(out)
    }
}
