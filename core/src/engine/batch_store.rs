//! The change store an apply of received changes reads through (rn-esd
//! review finding 12): the batch's changes, parsed once, are served from
//! memory, and file names (the small metadata vertices pijul-core reads
//! for every path it resolves and every directory entry it lists) are
//! remembered for the batch. Everything else goes to the change files.
//!
//! Without it, each received change file was parsed again by the apply,
//! again for every path found, and each name in a directory again for every
//! file output into it: with pijul-core's 256-entry cache, a pull of n runes
//! into one bucket opened about n × (bucket size) change files.

use super::ChangeFiles;
use pc::change::{Change, ChangeError, ChangeHeader};
use pc::changestore::{ChangeStore, FileMetadata};
use pc::pristine::Position;
use pc::{ChangeId, Hash, Vertex};
use pijul_core as pc;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

type Error = pc::changestore::filesystem::Error;

/// The most names remembered in one batch (each a few dozen bytes).
const MAX_NAMES: usize = 1 << 20;

/// File names read during a batch, by vertex.
type Names = Arc<Mutex<HashMap<Vertex<ChangeId>, Vec<u8>>>>;

#[derive(Clone)]
pub(crate) struct BatchStore {
    disk: ChangeFiles,
    held: Arc<HashMap<Hash, Arc<Change>>>,
    /// `None`: names are not remembered (the engine's long-lived view of
    /// its change files, [`BatchStore::plain`]).
    names: Option<Names>,
}

impl BatchStore {
    pub(crate) fn new(disk: ChangeFiles, held: HashMap<Hash, Arc<Change>>) -> Self {
        Self {
            disk,
            held: Arc::new(held),
            names: Some(Arc::default()),
        }
    }

    /// The change files alone, nothing held and no names remembered: what
    /// the engine's own reads go through ([`super::Engine::raw_changes`]).
    pub(crate) fn plain(disk: ChangeFiles) -> Self {
        Self {
            disk,
            held: Arc::default(),
            names: None,
        }
    }

    /// The change files with `held` (parsed, checked against their hashes)
    /// served from memory over them: a received batch judged before any of
    /// it is saved (a resolution rebuilt from the store and the batch).
    pub(crate) fn overlay(&self, held: HashMap<Hash, Arc<Change>>) -> Self {
        Self {
            disk: self.disk.clone(),
            held: Arc::new(held),
            names: None,
        }
    }

    /// Where the change file of `h` is kept.
    pub(crate) fn filename(&self, h: &Hash) -> std::path::PathBuf {
        self.disk.filename(h)
    }

    fn held(&self, h: &Hash) -> Option<&Change> {
        self.held.get(h).map(|c| &**c)
    }

    /// `change.contents[start..end]` into `buf`, if in bounds.
    fn copy(change: &Change, start: usize, end: usize, buf: &mut [u8]) -> Result<usize, Error> {
        let src = change.contents.get(start..end).ok_or_else(|| {
            Error::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "a vertex lies outside its change's contents",
            ))
        })?;
        buf.copy_from_slice(src);
        Ok(src.len())
    }
}

impl ChangeStore for BatchStore {
    type Error = Error;

    fn has_contents(&self, hash: Hash, change_id: Option<ChangeId>) -> bool {
        match self.held(&hash) {
            Some(_) => true,
            None => self.disk.has_contents(hash, change_id),
        }
    }

    fn get_contents<F: Fn(ChangeId) -> Option<Hash>>(
        &self,
        hash: F,
        key: Vertex<ChangeId>,
        buf: &mut [u8],
    ) -> Result<usize, Self::Error> {
        if key.end <= key.start || key.is_root() {
            return Ok(0);
        }
        if let Some(change) = hash(key.change).and_then(|h| self.held(&h)) {
            return Self::copy(
                change,
                u64::from(key.start.0) as usize,
                u64::from(key.end.0) as usize,
                buf,
            );
        }
        self.disk.get_contents(hash, key, buf)
    }

    fn get_contents_ext(
        &self,
        key: Vertex<Option<Hash>>,
        buf: &mut [u8],
    ) -> Result<usize, Self::Error> {
        match key.change.as_ref().and_then(|h| self.held(h)) {
            Some(change) if key.end > key.start => Self::copy(
                change,
                u64::from(key.start.0) as usize,
                u64::from(key.end.0) as usize,
                buf,
            ),
            Some(_) => Ok(0),
            None => self.disk.get_contents_ext(key, buf),
        }
    }

    fn get_header(&self, h: &Hash) -> Result<ChangeHeader, Self::Error> {
        match self.held(h) {
            Some(c) => Ok(c.hashed.header.clone()),
            None => self.disk.get_header(h),
        }
    }

    fn get_dependencies(&self, h: &Hash) -> Result<Vec<Hash>, Self::Error> {
        match self.held(h) {
            Some(c) => Ok(c.hashed.dependencies.clone()),
            None => self.disk.get_dependencies(h),
        }
    }

    fn get_extra_known(&self, h: &Hash) -> Result<Vec<Hash>, Self::Error> {
        match self.held(h) {
            Some(c) => Ok(c.hashed.extra_known.clone()),
            None => self.disk.get_extra_known(h),
        }
    }

    fn knows(&self, hash0: &Hash, hash1: &Hash) -> Result<bool, Self::Error> {
        match self.held(hash0) {
            Some(c) => Ok(c.knows(hash1)),
            None => self.disk.knows(hash0, hash1),
        }
    }

    fn has_edge(
        &self,
        change: Hash,
        from: Position<Option<Hash>>,
        to: Position<Option<Hash>>,
        flags: pc::EdgeFlags,
    ) -> Result<bool, Self::Error> {
        match self.held(&change) {
            Some(c) => Ok(c.has_edge(change, from, to, flags)),
            None => self.disk.has_edge(change, from, to, flags),
        }
    }

    fn change_deletes_position<F: Fn(ChangeId) -> Option<Hash>>(
        &self,
        hash: F,
        change: ChangeId,
        pos: Position<Option<Hash>>,
    ) -> Result<Vec<Hash>, Self::Error> {
        match hash(change).and_then(|h| self.held(&h)) {
            Some(c) => Ok(c
                .hashed
                .changes
                .iter()
                .flat_map(|h| h.iter())
                .flat_map(|a| a.deletes_pos(pos))
                .collect()),
            None => self.disk.change_deletes_position(hash, change, pos),
        }
    }

    fn save_change<
        E: From<Self::Error> + From<ChangeError>,
        F: FnOnce(&mut Change, &Hash) -> Result<(), E>,
    >(
        &self,
        p: &mut Change,
        f: F,
    ) -> Result<Hash, E> {
        self.disk.save_change(p, f)
    }

    fn del_change(&self, h: &Hash) -> Result<bool, Self::Error> {
        self.disk.del_change(h)
    }

    fn get_change(&self, h: &Hash) -> Result<Change, Self::Error> {
        match self.held(h) {
            Some(c) => Ok(c.clone()),
            None => self.disk.get_change(h),
        }
    }

    fn get_file_meta<'a, F: Fn(ChangeId) -> Option<Hash>>(
        &self,
        hash: F,
        vertex: Vertex<ChangeId>,
        buf: &'a mut [u8],
    ) -> Result<FileMetadata<'a>, Self::Error> {
        let Some(names) = &self.names else {
            self.get_contents(hash, vertex, buf)?;
            return Ok(FileMetadata::read(buf));
        };
        let known = names.lock().ok().and_then(|n| n.get(&vertex).cloned());
        match known {
            Some(bytes) if bytes.len() == buf.len() => buf.copy_from_slice(&bytes),
            _ => {
                self.get_contents(hash, vertex, buf)?;
                if let Ok(mut names) = names.lock() {
                    if names.len() < MAX_NAMES {
                        names.insert(vertex, buf.to_vec());
                    }
                }
            }
        }
        Ok(FileMetadata::read(buf))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{Author, ChangeMeta, Engine};
    use pc::change::Atom;
    use std::fs;
    use std::path::PathBuf;

    /// Everything the batch serves from memory is what the change file on
    /// disk gives.
    #[test]
    fn serves_what_the_change_files_hold() {
        let root = std::env::temp_dir().join(format!("runes-batch-store-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let engine = Engine::init(&root).unwrap();
        fs::write(root.join("a.md"), "one\ntwo\n").unwrap();
        let lock = engine.lock_write().unwrap();
        let h = engine
            .record(
                &lock,
                &[PathBuf::from("a.md")],
                &ChangeMeta::new("m", Author::new("Ana Ruiz", "ana@example.com")),
            )
            .unwrap()
            .unwrap()
            .0;
        let disk = engine.changes.clone();
        let change = disk.get_change(&h).unwrap();
        let store = BatchStore::new(
            disk.clone(),
            [(h, Arc::new(change.clone()))].into_iter().collect(),
        );
        assert!(store.has_contents(h, None));
        assert_eq!(store.get_header(&h).unwrap(), disk.get_header(&h).unwrap());
        assert_eq!(
            store.get_dependencies(&h).unwrap(),
            disk.get_dependencies(&h).unwrap()
        );
        assert_eq!(store.get_change(&h).unwrap().hashed, change.hashed);
        let mut vertices = 0;
        for atom in change.hashed.changes.iter().flat_map(|h| h.iter()) {
            let Atom::NewVertex(v) = atom else { continue };
            let key = Vertex {
                change: Some(h),
                start: v.start,
                end: v.end,
            };
            let n = (u64::from(v.end.0) - u64::from(v.start.0)) as usize;
            let (mut a, mut b) = (vec![0; n], vec![0; n]);
            store.get_contents_ext(key, &mut a).unwrap();
            disk.get_contents_ext(key, &mut b).unwrap();
            assert_eq!(a, b);
            vertices += 1;
        }
        assert!(vertices >= 2, "a name and a content vertex");
        drop(lock);
        drop(engine);
        let _ = fs::remove_dir_all(&root);
    }
}
