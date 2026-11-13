//! Reading one rune file into what the index stores: its stat, content hash
//! and fields. Files that do not parse, or carry conflict markers, still
//! produce a row (rn-2ki).

use crate::layout;
use crate::model::parse_doc_text;
use std::fs;
use std::path::Path;

/// No conflict.
pub const CLEAN: i64 = 0;
/// Pijul conflict markers in a file that still parses.
pub const MARKERS: i64 = 1;
/// A file with frontmatter that does not parse.
pub const UNPARSABLE: i64 = 2;
/// A file with no frontmatter at all (what a delete/edit conflict leaves).
pub const FRAGMENT: i64 = 3;

/// The status column of a conflicted row, for display.
pub fn conflict_label(code: i64) -> Option<&'static str> {
    match code {
        CLEAN => None,
        FRAGMENT => Some("conflict (fragment)"),
        _ => Some("conflict"),
    }
}

#[derive(Clone, Debug)]
pub struct Stat {
    pub size: i64,
    pub mtime_ns: i64,
}

pub fn stat(path: &Path) -> Option<Stat> {
    let meta = fs::metadata(path).ok()?;
    if !meta.is_file() {
        return None;
    }
    let mtime_ns = meta
        .modified()
        .ok()
        .and_then(|m| m.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0);
    Some(Stat {
        size: meta.len() as i64,
        mtime_ns,
    })
}

/// The content hash the index compares a file with its recorded text by.
/// Conflict-marker lines count by their marker alone: their labels name
/// whichever changes a rendering walked to, and are not content
/// (`merge::same_rendering`).
pub fn hash(bytes: &[u8]) -> String {
    let marker = |l: &[u8]| {
        l.len() > 7
            && (l.starts_with(b">>>>>>>") || l.starts_with(b"=======") || l.starts_with(b"<<<<<<<"))
    };
    if !bytes.split(|c| *c == b'\n').any(marker) {
        return blake3::hash(bytes).to_hex()[..32].to_string();
    }
    let mut h = blake3::Hasher::new();
    for (i, l) in bytes.split(|c| *c == b'\n').enumerate() {
        if i > 0 {
            h.update(b"\n");
        }
        h.update(if marker(l) { &l[..7] } else { l });
    }
    h.finalize().to_hex()[..32].to_string()
}

/// A file as read for the index.
#[derive(Clone, Debug)]
pub struct Scanned {
    pub rel: String,
    pub stat: Stat,
    pub hash: String,
    pub entry: Entry,
}

/// The fields of a row.
#[derive(Clone, Debug, Default)]
pub struct Entry {
    pub id: String,
    pub kind: String,
    pub status: String,
    pub assignee: String,
    pub title: String,
    pub labels: Vec<String>,
    pub archived: bool,
    /// A tombstone (`deleted #true`, rn-zzo). Stored as `archived = 2`.
    pub deleted: bool,
    pub conflict: i64,
    pub deps: Vec<String>,
    /// `(kind, target)` of each relation.
    pub relations: Vec<(String, String)>,
    pub milestone: Option<String>,
    /// What full-text search sees besides the title.
    pub body: String,
}

impl Entry {
    pub fn project(&self) -> &str {
        self.id.split('-').next().unwrap_or("")
    }

    pub fn short_id(&self) -> &str {
        self.id.split_once('-').map(|(_, s)| s).unwrap_or("")
    }

    /// The core state of the status (`todo`, `wip`, `closed`).
    pub fn state(&self) -> &str {
        self.status.split(':').next().unwrap_or("")
    }
}

/// Read `rel` (store-relative) under `root`; `None` when it is not a file.
pub fn scan(root: &Path, rel: &str) -> Option<Scanned> {
    let path = root.join(rel);
    let stat = stat(&path)?;
    let bytes = fs::read(&path).ok()?;
    let hash = hash(&bytes);
    let text = String::from_utf8_lossy(&bytes);
    Some(Scanned {
        rel: rel.to_string(),
        stat,
        hash,
        entry: entry(rel, &text),
    })
}

/// Whether `text` carries Pijul's conflict markers: a `>>>>>>>` line and a
/// later `<<<<<<<` line (Pijul's order is reversed from Git's).
pub fn has_conflict_markers(text: &str) -> bool {
    let mut opened = false;
    for line in text.lines() {
        if line.starts_with(">>>>>>>") {
            opened = true;
        } else if opened && line.starts_with("<<<<<<<") {
            return true;
        }
    }
    false
}

pub fn entry(rel: &str, text: &str) -> Entry {
    let markers = has_conflict_markers(text);
    match parse_doc_text(text, Path::new(rel)) {
        Ok(doc) => Entry {
            archived: doc.archived || rel.contains("/_archive/"),
            deleted: doc.deleted,
            id: doc.id,
            kind: doc.kind,
            status: doc.status,
            assignee: doc.assignee.unwrap_or_default(),
            title: doc.title,
            labels: doc.labels,
            conflict: if markers { MARKERS } else { CLEAN },
            deps: doc.deps,
            relations: doc.relations,
            milestone: doc.milestone,
            body: doc.body,
        },
        Err(_) => {
            let path = Path::new(rel);
            let id = layout::path_id(path).unwrap_or_else(|| rel.to_string());
            let title = path
                .file_stem()
                .map(|s| s.to_string_lossy().to_string())
                .map(|stem| match stem.split_once("--") {
                    Some((_, slug)) => slug.replace('-', " "),
                    None => stem,
                })
                .unwrap_or_else(|| rel.to_string());
            let fragment = !crate::model::has_frontmatter(text);
            Entry {
                id,
                status: "conflict".to_string(),
                title,
                conflict: if fragment { FRAGMENT } else { UNPARSABLE },
                body: text.to_string(),
                ..Entry::default()
            }
        }
    }
}

/// Every `.md` file of the store's projects (top-level directories not
/// starting with `.` or `_`), store-relative, or of one project.
pub fn walk(root: &Path, project: Option<&str>) -> Vec<String> {
    let mut out = Vec::new();
    let Ok(entries) = fs::read_dir(root) else {
        return out;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with('.') || name.starts_with('_') {
            continue;
        }
        if project.is_some_and(|p| p != name) {
            continue;
        }
        if entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
            walk_dir(&entry.path(), &name, &mut out);
        }
    }
    out
}

fn walk_dir(dir: &Path, rel: &str, out: &mut Vec<String>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with('.') || name == ".kinds" {
            continue;
        }
        let child = format!("{rel}/{name}");
        match entry.file_type() {
            Ok(t) if t.is_dir() => walk_dir(&entry.path(), &child, out),
            Ok(t) if t.is_file() && name.ends_with(".md") => out.push(child),
            _ => {}
        }
    }
}

/// Every `.md` file of the scope (see [`walk`]) with its stat, the
/// directories listed on every core.
pub fn walk_stat(root: &Path, project: Option<&str>) -> Vec<(String, Stat)> {
    let mut dirs: Vec<(std::path::PathBuf, String)> = Vec::new();
    let mut out = Vec::new();
    for entry in fs::read_dir(root).into_iter().flatten().flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with('.') || name.starts_with('_') || project.is_some_and(|p| p != name) {
            continue;
        }
        if !entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
            continue;
        }
        // Project level: files here, buckets below.
        for child in fs::read_dir(entry.path()).into_iter().flatten().flatten() {
            let cname = child.file_name().to_string_lossy().to_string();
            if cname.starts_with('.') {
                continue;
            }
            let rel = format!("{name}/{cname}");
            match child.file_type() {
                Ok(t) if t.is_dir() => dirs.push((child.path(), rel)),
                Ok(t) if t.is_file() && cname.ends_with(".md") => {
                    if let Some(st) = entry_stat(&child) {
                        out.push((rel, st));
                    }
                }
                _ => {}
            }
        }
    }
    let threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .min(16);
    let chunk = dirs.len().div_ceil(threads).max(1);
    std::thread::scope(|s| {
        let handles: Vec<_> = dirs
            .chunks(chunk)
            .map(|part| {
                s.spawn(move || {
                    let mut found = Vec::new();
                    for (dir, rel) in part {
                        stat_dir(dir, rel, &mut found);
                    }
                    found
                })
            })
            .collect();
        for h in handles {
            out.extend(h.join().unwrap_or_default());
        }
    });
    out
}

fn entry_stat(entry: &fs::DirEntry) -> Option<Stat> {
    let meta = entry.metadata().ok()?;
    let mtime_ns = meta
        .modified()
        .ok()
        .and_then(|m| m.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0);
    Some(Stat {
        size: meta.len() as i64,
        mtime_ns,
    })
}

fn stat_dir(dir: &Path, rel: &str, out: &mut Vec<(String, Stat)>) {
    for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with('.') {
            continue;
        }
        let child = format!("{rel}/{name}");
        match entry.file_type() {
            Ok(t) if t.is_dir() => stat_dir(&entry.path(), &child, out),
            Ok(t) if t.is_file() && name.ends_with(".md") => {
                if let Some(st) = entry_stat(&entry) {
                    out.push((child, st));
                }
            }
            _ => {}
        }
    }
}

/// Threads for reading many files: reads stop scaling past about 8
/// (measured at 100k files).
pub fn read_threads(files: usize) -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .clamp(1, 8)
        .min(files.div_ceil(32).max(1))
}

/// Files a worker hands over at a time.
const BATCH: usize = 256;

/// [`scan`] of many files on several threads, each file also passed through
/// `extra` with that thread's state (made by `per_thread`). Batches reach
/// `sink` on the calling thread while the workers go on reading, so a
/// writer there overlaps with the reads. Files that are gone are skipped.
pub fn scan_stream<W, X: Send>(
    root: &Path,
    rels: &[String],
    per_thread: impl Fn() -> W + Sync,
    extra: impl Fn(&W, &Scanned) -> crate::Result<X> + Sync,
    mut sink: impl FnMut(Vec<(Scanned, X)>) -> crate::Result<()>,
) -> crate::Result<()> {
    let threads = read_threads(rels.len());
    // Contiguous parts: neighbouring files share change files.
    let chunk = rels.len().div_ceil(threads).max(1);
    let (per_thread, extra) = (&per_thread, &extra);
    std::thread::scope(|s| {
        let (tx, rx) =
            std::sync::mpsc::sync_channel::<crate::Result<Vec<(Scanned, X)>>>(threads * 4);
        let handles: Vec<_> = rels
            .chunks(chunk)
            .map(|part| {
                let tx = tx.clone();
                s.spawn(move || {
                    let state = per_thread();
                    for files in part.chunks(BATCH) {
                        let batch = files
                            .iter()
                            .filter_map(|r| scan(root, r))
                            .map(|s| {
                                let x = extra(&state, &s)?;
                                Ok((s, x))
                            })
                            .collect::<crate::Result<Vec<_>>>();
                        let failed = batch.is_err();
                        // The receiver hung up: the sink failed.
                        if tx.send(batch).is_err() || failed {
                            return;
                        }
                    }
                })
            })
            .collect();
        drop(tx);
        let mut result = Ok(());
        for batch in rx.iter() {
            if let Err(e) = batch.and_then(&mut sink) {
                result = Err(e);
                break;
            }
        }
        drop(rx);
        for h in handles {
            if h.join().is_err() && result.is_ok() {
                result = Err(crate::Error::new("reading the store's files panicked"));
            }
        }
        result
    })
}

/// The stat and content hash of each file, read on several threads (stat
/// before read: a write racing the read leaves a stat that the next read
/// sees as drift). `None` for a file that is gone.
pub fn stat_hash_all(root: &Path, rels: &[&str]) -> Vec<Option<(Stat, String)>> {
    let one = |rel: &str| -> Option<(Stat, String)> {
        let path = root.join(rel);
        let st = stat(&path)?;
        let bytes = fs::read(&path).ok()?;
        Some((st, hash(&bytes)))
    };
    let threads = read_threads(rels.len());
    if threads == 1 {
        return rels.iter().map(|r| one(r)).collect();
    }
    let chunk = rels.len().div_ceil(threads);
    std::thread::scope(|s| {
        let handles: Vec<_> = rels
            .chunks(chunk)
            .map(|part| s.spawn(move || part.iter().map(|r| one(r)).collect::<Vec<_>>()))
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap_or_else(|e| std::panic::resume_unwind(e)))
            .collect()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn markers_need_pijul_order() {
        assert!(has_conflict_markers(
            ">>>>>>> 1 [A]\na\n=======\nb\n<<<<<<< 1\n"
        ));
        assert!(!has_conflict_markers("<<<<<<< x\na\n>>>>>>> y\n"));
    }

    #[test]
    fn garbage_and_fragments_still_make_rows() {
        let e = entry("rn/0a/abcde--hello-world.md", "not a rune");
        assert_eq!(e.id, "rn-abcde");
        assert_eq!(e.conflict, FRAGMENT);
        assert_eq!(e.status, "conflict");
        assert_eq!(e.title, "hello world");
        let e = entry("rn/0a/abcde--x.md", "---\ngarbage\n");
        assert_eq!(e.conflict, UNPARSABLE);
    }
}
