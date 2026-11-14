//! Checks of a migrated store against its jj store, on a code path apart
//! from the plan and replay: jj is re-read, runes are found by the model's
//! own parser, and the Pijul side is read through the engine.
//!
//! - **Tree**: every jj file of the last commit is in the Pijul tree with
//!   the same bytes: other files at the same path, runes by id in a bucket
//!   (bytes equal once an `archived #true` line is removed, for runes that
//!   were under `_archive/`; with the new id for runes given one). A
//!   duplicate id must match one of its copies; the others are dropped,
//!   and each dropped copy's text must be one Pijul recorded for that rune
//!   at some change (else it would be lost). No other files, and no id at
//!   two paths.
//! - **Changes**: one change per replayed commit, in order, with its date,
//!   message and authors; the rest are Runes' fixed-content changes.
//! - **History**: per rune, as many changes as jj commits that touched it
//!   since it last appeared (at most as many for runes that had copies).
//! - **Snapshots**: at sampled commits, each sampled rune's text in Pijul
//!   as of that commit's change equals its jj text there.
//! - **Engine**: the files on disk equal the recorded tree (unless edits
//!   were carried over), each id resolves to one path, and a fresh clone
//!   holds the same changes and tree.

use super::jj::JjStore;
use super::{is_junk, refs, Blobs};
use crate::engine::{ChangeHash, ChangeInfo, Engine, RUNES_AUTHOR};
use crate::exchange::{self, Server};
use crate::layout::{self, Bucket};
use crate::{Error, Result};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};

/// What the checks found.
#[derive(Debug, Default)]
pub struct Report {
    pub runes: usize,
    pub other_files: usize,
    pub changes: usize,
    pub fixed_changes: usize,
    pub dropped_copies: usize,
    pub history_checked: usize,
    pub history_shorter: usize,
    pub samples: usize,
    pub sampled_texts: usize,
    /// Rune documents on disk that parse (what the index can hold).
    pub disk_runes: usize,
    pub failures: Vec<String>,
}

impl Report {
    fn fail(&mut self, text: String) {
        if self.failures.len() < 50 {
            self.failures.push(text);
        } else if self.failures.len() == 50 {
            self.failures.push("(more failures not listed)".into());
        }
    }
}

/// What verification needs besides the two stores.
pub struct Expect<'a> {
    /// Each main-line commit's change, as replay returned them.
    pub changes: &'a [Option<ChangeHash>],
    /// Ids given to distinct runes: (old, new).
    pub reids: &'a [(String, String)],
    /// Whether working-copy edits were laid over the store.
    pub carried: bool,
    /// How many commits to compare snapshots at.
    pub samples: usize,
}

/// The rune id in `bytes`, by the model's parser, else by the file name.
fn rune_id(path: &str, bytes: &[u8]) -> Option<String> {
    if !path.ends_with(".md") || path.split('/').count() < 2 || path.starts_with('.') {
        return None;
    }
    std::str::from_utf8(bytes)
        .ok()
        .and_then(|text| crate::model::parse_doc_text(text, Path::new(path)).ok())
        .map(|d| d.id)
        .or_else(|| layout::path_id(Path::new(path)))
}

/// `bytes` without an `archived #true` frontmatter line; whether it had one.
fn unarchive(bytes: &[u8]) -> (Vec<u8>, bool) {
    let Ok(text) = std::str::from_utf8(bytes) else {
        return (bytes.to_vec(), false);
    };
    let mut out = String::with_capacity(text.len());
    let mut found = false;
    let mut fences = 0;
    for line in text.split_inclusive('\n') {
        let bare = line.trim_end_matches(['\n', '\r']);
        if bare.trim() == "---" {
            fences += 1;
        }
        if fences == 1 && !found && bare == refs::ARCHIVED_LINE {
            found = true;
            continue;
        }
        out.push_str(line);
    }
    (out.into_bytes(), found)
}

fn under_archive(path: &str) -> bool {
    path.split('/').nth(1) == Some("_archive")
}

/// Whether Pijul's bytes stand for jj's copy at `jj_path`.
fn same_text(pijul: &[u8], jj_path: &str, jj: &[u8], reid: Option<(&str, &str)>) -> bool {
    let (mut plain, flagged) = unarchive(pijul);
    if let Some((old, new)) = reid {
        plain = refs::rewrite(&plain, new, old);
    }
    plain == jj && flagged == under_archive(jj_path)
}

/// Whether a change is one of Runes' own fixed-content changes.
fn is_fixed(info: &ChangeInfo) -> bool {
    info.authors.len() == 1
        && info.authors[0].name == RUNES_AUTHOR
        && info.authors[0].email.is_empty()
        && info.message.starts_with("runes: ")
}

/// Run every check.
pub fn verify(jj: &JjStore, engine: &Engine, expect: &Expect) -> Result<Report> {
    let mut report = Report::default();
    let history = jj.history()?;
    let epoch = engine.store_id()?.epoch_year;
    let new_ids: HashMap<&str, &str> = expect
        .reids
        .iter()
        .map(|(o, n)| (n.as_str(), o.as_str()))
        .collect();

    // Tree.
    let recorded = engine.checkout()?;
    let mut jj_files = BTreeMap::new();
    for (path, blob) in &history.head_tree {
        if !is_junk(path) {
            jj_files.insert(path.clone(), jj.read(path, blob)?);
        }
    }
    let (pijul_runes, dropped) =
        compare_tree("", &jj_files, &recorded, epoch, expect.reids, &mut report);
    report.dropped_copies = dropped.len();
    check_dropped(engine, &dropped, &pijul_runes, &mut report)?;
    report.runes = pijul_runes.len();
    report.other_files = recorded.len() - pijul_runes.len();

    // Changes: the log shows the replayed ones; the rest of the channel
    // must be Runes' fixed-content changes (and the root).
    let mut replayed = engine.log(usize::MAX, false)?;
    replayed.reverse();
    let shown: HashSet<ChangeHash> = replayed.iter().map(|c| c.hash).collect();
    let mut fixed = 0;
    for hash in engine.change_set()? {
        if !shown.contains(&hash) {
            fixed += 1;
            if !engine.is_bookkeeping(hash)? {
                report.fail(format!("change {hash} is neither replayed nor Runes' own"));
            }
        }
    }
    report.fixed_changes = fixed;
    report.changes = replayed.len();
    let mapped: Vec<(usize, ChangeHash)> = expect
        .changes
        .iter()
        .enumerate()
        .filter_map(|(i, h)| h.map(|h| (i, h)))
        .collect();
    if mapped.len() != replayed.len() {
        report.fail(format!(
            "{} changes for {} replayed commits",
            replayed.len(),
            mapped.len()
        ));
    }
    let mut dirs: BTreeSet<String> = BTreeSet::new();
    for path in recorded.keys() {
        let parts: Vec<&str> = path.split('/').collect();
        if parts.len() >= 2 && !parts[0].starts_with('.') {
            dirs.insert(parts[0].to_string());
            if parts.len() >= 3 && Bucket::parse(parts[1], epoch).is_some() {
                dirs.insert(format!("{}/{}", parts[0], parts[1]));
            }
        }
    }
    if fixed < dirs.len() + 1 {
        report.fail(format!(
            "{fixed} fixed-content changes for the root and {} project and bucket directories",
            dirs.len()
        ));
    }
    for ((i, hash), info) in mapped.iter().zip(&replayed) {
        let commit = &history.main[*i];
        if info.hash != *hash {
            report.fail(format!("commit {} is out of order", i + 1));
            continue;
        }
        if info.timestamp != commit.secs || info.message != commit.message {
            report.fail(format!("commit {}: date or message differs", i + 1));
        }
        let agent = commit.author_email.strip_suffix(super::AGENT_DOMAIN);
        let authors_ok = match agent {
            Some(agent) => {
                info.authors.len() == 2
                    && info.authors[1].name == agent
                    && info.authors[1].extra.get("role").map(String::as_str) == Some("agent")
            }
            None if commit.author_email.is_empty() => info.authors.len() == 1,
            None => info.authors.len() == 1 && info.authors[0].email == commit.author_email,
        };
        if !authors_ok {
            report.fail(format!("commit {}: authors differ", i + 1));
        }
    }

    // History per rune.
    let counts = jj_history_counts(jj, &history.main)?;
    for (id, (ppath, _)) in &pijul_runes {
        let orig = new_ids.get(id.as_str()).copied().unwrap_or(id);
        let Some(&(count, multi)) = counts.get(orig) else {
            continue;
        };
        let changes = engine
            .history(Path::new(ppath), usize::MAX)?
            .into_iter()
            .filter(|c| !is_fixed(c))
            .count();
        report.history_checked += 1;
        let reided = orig != id;
        if multi || reided {
            if changes > count {
                report.fail(format!("{id}: {changes} changes for {count} jj commits"));
            } else if changes < count {
                report.history_shorter += 1;
            }
        } else if changes != count {
            report.fail(format!("{id}: {changes} changes for {count} jj commits"));
        }
    }

    // Snapshots at sampled commits: the changes are applied in channel order
    // to a scratch replica, and its whole tree compared at each sample.
    if !mapped.is_empty() && expect.samples > 0 {
        let n = expect.samples.min(mapped.len());
        let last = mapped.len() - 1;
        let picks: BTreeSet<usize> = (0..n)
            .map(|k| if n == 1 { last } else { k * last / (n - 1) })
            .collect();
        let points: Vec<(usize, ChangeHash)> = picks.into_iter().map(|k| mapped[k]).collect();
        let dest = sibling(engine, "verify-history");
        let result = snapshots(
            jj,
            engine,
            &dest,
            &history,
            &points,
            epoch,
            expect.reids,
            &mut report,
        );
        let _ = std::fs::remove_dir_all(&dest);
        result?;
    }

    // Engine: the files on disk are the recorded tree, or with carried
    // edits, the jj working copy.
    let disk: BTreeMap<String, Vec<u8>> = super::disk_files(engine.root())?
        .into_iter()
        .filter(|(p, _)| {
            !p.starts_with(&format!("{}/", crate::engine::DOT_DIR))
                && p.as_str() != super::cutover::MARKER
        })
        .collect();
    if expect.carried {
        let source = super::disk_files(jj.root())?;
        compare_tree(
            "working copy: ",
            &source,
            &disk,
            epoch,
            expect.reids,
            &mut report,
        );
    } else if disk != recorded {
        report.fail("the files on disk differ from the recorded tree".into());
    }
    report.disk_runes = disk
        .iter()
        .filter(|(path, bytes)| {
            path.ends_with(".md")
                && std::str::from_utf8(bytes)
                    .ok()
                    .and_then(|t| crate::model::parse_doc_text(t, Path::new(path.as_str())).ok())
                    .is_some()
        })
        .count();
    for (id, (ppath, _)) in &pijul_runes {
        match layout::resolve(engine.root(), id) {
            Ok(paths) if paths == [PathBuf::from(ppath)] => {}
            Ok(paths) => report.fail(format!("{id} resolves to {paths:?}")),
            Err(e) => report.fail(format!("{id} does not resolve: {e}")),
        }
    }
    check_clone(engine, &recorded, &mut report)?;
    Ok(report)
}

/// A jj copy of a rune that the Pijul tree does not hold: id, jj path,
/// bytes.
type Dropped = (String, String, Vec<u8>);

/// The Pijul tree's runes: id -> (path, bytes).
type PijulRunes = BTreeMap<String, (String, Vec<u8>)>;

/// The tree comparison of one point in history (`label` names it in
/// failures). Returns the Pijul runes by id, and the jj copies dropped.
fn compare_tree(
    label: &str,
    jj_files: &BTreeMap<String, Vec<u8>>,
    recorded: &BTreeMap<String, Vec<u8>>,
    epoch: i16,
    reids: &[(String, String)],
    report: &mut Report,
) -> (PijulRunes, Vec<Dropped>) {
    let new_ids: HashMap<&str, &str> = reids
        .iter()
        .map(|(o, n)| (n.as_str(), o.as_str()))
        .collect();
    let mut jj_runes: BTreeMap<String, Vec<(String, &Vec<u8>)>> = BTreeMap::new();
    let mut jj_other: BTreeMap<&String, &Vec<u8>> = BTreeMap::new();
    for (path, bytes) in jj_files {
        match rune_id(path, bytes) {
            Some(id) => jj_runes.entry(id).or_default().push((path.clone(), bytes)),
            None => {
                jj_other.insert(path, bytes);
            }
        }
    }
    let mut pijul_runes: BTreeMap<String, (String, Vec<u8>)> = BTreeMap::new();
    for (path, bytes) in recorded {
        match rune_id(path, bytes) {
            Some(id) => {
                if let Some((other, _)) =
                    pijul_runes.insert(id.clone(), (path.clone(), bytes.clone()))
                {
                    report.fail(format!("{label}{id} is at two paths: {other} and {path}"));
                }
                let parts: Vec<&str> = path.split('/').collect();
                let bucketed = parts.len() >= 3
                    && Bucket::parse(parts[1], epoch).is_some()
                    && id.split_once('-').map(|(p, _)| p) == Some(parts[0]);
                if !bucketed {
                    report.fail(format!(
                        "{label}{id} is not in a bucket of its project: {path}"
                    ));
                }
            }
            None => match jj_other.get(path) {
                Some(jj_bytes) if *jj_bytes == bytes => {}
                Some(_) => report.fail(format!("{label}{path} differs from jj")),
                None => report.fail(format!("{label}{path} is not in jj")),
            },
        }
    }
    for path in jj_other.keys() {
        if !recorded.contains_key(*path) {
            report.fail(format!("{label}{path} is missing"));
        }
    }
    let mut dropped = Vec::new();
    for (id, copies) in &jj_runes {
        let mut matched: BTreeSet<&str> = BTreeSet::new();
        let mut ids = vec![(id.as_str(), None)];
        for (old, new) in reids {
            if old == id {
                ids.push((new.as_str(), Some((old.as_str(), new.as_str()))));
            }
        }
        for (pid, reid) in ids {
            let Some((ppath, pbytes)) = pijul_runes.get(pid) else {
                if reid.is_none() {
                    report.fail(format!("{label}{id} is missing"));
                }
                continue;
            };
            match copies
                .iter()
                .find(|(jpath, jbytes)| same_text(pbytes, jpath, jbytes, reid))
            {
                Some((jpath, _)) => {
                    matched.insert(jpath.as_str());
                    // Same name, once the bucket is taken out of the path.
                    let mut parts: Vec<&str> = ppath.split('/').collect();
                    parts.remove(1);
                    let mut want: Vec<String> = jpath
                        .split('/')
                        .filter(|p| *p != "_archive")
                        .map(str::to_string)
                        .collect();
                    if let Some((old, new)) = reid {
                        let short =
                            |id: &str| id.split_once('-').map_or(id, |(_, s)| s).to_string();
                        let (os, ns) = (short(old), short(new));
                        for part in want.iter_mut().skip(1) {
                            if let Some(rest) = part.strip_prefix(&format!("{os}--")) {
                                *part = format!("{ns}--{rest}");
                            }
                        }
                    }
                    if parts != want {
                        report.fail(format!("{label}{pid} is at {ppath}, jj had {jpath}"));
                    }
                }
                None => report.fail(format!("{label}{pid} differs from every jj copy of {id}")),
            }
        }
        for (jpath, bytes) in copies {
            if !matched.contains(jpath.as_str()) {
                dropped.push((id.clone(), jpath.clone(), (*bytes).clone()));
            }
        }
    }
    for id in pijul_runes.keys() {
        if !jj_runes.contains_key(id) && !new_ids.contains_key(id.as_str()) {
            report.fail(format!("{label}{id} is not in jj"));
        }
    }
    (pijul_runes, dropped)
}

/// Each dropped copy's text must be one that Pijul recorded for its rune
/// (ignoring the `archived` flag): a copy is dropped only as a stale
/// duplicate of text the rune's history already holds, never as the one
/// place some text lives (rn-uf6 review H1).
fn check_dropped(
    engine: &Engine,
    dropped: &[Dropped],
    pijul_runes: &PijulRunes,
    report: &mut Report,
) -> Result<()> {
    let mut versions: HashMap<&str, Vec<Vec<u8>>> = HashMap::new();
    for (id, jpath, bytes) in dropped {
        let Some((ppath, _)) = pijul_runes.get(id) else {
            report.fail(format!(
                "{id}: the copy at {jpath} is dropped and no copy is kept"
            ));
            continue;
        };
        if !versions.contains_key(ppath.as_str()) {
            let texts = engine
                .file_versions(Path::new(ppath), usize::MAX)?
                .into_iter()
                .filter_map(|(_, text)| text)
                .map(|text| unarchive(text.as_bytes()).0)
                .collect();
            versions.insert(ppath.as_str(), texts);
        }
        if !versions[ppath.as_str()].iter().any(|v| v == bytes) {
            report.fail(format!(
                "{id}: the copy at {jpath} is dropped, and its text is in no change of {ppath}"
            ));
        }
    }
    Ok(())
}

/// A scratch directory beside the store.
fn sibling(engine: &Engine, what: &str) -> PathBuf {
    let name = engine
        .root()
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_default();
    engine.root().with_file_name(format!("{name}.{what}"))
}

/// Compare the tree at each of `points` (commit index, its change) with jj,
/// on a scratch replica at `dest` that applies the store's changes in
/// channel order.
#[allow(clippy::too_many_arguments)]
fn snapshots(
    jj: &JjStore,
    engine: &Engine,
    dest: &Path,
    history: &super::jj::History,
    points: &[(usize, ChangeHash)],
    epoch: i16,
    reids: &[(String, String)],
    report: &mut Report,
) -> Result<()> {
    if dest.exists() {
        std::fs::remove_dir_all(dest)?;
    }
    std::fs::create_dir_all(dest)?;
    let scratch = Engine::init_with_id(dest, &engine.store_id()?)?;
    let lock = scratch.lock_write()?;
    let order = engine.change_set()?;
    let mut next = 0;
    for (i, hash) in points {
        let Some(at) = order.iter().position(|h| h == hash) else {
            report.fail(format!("commit {}: its change is not in the store", i + 1));
            continue;
        };
        let batch: Vec<ChangeHash> = order[next.min(at + 1)..=at].to_vec();
        for h in &batch {
            scratch.receive_change(*h, &engine.change_bytes(*h)?)?;
        }
        scratch.apply_received(&lock, &batch)?;
        next = at + 1;
        let mut jj_files = BTreeMap::new();
        for (path, blob) in jj.tree_at(&history.main[*i].id)? {
            if !is_junk(&path) {
                let bytes = jj.read(&path, &blob)?;
                jj_files.insert(path, bytes);
            }
        }
        let label = format!("at commit {}: ", i + 1);
        compare_tree(
            &label,
            &jj_files,
            &scratch.checkout()?,
            epoch,
            reids,
            report,
        );
        report.samples += 1;
        report.sampled_texts += jj_files.len();
    }
    Ok(())
}

/// Per rune id: jj commits that touched it since it last appeared, and
/// whether it was ever at two paths at once.
fn jj_history_counts(
    jj: &JjStore,
    commits: &[super::CommitIn],
) -> Result<HashMap<String, (usize, bool)>> {
    let mut path_id: HashMap<String, String> = HashMap::new();
    let mut paths_of: HashMap<String, BTreeSet<String>> = HashMap::new();
    let mut out: HashMap<String, (usize, bool)> = HashMap::new();
    for commit in commits {
        let mut touched: BTreeSet<String> = BTreeSet::new();
        for change in &commit.changes {
            if let Some(old) = path_id.remove(&change.path) {
                touched.insert(old.clone());
                if let Some(set) = paths_of.get_mut(&old) {
                    set.remove(&change.path);
                }
            }
            if let Some(blob) = &change.after {
                if !change.path.ends_with(".md") {
                    continue;
                }
                let bytes = jj.read(&change.path, blob)?;
                if let Some(id) = rune_id(&change.path, &bytes) {
                    touched.insert(id.clone());
                    path_id.insert(change.path.clone(), id.clone());
                    paths_of.entry(id).or_default().insert(change.path.clone());
                }
            }
        }
        for id in touched {
            let present = paths_of.get(&id).map_or(0, BTreeSet::len);
            let entry = out.entry(id).or_insert((0, false));
            if present == 0 {
                *entry = (0, entry.1);
            } else {
                entry.0 += 1;
                entry.1 |= present > 1;
            }
        }
    }
    Ok(out)
}

/// Clone the store through the exchange protocol and compare.
fn check_clone(
    engine: &Engine,
    recorded: &BTreeMap<String, Vec<u8>>,
    report: &mut Report,
) -> Result<()> {
    let dest = sibling(engine, "verify-clone");
    if dest.exists() {
        std::fs::remove_dir_all(&dest)?;
    }
    let result = (|| -> Result<()> {
        let mut server = Server::new(engine.root(), false);
        exchange::clone(&dest, &mut server, "migrated")?;
        let copy = Engine::open(&dest)?;
        if copy.checkout()? != *recorded {
            report.fail("a clone's tree differs".into());
        }
        if copy.change_set()? != engine.change_set()? {
            report.fail("a clone's changes differ".into());
        }
        Ok(())
    })();
    let _ = std::fs::remove_dir_all(&dest);
    result.map_err(|e| Error::new(format!("clone check: {e}")))
}

#[cfg(test)]
mod tests {
    use super::{check_dropped, Report};
    use crate::engine::{Author, ChangeMeta, Engine, StoreId};
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    /// rn-uf6 review H1: a dropped copy passes only if its text is one the
    /// kept rune recorded at some change.
    #[test]
    fn dropped_copy_text_must_be_recorded() {
        let mut bytes = [0u8; 8];
        crate::engine::os_random(&mut bytes).unwrap();
        let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        let root = std::env::temp_dir().join(format!("runes-verify-dropped-{hex}"));
        std::fs::create_dir_all(&root).unwrap();
        let engine = Engine::init_with_id(&root, &StoreId::new([7; 32], 2026)).unwrap();
        let lock = engine.lock_write().unwrap();
        let path = "rn/031/abc--a.md";
        crate::layout::prepare(&engine, &lock, std::path::Path::new(path)).unwrap();
        let meta = ChangeMeta {
            message: "edit".into(),
            authors: vec![Author::new("Ann", "ann@example.com")],
            batch: None,
            timestamp: None,
        };
        for (i, text) in ["v1\n", "v2\n"].iter().enumerate() {
            std::fs::write(root.join(path), text).unwrap();
            engine
                .record_dated(
                    &lock,
                    &[PathBuf::from(path)],
                    &meta,
                    1_772_359_200 + i as i64,
                )
                .unwrap();
        }
        drop(lock);
        let kept: BTreeMap<String, (String, Vec<u8>)> =
            [("rn-abc".into(), (path.into(), b"v2\n".to_vec()))].into();
        let dropped = |text: &[u8]| vec![("rn-abc".into(), "rn/abc--b.md".into(), text.to_vec())];

        let mut report = Report::default();
        check_dropped(&engine, &dropped(b"v1\n"), &kept, &mut report).unwrap();
        assert!(report.failures.is_empty(), "{:?}", report.failures);

        let mut report = Report::default();
        check_dropped(&engine, &dropped(b"never recorded\n"), &kept, &mut report).unwrap();
        assert_eq!(report.failures.len(), 1, "{:?}", report.failures);
        assert!(report.failures[0].contains("in no change"));
        let _ = std::fs::remove_dir_all(&root);
    }
}
