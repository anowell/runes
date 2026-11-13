//! The replay plan: what each jj commit becomes in the Pijul store.
//!
//! Pure: it reads jj file contents (to learn each rune's frontmatter id)
//! through [`Blobs`] and writes nothing. Rules:
//!
//! - **Runes** are `.md` files at `<project>/<id>--<slug>.md`, in a milestone
//!   container `<project>/<id>--<slug>/` (its `_milestone.md` and children),
//!   or under the pre-bucket `<project>/_archive/` (same shapes). A rune is
//!   known by the id in its frontmatter (`<kind> "<id>" {`), or its file name
//!   when the frontmatter has none. In Pijul it lives at
//!   `<project>/<bucket>/<name>` (a container's files under
//!   `<project>/<bucket>/<container>/`).
//! - **Buckets** follow rn-6at in commit order: a rune (or container) is
//!   placed when first seen, in the project's latest bucket until that holds
//!   [`crate::layout::BUCKET_CAPACITY`], else in a new bucket named for that commit's UTC
//!   date. It never changes bucket afterwards.
//! - **Archive**: a rune under `_archive/` is written with `archived #true`
//!   in its frontmatter (the flag replaces the directory, rn-6at); leaving
//!   `_archive/` removes the line.
//! - **Moves**: a path deleted and a path added in one commit that hold the
//!   same id are one rune moved (a native Pijul move). A path edited in
//!   place stays the same rune, even when its frontmatter id changes.
//! - **Duplicate ids** (one id at two paths at once): the copies are one
//!   rune left at two paths (a stale copy, the usual result of a rename that
//!   did not delete the old file) unless their kinds differ or both copies
//!   are edited after the second appeared, or only the older copy is and
//!   the newer one's text differs (it would be lost); then they are distinct runes and
//!   the later one gets a new id (allocated like `runes new`), with its own
//!   references rewritten. Of a stale pair, the copy edited later is the
//!   rune (else the newer path); the other is dropped.
//! - **Other files** keep their paths and bytes; `.DS_Store` files are
//!   dropped.
//! - **Paths a store may not hold** (the allow-rule of rn-esd, e.g. a
//!   non-ASCII slug or a stray `notes.txt`) are listed by
//!   [`Plan::refused_paths`]; the migration stops on any, naming them, so
//!   they are renamed or removed in jj first.

use super::refs;
use super::{Blobs, Change, CommitIn};
use crate::layout::{next_bucket, Bucket};
use crate::{Error, Result};
use jiff::civil::Date;
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// What a written file's bytes are, from a jj blob.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Content {
    /// The jj path and blob id the bytes come from.
    pub path: String,
    pub blob: String,
    /// Add `archived #true` to the frontmatter.
    pub archived: bool,
    /// Ids rewritten (old, new), for runes given a new id.
    pub reids: Vec<(String, String)>,
}

/// One filesystem step in the Pijul store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    Delete(String),
    Move { from: String, to: String },
    Write { path: String, content: Content },
}

/// The ops of one jj commit (or of the working copy).
#[derive(Clone, Debug, Default)]
pub struct Step {
    pub ops: Vec<Op>,
}

/// How a duplicate id was classified.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DuplicateClass {
    /// One rune at two paths; `dropped` is the jj path not carried over.
    StaleCopy,
    /// Two runes; the later one was given `new_id`.
    Distinct { new_id: String },
}

#[derive(Clone, Debug)]
pub struct Duplicate {
    pub id: String,
    /// Index of the main-line commit where the second path appeared.
    pub commit: usize,
    pub class: DuplicateClass,
}

/// The whole plan.
#[derive(Debug, Default)]
pub struct Plan {
    pub epoch_year: i16,
    pub steps: Vec<Step>,
    pub duplicates: Vec<Duplicate>,
    /// Files never carried over (`.DS_Store`), by path.
    pub junk: BTreeSet<String>,
    /// Paths treated as other files (not runes), ever.
    pub other_files: BTreeSet<String>,
    pub moves: usize,
    /// Moves turned into an edit of the file a rune left at the same path
    /// in the same commit (see `advance`).
    pub reused_paths: usize,
    /// Buckets per project: (project, bucket name, entries placed).
    pub buckets: Vec<(String, String, usize)>,
    /// Ids given to distinct runes: (old id, new id).
    pub reids: Vec<(String, String)>,
    /// The planner's state after the last commit, for the working copy.
    pub(super) state: Option<Planner>,
}

impl Plan {
    /// Runes (unique ids) in the final tree.
    pub fn runes(&self) -> usize {
        self.state
            .as_ref()
            .map_or(0, |s| s.keys.iter().filter(|k| !k.paths.is_empty()).count())
    }

    /// Paths the replay would create (written or moved to, in any step,
    /// with their directories) that a rune store may not hold
    /// ([`crate::engine::store_paths::allowed`]). Any one makes the store
    /// refuse a clone, and a push that sends the change creating it, so the
    /// migration stops before building. Paths later deleted count too: a
    /// push sends history in batches, each checked on its own.
    pub fn refused_paths<'s>(&'s self, extra: impl IntoIterator<Item = &'s Step>) -> Vec<String> {
        let mut out = BTreeSet::new();
        for step in self.steps.iter().chain(extra) {
            for op in &step.ops {
                let path = match op {
                    Op::Write { path, .. } | Op::Move { to: path, .. } => path,
                    Op::Delete(_) => continue,
                };
                let mut prefix = String::new();
                for part in path.split('/') {
                    if !prefix.is_empty() {
                        prefix.push('/');
                    }
                    prefix.push_str(part);
                    if !crate::engine::store_paths::allowed(&prefix, self.epoch_year) {
                        out.insert(prefix);
                        break;
                    }
                }
            }
        }
        out.into_iter().collect()
    }

    /// jj paths in the final tree that are stale copies (dropped).
    pub fn stale_paths(&self) -> Vec<String> {
        let Some(s) = &self.state else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for key in &s.keys {
            if key.paths.len() > 1 {
                let live = s.choose(key);
                out.extend(
                    key.paths
                        .iter()
                        .filter(|p| Some(*p) != live.as_ref())
                        .cloned(),
                );
            }
        }
        out.sort();
        out
    }
}

/// Where a jj path sits, by its shape.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Shape {
    Rune {
        project: String,
        archived: bool,
        container: Option<String>,
        file: String,
    },
    Junk,
    Other,
}

fn shape(path: &str) -> Shape {
    let parts: Vec<&str> = path.split('/').collect();
    if parts.last() == Some(&".DS_Store") {
        return Shape::Junk;
    }
    if parts.len() < 2 || parts[0].starts_with('.') || parts[0].starts_with('_') {
        return Shape::Other;
    }
    let mut rest = &parts[1..];
    let archived = rest.first() == Some(&"_archive");
    if archived {
        rest = &rest[1..];
    }
    let named = |s: &str| s.contains("--") && !s.starts_with('.') && !s.starts_with('-');
    let rune_file = |s: &str| named(s) && s.ends_with(".md");
    let project = parts[0].to_string();
    match rest {
        [file] if rune_file(file) => Shape::Rune {
            project,
            archived,
            container: None,
            file: file.to_string(),
        },
        [dir, file]
            if named(dir) && (*file == crate::layout::MILESTONE_FILE || rune_file(file)) =>
        {
            Shape::Rune {
                project,
                archived,
                container: Some(dir.to_string()),
                file: file.to_string(),
            }
        }
        _ => Shape::Other,
    }
}

/// The jj directory a container path's files sit in (with `_archive/`).
fn container_dir(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(dir, _)| dir)
}

/// `<kind> "<id>"` from the first frontmatter line.
pub fn header(bytes: &[u8]) -> Option<(String, String)> {
    let text = std::str::from_utf8(bytes.get(..bytes.len().min(4096))?)
        .ok()
        .or_else(|| {
            // A multi-byte character cut at 4096: retry on the valid prefix.
            let cut = &bytes[..bytes.len().min(4096)];
            let valid = std::str::from_utf8(cut).err()?.valid_up_to();
            std::str::from_utf8(&cut[..valid]).ok()
        })?;
    let mut lines = text.lines();
    if lines.next()?.trim_end() != "---" {
        return None;
    }
    let line = lines.next()?.trim();
    let (kind, rest) = line.split_once(' ')?;
    let rest = rest.trim_start().strip_prefix('"')?;
    let (id, _) = rest.split_once('"')?;
    if kind.is_empty()
        || id.is_empty()
        || !kind
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return None;
    }
    Some((kind.to_string(), id.to_string()))
}

/// The `<short>` of a file or directory name `<short>--<slug>[.md]`.
fn short_of(name: &str) -> Option<&str> {
    name.split_once("--").map(|(s, _)| s)
}

/// `name` with its `<old short>--` prefix replaced by `<new short>--`.
fn rename_short(name: &str, old_id: &str, new_id: &str) -> String {
    let old = old_id.split_once('-').map_or(old_id, |(_, s)| s);
    let new = new_id.split_once('-').map_or(new_id, |(_, s)| s);
    match name.strip_prefix(&format!("{old}--")) {
        Some(rest) => format!("{new}--{rest}"),
        None => name.to_string(),
    }
}

type KeyId = usize;

/// One rune as the planner tracks it.
#[derive(Clone, Debug)]
pub(super) struct Key {
    /// The id it has in Pijul.
    id: String,
    /// The id in its jj frontmatter.
    orig: String,
    kind: String,
    /// jj paths holding it now.
    paths: BTreeSet<String>,
    /// The copy that is the rune while it is at several paths.
    live: Option<String>,
    /// What Pijul holds for it now: path and content.
    pijul: Option<(String, Content)>,
}

#[derive(Clone, Debug)]
struct PathState {
    blob: String,
    key: Option<KeyId>,
    last_mod: usize,
}

/// Per path, the commits that add, edit or delete it (for "edited after").
#[derive(Default)]
struct Events {
    by_path: HashMap<String, Vec<(usize, char)>>,
}

impl Events {
    fn build(commits: &[CommitIn]) -> Self {
        let mut present: BTreeSet<&str> = BTreeSet::new();
        let mut by_path: HashMap<String, Vec<(usize, char)>> = HashMap::new();
        for (i, c) in commits.iter().enumerate() {
            for ch in &c.changes {
                let kind = match (&ch.after, present.contains(ch.path.as_str())) {
                    (None, _) => 'd',
                    (Some(_), true) => 'm',
                    (Some(_), false) => 'a',
                };
                if ch.after.is_some() {
                    present.insert(&ch.path);
                } else {
                    present.remove(ch.path.as_str());
                }
                by_path.entry(ch.path.clone()).or_default().push((i, kind));
            }
        }
        Self { by_path }
    }

    /// Whether `path` is edited after commit `at`, before it is next deleted.
    fn edited_after(&self, path: &str, at: usize) -> bool {
        let Some(events) = self.by_path.get(path) else {
            return false;
        };
        for (i, kind) in events {
            if *i <= at {
                continue;
            }
            match kind {
                'm' => return true,
                'd' => return false,
                _ => {}
            }
        }
        false
    }
}

/// The planner's state between commits.
#[derive(Default)]
pub(super) struct Planner {
    epoch_year: i16,
    jj: BTreeMap<String, PathState>,
    keys: Vec<Key>,
    /// Bucket of each placed entry (rune or container id).
    placed: HashMap<String, (String, Bucket)>,
    /// Per project: latest bucket and how many entries it holds.
    latest: HashMap<String, (Bucket, usize)>,
    bucket_counts: BTreeMap<(String, Bucket), usize>,
    /// Every id ever seen (for allocating new ones).
    seen_ids: BTreeSet<String>,
}

impl std::fmt::Debug for Planner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Planner({} paths, {} keys)",
            self.jj.len(),
            self.keys.len()
        )
    }
}

/// Allocates new ids for distinct runes (the `runes new` allocator by
/// default; tests make it deterministic).
pub type Allocator<'a> = &'a mut dyn FnMut(&str, &dyn Fn(&str) -> bool) -> Result<String>;

/// The `runes new` allocator: a random short id of the project's length.
pub fn random_allocator(project: &str, taken: &dyn Fn(&str) -> bool) -> Result<String> {
    let len = crate::model::id_len(0);
    let short = crate::model::next_short_id(len, &mut |s| Ok(taken(&format!("{project}-{s}"))))?;
    Ok(format!("{project}-{short}"))
}

/// Plan the replay of `commits` (oldest first).
pub fn plan(commits: &[CommitIn], blobs: &dyn Blobs, alloc: Allocator) -> Result<Plan> {
    // The earliest commit's year, wherever it sits in the order, so no
    // commit dates a bucket before the epoch (review L1).
    let epoch_year = commits
        .iter()
        .map(|c| utc_date(c.secs).year())
        .min()
        .unwrap_or_else(|| crate::layout::today_utc().year());
    let events = Events::build(commits);
    let mut planner = Planner {
        epoch_year,
        ..Planner::default()
    };
    let mut plan = Plan {
        epoch_year,
        ..Plan::default()
    };
    for (i, commit) in commits.iter().enumerate() {
        let step = planner.advance(
            i,
            commit.secs,
            &commit.changes,
            blobs,
            &events,
            alloc,
            &mut plan,
        )?;
        plan.steps.push(step);
    }
    plan.buckets = planner
        .bucket_counts
        .iter()
        .map(|((p, b), n)| (p.clone(), b.name(epoch_year), *n))
        .collect();
    plan.state = Some(planner);
    Ok(plan)
}

/// The ops that lay the working copy's differences from the last commit
/// over the replayed store (left unrecorded). `changes` are relative to the
/// last commit's tree; `secs` dates any new bucket.
pub fn working_copy(
    plan: &mut Plan,
    changes: &[Change],
    secs: i64,
    blobs: &dyn Blobs,
    alloc: Allocator,
) -> Result<Step> {
    let mut planner = plan
        .state
        .take()
        .ok_or_else(|| Error::new("plan has no state"))?;
    let at = plan.steps.len();
    let events = Events::default();
    let mut scratch = Plan::default();
    let step = planner.advance(at, secs, changes, blobs, &events, alloc, &mut scratch)?;
    plan.duplicates.extend(scratch.duplicates);
    plan.reids.extend(scratch.reids);
    plan.moves += scratch.moves;
    plan.reused_paths += scratch.reused_paths;
    plan.junk.extend(scratch.junk);
    plan.state = Some(planner);
    Ok(step)
}

fn utc_date(secs: i64) -> Date {
    jiff::Timestamp::from_second(secs)
        .unwrap_or(jiff::Timestamp::UNIX_EPOCH)
        .to_zoned(jiff::tz::TimeZone::UTC)
        .date()
}

impl Planner {
    fn key_of_path(&self, path: &str) -> Option<KeyId> {
        self.jj.get(path).and_then(|s| s.key)
    }

    /// The jj path that is the rune now.
    fn choose(&self, key: &Key) -> Option<String> {
        if key.paths.len() == 1 {
            return key.paths.iter().next().cloned();
        }
        if let Some(live) = &key.live {
            if key.paths.contains(live) {
                return Some(live.clone());
            }
        }
        key.paths
            .iter()
            .max_by_key(|p| (self.jj.get(*p).map_or(0, |s| s.last_mod), (*p).clone()))
            .cloned()
    }

    /// The bucket of entry `entry` of `project`, placing it now if new.
    fn bucket(&mut self, project: &str, entry: &str, secs: i64) -> Bucket {
        if let Some((_, b)) = self.placed.get(entry) {
            return *b;
        }
        let latest = self.latest.get(project).copied();
        let bucket = next_bucket(latest, utc_date(secs));
        let count = match latest {
            Some((b, n)) if b == bucket => n + 1,
            _ => 1,
        };
        self.latest.insert(project.to_string(), (bucket, count));
        *self
            .bucket_counts
            .entry((project.to_string(), bucket))
            .or_default() += 1;
        self.placed
            .insert(entry.to_string(), (project.to_string(), bucket));
        bucket
    }

    /// Where key `k` is in Pijul now, from its chosen jj path.
    fn desired(&mut self, k: KeyId, secs: i64) -> Option<(String, Content)> {
        let path = self.choose(&self.keys[k])?;
        let blob = self.jj.get(&path)?.blob.clone();
        let Shape::Rune {
            project,
            archived,
            container,
            file,
        } = shape(&path)
        else {
            return None;
        };
        let key = self.keys[k].clone();
        let mut reids = Vec::new();
        if key.id != key.orig {
            reids.push((key.orig.clone(), key.id.clone()));
        }
        let out = match container {
            None => {
                let bucket = self.bucket(&project, &key.id, secs);
                let name = rename_short(&file, &key.orig, &key.id);
                format!("{project}/{}/{name}", bucket.name(self.epoch_year))
            }
            Some(dir) => {
                // The container is placed by its milestone's id (its
                // directory name's when the milestone file is missing).
                let milestone =
                    format!("{}/{}", container_dir(&path), crate::layout::MILESTONE_FILE);
                let (entry, orig) = match self.key_of_path(&milestone) {
                    Some(m) => (self.keys[m].id.clone(), self.keys[m].orig.clone()),
                    None => {
                        let id = format!("{project}-{}", short_of(&dir).unwrap_or(&dir));
                        (id.clone(), id)
                    }
                };
                if entry != orig && !reids.iter().any(|(o, _)| *o == orig) {
                    reids.push((orig.clone(), entry.clone()));
                }
                let bucket = self.bucket(&project, &entry, secs);
                let dir_name = rename_short(&dir, &orig, &entry);
                let name = if file == crate::layout::MILESTONE_FILE {
                    file
                } else {
                    rename_short(&file, &key.orig, &key.id)
                };
                format!(
                    "{project}/{}/{dir_name}/{name}",
                    bucket.name(self.epoch_year)
                )
            }
        };
        Some((
            out,
            Content {
                path,
                blob,
                archived,
                reids,
            },
        ))
    }

    fn new_key(&mut self, id: &str, orig: &str, kind: &str) -> KeyId {
        self.keys.push(Key {
            id: id.to_string(),
            orig: orig.to_string(),
            kind: kind.to_string(),
            paths: BTreeSet::new(),
            live: None,
            pijul: None,
        });
        self.keys.len() - 1
    }

    /// Live keys whose jj frontmatter id is `orig`.
    fn keys_with(&self, orig: &str) -> Vec<KeyId> {
        (0..self.keys.len())
            .filter(|k| self.keys[*k].orig == orig && !self.keys[*k].paths.is_empty())
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    fn advance(
        &mut self,
        at: usize,
        secs: i64,
        changes: &[Change],
        blobs: &dyn Blobs,
        events: &Events,
        alloc: Allocator,
        plan: &mut Plan,
    ) -> Result<Step> {
        let mut touched: BTreeSet<KeyId> = BTreeSet::new();
        let mut others: Vec<(String, Option<String>)> = Vec::new();
        // Header of each added or edited rune file.
        let mut headers: BTreeMap<&str, (String, String)> = BTreeMap::new();
        for ch in changes {
            match shape(&ch.path) {
                Shape::Junk => {
                    plan.junk.insert(ch.path.clone());
                }
                Shape::Other => {
                    plan.other_files.insert(ch.path.clone());
                    others.push((ch.path.clone(), ch.after.clone()));
                }
                Shape::Rune { .. } => {
                    if let Some(blob) = &ch.after {
                        let bytes = blobs.read(&ch.path, blob)?;
                        let head = header(&bytes)
                            .or_else(|| {
                                let id = crate::layout::path_id(std::path::Path::new(&ch.path))?;
                                Some((String::new(), id))
                            })
                            .ok_or_else(|| Error::new(format!("no id for {}", ch.path)))?;
                        self.seen_ids.insert(head.1.clone());
                        headers.insert(&ch.path, head);
                    }
                }
            }
        }
        // Removals first. A path edited in place keeps its rune even if its
        // frontmatter id changes (an id typo fixed a commit later).
        let mut released: Vec<(KeyId, String)> = Vec::new();
        for ch in changes {
            if ch.after.is_some() || !matches!(shape(&ch.path), Shape::Rune { .. }) {
                continue;
            }
            let Some(k) = self.key_of_path(&ch.path) else {
                continue;
            };
            self.keys[k].paths.remove(&ch.path);
            self.jj.remove(&ch.path);
            released.push((k, ch.path.clone()));
            touched.insert(k);
        }
        // Additions and edits.
        for ch in changes {
            let Some((kind, id)) = headers.get(ch.path.as_str()).cloned() else {
                continue;
            };
            let blob = ch.after.clone().unwrap_or_default();
            if let Some(k) = self.key_of_path(&ch.path) {
                // An edit in place.
                self.jj.insert(
                    ch.path.clone(),
                    PathState {
                        blob,
                        key: Some(k),
                        last_mod: at,
                    },
                );
                touched.insert(k);
                continue;
            }
            // A path new to this key space: a move, a copy, or a new rune.
            let from_release = released
                .iter()
                .position(|(k, _)| self.keys[*k].orig == id && self.keys[*k].kind == kind);
            let k = if let Some(pos) = from_release {
                let (k, _) = released.remove(pos);
                if self.keys[k].pijul.is_some() {
                    plan.moves += 1;
                }
                k
            } else if let Some(&existing) = self
                .keys_with(&id)
                .iter()
                .find(|k| self.keys[**k].kind == kind)
                .or(self.keys_with(&id).first())
            {
                let others_edited = self.keys[existing]
                    .paths
                    .iter()
                    .any(|p| events.edited_after(p, at));
                let this_edited = events.edited_after(&ch.path, at);
                // Only the older copy goes on: this copy's text would be
                // dropped, so it is a rune of its own unless Pijul already
                // holds that text (rn-uf6 review H1).
                let text_lost = others_edited
                    && !this_edited
                    && self.keys[existing]
                        .pijul
                        .as_ref()
                        .is_none_or(|(_, held)| held.blob != blob);
                let distinct =
                    self.keys[existing].kind != kind || (others_edited && this_edited) || text_lost;
                if distinct {
                    let project = id
                        .split_once('-')
                        .map_or(id.as_str(), |(p, _)| p)
                        .to_string();
                    let seen = self.seen_ids.clone();
                    let used: BTreeSet<String> = self.keys.iter().map(|k| k.id.clone()).collect();
                    let new_id =
                        alloc(&project, &|cand| seen.contains(cand) || used.contains(cand))?;
                    self.seen_ids.insert(new_id.clone());
                    plan.duplicates.push(Duplicate {
                        id: id.clone(),
                        commit: at,
                        class: DuplicateClass::Distinct {
                            new_id: new_id.clone(),
                        },
                    });
                    plan.reids.push((id.clone(), new_id.clone()));
                    self.new_key(&new_id, &id, &kind)
                } else {
                    plan.duplicates.push(Duplicate {
                        id: id.clone(),
                        commit: at,
                        class: DuplicateClass::StaleCopy,
                    });
                    let live = if this_edited || !others_edited {
                        Some(ch.path.clone())
                    } else {
                        self.keys[existing]
                            .paths
                            .iter()
                            .find(|p| events.edited_after(p, at))
                            .cloned()
                    };
                    self.keys[existing].live = live;
                    existing
                }
            } else if let Some(dead) = (0..self.keys.len()).find(|k| {
                self.keys[*k].orig == id
                    && self.keys[*k].kind == kind
                    && self.keys[*k].paths.is_empty()
            }) {
                dead
            } else {
                self.new_key(&id, &id, &kind)
            };
            self.keys[k].paths.insert(ch.path.clone());
            self.jj.insert(
                ch.path.clone(),
                PathState {
                    blob,
                    key: Some(k),
                    last_mod: at,
                },
            );
            touched.insert(k);
        }
        // A milestone that changed moves (or renames) its container's files.
        let dirs: BTreeSet<String> = changes
            .iter()
            .filter(|c| {
                c.path
                    .ends_with(&format!("/{}", crate::layout::MILESTONE_FILE))
            })
            .map(|c| container_dir(&c.path).to_string())
            .collect();
        for dir in &dirs {
            let prefix = format!("{dir}/");
            for (path, state) in self.jj.range(prefix.clone()..) {
                if !path.starts_with(&prefix) {
                    break;
                }
                if let Some(k) = state.key {
                    touched.insert(k);
                }
            }
        }
        // Compare what Pijul holds with what it should hold.
        let mut step = Step::default();
        let mut deletes = Vec::new();
        let mut moves = Vec::new();
        let mut writes = Vec::new();
        let mut claimed: BTreeMap<String, KeyId> = BTreeMap::new();
        for &k in &touched {
            let want = self.desired(k, secs);
            let have = self.keys[k].pijul.clone();
            if let Some((path, _)) = &want {
                if let Some(other) = claimed.insert(path.clone(), k) {
                    return Err(Error::new(format!(
                        "{path} would hold both {} and {}",
                        self.keys[other].id, self.keys[k].id
                    )));
                }
            }
            match (have, &want) {
                (None, None) => {}
                (Some((path, _)), None) => deletes.push(path),
                (None, Some((path, content))) => writes.push(Op::Write {
                    path: path.clone(),
                    content: content.clone(),
                }),
                (Some((old, old_content)), Some((path, content))) => {
                    if old != *path {
                        moves.push((old, path.clone(), content.clone()));
                    }
                    if old_content.blob != content.blob
                        || old_content.archived != content.archived
                        || old_content.reids != content.reids
                    {
                        writes.push(Op::Write {
                            path: path.clone(),
                            content: content.clone(),
                        });
                    }
                }
            }
            self.keys[k].pijul = want;
        }
        for (path, after) in others {
            match after {
                Some(blob) => {
                    self.jj.insert(
                        path.clone(),
                        PathState {
                            blob: blob.clone(),
                            key: None,
                            last_mod: at,
                        },
                    );
                    writes.push(Op::Write {
                        path: path.clone(),
                        content: Content {
                            path,
                            blob,
                            archived: false,
                            reids: Vec::new(),
                        },
                    });
                }
                None => {
                    self.jj.remove(&path);
                    deletes.push(path);
                }
            }
        }
        // A move onto a path another rune leaves in the same commit would
        // give Pijul two files of one name: the file there is reused (edited)
        // and the moving one deleted instead.
        let mut kept_moves = Vec::new();
        for (from, to, content) in moves {
            if let Some(pos) = deletes.iter().position(|d| *d == to) {
                deletes.remove(pos);
                deletes.push(from);
                if !writes
                    .iter()
                    .any(|w| matches!(w, Op::Write { path, .. } if *path == to))
                {
                    writes.push(Op::Write { path: to, content });
                }
                plan.reused_paths += 1;
            } else {
                kept_moves.push((from, to));
            }
        }
        step.ops.extend(deletes.into_iter().map(Op::Delete));
        step.ops.extend(order_moves(kept_moves)?);
        step.ops.extend(writes);
        Ok(step)
    }
}

/// Moves in an order where no move lands on a path another move still has
/// to leave.
fn order_moves(mut moves: Vec<(String, String)>) -> Result<Vec<Op>> {
    let mut out = Vec::new();
    while !moves.is_empty() {
        let sources: BTreeSet<&String> = moves.iter().map(|(f, _)| f).collect();
        let Some(pos) = moves.iter().position(|(_, to)| !sources.contains(to)) else {
            return Err(Error::new("a cycle of moves in one commit"));
        };
        let (from, to) = moves.remove(pos);
        out.push(Op::Move { from, to });
    }
    Ok(out)
}

/// The bytes a [`Content`] stands for.
pub fn materialize(content: &Content, blobs: &dyn Blobs) -> Result<Vec<u8>> {
    let mut bytes = blobs.read(&content.path, &content.blob)?;
    for (from, to) in &content.reids {
        bytes = refs::rewrite(&bytes, from, to);
    }
    if content.archived {
        bytes = refs::set_archived(&bytes);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shapes() {
        let rune = |p: &str, a: bool, c: Option<&str>, f: &str| Shape::Rune {
            project: p.into(),
            archived: a,
            container: c.map(Into::into),
            file: f.into(),
        };
        assert_eq!(shape("rn/abc--x.md"), rune("rn", false, None, "abc--x.md"));
        assert_eq!(
            shape("rn/_archive/abc--x.md"),
            rune("rn", true, None, "abc--x.md")
        );
        assert_eq!(
            shape("rn/mab--r/_milestone.md"),
            rune("rn", false, Some("mab--r"), "_milestone.md")
        );
        assert_eq!(
            shape("rn/_archive/mab--r/xyz--c.md"),
            rune("rn", true, Some("mab--r"), "xyz--c.md")
        );
        assert_eq!(shape(".mailmap"), Shape::Other);
        assert_eq!(shape("how/.kinds/schema.kdl"), Shape::Other);
        assert_eq!(shape("rn/notes.md"), Shape::Other);
        assert_eq!(shape("rn/a/b/c--d.md"), Shape::Other);
        assert_eq!(shape("rn/.DS_Store"), Shape::Junk);
        assert_eq!(shape(".DS_Store"), Shape::Junk);
    }

    #[test]
    fn headers() {
        assert_eq!(
            header(b"---\ntask \"rn-abc\" {\n}\n---\n"),
            Some(("task".into(), "rn-abc".into()))
        );
        assert_eq!(header(b"# no frontmatter\n"), None);
        assert_eq!(header(b"---\n\"rn-abc\"\n"), None);
    }

    #[test]
    fn short_renames() {
        assert_eq!(
            rename_short("abc--x.md", "rn-abc", "rn-zzzzz"),
            "zzzzz--x.md"
        );
        assert_eq!(rename_short("abd--x.md", "rn-abc", "rn-zzzzz"), "abd--x.md");
    }
}
