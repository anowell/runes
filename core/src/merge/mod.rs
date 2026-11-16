//! Merge protocol v1 (rn-52k, rn-zzo; `docs/merge-protocol.md`).
//!
//! After changes from elsewhere are applied, [`resolve`] looks at the rune
//! files they touched and builds Runes' own resolutions: comment order and
//! frontmatter fields. Each is one change built by hand with a fixed header
//! (author `runes`, timestamp the latest input change, message
//! `runes: resolve <comments|fields> v1`, dependencies and `extra_known`
//! sorted by hash), built from the canonical replay of the file's history
//! (`replay`), so replicas holding the same changes build the same change
//! whatever order they applied them in. Prose conflicts are not resolved:
//! they are reported
//! with a prompt a person or agent can act on.
//!
//! [`rebuild`] recomputes any `runes`-authored change (root, project,
//! bucket, resolution) from the inputs it declares, so a peer or server can
//! accept an unsigned `runes` change only when it rebuilds to the same hash.
//!
//! Like the engine, this module names `pijul_core`: it reads the graph and
//! builds changes, which the engine's typed API does not expose.

mod authority;
mod build;
mod comments;
mod domain;
mod fields;
mod graph;
mod history;
mod incoming;
mod mailmap;
mod replay;
mod save;
#[doc(hidden)]
pub mod testing;

use crate::engine::raw::{self, RawChanges, RawChannel, RawTxn};
use crate::engine::{ChangeHash, Engine, StoreId, WriteLock};
use crate::{Error, Result};
use build::Outcome;
use graph::{b32, e, Item, View};
use history::{FileRef, History};
use pc::change::Atom;
use pc::changestore::ChangeStore;
use pc::pristine::Position;
use pc::{Hash, MutTxnTExt};
use pijul_core as pc;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

pub use authority::Superseded;
pub use comments::comments_heading;
pub(crate) use domain::standing as standing_domain;
pub use domain::MissingReference;
pub(crate) use incoming::after_apply_with_hashes;
pub(crate) use incoming::{abandon_apply, begin_apply, refuse_if_amended};
pub use incoming::{after_apply, apply_incoming, repair, settle_as_authority, Incoming};
pub use save::{save, Base, Edit, Saved, DRAFT_AUTHOR};

/// Whether two renderings of a file are the same text: equal, or equal but
/// for the labels of conflict-marker lines. Pijul labels a conflict's
/// markers by the changes it walks to, and two renderings of one recorded
/// state (on the channel, on a fork with changes undone, after another
/// apply order of the same changes) can name different changes. A label is
/// not content, so a working copy that differs from the recorded text only
/// there is not a draft (`docs/merge-protocol.md`, "Drafts").
pub fn same_rendering(a: &[u8], b: &[u8]) -> bool {
    if a == b {
        return true;
    }
    let mut x = a.split(|c| *c == b'\n');
    let mut y = b.split(|c| *c == b'\n');
    loop {
        match (x.next(), y.next()) {
            (None, None) => return true,
            (Some(l), Some(m)) if l == m || (is_marker(l) && is_marker(m) && l[..7] == m[..7]) => {}
            _ => return false,
        }
    }
}

/// Whether two texts that both hold conflict markers hold the same lines:
/// the same lines outside markers and the same number of each marker kind,
/// in any order. Two drawings of one conflicted state (sides in another
/// order) are; a person's edit that adds, removes or changes a line is
/// not. Used only for the state before an incoming batch, which Runes
/// draws on a fork with the batch undone (`docs/merge-protocol.md`,
/// "Drafts"). A person's edit that only reorders lines inside an
/// unresolved conflict is taken for that state and not kept (Decided).
pub fn same_conflicted_lines(a: &[u8], b: &[u8]) -> bool {
    let lines = |t: &[u8]| {
        let mut v: Vec<Vec<u8>> = t
            .split(|c| *c == b'\n')
            .map(|l| {
                if is_marker(l) {
                    l[..7].to_vec()
                } else {
                    l.to_vec()
                }
            })
            .collect();
        v.sort();
        v
    };
    !marker_blocks(a).is_empty() && !marker_blocks(b).is_empty() && lines(a) == lines(b)
}

fn is_marker(l: &[u8]) -> bool {
    l.len() >= 7 && (l[..7] == *b">>>>>>>" || l[..7] == *b"=======" || l[..7] == *b"<<<<<<<")
}

/// The conflict blocks of `text`: for each outermost `>>>>>>>` ...
/// `<<<<<<<` block, its marker lines (line index, line). A marker-like line
/// outside a block (a Markdown `=======` underline) is text.
fn marker_blocks(text: &[u8]) -> Vec<Vec<(usize, &[u8])>> {
    let mut blocks = Vec::new();
    let mut open: Vec<(usize, &[u8])> = Vec::new();
    let mut depth = 0usize;
    for (i, l) in text.split(|c| *c == b'\n').enumerate() {
        if !is_marker(l) {
            continue;
        }
        match &l[..7] {
            b">>>>>>>" => {
                depth += 1;
                open.push((i, l));
            }
            b"<<<<<<<" if depth > 0 => {
                depth -= 1;
                open.push((i, l));
                if depth == 0 {
                    blocks.push(std::mem::take(&mut open));
                }
            }
            b"=======" if depth > 0 => open.push((i, l)),
            _ => {}
        }
    }
    blocks
}

/// Each conflict block of `text` paired with the block of `rendering` it
/// is, in order, by the shape of its markers; `None` when one has no match
/// (markers the channel does not draw there now).
#[allow(clippy::type_complexity)]
fn match_blocks<'a>(
    text: &'a [u8],
    rendering: &'a [u8],
) -> Option<Vec<(Vec<(usize, &'a [u8])>, Vec<(usize, &'a [u8])>)>> {
    let shape = |b: &[(usize, &[u8])]| b.iter().map(|(_, l)| l[..7].to_vec()).collect::<Vec<_>>();
    let mut theirs = marker_blocks(rendering).into_iter();
    let mut out = Vec::new();
    for mine in marker_blocks(text) {
        let want = shape(&mine);
        let found = theirs.by_ref().find(|b| shape(b) == want)?;
        out.push((mine, found));
    }
    Some(out)
}

/// Whether `text` holds a conflict block that the channel does not draw in
/// the file now (`rendering`, or none for a file not recorded): recorded,
/// its marker lines would be lines of the rune. A partly resolved file
/// (some blocks removed, the rest as drawn) has none.
pub fn foreign_markers(text: &[u8], rendering: Option<&[u8]>) -> bool {
    !marker_blocks(text).is_empty() && match_blocks(text, rendering.unwrap_or_default()).is_none()
}

/// `text` with its conflict-marker lines' labels taken from `rendering`
/// (the file as the channel draws it now), block by block; `None` when a
/// block has no match or nothing changes.
///
/// Pijul's record reads a marker line of the working copy as a marker only
/// when it is the line Pijul draws there now; one carrying another
/// rendering's label is recorded as text. A file a command rewrites keeps
/// the labels it was read with, so before recording a text that holds
/// markers Runes gives them the channel's labels: a marker is never
/// recorded as a line of the rune (`cli/tests/divergence.rs`).
///
/// Recording an edited side can change the channel's side order. Align
/// unchanged sides before relabelling, or Pijul can record moved markers as text.
pub fn relabel_markers(text: &[u8], rendering: &[u8]) -> Option<Vec<u8>> {
    let pairs = match_blocks(text, rendering)?;
    let mine_lines: Vec<&[u8]> = text.split(|c| *c == b'\n').collect();
    let their_lines: Vec<&[u8]> = rendering.split(|c| *c == b'\n').collect();
    let mut new: BTreeMap<usize, (usize, Vec<&[u8]>)> = BTreeMap::new();
    for (mine, theirs) in &pairs {
        let (start, end) = (mine[0].0, mine[mine.len() - 1].0);
        let block: Vec<&[u8]> = match side_order(&mine_lines, mine, &their_lines, theirs) {
            Some((sides, order)) => {
                let mut b = Vec::new();
                for (k, j) in order.iter().enumerate() {
                    b.push(theirs[k].1);
                    b.extend_from_slice(sides[*j]);
                }
                b.push(theirs[theirs.len() - 1].1);
                b
            }
            None => {
                let at: BTreeMap<usize, &[u8]> = mine
                    .iter()
                    .zip(theirs)
                    .map(|((i, _), (_, r))| (*i, *r))
                    .collect();
                (start..=end)
                    .map(|i| at.get(&i).copied().unwrap_or(mine_lines[i]))
                    .collect()
            }
        };
        if block[..] != mine_lines[start..=end] {
            new.insert(start, (end, block));
        }
    }
    if new.is_empty() {
        return None;
    }
    let mut out: Vec<&[u8]> = Vec::with_capacity(mine_lines.len());
    let mut i = 0;
    while i < mine_lines.len() {
        match new.get(&i) {
            Some((end, block)) => {
                out.extend_from_slice(block);
                i = end + 1;
            }
            None => {
                out.push(mine_lines[i]);
                i += 1;
            }
        }
    }
    Some(out.join(&b'\n'))
}

// Unchanged sides identify their channel positions; edited sides fill the gaps.
#[allow(clippy::type_complexity)]
fn side_order<'a, 'b>(
    mine_lines: &'b [&'a [u8]],
    mine: &[(usize, &[u8])],
    their_lines: &[&[u8]],
    theirs: &[(usize, &[u8])],
) -> Option<(Vec<&'b [&'a [u8]]>, Vec<usize>)> {
    let simple = |b: &[(usize, &[u8])]| {
        b.len() >= 2 && b[1..b.len() - 1].iter().all(|(_, l)| l[..7] == *b"=======")
    };
    if !simple(mine) || !simple(theirs) || mine.len() != theirs.len() {
        return None;
    }
    let sides_of = |lines: &'b [&'a [u8]], b: &[(usize, &[u8])]| -> Vec<&'b [&'a [u8]]> {
        b.windows(2).map(|w| &lines[w[0].0 + 1..w[1].0]).collect()
    };
    let mine_sides = sides_of(mine_lines, mine);
    let their_sides: Vec<&[&[u8]]> = theirs
        .windows(2)
        .map(|w| &their_lines[w[0].0 + 1..w[1].0])
        .collect();
    let n = mine_sides.len();
    let mut order: Vec<Option<usize>> = vec![None; n];
    let mut used = vec![false; n];
    for j in 0..n {
        if mine_sides[j] == their_sides[j] {
            order[j] = Some(j);
            used[j] = true;
        }
    }
    for j in 0..n {
        if used[j] {
            continue;
        }
        if let Some(k) = (0..n).find(|k| order[*k].is_none() && mine_sides[j] == their_sides[*k]) {
            order[k] = Some(j);
            used[j] = true;
        }
    }
    let mut rest = (0..n).filter(|j| !used[*j]);
    let order = order
        .into_iter()
        .map(|o| o.or_else(|| rest.next()))
        .collect::<Option<Vec<usize>>>()?;
    Some((mine_sides, order))
}

/// The merge protocol this build implements. A rule change is a version
/// bump; a replica never overrides a resolution made by a newer version.
pub const PROTOCOL_VERSION: u32 = 1;

/// How many resolve passes one file may take before it is reported as not
/// settling (a field and a comment resolution need two).
const MAX_PASSES: usize = 6;

/// What a resolution settled.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ResolutionKind {
    Fields,
    Comments,
    /// `.mailmap` lines merged as a set (docs/merge-protocol.md, The mailmap).
    Mailmap,
    /// Built only by the authority ([`resolve_as_authority`]): prose,
    /// title, first comments, deletion conflicts.
    Authority,
}

/// A resolution change built and applied by [`resolve`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Resolution {
    pub path: PathBuf,
    pub kind: ResolutionKind,
    pub change: ChangeHash,
}

/// Where a conflict Runes did not resolve sits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Area {
    /// Frontmatter the field resolver could not settle (for example the
    /// root node line `task "rn-x" {` itself in a conflict).
    Frontmatter,
    /// Comments the order resolver could not settle (a comment edited or
    /// removed concurrently, or an order the graph contradicts).
    Comments,
    /// The rune's text: always escalated (rn-52k).
    Prose,
    /// A resolution made by a newer protocol version touches the file; this
    /// build leaves the file alone.
    NewerProtocol,
}

/// A conflict left for a person or an agent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Conflict {
    pub path: PathBuf,
    /// The rune id the path names, if it names one.
    pub id: Option<String>,
    pub area: Area,
    pub reason: String,
    /// What to do, with the sides, who wrote each and when.
    pub prompt: String,
}

/// What [`resolve`] did and found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Report {
    pub resolutions: Vec<Resolution>,
    pub conflicts: Vec<Conflict>,
    /// Files whose working copy held unrecorded edits: the resolution was
    /// recorded, the file on disk was left as it was (rn-ghj folds drafts).
    pub drafts_kept: Vec<PathBuf>,
    /// Rune ids held by more than one file, with the files (never re-IDed
    /// automatically, rn-4wp decision 3).
    pub duplicate_ids: Vec<(String, Vec<PathBuf>)>,
    /// Text an authority resolution removed: (file, resolution, what).
    pub superseded: Vec<(PathBuf, ChangeHash, Superseded)>,
    /// (rune id, dep target) where the target is deleted or not in the
    /// store: kept, reported (authority only).
    pub dangling: Vec<(String, String)>,
    pub missing_references: Vec<MissingReference>,
    /// Dependency edges that form a cycle, preserved for resolution.
    pub cycles: Vec<(String, String)>,
}

impl Report {
    pub fn is_quiet(&self) -> bool {
        self.resolutions.is_empty()
            && self.conflicts.is_empty()
            && self.drafts_kept.is_empty()
            && self.duplicate_ids.is_empty()
            && self.dangling.is_empty()
            && self.missing_references.is_empty()
            && self.cycles.is_empty()
    }
}

/// Resolve the rune files at `paths` (store-relative), after changes from
/// elsewhere were applied or after a local operation that can create
/// conflicts. Builds, saves and applies comment and field resolutions,
/// writes each resolved file to the working copy unless it holds an
/// unrecorded edit (then the draft stays and is reported), and reports what
/// is left: prose conflicts, files it would not touch, duplicate ids.
///
/// Untracked or deleted paths and files that are not runes are skipped, so
/// pass current tracked names: a rune renamed concurrently to two names can
/// be output under the other one by a later apply. Repeating it changes nothing: resolutions are a function of the changes
/// the store holds.
pub fn resolve(engine: &Engine, lock: &WriteLock, paths: &[PathBuf]) -> Result<Report> {
    resolve_with(engine, lock, paths, false)
}

/// Resolve fields, pure titles and comments as the designated authority.
/// Concurrent prose remains a reported conflict; superseded titles remain in history.
/// Only one replica of a store may build authority resolutions.
pub fn resolve_as_authority(
    engine: &Engine,
    lock: &WriteLock,
    paths: &[PathBuf],
) -> Result<Report> {
    resolve_with(engine, lock, paths, true)
}

fn resolve_with(
    engine: &Engine,
    _lock: &WriteLock,
    paths: &[PathBuf],
    authority: bool,
) -> Result<Report> {
    let mut report = Report::default();
    let paths: BTreeSet<PathBuf> = paths.iter().cloned().collect();
    let mut files = Vec::new();
    {
        let (txn, _) = engine.raw_txn()?;
        for path in &paths {
            if let Some(v0) = Engine::raw_file_vertex(&txn, &raw::raw_internal(path)?)? {
                files.push((path.clone(), v0));
            }
        }
    }
    let writes = resolve_vertices(engine, &files, &mut report, authority)?;
    if authority {
        let runes: Vec<PathBuf> = files.iter().map(|(p, _)| p.clone()).collect();
        let found = domain::check(engine, &runes)?;
        report.dangling = found.dangling;
        report.missing_references = found.missing_references;
        report.cycles = found.cycles;
    }
    for (path, before, after) in writes {
        let full = engine.root().join(&path);
        match std::fs::read(&full) {
            Ok(disk) if disk == before.as_bytes() => crate::write_atomic(&full, after)?,
            _ => report.drafts_kept.push(path),
        }
    }
    report.duplicate_ids = duplicate_ids(engine, paths.iter().map(PathBuf::as_path))?;
    Ok(report)
}

pub(crate) fn duplicate_ids<'a>(
    engine: &Engine,
    paths: impl Iterator<Item = &'a Path>,
) -> Result<Vec<(String, Vec<PathBuf>)>> {
    crate::profile::time("merge.duplicate-ids", || {
        let ids: BTreeSet<_> = paths.filter_map(crate::layout::path_id).collect();
        Ok(
            crate::layout::resolve_many(engine.root(), ids.iter().map(String::as_str))?
                .into_iter()
                .filter(|(_, paths)| paths.len() > 1)
                .collect(),
        )
    })
}

/// [`resolve`] for files named by their inode vertex (`path` names each in
/// the report): builds, saves and applies the resolutions on the channel
/// and reports what is left, without writing the working copy. Returns the
/// files whose recorded text changed, with their text before and after.
pub(crate) fn resolve_vertices(
    engine: &Engine,
    files: &[(PathBuf, Position<pc::ChangeId>)],
    report: &mut Report,
    authority: bool,
) -> Result<Vec<(PathBuf, String, String)>> {
    let mut writes: Vec<(PathBuf, String, String)> = Vec::new();
    let mut to_report: Vec<(PathBuf, Position<pc::ChangeId>, BTreeMap<Area, String>)> = Vec::new();
    {
        let (txn, channel) = engine.raw_txn()?;
        let view = View::new(engine.raw_changes(), &txn, &channel);
        let mut changed = false;
        for (path, v0) in files {
            if !raw::raw_is_alive(&txn, &channel, *v0)? {
                continue;
            }
            let before = view.text(*v0)?;
            let (built, stuck) = resolve_file(&view, path, *v0, report, authority)?;
            to_report.push((path.clone(), *v0, stuck));
            if !built.is_empty() {
                changed = true;
                writes.push((path.clone(), before, view.text(*v0)?));
            }
        }
        if changed {
            e!("commit", txn.commit())?;
        }
    }
    for (path, v0, stuck) in to_report {
        let id = crate::layout::path_id(&path);
        report
            .conflicts
            .extend(report_conflicts(engine, &path, id.as_deref(), v0, &stuck)?);
    }
    Ok(writes)
}

/// Save `built` to the change files and apply it to the view's channel.
fn apply(view: &View, built: &mut build::Built) -> Result<()> {
    let hash = e!(
        "save resolution",
        view.changes.save_change(&mut built.change, |_, _| Ok::<
            _,
            pc::changestore::filesystem::Error,
        >(()))
    )?;
    if hash != built.hash {
        return Err(Error::new(
            "a resolution's saved hash differs from its built hash",
        ));
    }
    e!(
        "apply resolution",
        view.txn
            .write()
            .apply_change_rec(view.changes, &mut *view.channel.write(), &hash)
    )?;
    Ok(())
}

fn newer_protocol(hist: &History) -> Option<u32> {
    hist.nodes
        .iter()
        .filter(|n| n.runes)
        .filter_map(|n| build::parse_message(&n.message))
        .map(|(_, v)| v)
        .filter(|v| *v > PROTOCOL_VERSION)
        .max()
}

/// One pass of the resolvers over a drawing of the file: the first
/// resolution they build (applied to `view`'s channel, and checked there
/// for fields), else why they stop.
enum Pass {
    Built(ResolutionKind, Hash),
    /// Built, not applied (`apply_built` false), with the block a field
    /// resolution must produce.
    Pending(ResolutionKind, Box<build::Built>, Option<String>),
    Stuck(BTreeMap<Area, String>),
}

/// Apply a pending resolution to `view`'s channel and check it there.
fn settle(view: &View, path: &Path, file: &FileRef, pending: Pass) -> Result<Pass> {
    match pending {
        Pass::Pending(kind, mut b, want) => {
            apply(view, &mut b)?;
            if let Some(want) = want {
                check_fields(view, file.v0, &want, path)?;
            }
            Ok(Pass::Built(kind, b.hash))
        }
        other => Ok(other),
    }
}

fn pass(
    view: &View,
    path: &Path,
    file: &FileRef,
    apply_built: bool,
    authority: bool,
) -> Result<Pass> {
    let hist = History::read(view, file)?;
    let items = view.items(file.v0)?;
    let mut stuck = BTreeMap::new();
    let done = |kind, b: Box<build::Built>, want: Option<String>| -> Result<Pass> {
        let pending = Pass::Pending(kind, b, want);
        if apply_built {
            settle(view, path, file, pending)
        } else {
            Ok(pending)
        }
    };
    if mailmap::is_mailmap(path) {
        if let Outcome::Built(b, _) = mailmap::build(view, file, &hist, &items)? {
            return done(ResolutionKind::Mailmap, b, None);
        }
        return Ok(Pass::Stuck(stuck));
    }
    match fields::build(view, file, &hist, &items)? {
        Outcome::Built(b, want) => return done(ResolutionKind::Fields, b, want),
        Outcome::Escalate(why) => {
            stuck.insert(Area::Frontmatter, why);
        }
        Outcome::Nothing => {}
    }
    match comments::build(view, file, &hist, &items)? {
        Outcome::Built(b, _) => return done(ResolutionKind::Comments, b, None),
        Outcome::Escalate(why) => {
            stuck.insert(Area::Comments, why);
        }
        Outcome::Nothing => {}
    }
    // The authority settles what the deterministic resolvers leave, apart
    // from a frontmatter they escalate.
    if authority
        && !stuck.contains_key(&Area::Frontmatter)
        && crate::layout::path_id(path).is_some()
    {
        match authority::build(view, file, &hist, &items)? {
            Outcome::Built(b, _) => return done(ResolutionKind::Authority, b, None),
            Outcome::Escalate(why) => {
                stuck.insert(Area::Prose, why);
            }
            Outcome::Nothing => {}
        }
    }
    Ok(Pass::Stuck(stuck))
}

/// [`pass`] on the canonical replay of the file's history (the changes
/// touching it and what they depend on, in [`replay::order`]), so what is
/// built depends on the set of changes alone. A resolution built is saved
/// and checked on the replay, then applied to `view`'s channel.
fn canonical_pass(
    view: &View,
    path: &Path,
    file: &FileRef,
    order: &[Hash],
    authority: bool,
) -> Result<Pass> {
    let scratch = replay::channel(view.changes, view.txn, replay::BUILD_CHANNEL, order)?;
    let out = {
        let canon = View::new(view.changes, view.txn, &scratch);
        pass(&canon, path, file, true, authority)
    };
    replay::drop(view.txn, replay::BUILD_CHANNEL, scratch)?;
    if let Ok(Pass::Built(_, h)) = &out {
        e!(
            "apply resolution",
            view.txn
                .write()
                .apply_change_rec(view.changes, &mut *view.channel.write(), h)
        )?;
    }
    out
}

fn resolve_file(
    view: &View,
    path: &Path,
    v0: Position<pc::ChangeId>,
    report: &mut Report,
    authority: bool,
) -> Result<(Vec<Hash>, BTreeMap<Area, String>)> {
    let file = FileRef::new(view, v0)?;
    let id = crate::layout::path_id(path);
    let mut built = Vec::new();
    for _ in 0..MAX_PASSES {
        let hist = History::read(view, &file)?;
        if let Some(v) = newer_protocol(&hist) {
            report.conflicts.push(Conflict {
                path: path.to_path_buf(),
                id: id.clone(),
                area: Area::NewerProtocol,
                reason: format!("a resolution made by merge protocol v{v} touches this file; this build implements v{PROTOCOL_VERSION}"),
                prompt: format!(
                    "{} was resolved by a newer version of Runes (merge protocol v{v}). This runes binary (protocol v{PROTOCOL_VERSION}) does not resolve it further. Upgrade runes on this machine; until then, edit the file only by hand.",
                    path.display()
                ),
            });
            return Ok((built, BTreeMap::new()));
        }
        // When this channel applied the file's changes in the canonical
        // order, its drawing is the replay's. Otherwise its drawing decides
        // only whether there is work: when the resolvers find nothing in
        // it, no replay is made.
        let probe = pass(view, path, &file, false, authority)?;
        if matches!(&probe, Pass::Stuck(s) if s.is_empty()) {
            return Ok((built, BTreeMap::new()));
        }
        let touching: BTreeSet<Hash> = hist.nodes.iter().map(|n| n.hash).collect();
        let order = replay::order(view, touching.iter().copied())?;
        let step = if replay::applied_in_order(view, &order, &touching)? {
            settle(view, path, &file, probe)?
        } else {
            canonical_pass(view, path, &file, &order, authority)?
        };
        match step {
            Pass::Built(kind, h) => {
                if kind == ResolutionKind::Authority {
                    let c = view.change(&h)?;
                    for s in authority::superseded(view, &c)? {
                        report
                            .superseded
                            .push((path.to_path_buf(), raw::change_hash(h), s));
                    }
                }
                report.resolutions.push(Resolution {
                    path: path.to_path_buf(),
                    kind,
                    change: raw::change_hash(h),
                });
                built.push(h);
            }
            Pass::Stuck(stuck) => return Ok((built, stuck)),
            Pass::Pending(..) => unreachable!("settled above"),
        }
    }
    Err(Error::new(format!(
        "{}: the resolvers did not settle in {MAX_PASSES} passes",
        path.display()
    )))
}

/// The conflicts left in a file, described from a canonical replay: the
/// file's history applied in its deterministic order to a scratch channel
/// (never committed). Pijul draws a conflict by the order changes were
/// applied (rn-c3w), so describing the replica's own graph would let two
/// replicas with the same changes report differently; the replay depends on
/// the changes alone.
fn report_conflicts(
    engine: &Engine,
    path: &Path,
    id: Option<&str>,
    v0: Position<pc::ChangeId>,
    stuck: &BTreeMap<Area, String>,
) -> Result<Vec<Conflict>> {
    let (txn, channel): (RawTxn, RawChannel) = engine.raw_txn()?;
    {
        let view = View::new(engine.raw_changes(), &txn, &channel);
        if !raw::raw_is_alive(&txn, &channel, v0)? {
            return Ok(Vec::new());
        }
        let items = view.items(v0)?;
        if stuck.is_empty() && !items.iter().any(|it| matches!(it, Item::Begin(_))) {
            return Ok(Vec::new());
        }
    }
    let (file, order) = {
        let view = View::new(engine.raw_changes(), &txn, &channel);
        let file = FileRef::new(&view, v0)?;
        let hist = History::read(&view, &file)?;
        let order = replay::order(&view, hist.nodes.iter().map(|n| n.hash))?;
        (file, order)
    };
    let scratch = replay::channel(engine.raw_changes(), &txn, replay::REPORT_CHANNEL, &order)?;
    let view = View::new(engine.raw_changes(), &txn, &scratch);
    let hist = History::read(&view, &file)?;
    let items = view.items(v0)?;
    // Why the resolvers stop, read from the replay alone (built changes are
    // dropped; this only describes), never from the replica's own drawing
    // (review L6).
    let mut reasons = BTreeMap::new();
    if id.is_none() {
        // Not a rune: no field or comment rules apply.
    } else if let Outcome::Escalate(why) = fields::build(&view, &file, &hist, &items)? {
        reasons.insert(Area::Frontmatter, why);
    }
    if id.is_some() {
        if let Outcome::Escalate(why) = comments::build(&view, &file, &hist, &items)? {
            reasons.insert(Area::Comments, why);
        }
    }
    // Dropped uncommitted: the scratch channel never existed.
    conflicts_of(&view, path, id, &hist, &items, &reasons)
}

pub(crate) fn conflict_reports(engine: &Engine, paths: &[PathBuf]) -> Result<Vec<Conflict>> {
    let mut files = Vec::new();
    {
        let (txn, _) = engine.raw_txn()?;
        for path in paths {
            if let Some(vertex) = Engine::raw_file_vertex(&txn, &raw::raw_internal(path)?)? {
                files.push((path, vertex));
            }
        }
    }
    let mut out = Vec::new();
    for (path, vertex) in files {
        out.extend(report_conflicts(
            engine,
            path,
            crate::layout::path_id(path).as_deref(),
            vertex,
            &BTreeMap::new(),
        )?);
    }
    Ok(out)
}

/// After a field resolution: the region renders as the block, unconflicted.
fn check_fields(view: &View, v0: Position<pc::ChangeId>, want: &str, path: &Path) -> Result<()> {
    let items = view.items(v0)?;
    let ok = match fields::Frame::find(view, &items)? {
        Ok(frame) => {
            // The root line and the field block (review M4).
            let region = &items[frame.start + 1..frame.close];
            region
                .iter()
                .all(|it| matches!(it, Item::Line(l) if l.depth == 0))
                && region
                    .iter()
                    .filter_map(Item::line)
                    .map(|l| l.text.as_str())
                    .collect::<String>()
                    == want
        }
        Err(_) => false,
    };
    if ok {
        Ok(())
    } else {
        Err(Error::new(format!(
            "{}: a field resolution did not produce its block\n--- want\n{want}--- got\n{}",
            path.display(),
            view.text(v0)?
        )))
    }
}

/// The conflicts left in a file, by area, with prompts.
fn conflicts_of(
    view: &View,
    path: &Path,
    id: Option<&str>,
    hist: &History,
    items: &[Item],
    stuck: &BTreeMap<Area, String>,
) -> Result<Vec<Conflict>> {
    // Top-level conflicts: (begin index, end index).
    let mut spans = Vec::new();
    let mut depth = 0;
    let mut begin = 0;
    for (i, it) in items.iter().enumerate() {
        match it {
            Item::Begin(_) => {
                if depth == 0 {
                    begin = i;
                }
                depth += 1;
            }
            Item::End => {
                depth -= 1;
                if depth == 0 {
                    spans.push((begin, i));
                }
            }
            _ => {}
        }
    }
    let fence = fields::Frame::find(view, items)?.ok().map(|f| f.fence);
    let heading = comments::heading(items);
    let mut by_area: BTreeMap<Area, Vec<(usize, usize)>> = BTreeMap::new();
    for (b, e) in spans {
        // A file that is not a rune (`.mailmap`, `.kinds/...`) has no
        // frontmatter or comments: all of it is text.
        let area = if id.is_none() {
            Area::Prose
        } else if fence.is_none_or(|f| b < f) {
            Area::Frontmatter
        } else if heading.is_some_and(|h| b > h) {
            Area::Comments
        } else {
            Area::Prose
        };
        by_area.entry(area).or_default().push((b, e));
    }
    let name = id
        .map(str::to_string)
        .unwrap_or_else(|| path.display().to_string());
    let commit = id
        .map(|i| format!("runes commit {i}"))
        .unwrap_or_else(|| "runes commit --store <store>".into());
    let mut out = Vec::new();
    for (area, spans) in by_area {
        let mut prompt = String::new();
        let lead = match area {
            Area::Prose if id.is_none() => format!(
                "File {} has {} conflict(s). It is not a rune; Runes does not resolve it (merge protocol v{PROTOCOL_VERSION}).\n",
                path.display(),
                spans.len()
            ),
            Area::Prose => format!(
                "Rune {name} ({}) has {} conflict(s) in its text. Runes does not resolve prose (merge protocol v{PROTOCOL_VERSION}).\n",
                path.display(),
                spans.len()
            ),
            Area::Frontmatter => format!(
                "Rune {name} ({}) has a frontmatter conflict Runes could not resolve: {}.\n",
                path.display(),
                stuck.get(&area).map(String::as_str).unwrap_or("unknown")
            ),
            _ => format!(
                "Rune {name} ({}) has a comment conflict Runes could not resolve: {}.\n",
                path.display(),
                stuck.get(&area).map(String::as_str).unwrap_or("unknown")
            ),
        };
        prompt.push_str(&lead);
        for (n, (b, e)) in spans.iter().enumerate() {
            prompt.push_str(&format!("\nConflict {} of {}:\n", n + 1, spans.len()));
            prompt.push_str(&describe(view, hist, &items[*b..=*e])?);
        }
        prompt.push_str(&format!(
            "\nTo resolve: edit {} so it says what every side meant, remove the conflict markers (lines starting with >>>>>>>, ======= or <<<<<<<), then run `{commit}`. {}\n",
            path.display(),
            if id.is_some() {
                "If you cannot tell what was meant, keep both versions and say so in a comment on the rune; do not guess."
            } else {
                "If you cannot tell what was meant, keep both versions; do not guess."
            }
        ));
        out.push(Conflict {
            path: path.to_path_buf(),
            id: id.map(str::to_string),
            area,
            reason: match area {
                Area::Prose => "prose conflict".to_string(),
                _ => stuck
                    .get(&area)
                    .cloned()
                    .unwrap_or_else(|| "unresolved".into()),
            },
            prompt,
        });
    }
    Ok(out)
}

/// One conflict's sides (who wrote each, when, which change) and the text
/// the sides' changes replaced.
fn describe(view: &View, hist: &History, span: &[Item]) -> Result<String> {
    let mut sides: Vec<Vec<&graph::Line>> = vec![Vec::new()];
    let mut depth = 0;
    for it in span {
        match it {
            Item::Begin(_) => depth += 1,
            Item::End => depth -= 1,
            Item::Next if depth == 1 => sides.push(Vec::new()),
            Item::Line(l) => sides.last_mut().expect("a side").push(l),
            _ => {}
        }
    }
    // Pijul renders sides in local apply order; the report orders them by
    // the ladder (the side whose latest change is earliest first), so every
    // replica reports the same.
    let mut described = Vec::new();
    let mut base: Vec<(String, u64, String)> = Vec::new();
    for side in &sides {
        let mut changes: Vec<Hash> = Vec::new();
        // Lines with text only: Pijul may render an empty vertex on one
        // replica and not another.
        for l in side.iter().filter(|l| !l.text.is_empty()) {
            if let Some(h) = view.ext(l.v.change)? {
                if !changes.contains(&h) {
                    changes.push(h);
                }
            }
        }
        let mut nodes: Vec<&history::Node> = changes
            .iter()
            .filter_map(|h| hist.index.get(h).map(|&i| &hist.nodes[i]))
            .collect();
        nodes.sort_by_key(|n| n.key());
        let who: Vec<String> = nodes
            .iter()
            .map(|n| {
                format!(
                    "{} at {} (change {})",
                    n.authors
                        .iter()
                        .map(|a| crate::authorship::escape(a))
                        .collect::<Vec<_>>()
                        .join(" + "),
                    n.ts,
                    &n.b32[..12]
                )
            })
            .collect();
        let mut text = String::new();
        for l in side {
            if !l.text.is_empty() {
                text.push_str(&format!(
                    "    | {}\n",
                    crate::authorship::escape(l.text.trim_end_matches('\n'))
                ));
            }
        }
        for n in &nodes {
            for (owner, pos, t) in &n.del {
                let k = (b32(owner), *pos, t.clone());
                if !base.contains(&k) {
                    base.push(k);
                }
            }
        }
        let latest = nodes.iter().map(|n| n.key()).max();
        described.push((latest, text, who));
    }
    described.sort();
    let mut out = String::new();
    for (i, (_, text, who)) in described.into_iter().enumerate() {
        out.push_str(&format!(
            "  Side {}: by {}\n{text}",
            i + 1,
            if who.is_empty() {
                "unknown".to_string()
            } else {
                who.join("; ")
            }
        ));
    }
    if span
        .iter()
        .any(|it| matches!(it, Item::Begin(graph::ZOMBIE)))
    {
        let mut deleted_by = BTreeSet::new();
        for line in span.iter().filter_map(Item::line) {
            for hash in authority::deleting_changes(view, line.v)? {
                if let Some(node) = hist.index.get(&hash).map(|i| &hist.nodes[*i]) {
                    if !node.runes {
                        deleted_by.insert(format!(
                            "{} at {} (change {})",
                            node.authors
                                .iter()
                                .map(|a| crate::authorship::escape(a))
                                .collect::<Vec<_>>()
                                .join(" + "),
                            node.ts,
                            &node.b32[..12]
                        ));
                    }
                }
            }
        }
        if !deleted_by.is_empty() {
            out.push_str(&format!(
                "  Deleted by: {}\n",
                deleted_by.into_iter().collect::<Vec<_>>().join("; ")
            ));
        }
    }
    base.sort();
    if !base.is_empty() {
        out.push_str("  Base (the text these sides replaced):\n");
        for (_, _, text) in base {
            out.push_str(&format!(
                "    | {}\n",
                crate::authorship::escape(text.trim_end_matches('\n'))
            ));
        }
    }
    Ok(out)
}

/// Recompute a `runes`-authored change (store root, project or bucket
/// directory, comment or field resolution) from the inputs it declares and
/// return the hash that gives. A resolution is rebuilt on the canonical
/// replay (`replay`) of exactly its dependencies and `extra_known` (with
/// what they depend on), never committed: where it was built. Errors for a change Runes did not author or a
/// protocol version this build does not know.
pub fn rebuild(engine: &Engine, change: ChangeHash) -> Result<ChangeHash> {
    rebuild_on(engine, engine.raw_changes(), change)
}

/// [`rebuild`], reading changes through `changes`: the store's change
/// files, or a received batch over them.
fn rebuild_on(engine: &Engine, changes: &RawChanges, change: ChangeHash) -> Result<ChangeHash> {
    let h = raw::pijul_hash(change);
    let c = e!("read change", changes.get_change(&h))?;
    if !history::is_runes_author(&c) {
        return Err(Error::new(format!(
            "{change} is not authored by runes alone"
        )));
    }
    let msg = c.header.message.clone();
    let rebuilt = if msg == raw::ROOT {
        let bytes: [u8; 32] = c
            .contents
            .as_slice()
            .try_into()
            .map_err(|_| Error::new("a root change holds a 32-byte store id"))?;
        let year = c.header.timestamp.to_zoned(jiff::tz::TimeZone::UTC).year();
        raw::rebuild_root(&StoreId::new(bytes, year))
            .hash()
            .map_err(|e| Error::new(format!("hash: {e:?}")))?
    } else if let Some(project) = msg.strip_prefix("runes: project ") {
        let [root] = c.dependencies[..] else {
            return Err(Error::new(
                "a project change depends on the root change alone",
            ));
        };
        let parent = Position {
            change: Some(root),
            pos: graph::cp(1),
        };
        let secs = crate::engine::new_year_utc(engine.store_id()?.epoch_year);
        raw::rebuild_dir(parent, project, project, &msg, secs)
            .hash()
            .map_err(|e| Error::new(format!("hash: {e:?}")))?
    } else if let Some(path) = msg.strip_prefix("runes: bucket ") {
        let [project] = c.dependencies[..] else {
            return Err(Error::new(
                "a bucket change depends on its project change alone",
            ));
        };
        let (_, name) = path
            .rsplit_once('/')
            .ok_or_else(|| Error::new("a bucket path is <project>/<bucket>"))?;
        let bucket = crate::layout::Bucket::parse(name, engine.store_id()?.epoch_year)
            .ok_or_else(|| Error::new(format!("{name} is not a bucket name")))?;
        let parent = Position {
            change: Some(project),
            pos: graph::cp(raw::DIR_INODE),
        };
        raw::rebuild_dir(parent, name, path, &msg, bucket.midnight_utc())
            .hash()
            .map_err(|e| Error::new(format!("hash: {e:?}")))?
    } else if let Some((kind, version)) = build::parse_message(&msg) {
        if version != PROTOCOL_VERSION {
            return Err(Error::new(format!(
                "{change} was made by merge protocol v{version}; this build rebuilds v{PROTOCOL_VERSION}"
            )));
        }
        rebuild_resolution(engine, changes, &c, &kind)?
    } else {
        return Err(Error::new(format!(
            "{change} is not a change Runes builds ({msg:?})"
        )));
    };
    Ok(raw::change_hash(rebuilt))
}

/// Whether `change`, which this store holds (applied, or saved and not
/// yet applied), is a merge resolution (its message says so) that rebuilds
/// to itself from the changes it names: a genuine Runes change, though not
/// one of the fixed directory changes, which [`crate::engine::Verdict`]
/// judges from the file alone (rn-zoy review finding 11). False for any
/// other change, and for a resolution whose inputs this store lacks.
pub fn is_genuine_resolution(engine: &Engine, change: ChangeHash) -> bool {
    genuine_resolution_on(engine, engine.raw_changes(), change)
}

/// [`is_genuine_resolution`] of `change`, read through `changes`: a
/// received batch over the store's change files, so a resolution is judged
/// before any of its batch is saved, its inputs taken from the store and
/// the batch alike (whatever their order in the batch).
pub(crate) fn genuine_resolution_on(
    engine: &Engine,
    changes: &RawChanges,
    change: ChangeHash,
) -> bool {
    let Ok(c) = changes.get_change(&raw::pijul_hash(change)) else {
        return false;
    };
    build::parse_message(&c.hashed.header.message).is_some()
        && rebuild_on(engine, changes, change).is_ok_and(|r| r == change)
}

/// Whether `change` rebuilds to itself.
pub fn verify(engine: &Engine, change: ChangeHash) -> Result<()> {
    let rebuilt = rebuild(engine, change)?;
    if rebuilt == change {
        Ok(())
    } else {
        Err(Error::new(format!("{change} rebuilds to {rebuilt}")))
    }
}

/// Rebuild resolution `c` on the canonical replay of the inputs it
/// declares (its dependencies and `extra_known`, with what they depend on).
fn rebuild_resolution(
    engine: &Engine,
    changes: &RawChanges,
    c: &pc::change::Change,
    kind: &str,
) -> Result<Hash> {
    let mut inode = None;
    for hunk in &c.changes {
        for a in hunk.iter() {
            let ino = match a {
                Atom::NewVertex(v) => v.inode,
                Atom::EdgeMap(m) => m.inode,
            };
            inode = inode.or(Some(ino));
        }
    }
    let inode = inode.ok_or_else(|| Error::new("a resolution has no hunk"))?;
    let (txn, main): (RawTxn, RawChannel) = engine.raw_txn()?;
    let order = replay::order(
        &View::new(changes, &txn, &main),
        c.dependencies.iter().chain(&c.extra_known).copied(),
    )?;
    let scratch = replay::channel(changes, &txn, replay::REBUILD_CHANNEL, &order)?;
    let view = View::new(changes, &txn, &scratch);
    let owner = inode
        .change
        .ok_or_else(|| Error::new("a resolution's file is not named by hash"))?;
    let id = view
        .internal(&owner)?
        .ok_or_else(|| Error::new("the resolution's file is not in this store"))?;
    let v0 = Position {
        change: id,
        pos: inode.pos,
    };
    let file = FileRef::new(&view, v0)?;
    let hist = History::read(&view, &file)?;
    let items = view.items(v0)?;
    let outcome = match kind {
        fields::KIND => fields::build(&view, &file, &hist, &items)?,
        comments::KIND => comments::build(&view, &file, &hist, &items)?,
        mailmap::KIND => mailmap::build(&view, &file, &hist, &items)?,
        authority::KIND => authority::build(&view, &file, &hist, &items)?,
        _ => return Err(Error::new(format!("unknown resolution kind {kind}"))),
    };
    // Dropped uncommitted: the scratch channel never existed.
    match outcome {
        Outcome::Built(b, _) => Ok(b.hash),
        Outcome::Nothing => Err(Error::new("its inputs leave nothing to resolve")),
        Outcome::Escalate(why) => Err(Error::new(format!("its inputs escalate: {why}"))),
    }
}

/// The text authority resolution `change` removed, by the change that
/// wrote it (docs/merge-protocol.md, "Authority resolutions"); empty for
/// any other change. Read from the change alone, so every replica holding
/// it gives the same record.
pub fn superseded(engine: &Engine, change: ChangeHash) -> Result<Vec<Superseded>> {
    let c = e!(
        "read change",
        engine.raw_changes().get_change(&raw::pijul_hash(change))
    )?;
    if !history::is_runes_author(&c)
        || build::parse_message(&c.header.message).is_none_or(|(k, _)| k != authority::KIND)
    {
        return Ok(Vec::new());
    }
    let (txn, channel): (RawTxn, RawChannel) = engine.raw_txn()?;
    let view = View::new(engine.raw_changes(), &txn, &channel);
    authority::superseded(&view, &c)
}
