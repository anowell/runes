//! Where runes live (rn-ypb): `<project>/<bucket>/<id>--<slug>.md`.
//!
//! - A bucket is named for the UTC date it was started, `<ymd>`: `y` the years
//!   since the store's epoch year, `m` the month, `d` the day, one base-36
//!   character each (the year takes two from year 36). A second bucket started
//!   the same day is `<ymd>.1`, then `<ymd>.2`.
//! - A new rune goes in the project's latest bucket until that holds
//!   [`BUCKET_CAPACITY`] entries, then into a new bucket named for today.
//!   Replicas decide from what they see, so a bucket can overfill a little
//!   (accepted, rn-ypb). A rune never changes bucket inside its project.
//! - Project and bucket directories are created by fixed-content changes
//!   ([`Engine::ensure_dir`]), so replicas that create the same one make the
//!   same change.
//! - A rune's path is found from its id by file names alone ([`resolve`]),
//!   never by parsing documents.
//!
//! Stores written before buckets (runes directly under `<project>/`, archived
//! ones under `<project>/_archive/`) still resolve: those runes stay where
//! they are, and new runes go into buckets.

use crate::engine::{new_year_utc, Engine, WriteLock};
use crate::{Error, Result};
use jiff::civil::Date;
use std::fs;
use std::path::{Component, Path, PathBuf};

/// Version of this layout; benchmark fixtures are cached per version.
pub const LAYOUT_VERSION: u32 = 1;

/// Runes per bucket before the next one starts (approximate, rn-ypb).
pub const BUCKET_CAPACITY: usize = 1000;

/// A milestone's control doc inside its container directory.
pub const MILESTONE_FILE: &str = "_milestone.md";

const DIGITS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";

/// One bucket: the UTC date it was started and its sequence that day.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Bucket {
    pub date: Date,
    pub seq: u32,
}

impl Bucket {
    pub fn new(date: Date, seq: u32) -> Self {
        Self { date, seq }
    }

    /// The directory name, counting years from `epoch_year`. A date before
    /// the epoch (a wrong clock) counts as the epoch year.
    pub fn name(&self, epoch_year: i16) -> String {
        let years = (self.date.year() - epoch_year).max(0) as usize;
        let mut out = String::new();
        if years >= 36 {
            out.push(DIGITS[(years / 36) % 36] as char);
        }
        out.push(DIGITS[years % 36] as char);
        out.push(DIGITS[self.date.month() as usize] as char);
        out.push(DIGITS[self.date.day() as usize] as char);
        if self.seq > 0 {
            out.push_str(&format!(".{}", self.seq));
        }
        out
    }

    /// The bucket a directory name stands for, if it is one.
    pub fn parse(name: &str, epoch_year: i16) -> Option<Self> {
        let (base, seq) = match name.split_once('.') {
            Some((base, seq)) => {
                let n: u32 = seq.parse().ok()?;
                if n == 0 || seq.starts_with('0') {
                    return None;
                }
                (base, n)
            }
            None => (name, 0),
        };
        let digit = |c: u8| DIGITS.iter().position(|d| *d == c);
        let bytes = base.as_bytes();
        let years = match bytes.len() {
            3 => digit(bytes[0])?,
            // Two year digits only from year 36 on, so each name is unique.
            4 => {
                let y = digit(bytes[0])? * 36 + digit(bytes[1])?;
                if y < 36 {
                    return None;
                }
                y
            }
            _ => return None,
        };
        let month = digit(bytes[bytes.len() - 2])?;
        let day = digit(bytes[bytes.len() - 1])?;
        let year = i16::try_from(years).ok()?.checked_add(epoch_year)?;
        let date = Date::new(year, month as i8, day as i8).ok()?;
        Some(Self { date, seq })
    }

    /// Seconds since the epoch of the bucket's date at 00:00 UTC: the
    /// timestamp of the change that creates it.
    pub fn midnight_utc(&self) -> i64 {
        self.date
            .to_zoned(jiff::tz::TimeZone::UTC)
            .map(|z| z.timestamp().as_second())
            .unwrap_or(0)
    }
}

/// Today's date in UTC.
pub fn today_utc() -> Date {
    crate::engine::test_env_now()
        .and_then(|s| jiff::Timestamp::from_second(s).ok())
        .unwrap_or_else(jiff::Timestamp::now)
        .to_zoned(jiff::tz::TimeZone::UTC)
        .date()
}

/// The bucket a new rune goes in, given the project's latest bucket and how
/// many entries it holds: that bucket while it has room, else a new one named
/// for today (or for the latest bucket's date, if a clock ahead of ours
/// started it), so the new bucket is always the latest.
pub fn next_bucket(latest: Option<(Bucket, usize)>, today: Date) -> Bucket {
    match latest {
        None => Bucket::new(today, 0),
        Some((bucket, count)) if count < BUCKET_CAPACITY => bucket,
        Some((bucket, _)) if bucket.date >= today => Bucket::new(bucket.date, bucket.seq + 1),
        Some(_) => Bucket::new(today, 0),
    }
}

/// The directory entries of `dir` that are not hidden.
fn entries(dir: &Path) -> Result<Vec<fs::DirEntry>> {
    let mut out = Vec::new();
    match fs::read_dir(dir) {
        Ok(iter) => {
            for entry in iter {
                let entry = entry?;
                if !entry.file_name().to_string_lossy().starts_with('.') {
                    out.push(entry);
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(Error::new(format!("{}: {e}", dir.display()))),
    }
    Ok(out)
}

/// The buckets of the project at `project_dir`, oldest first, with names.
pub fn buckets(project_dir: &Path, epoch_year: i16) -> Result<Vec<(Bucket, String)>> {
    let mut out: Vec<(Bucket, String)> = entries(project_dir)?
        .into_iter()
        .filter(|e| e.file_type().is_ok_and(|k| k.is_dir()))
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().to_string();
            Bucket::parse(&name, epoch_year).map(|b| (b, name))
        })
        .collect();
    out.sort();
    Ok(out)
}

/// The store-relative bucket directory a new rune of `project` goes in.
/// Reads the project directory and the latest bucket's listing; creates
/// nothing.
pub fn place(store: &Path, project: &str, epoch_year: i16, today: Date) -> Result<PathBuf> {
    let project_dir = store.join(project);
    let latest = match buckets(&project_dir, epoch_year)?.pop() {
        Some((bucket, name)) => Some((bucket, entries(&project_dir.join(name))?.len())),
        None => None,
    };
    let bucket = next_bucket(latest, today);
    Ok(Path::new(project).join(bucket.name(epoch_year)))
}

/// The longest slug in a rune's file or container name, in bytes: a long
/// title still gives a name every file system takes (255 bytes) and a
/// store's allow-rule accepts (`engine::store_paths`, stem at most 240).
pub const SLUG_MAX: usize = 100;

/// The title's slug, cut to [`SLUG_MAX`] (slugs are ASCII).
fn file_slug(title: &str) -> String {
    let mut slug = crate::model::slugify(title);
    if slug.len() > SLUG_MAX {
        slug.truncate(SLUG_MAX);
        while slug.ends_with('-') {
            slug.pop();
        }
    }
    slug
}

/// File name of a rune: `<short>--<slug>.md`.
pub fn rune_file_name(short: &str, title: &str) -> String {
    format!("{short}--{}.md", file_slug(title))
}

/// Directory name of a milestone container: `<short>--<slug>`.
pub fn container_name(short: &str, title: &str) -> String {
    format!("{short}--{}", file_slug(title))
}

fn components(path: &Path) -> Vec<String> {
    path.components()
        .filter_map(|c| match c {
            Component::Normal(s) => Some(s.to_string_lossy().to_string()),
            _ => None,
        })
        .collect()
}

/// Create, by fixed-content changes, the project directory and bucket
/// directory a store-relative rune path sits in, when they are not tracked
/// yet. Call before recording or moving a rune there.
pub fn prepare(engine: &Engine, lock: &WriteLock, path: &Path) -> Result<()> {
    match path.parent() {
        Some(dir) => prepare_dir(engine, lock, dir),
        None => Ok(()),
    }
}

/// [`prepare`] for a store-relative directory a rune goes in: its project
/// and, when its second component is a bucket name, that bucket.
pub fn prepare_dir(engine: &Engine, lock: &WriteLock, dir: &Path) -> Result<()> {
    let parts = components(dir);
    let Some(project) = parts.first() else {
        return Ok(());
    };
    if project.starts_with('.') {
        return Ok(());
    }
    ensure_project(engine, lock, project)?;
    if parts.len() >= 2 {
        ensure_bucket(engine, lock, project, &parts[1])?;
    }
    Ok(())
}

/// The change that created `project`'s directory, made now if needed:
/// author `runes`, 1 January of the epoch year 00:00 UTC, message
/// `runes: project <name>`, depending only on the store's root change.
pub fn ensure_project(
    engine: &Engine,
    lock: &WriteLock,
    project: &str,
) -> Result<crate::engine::ChangeHash> {
    let epoch_year = engine.store_id()?.epoch_year;
    engine.ensure_dir(
        lock,
        Path::new(project),
        &format!("runes: project {project}"),
        new_year_utc(epoch_year),
    )
}

/// The change that created bucket `name` of `project`, made now if needed
/// (`None` when `name` is not a bucket name): author `runes`, the bucket's
/// date at 00:00 UTC, message `runes: bucket <project>/<name>`, depending
/// only on the project directory's change.
pub fn ensure_bucket(
    engine: &Engine,
    lock: &WriteLock,
    project: &str,
    name: &str,
) -> Result<Option<crate::engine::ChangeHash>> {
    let Some(bucket) = Bucket::parse(name, engine.store_id()?.epoch_year) else {
        return Ok(None);
    };
    ensure_project(engine, lock, project)?;
    engine
        .ensure_dir(
            lock,
            &Path::new(project).join(name),
            &format!("runes: bucket {project}/{name}"),
            bucket.midnight_utc(),
        )
        .map(Some)
}

/// The id a store-relative rune path names, by its file name alone:
/// `<project>/…/<short>--<slug>.md`, or a container's `_milestone.md`.
pub fn path_id(path: &Path) -> Option<String> {
    let parts = components(path);
    let project = parts.first()?;
    let file = parts.last()?;
    let stem = if file == MILESTONE_FILE {
        parts.get(parts.len().checked_sub(2)?)?.as_str()
    } else {
        file.strip_suffix(".md")?
    };
    let (short, _) = stem.split_once("--")?;
    if parts.len() < 2 || short.is_empty() {
        return None;
    }
    Some(format!("{project}-{short}"))
}

/// Whether a store-relative path is where `id` would live: its file (or
/// container) name starts with `<short>--`. No document is read.
pub fn path_matches(path: &Path, id: &str) -> bool {
    path_id(path).as_deref() == Some(id)
}

/// Every store-relative path that holds rune `id`: files named
/// `<short>--*.md` and milestone containers `<short>--*/`, found from the
/// project's directory listings (about 100 at 100k runes). Reads no
/// document. More than one result is a duplicate id.
pub fn resolve(store: &Path, id: &str) -> Result<Vec<PathBuf>> {
    let parsed = crate::model::parse_full_id(id)?;
    let needle = format!("{}--", parsed.short);
    let mut out = Vec::new();
    visit(
        &store.join(&parsed.project),
        Path::new(&parsed.project),
        true,
        &|name| name.starts_with(needle.as_bytes()),
        &mut |rel, _| out.push(rel),
    )?;
    out.sort();
    Ok(out)
}

/// Resolve several IDs with one directory traversal per project. Uses the same
/// filename-only visitor as `resolve`, including unrecorded and unparsable files.
/// Every requested ID is returned, with a sorted (possibly empty) path list.
pub fn resolve_many<'a>(
    store: &Path,
    ids: impl IntoIterator<Item = &'a str>,
) -> Result<std::collections::BTreeMap<String, Vec<PathBuf>>> {
    use std::collections::BTreeMap;
    let mut projects: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    let mut out: BTreeMap<String, Vec<PathBuf>> = BTreeMap::new();
    for id in ids {
        let parsed = crate::model::parse_full_id(id)?;
        projects
            .entry(parsed.project)
            .or_default()
            .insert(format!("{}--", parsed.short), parsed.full.clone());
        out.entry(parsed.full).or_default();
    }
    for (project, needles) in projects {
        visit(
            &store.join(&project),
            Path::new(&project),
            true,
            &|name| {
                needles
                    .keys()
                    .any(|needle| name.starts_with(needle.as_bytes()))
            },
            &mut |rel, name| {
                for (needle, id) in &needles {
                    if name.starts_with(needle.as_bytes()) {
                        out.get_mut(id).unwrap().push(rel.clone());
                    }
                }
            },
        )?;
    }
    for paths in out.values_mut() {
        paths.sort();
    }
    Ok(out)
}

/// The short ids of every rune of `project`, from its directory listings.
pub fn project_ids(store: &Path, project: &str) -> Result<std::collections::HashSet<String>> {
    let mut out = std::collections::HashSet::new();
    visit(
        &store.join(project),
        Path::new(project),
        true,
        &|_| true,
        &mut |_, name| {
            if let Some((short, _)) = String::from_utf8_lossy(name).split_once("--") {
                out.insert(short.to_string());
            }
        },
    )?;
    Ok(out)
}

/// One path for `id`: an error when there is none, or more than one.
pub fn resolve_one(store: &Path, id: &str) -> Result<PathBuf> {
    let mut paths = resolve(store, id)?;
    match paths.len() {
        0 => Err(Error::new(format!(
            "No file found for id '{id}' (`runes list --all` or `runes search <text>` finds a rune; deleted ones need --with-deleted)"
        ))),
        1 => Ok(paths.remove(0)),
        _ => Err(duplicate_error(id, &paths)),
    }
}

/// The error for an id held by several files.
pub fn duplicate_error(id: &str, paths: &[PathBuf]) -> Error {
    let list: Vec<String> = paths.iter().map(|p| p.display().to_string()).collect();
    Error::new(format!(
        "Duplicate id '{id}': it is held by {}. Give all but one a new id.",
        list.join(", ")
    ))
}

/// Calls `found(path, name)` for every rune under `dir` by name: a rune
/// file (`<short>--*.md`), a milestone container (`<short>--*/`, reported as
/// its `_milestone.md`, `name` the directory's) and each rune inside one;
/// with `descend`, also inside every subdirectory that is not a container (a
/// bucket, or a pre-bucket `_archive/`). Reads directory listings only, and
/// copies no name it does not report.
fn visit(
    dir: &Path,
    rel: &Path,
    descend: bool,
    want: &dyn Fn(&[u8]) -> bool,
    found: &mut dyn FnMut(PathBuf, &[u8]),
) -> Result<()> {
    let iter = match fs::read_dir(dir) {
        Ok(iter) => iter,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(Error::new(format!("{}: {e}", dir.display()))),
    };
    for entry in iter {
        let entry = entry?;
        let os_name = entry.file_name();
        let bytes = os_name.as_encoded_bytes();
        if bytes.first() == Some(&b'.') {
            continue;
        }
        let is_rune_name = contains_dashes(bytes);
        // A rune file needs no file-type check: `.md` names are files here.
        if bytes.ends_with(b".md") {
            if is_rune_name && want(bytes) && entry.file_type()?.is_file() {
                let name = os_name.to_string_lossy();
                found(rel.join(&*name), bytes);
            }
            continue;
        }
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let name = os_name.to_string_lossy();
        if is_rune_name {
            if want(bytes) && entry.path().join(MILESTONE_FILE).is_file() {
                found(rel.join(&*name).join(MILESTONE_FILE), bytes);
            }
            visit_container(&entry.path(), &rel.join(&*name), want, found)?;
        } else if descend {
            visit(&entry.path(), &rel.join(&*name), false, want, found)?;
        }
    }
    Ok(())
}

/// The runes inside a milestone container.
fn visit_container(
    dir: &Path,
    rel: &Path,
    want: &dyn Fn(&[u8]) -> bool,
    found: &mut dyn FnMut(PathBuf, &[u8]),
) -> Result<()> {
    for child in entries(dir)? {
        let name = child.file_name().to_string_lossy().to_string();
        if name.contains("--")
            && name.ends_with(".md")
            && want(name.as_bytes())
            && child.file_type()?.is_file()
        {
            found(rel.join(&name), name.as_bytes());
        }
    }
    Ok(())
}

fn contains_dashes(bytes: &[u8]) -> bool {
    bytes.windows(2).any(|w| w == b"--")
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::civil::date;

    #[test]
    fn long_titles_give_bounded_names() {
        let name = rune_file_name("abcde", &"Long title ".repeat(40));
        assert!(name.len() <= 5 + 2 + SLUG_MAX + 3, "{name}");
        assert!(name.starts_with("abcde--long-title-") && name.ends_with(".md"));
        assert!(crate::engine::store_paths::allowed(
            &format!("proj/{name}"),
            2026
        ));
    }

    #[test]
    fn bucket_name_from_date() {
        let cases: &[(Date, u32, &str)] = &[
            (date(2026, 11, 12), 0, "0bc"),
            (date(2026, 1, 1), 0, "011"),
            (date(2026, 12, 31), 0, "0cv"),
            (date(2026, 9, 30), 0, "09u"),
            (date(2026, 10, 1), 0, "0a1"),
            (date(2027, 1, 1), 0, "111"),
            (date(2061, 12, 31), 0, "zcv"),
            (date(2062, 1, 1), 0, "1011"),
            (date(2026, 11, 12), 1, "0bc.1"),
            (date(2026, 11, 12), 2, "0bc.2"),
            (date(2026, 11, 12), 10, "0bc.10"),
        ];
        for (d, seq, name) in cases {
            let bucket = Bucket::new(*d, *seq);
            assert_eq!(bucket.name(2026), *name, "{d} .{seq}");
            assert_eq!(Bucket::parse(name, 2026), Some(bucket), "{name}");
        }
        // A clock behind the epoch names the epoch year.
        assert_eq!(Bucket::new(date(2025, 3, 4), 0).name(2026), "034");
        for bad in [
            "0bc.0", "0bc.01", "0bc.", "0dc", "02u", "0b0", "00bc", "_archive", "0bcd1", "x",
        ] {
            assert_eq!(Bucket::parse(bad, 2026), None, "{bad}");
        }
    }

    #[test]
    fn bucket_dates_are_utc_midnight() {
        // 2026-11-12T00:00:00Z
        assert_eq!(
            Bucket::new(date(2026, 11, 12), 0).midnight_utc(),
            1_794_441_600
        );
        assert_eq!(
            Bucket::new(date(2026, 11, 12), 1).midnight_utc(),
            1_794_441_600
        );
        assert_eq!(new_year_utc(2026), 1_767_225_600);
        // Late in the day east of UTC is still the UTC date.
        let ts: jiff::Timestamp = "2026-11-12T23:59:59Z".parse().unwrap();
        assert_eq!(
            ts.to_zoned(jiff::tz::TimeZone::UTC).date(),
            date(2026, 11, 12)
        );
    }

    #[test]
    fn next_bucket_fills_then_starts_a_new_one() {
        let today = date(2026, 11, 12);
        let b = |d, seq| Bucket::new(d, seq);
        assert_eq!(next_bucket(None, today), b(today, 0));
        assert_eq!(
            next_bucket(Some((b(date(2026, 11, 1), 0), 999)), today),
            b(date(2026, 11, 1), 0)
        );
        assert_eq!(
            next_bucket(Some((b(date(2026, 11, 1), 0), 1000)), today),
            b(today, 0)
        );
        // Full on the same day: `.1`, then `.2`.
        assert_eq!(next_bucket(Some((b(today, 0), 1000)), today), b(today, 1));
        assert_eq!(next_bucket(Some((b(today, 1), 1001)), today), b(today, 2));
        // A bucket from a clock ahead of ours stays the latest.
        let ahead = date(2026, 11, 20);
        assert_eq!(next_bucket(Some((b(ahead, 0), 1000)), today), b(ahead, 1));
    }

    #[test]
    fn path_id_reads_names_only() {
        let cases = [
            ("rn/0bc/abcde--fix-it.md", Some("rn-abcde")),
            ("rn/0bc/mab--release/_milestone.md", Some("rn-mab")),
            ("rn/0bc/mab--release/xyz--child.md", Some("rn-xyz")),
            ("rn/abc--flat.md", Some("rn-abc")),
            ("rn/_archive/abc--old.md", Some("rn-abc")),
            ("rn/0bc/notes.md", None),
            (".mailmap", None),
        ];
        for (path, id) in cases {
            assert_eq!(path_id(Path::new(path)).as_deref(), id, "{path}");
        }
    }
}
