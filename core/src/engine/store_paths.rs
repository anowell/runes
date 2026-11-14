//! What a rune store may contain (rn-esd review finding 1): one allow-rule,
//! checked on every path a received change would create, before anything
//! is written.
//!
//! Every allowed name is ASCII from a fixed grammar, lowercase except a key
//! claim's key (uppercase base32), so no two allowed paths differ only in
//! case or Unicode normalisation, and none ends in a dot or a space. That
//! closes the whole class of aliases a case-insensitive or normalising file
//! system (APFS, NTFS) would make: `.PIJUL`, `.pijul` in NFD, `rn.`,
//! `RN/…` next to `rn/…`.
//!
//! A store holds, store-relative (`/`-separated):
//!
//! - `.mailmap`
//! - `.runes`, `.runes/keys`, `.runes/keys/<KEY>-<tag>.kdl` (key claims:
//!   `KEY` 52 characters of uppercase base32, `tag` 16 of lowercase base32)
//! - `.kinds`, `.kinds/schema.kdl`, `.kinds/<kind>.md`, at the store root
//!   or in a project directory
//! - `<project>`, `[a-z0-9][a-z0-9_]{0,63}`, not a Windows device name
//! - `<project>/<bucket>`, a bucket name of the store's epoch (rn-ypb)
//! - in a project, bucket or `_archive` directory: rune files
//!   `<short>--<slug>.md` and milestone containers `<short>--<slug>`, which
//!   hold `_milestone.md` and rune files; `short` is `[a-z0-9]{1,32}`,
//!   `slug` is `[a-z0-9-]+`, the whole name at most 240 bytes plus `.md`
//! - `<project>/_archive`
//!
//! Runes directly in a project directory, in `_archive`, and containers
//! there are the layout before buckets (rn-ypb): stores migrated from it
//! hold them, so they stay allowed; Runes creates new runes only in buckets.

use crate::layout::{Bucket, MILESTONE_FILE};

/// Timestamp of the changes that create `.runes` and `.runes/keys`:
/// 2026-01-01T00:00:00Z, fixed so every replica makes the same change.
pub const CLAIMS_DIR_TIMESTAMP: i64 = 1_767_225_600;

const ARCHIVE_DIR: &str = "_archive";
const KINDS_DIR: &str = ".kinds";

fn all(s: &str, ok: impl Fn(u8) -> bool) -> bool {
    !s.is_empty() && s.bytes().all(ok)
}

fn lower_alnum(b: u8) -> bool {
    b.is_ascii_lowercase() || b.is_ascii_digit()
}

/// A project directory name.
pub fn is_project(name: &str) -> bool {
    const DEVICES: [&str; 4] = ["con", "prn", "aux", "nul"];
    let device = DEVICES.contains(&name)
        || ((name.starts_with("com") || name.starts_with("lpt"))
            && name.len() == 4
            && name.as_bytes()[3].is_ascii_digit());
    name.len() <= 64
        && name.as_bytes().first().copied().is_some_and(lower_alnum)
        && all(name, |b| lower_alnum(b) || b == b'_')
        && !device
}

/// `<short>--<slug>`: a milestone container, or a rune file's stem.
fn is_rune_stem(stem: &str) -> bool {
    let Some((short, slug)) = stem.split_once("--") else {
        return false;
    };
    short.len() <= 32
        && stem.len() <= 240
        && all(short, lower_alnum)
        && all(slug, |b| lower_alnum(b) || b == b'-')
}

fn is_rune_file(name: &str) -> bool {
    name.strip_suffix(".md").is_some_and(is_rune_stem)
}

fn is_kinds_file(name: &str) -> bool {
    name == "schema.kdl"
        || name.strip_suffix(".md").is_some_and(|kind| {
            kind.len() <= 64
                && kind.as_bytes()[0].is_ascii_lowercase()
                && all(kind, |b| lower_alnum(b) || b == b'_' || b == b'-')
        })
}

fn is_claim_file(name: &str) -> bool {
    let Some((key, tag)) = name.strip_suffix(".kdl").and_then(|s| s.split_once('-')) else {
        return false;
    };
    let base32 = |b: u8| matches!(b, b'2'..=b'7');
    key.len() == 52
        && tag.len() == 16
        && all(key, |b| b.is_ascii_uppercase() || base32(b))
        && all(tag, |b| b.is_ascii_lowercase() || base32(b))
}

/// Whether `parts` (inside a project, bucket or `_archive` directory) name
/// a rune file, a milestone container, or something inside a container.
fn is_rune_entry(parts: &[&str]) -> bool {
    match parts {
        [name] => is_rune_file(name) || is_rune_stem(name),
        [container, name] => {
            is_rune_stem(container) && (*name == MILESTONE_FILE || is_rune_file(name))
        }
        _ => false,
    }
}

fn is_kinds_entry(parts: &[&str]) -> bool {
    match parts {
        [] => true,
        [name] => is_kinds_file(name),
        _ => false,
    }
}

/// Whether a store whose epoch year is `epoch_year` may contain `path`
/// (store-relative, `/`-separated, no leading or trailing `/`).
pub fn allowed(path: &str, epoch_year: i16) -> bool {
    let parts: Vec<&str> = path.split('/').collect();
    match parts.as_slice() {
        [".mailmap"] => true,
        [".runes"] | [".runes", "keys"] => true,
        [".runes", "keys", name] => is_claim_file(name),
        [KINDS_DIR, rest @ ..] => is_kinds_entry(rest),
        [project, rest @ ..] if is_project(project) => match rest {
            [] => true,
            [KINDS_DIR, rest @ ..] => is_kinds_entry(rest),
            [ARCHIVE_DIR, rest @ ..] => rest.is_empty() || is_rune_entry(rest),
            [dir, rest @ ..] if Bucket::parse(dir, epoch_year).is_some() => {
                rest.is_empty() || is_rune_entry(rest)
            }
            rest => is_rune_entry(rest),
        },
        _ => false,
    }
}

/// The message and timestamp of the change Runes makes to create the
/// directory or file `path` in a store of epoch `epoch_year` (rn-esd
/// review finding 11), or `None` for one Runes never creates by itself:
///
/// - `.mailmap` (empty): `runes: file .mailmap`, [`CLAIMS_DIR_TIMESTAMP`]
/// - `.runes`, `.runes/keys`: `runes: directory <path>`,
///   [`CLAIMS_DIR_TIMESTAMP`]
/// - a project: `runes: project <name>`, 1 January of the epoch year,
///   00:00 UTC
/// - a bucket: `runes: bucket <project>/<name>`, the bucket's date,
///   00:00 UTC
pub fn bookkeeping_entry(path: &str, epoch_year: i16) -> Option<(String, i64)> {
    let parts: Vec<&str> = path.split('/').collect();
    match parts.as_slice() {
        [".mailmap"] => Some((format!("runes: file {path}"), CLAIMS_DIR_TIMESTAMP)),
        [".runes"] | [".runes", "keys"] => {
            Some((format!("runes: directory {path}"), CLAIMS_DIR_TIMESTAMP))
        }
        [project] if is_project(project) => Some((
            format!("runes: project {project}"),
            super::new_year_utc(epoch_year),
        )),
        [project, name] if is_project(project) => {
            let bucket = Bucket::parse(name, epoch_year)?;
            Some((format!("runes: bucket {path}"), bucket.midnight_utc()))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{allowed, bookkeeping_entry};

    const KEY: &str = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567ABCDEFGHIJKLMNOPQRST";

    #[test]
    fn what_a_store_may_hold() {
        let claim = format!(".runes/keys/{KEY}-abcdefghijklmnop.kdl");
        for ok in [
            ".mailmap",
            ".runes",
            ".runes/keys",
            claim.as_str(),
            ".kinds",
            ".kinds/schema.kdl",
            ".kinds/task.md",
            "rn",
            "rn/.kinds/bug.md",
            "rn/0bc",
            "rn/0bc.1",
            "rn/0bc/abcde--fix-it.md",
            "rn/0bc/mab--release",
            "rn/0bc/mab--release/_milestone.md",
            "rn/0bc/mab--release/xyz--child.md",
            "rn/abc--flat.md",
            "rn/mov--support-remote-sync",
            "rn/mov--support-remote-sync/_milestone.md",
            "rn/_archive",
            "rn/_archive/abc--old.md",
            "my_proj2/0bc/a--x.md",
            "rn/0bc/a---leading-dash.md",
        ] {
            assert!(allowed(ok, 2026), "{ok}");
        }
    }

    /// Hostile names: every case, normalisation, separator and device
    /// variant of an internal or outside path, and names that alias an
    /// allowed one on a case-insensitive or normalising file system.
    #[test]
    fn hostile_names_are_refused() {
        let nfd_e = "e\u{301}"; // é decomposed
        let hostile = [
            "",
            "/",
            "/etc/passwd",
            "../x",
            "rn/../../x",
            "rn/./a--b.md",
            "rn//a--b.md",
            "rn/0bc/",
            ".",
            "..",
            ".pijul",
            ".pijul/pristine/db",
            ".pijul-runes",
            ".pijul-runes/pristine/db",
            ".PIJUL-RUNES/changes",
            ".PIJUL/planted",
            ".Pijul/runes-recorded",
            ".pijuL",
            ".pijul./x",
            ".pijul /x",
            "XPIJUL/planted",
            ".git/config",
            ".jj/repo",
            ".runes/config.kdl",
            ".runes/keys/../x",
            ".RUNES/keys",
            ".Mailmap",
            ".mailmap.",
            ".mailmap ",
            "RN/0bc/a--b.md",
            "Rn",
            "rn/0BC/a--b.md",
            "rn/0bc/A--b.md",
            "rn/0bc/a--B.md",
            "rn/0bc/a--b.MD",
            "rn/0bc/a--b.md.",
            "rn/0bc/a--b.md ",
            "rn/0bc/a--b.md/x",
            "rn/0bc/a--b\\c.md",
            "rn\\0bc\\a--b.md",
            "rn/0bc/a--b\0.md",
            "rn/0bc/a--b\u{2215}c.md",
            "rn/0bc/a--b\u{ff0f}c.md",
            "rn/0bc/a--caf\u{e9}.md",
            "rn/0bc/a--b\u{200b}.md",
            "rn./a--b.md",
            "rn /a--b.md",
            "con",
            "aux/a--b.md",
            "com1",
            "lpt9/a--b.md",
            "rn/0bc/_Milestone.md",
            "rn/0bc/x--y/_milestone.md/z",
            "rn/0bc/x--y/0bc",
            "rn/0bc/0bc/a--b.md",
            "rn/0bc.0/a--b.md",
            "rn/_ARCHIVE/a--b.md",
            "rn/_archive/0bc/a--b.md",
            "rn/a.md",
            "rn/notes.txt",
            "notes.txt",
            "rn/-x--y.md",
            "rn/0bc/--y.md",
            "rn/0bc/x--.md",
            ".runes/keys/abc.kdl",
        ];
        let decomposed = format!("rn/0bc/a--caf{nfd_e}.md");
        for bad in hostile.iter().copied().chain([decomposed.as_str()]) {
            assert!(!allowed(bad, 2026), "{bad:?}");
        }
        let lower_key = format!(".runes/keys/{}-abcdefghijklmnop.kdl", KEY.to_lowercase());
        assert!(!allowed(&lower_key, 2026));
    }

    #[test]
    fn directories_runes_makes() {
        assert_eq!(
            bookkeeping_entry("rn", 2026),
            Some(("runes: project rn".into(), 1_767_225_600))
        );
        assert_eq!(
            bookkeeping_entry(".runes/keys", 2030).unwrap().1,
            super::CLAIMS_DIR_TIMESTAMP
        );
        let (msg, secs) = bookkeeping_entry("rn/0bc", 2026).unwrap();
        assert_eq!(msg, "runes: bucket rn/0bc");
        assert_eq!(secs % 86_400, 0);
        for none in [
            "rn/_archive",
            "rn/0bc/a--b",
            ".kinds",
            "Rn",
            "rn/zzzz",
            ".runes/x",
        ] {
            assert_eq!(bookkeeping_entry(none, 2026), None, "{none}");
        }
    }
}
