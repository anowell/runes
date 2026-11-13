//! Filters that used to match nothing silently now say why (rn-eg2): an
//! unknown `--kind`, a `--project` the store does not have, a `--blocks` /
//! `--blocked-by` id that is no rune.

use runes_core::cache;
use runes_core::config::Store;
use runes_core::schema::load_schema;
use runes_core::{refs, Error, Result};

/// The kind a `--kind` filter names (`tasks` → `task`, `issue` → `task`,
/// a custom `spikes` → `spike`), or an error listing the kinds there are.
/// A kind is known when it is built in, declared by the store or the
/// project (`.kinds/`), or held by some rune of the store.
pub fn kind_filter(store: &Store, project: Option<&str>, value: &str) -> Result<String> {
    let lower = value.to_lowercase();
    let mut known = load_schema(&store.path, project)?.available_kinds();
    if project.is_none() {
        for name in projects(store) {
            for kind in load_schema(&store.path, Some(&name))?.available_kinds() {
                if !known.contains(&kind) {
                    known.push(kind);
                }
            }
        }
    }
    let singular = lower.strip_suffix('s').unwrap_or(&lower).to_string();
    for candidate in [lower.clone(), singular] {
        let candidate = if candidate == "issue" {
            "task".to_string()
        } else {
            candidate
        };
        if known.contains(&candidate) || held_by_a_rune(store, &candidate)? {
            return Ok(candidate);
        }
    }
    known.sort();
    Err(Error::new(format!(
        "unknown kind '{value}' (kinds: {})",
        known.join(", ")
    )))
}

fn held_by_a_rune(store: &Store, kind: &str) -> Result<bool> {
    let filter = cache::CacheFilter {
        kind: Some(kind.to_string()),
        archived: Some(cache::ArchivedMode::Include),
        ..cache::CacheFilter::default()
    };
    let page = cache::Page {
        limit: Some(1),
        ..cache::Page::default()
    };
    Ok(!cache::list(store, &filter, &page)?.rows.is_empty())
}

/// The store's projects: its top-level directories that are not hidden or
/// reserved.
/// The store's project directories, sorted.
pub fn project_names(store: &Store) -> Vec<String> {
    projects(store)
}

fn projects(store: &Store) -> Vec<String> {
    let mut out: Vec<String> = std::fs::read_dir(&store.path)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.path().is_dir())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| !n.starts_with('.') && !n.starts_with('_'))
        .collect();
    out.sort();
    out
}

/// `Ok` when `--project` names a project of the store.
pub fn project_exists(store: &Store, project: &str) -> Result<()> {
    if store.path.join(project).is_dir() {
        return Ok(());
    }
    let known = projects(store);
    Err(Error::new(format!(
        "no project '{project}' in store '{}' (projects: {})",
        store.name,
        if known.is_empty() {
            "none yet".to_string()
        } else {
            known.join(", ")
        }
    )))
}

/// `Ok` when a `--blocks` / `--blocked-by` id is a rune of the store.
pub fn rune_filter(store: &Store, flag: &str, id: &str) -> Result<()> {
    refs::check_target(store, flag, id)
}

/// A title as `new` and `edit --title` take it: one line with something on
/// it. The title becomes the body's heading and the file name's slug, so a
/// newline would carry the rest into the body.
pub fn title(value: &str) -> Result<()> {
    if value.trim().is_empty() {
        return Err(Error::new("a title cannot be empty"));
    }
    if value.contains(['\n', '\r']) {
        return Err(Error::new(
            "a title is one line; put further text in the body (-f <file>, or edit the file)",
        ));
    }
    Ok(())
}

/// A value a flag writes into the frontmatter (`--label`, `--status`,
/// `--assignee`, `--dep`, …). Frontmatter fields are read line by line as
/// plain quoted strings, so a quote, a backslash or a line break would make
/// the file invalid KDL or split the value.
pub fn field_value(flag: &str, value: &str) -> Result<()> {
    if value.trim().is_empty() {
        return Err(Error::new(format!("{flag} cannot be empty")));
    }
    if let Some(c) = value
        .chars()
        .find(|c| *c == '"' || *c == '\\' || c.is_control())
    {
        return Err(Error::new(format!(
            "{flag} '{}': a field value cannot hold {}",
            value.escape_debug(),
            match c {
                '"' => "a double quote".to_string(),
                '\\' => "a backslash".to_string(),
                c => format!("the control character {:?}", c),
            }
        )));
    }
    Ok(())
}
