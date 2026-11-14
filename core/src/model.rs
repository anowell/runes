use crate::{Error, Result};
use std::cell::Cell;
use std::fs;
use std::path::{Path, PathBuf};

const BASE32: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";

thread_local! {
    static PARSES: Cell<usize> = const { Cell::new(0) };
}

/// How many rune documents this thread has parsed (test hook: resolving an
/// id must parse none).
pub fn parse_count() -> usize {
    PARSES.with(Cell::get)
}

#[derive(Clone, Debug, Default)]
pub struct RuneDoc {
    pub kind: String,
    pub id: String,
    pub status: String,
    pub assignee: Option<String>,
    pub labels: Vec<String>,
    pub milestone: Option<String>,
    pub relations: Vec<(String, String)>,
    pub deps: Vec<String>,
    pub frontmatter_extra: Vec<String>,
    /// Archived runes are hidden from lists by default. Archiving is a
    /// frontmatter flag, so the rune keeps its path (rn-ypb).
    pub archived: bool,
    /// A deleted rune is a tombstone: `deleted #true` beside `archived #true`,
    /// file kept (rn-zzo; removing the file diverges between replicas). It is
    /// hidden everywhere except `--with-deleted` and `show <id>` by full id.
    pub deleted: bool,
    pub title: String,
    pub body: String,
    pub path: PathBuf,
}

#[derive(Clone, Debug)]
pub struct ParsedId {
    pub project: String,
    pub short: String,
    pub full: String,
}

pub fn parse_full_id(id: &str) -> Result<ParsedId> {
    let (project, short) = id
        .split_once('-')
        .ok_or_else(|| Error::new(format!("Invalid id '{id}', expected <project>-<short>")))?;
    if project.is_empty() || short.is_empty() {
        return Err(Error::new(format!("Invalid id '{id}'")));
    }
    Ok(ParsedId {
        project: project.to_string(),
        short: short.to_string(),
        full: id.to_string(),
    })
}

pub fn slugify(title: &str) -> String {
    let mut out = String::new();
    let mut prev_dash = false;
    for c in title.chars() {
        let lower = c.to_ascii_lowercase();
        if lower.is_ascii_alphanumeric() {
            out.push(lower);
            prev_dash = false;
        } else if !prev_dash {
            out.push('-');
            prev_dash = true;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    // A title that starts with punctuation or an emoji gives no leading dash
    // (`<id>--<slug>` keeps exactly two).
    let out = out.trim_start_matches('-').to_string();
    if out.is_empty() {
        "untitled".to_string()
    } else {
        out
    }
}

fn extract_quoted_values(line: &str) -> Vec<String> {
    let mut values = Vec::new();
    let mut start = 0usize;
    while let Some(open_rel) = line[start..].find('"') {
        let open = start + open_rel + 1;
        if let Some(close_rel) = line[open..].find('"') {
            let close = open + close_rel;
            values.push(line[open..close].to_string());
            start = close + 1;
        } else {
            break;
        }
    }
    values
}

fn extract_first_quoted_value(line: &str) -> Option<String> {
    extract_quoted_values(line).into_iter().next()
}

fn find_root_line_index(fm_lines: &[String]) -> Option<usize> {
    fm_lines.iter().position(|line| !line.trim().is_empty())
}

/// The root node: the frontmatter's first node, a kind (a bare identifier,
/// not indented) whose first argument is the quoted rune id. A field placed
/// above it (`  status "todo"`, as a merge can draw one) is not taken for
/// the root: the frontmatter is invalid, and the file is reported so, with
/// the id its name gives.
fn parse_root_line(line: &str, doc: &mut RuneDoc) -> Result<()> {
    let trimmed = line.trim();
    let mut parts = trimmed.splitn(2, char::is_whitespace);
    let kind = parts
        .next()
        .ok_or_else(|| Error::new("frontmatter missing root node kind"))?;
    let arg = parts.next().unwrap_or("").trim_start();
    let is_ident = kind.chars().next().is_some_and(|c| c.is_ascii_alphabetic())
        && kind
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    // An indented line is a field unless it opens the root's block (a
    // field drawn above the root line by a conflict is not the root).
    let indented_field = line.starts_with(char::is_whitespace) && !trimmed.ends_with('{');
    if indented_field || !is_ident || !arg.starts_with('"') {
        return Err(Error::new(format!(
            "frontmatter must start with the root node (`<kind> \"<id>\" {{`), not `{trimmed}`"
        )));
    }
    doc.kind = kind.to_string();
    if let Some(id_value) = extract_first_quoted_value(trimmed) {
        doc.id = id_value;
    } else {
        return Err(Error::new("frontmatter missing rune id"));
    }
    Ok(())
}

fn collect_block_lines(fm_lines: &[String], root_idx: usize) -> Vec<String> {
    let mut block_lines = Vec::new();
    let root_line = fm_lines.get(root_idx).map(|line| line.trim()).unwrap_or("");
    let mut depth = root_line.matches('{').count() as i32;
    depth -= root_line.matches('}').count() as i32;
    let mut collecting = depth > 0;
    for line in fm_lines.iter().skip(root_idx + 1) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if !collecting {
            if trimmed.contains('{') {
                collecting = true;
                depth += trimmed.matches('{').count() as i32;
                depth -= trimmed.matches('}').count() as i32;
            }
            continue;
        }
        let opens = trimmed.matches('{').count() as i32;
        let closes = trimmed.matches('}').count() as i32;
        if trimmed == "}" && depth <= 1 {
            break;
        }
        // A line inside a child's block keeps its depth below the root's
        // children, so a rewrite does not flatten a nested node (CLI fuzz
        // 0xf9019: `comment` reindented a person's `    k "v"`).
        let level = if trimmed.starts_with('}') {
            depth - 1
        } else {
            depth
        };
        let indent = "  ".repeat((level - 1).max(0) as usize);
        block_lines.push(format!("{indent}{trimmed}"));
        depth += opens;
        depth -= closes;
    }
    block_lines
}

fn parse_block_lines(block_lines: &[String], doc: &mut RuneDoc) {
    let mut in_relations = false;
    for line in block_lines {
        if in_relations {
            if line == "}" {
                in_relations = false;
                continue;
            }
            parse_relation_line(doc, line.trim());
            continue;
        }
        if line == "relations {" {
            in_relations = true;
            continue;
        }
        if parse_property_line(doc, line) {
            continue;
        }
        doc.frontmatter_extra.push(line.clone());
    }
}

fn parse_property_line(doc: &mut RuneDoc, trimmed: &str) -> bool {
    if trimmed.starts_with("status ") {
        if let Some(value) = extract_first_quoted_value(trimmed) {
            // Normalized on read, so a store still holding the pre-substate
            // vocabulary reaches the cache and every consumer as core states.
            doc.status = crate::state::normalize(&value);
            return true;
        }
    }
    if trimmed.starts_with("assignee ") {
        if let Some(value) = extract_first_quoted_value(trimmed) {
            if value.eq_ignore_ascii_case("none") {
                doc.assignee = None;
            } else {
                doc.assignee = Some(value);
            }
            return true;
        }
    }
    if trimmed.starts_with("label ") || trimmed.starts_with("labels ") {
        doc.labels.extend(extract_quoted_values(trimmed));
        return true;
    }
    if trimmed.starts_with("milestone ") {
        doc.milestone = extract_quoted_values(trimmed).into_iter().next();
        return true;
    }
    if trimmed.starts_with("dep ") {
        if let Some(value) = extract_first_quoted_value(trimmed) {
            doc.deps.push(value);
            return true;
        }
    }
    if trimmed == "archived" || trimmed.starts_with("archived ") {
        let value = trimmed.trim_start_matches("archived").trim();
        doc.archived = matches!(value, "" | "#true" | "true" | "\"true\"");
        return true;
    }
    if trimmed == "deleted" || trimmed.starts_with("deleted ") {
        let value = trimmed.trim_start_matches("deleted").trim();
        doc.deleted = matches!(value, "" | "#true" | "true" | "\"true\"");
        return true;
    }
    if trimmed.starts_with("deps ") {
        doc.deps.extend(extract_quoted_values(trimmed));
        return true;
    }
    false
}

fn parse_relation_line(doc: &mut RuneDoc, trimmed: &str) {
    let mut parts = trimmed.split_whitespace();
    if let Some(kind) = parts.next() {
        if let Some(rest) = trimmed.strip_prefix(kind) {
            let vals = extract_quoted_values(rest);
            if let Some(id) = vals.first() {
                doc.relations.push((kind.to_string(), id.to_string()));
            }
        }
    }
}

pub fn parse_doc(path: &Path) -> Result<RuneDoc> {
    let text = fs::read_to_string(path)?;
    parse_doc_text(&text, path)
}

/// True when `text` opens with a `---` frontmatter fence, i.e. it is a full rune
/// doc rather than a bare body.
pub fn has_frontmatter(text: &str) -> bool {
    text.lines().next().map(|line| line.trim()) == Some("---")
}

/// Parse rune doc text that is not (yet) the canonical file at `path`, e.g. a doc
/// supplied to `--file` or a draft held aside after a failed editor edit. `path` is
/// only used for error messages and the resulting doc's path.
pub fn parse_doc_text(text: &str, path: &Path) -> Result<RuneDoc> {
    PARSES.with(|n| n.set(n.get() + 1));
    let mut lines = text.lines();
    let first = lines
        .next()
        .ok_or_else(|| Error::new(format!("{} is empty", path.display())))?;
    if first.trim() != "---" {
        return Err(Error::new(format!(
            "{} is missing frontmatter start '---'",
            path.display()
        )));
    }

    let mut fm_lines = Vec::new();
    let mut body_lines = Vec::new();
    let mut in_fm = true;
    for line in lines {
        if in_fm && line.trim() == "---" {
            in_fm = false;
            continue;
        }
        if in_fm {
            fm_lines.push(line.to_string());
        } else {
            body_lines.push(line.to_string());
        }
    }

    if in_fm {
        return Err(Error::new(format!(
            "{} is missing frontmatter closing '---'",
            path.display()
        )));
    }

    let mut doc = RuneDoc {
        path: path.to_path_buf(),
        status: "todo".to_string(),
        ..Default::default()
    };

    let root_idx = find_root_line_index(&fm_lines)
        .ok_or_else(|| Error::new(format!("{} frontmatter missing root node", path.display())))?;
    parse_root_line(&fm_lines[root_idx], &mut doc)?;
    let block_lines = collect_block_lines(&fm_lines, root_idx);
    parse_block_lines(&block_lines, &mut doc);

    if doc.id.is_empty() {
        return Err(Error::new(format!(
            "{} frontmatter missing rune id",
            path.display()
        )));
    }

    let mut title = String::new();
    for line in &body_lines {
        if let Some(rest) = line.strip_prefix("# ") {
            title = rest.trim().to_string();
            break;
        }
    }
    if title.is_empty() {
        title = doc.id.clone();
    }
    doc.title = title;
    doc.body = body_lines.join("\n");
    Ok(doc)
}

pub fn render_doc(doc: &RuneDoc) -> String {
    let mut out = String::new();
    out.push_str("---\n");
    out.push_str(&format!("{} \"{}\"", doc.kind, doc.id));
    out.push_str(" {\n");
    out.push_str(&format!("  status \"{}\"\n", doc.status));
    if let Some(assignee) = &doc.assignee {
        out.push_str(&format!("  assignee \"{assignee}\"\n"));
    }
    if !doc.labels.is_empty() {
        out.push_str("  labels");
        for label in &doc.labels {
            out.push_str(&format!(" \"{label}\""));
        }
        out.push('\n');
    }
    if let Some(milestone) = &doc.milestone {
        out.push_str(&format!("  milestone \"{milestone}\"\n"));
    }
    if !doc.relations.is_empty() {
        out.push_str("  relations {\n");
        for (kind, id) in &doc.relations {
            out.push_str(&format!("    {kind} \"{id}\"\n"));
        }
        out.push_str("  }\n");
    }
    for dep in &doc.deps {
        out.push_str(&format!("  dep \"{dep}\"\n"));
    }
    if doc.archived {
        out.push_str("  archived #true\n");
    }
    if doc.deleted {
        out.push_str("  deleted #true\n");
    }
    for line in &doc.frontmatter_extra {
        if line.is_empty() {
            out.push('\n');
        } else {
            out.push_str("  ");
            out.push_str(line);
            out.push('\n');
        }
    }
    out.push_str("}\n");
    out.push_str("---\n\n");
    // Trimmed so repeated parse/render cycles don't accumulate blank lines
    let body = doc.body.trim_start_matches('\n');
    out.push_str(body);
    if !body.ends_with('\n') {
        out.push('\n');
    }
    out
}

/// Create a new rune doc with a specific kind and body template.
pub fn new_rune_doc(
    id: &str,
    kind: &str,
    title: &str,
    body_template: &str,
    milestone: Option<&str>,
) -> RuneDoc {
    let body = format!("# {title}\n\n{body_template}");
    RuneDoc {
        kind: kind.to_string(),
        id: id.to_string(),
        status: "todo".to_string(),
        labels: Vec::new(),
        milestone: milestone.map(|s| s.to_string()),
        relations: Vec::new(),
        deps: Vec::new(),
        frontmatter_extra: Vec::new(),
        archived: false,
        deleted: false,
        assignee: None,
        title: title.to_string(),
        body,
        path: PathBuf::new(),
    }
}

pub fn new_milestone_doc(id: &str, title: &str, body_template: &str) -> RuneDoc {
    let body = format!("# {title}\n\n{body_template}");
    RuneDoc {
        kind: "milestone".to_string(),
        id: id.to_string(),
        status: "todo".to_string(),
        labels: Vec::new(),
        milestone: None,
        relations: Vec::new(),
        deps: Vec::new(),
        frontmatter_extra: Vec::new(),
        archived: false,
        deleted: false,
        assignee: None,
        title: title.to_string(),
        body,
        path: PathBuf::new(),
    }
}

pub fn replace_title(body: &str, title: &str) -> String {
    let mut replaced = false;
    let mut out = Vec::new();
    for line in body.lines() {
        if !replaced && line.starts_with("# ") {
            out.push(format!("# {title}"));
            replaced = true;
        } else {
            out.push(line.to_string());
        }
    }
    if !replaced {
        out.insert(0, format!("# {title}"));
    }
    let mut joined = out.join("\n");
    if !joined.ends_with('\n') {
        joined.push('\n');
    }
    joined
}

/// Extract the title from the body's first H1 line, if any.
pub fn extract_body_title(body: &str) -> Option<String> {
    for line in body.lines() {
        if let Some(rest) = line.strip_prefix("# ") {
            let trimmed = rest.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

/// Ensure the body has an H1 title line. If missing, reinsert the given title.
/// Returns the (possibly updated) body and the effective title.
pub fn ensure_title(body: &str, original_title: &str) -> (String, String) {
    match extract_body_title(body) {
        Some(new_title) => (body.to_string(), new_title),
        None => {
            let restored = replace_title(body, original_title);
            (restored, original_title.to_string())
        }
    }
}

pub fn discover_project_docs(project_root: &Path) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    walk_markdown(project_root, &mut out)?;
    Ok(out)
}

fn walk_markdown(dir: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    if !dir.exists() {
        return Ok(());
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let file_name = entry.file_name().to_string_lossy().to_string();
        if path.is_dir() {
            if file_name == ".git"
                || file_name == ".jj"
                || file_name.starts_with(".pijul")
                || file_name == ".kinds"
            {
                continue;
            }
            walk_markdown(&path, out)?;
        } else if path.extension().and_then(|s| s.to_str()) == Some("md") {
            out.push(path);
        }
    }
    Ok(())
}

/// Shortest length of a new id: two replicas that each create 100 runes
/// between syncs then share an id about once in 3,400 syncs (rn-6at).
pub const MIN_ID_LEN: usize = 5;

/// Length of a new id in a project holding `runes` runes: 5 characters,
/// 6 from 32^3 = 32,768 runes and 7 from 32^4 = 1,048,576: the project
/// never holds more than 32^(L-2) runes, so a fresh id's chance of matching
/// an existing one (unseen on another replica) stays under 1 in 1,024.
pub fn id_len(runes: usize) -> usize {
    let mut len = MIN_ID_LEN;
    while runes >= 1usize << (5 * len - 10) {
        len += 1;
    }
    len
}

/// A random short id of `len` base32 characters, from the OS's randomness.
pub fn random_short_id(len: usize) -> Result<String> {
    let mut bytes = vec![0u8; len];
    crate::engine::os_random(&mut bytes)?;
    // 32 divides 256, so masking keeps every character equally likely.
    Ok(bytes
        .iter()
        .map(|b| BASE32[(*b & 31) as usize] as char)
        .collect())
}

/// A new short id of `len` characters that `taken` does not report.
pub fn next_short_id(len: usize, taken: &mut dyn FnMut(&str) -> Result<bool>) -> Result<String> {
    for _ in 0..100 {
        let short = random_short_id(len)?;
        if !taken(&short)? {
            return Ok(short);
        }
    }
    Err(Error::new(
        "Failed to generate unique ID after many attempts",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    // Tests run in parallel, so a clock reading is not unique enough for a filename.
    fn write_temp_doc(contents: &str) -> PathBuf {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let unique = NEXT.fetch_add(1, Ordering::Relaxed);
        let mut path = std::env::temp_dir();
        path.push(format!("runes-test-doc-{}-{unique}.md", std::process::id()));
        fs::write(&path, contents).expect("write temp doc");
        path
    }

    /// A field drawn above the root line is not the root: no rune with id
    /// `todo` (review of rn-ghj, `list` showed one).
    #[test]
    fn field_above_the_root_line_is_invalid_not_the_root() {
        let text = "---\n  status \"todo\"\ntask \"proj-abcde\" {\n  labels \"x\"\n}\n---\n\n# T\n";
        let err = parse_doc_text(text, Path::new("proj/0bd/abcde--t.md")).unwrap_err();
        assert!(err.to_string().contains("root node"), "{err}");
        let ok = "---\ntask \"proj-abcde\" {\n  status \"todo\"\n}\n---\n\n# T\n";
        let doc = parse_doc_text(ok, Path::new("proj/0bd/abcde--t.md")).unwrap();
        assert_eq!((doc.kind.as_str(), doc.id.as_str()), ("task", "proj-abcde"));
        let entry = crate::index::scan::entry("proj/0bd/abcde--t.md", text);
        assert_eq!(entry.id, "proj-abcde");
    }

    #[test]
    fn parse_new_frontmatter_nodes() {
        let contents = r#"---
	task "runes-test" {
  status "done"
  assignee "tester"
  labels "infra" "cli"
  milestone "runes-m01"
  relations {
    blocks "runes-other"
  }
  dep "runes-rf1"
  dep "runes-tnv"
}
---
# Title
Body
"#;
        let path = write_temp_doc(contents);
        let doc = parse_doc(&path).expect("parse doc");
        assert_eq!(doc.id, "runes-test");
        assert_eq!(doc.kind, "task");
        // Legacy `done` on disk parses as the core state.
        assert_eq!(doc.status, "closed");
        assert_eq!(doc.assignee.as_deref(), Some("tester"));
        assert_eq!(doc.labels, vec!["infra", "cli"]);
        assert_eq!(doc.milestone.as_deref(), Some("runes-m01"));
        assert!(doc
            .relations
            .contains(&("blocks".to_string(), "runes-other".to_string())));
        let expected_deps = vec!["runes-rf1".to_string(), "runes-tnv".to_string()];
        assert_eq!(doc.deps, expected_deps);
        fs::remove_file(&path).unwrap();
    }

    #[test]
    fn new_ids_have_at_least_five_chars() {
        for runes in [0, 1, 999, 32_767] {
            assert_eq!(id_len(runes), 5, "{runes}");
        }
        for _ in 0..200 {
            let short = random_short_id(id_len(0)).unwrap();
            assert_eq!(short.len(), 5);
            assert!(short.bytes().all(|b| BASE32.contains(&b)), "{short}");
        }
    }

    #[test]
    fn id_length_grows_with_project_size() {
        assert_eq!(id_len(32_767), 5);
        assert_eq!(id_len(32_768), 6);
        assert_eq!(id_len(1_048_575), 6);
        assert_eq!(id_len(1_048_576), 7);
    }

    #[test]
    fn ids_in_same_instant_differ() {
        // The old generator seeded a xorshift from the clock, so two ids made
        // in the same nanosecond were equal. OS entropy has no such instant.
        let ids: Vec<String> = (0..1000).map(|_| random_short_id(5).unwrap()).collect();
        let distinct: std::collections::HashSet<&String> = ids.iter().collect();
        // 1000 draws from 32^5: a repeat has probability ~1.5%; two, ~0.01%.
        assert!(distinct.len() >= 998, "{} distinct of 1000", distinct.len());
        let threads: Vec<_> = (0..8)
            .map(|_| std::thread::spawn(|| random_short_id(8).unwrap()))
            .collect();
        let ids: std::collections::HashSet<String> =
            threads.into_iter().map(|t| t.join().unwrap()).collect();
        assert_eq!(ids.len(), 8);
    }

    #[test]
    fn next_short_id_skips_taken_ids() {
        let mut seen = Vec::new();
        let short = next_short_id(5, &mut |s| {
            seen.push(s.to_string());
            Ok(seen.len() < 3)
        })
        .unwrap();
        assert_eq!(seen.len(), 3);
        assert_eq!(seen.last(), Some(&short));
        assert!(next_short_id(5, &mut |_| Ok(true)).is_err());
    }

    /// Two replicas each create `m` ids between syncs; the expected number
    /// of ids both made is m^2 / 32^L (rn-6at): 0.31 per sync at L = 3,
    /// 0.0095 at L = 4, 0.0003 at L = 5. Simulated with the real generator
    /// at L = 3 and 4, where the rate is measurable in a few seconds; L = 5
    /// follows from the same arithmetic.
    #[test]
    fn cross_replica_id_collision_rate() {
        let m = 100;
        let collide = |len: usize, trials: usize| -> usize {
            let mut hits = 0;
            let mut a = std::collections::HashSet::with_capacity(m);
            for _ in 0..trials {
                a.clear();
                // Each replica's own ids are unique (local collisions retry).
                while a.len() < m {
                    a.insert(random_short_id(len).unwrap());
                }
                let mut b = std::collections::HashSet::with_capacity(m);
                while b.len() < m {
                    b.insert(random_short_id(len).unwrap());
                }
                hits += a.intersection(&b).count();
            }
            hits
        };
        // L = 3: expected 0.305 per sync; 2,000 trials → ~610 (sd ~25).
        let short = collide(3, 2_000) as f64 / 2_000.0;
        assert!((0.25..0.36).contains(&short), "L=3 rate {short}");
        // L = 4: expected 0.0095 per sync; 10k trials → ~95 (sd ~10).
        let four = collide(4, 10_000);
        assert!(
            (55..=140).contains(&four),
            "L=4: {four} shared ids in 10k syncs"
        );
    }

    #[test]
    fn archived_flag_round_trips() {
        let text = "---\ntask \"rn-abcde\" {\n  status \"todo\"\n  archived #true\n}\n---\n\n# T\n";
        let doc = parse_doc_text(text, Path::new("<test>")).unwrap();
        assert!(doc.archived);
        assert!(doc.frontmatter_extra.is_empty());
        assert_eq!(render_doc(&doc), text);
    }

    #[test]
    fn has_frontmatter_detects_full_docs() {
        assert!(has_frontmatter(
            "---\ntask \"runes-tfc\" {\n}\n---\n\n# T\n"
        ));
        assert!(!has_frontmatter("# Body only\n\nno frontmatter\n"));
        assert!(!has_frontmatter("\n---\ntask \"runes-tfc\" {\n}\n---\n"));
        assert!(!has_frontmatter(""));
    }

    #[test]
    fn render_of_parsed_doc_is_stable() {
        let contents = "---\ntask \"runes-tfc\" {\n  status \"todo\"\n}\n---\n\n# Title\n\nBody\n";
        let doc = parse_doc_text(contents, Path::new("<test>")).expect("parse");
        let rendered = render_doc(&doc);
        assert_eq!(rendered, contents);
        let reparsed = parse_doc_text(&rendered, Path::new("<test>")).expect("reparse");
        assert_eq!(render_doc(&reparsed), contents);
    }

    #[test]
    fn parse_normalizes_legacy_statuses_on_read() {
        let path = PathBuf::from("legacy.md");
        for (on_disk, expected) in [
            ("done", "closed"),
            ("in-progress", "wip"),
            ("in-progress:review", "wip:review"),
            ("wip:design", "wip:design"),
        ] {
            let contents =
                format!("---\ntask \"runes-lgc\" {{\n  status \"{on_disk}\"\n}}\n---\n\n# T\n");
            let doc = parse_doc_text(&contents, &path).expect("parse doc");
            assert_eq!(doc.status, expected, "status {on_disk}");
        }
    }

    #[test]
    fn render_new_frontmatter_nodes() {
        let doc = RuneDoc {
            kind: "task".to_string(),
            id: "runes-tfc".to_string(),
            status: "todo".to_string(),
            assignee: Some("anowell@gmail.com".to_string()),
            labels: vec!["infra".to_string(), "cli".to_string()],
            milestone: Some("runes-m01".to_string()),
            relations: vec![("blocks".to_string(), "runes-rf1".to_string())],
            deps: vec!["runes-rf2".to_string()],
            frontmatter_extra: vec!["notes \"quarantine\"".to_string()],
            archived: false,
            deleted: false,
            title: "test".to_string(),
            body: "# Title\n".to_string(),
            path: PathBuf::new(),
        };
        let rendered = render_doc(&doc);
        assert!(rendered.contains("task \"runes-tfc\""));
        assert!(rendered.contains("status \"todo\""));
        assert!(rendered.contains("assignee \"anowell@gmail.com\""));
        assert!(rendered.contains("labels \"infra\" \"cli\""));
        assert!(rendered.contains("milestone \"runes-m01\""));
        assert!(rendered.contains("relations {"));
        assert!(rendered.contains("dep \"runes-rf2\""));
        assert!(rendered.contains("notes \"quarantine\""));
    }

    #[test]
    fn extract_body_title_from_h1() {
        assert_eq!(
            extract_body_title("# My Title\n\nBody text"),
            Some("My Title".to_string())
        );
    }

    #[test]
    fn extract_body_title_none_when_missing() {
        assert_eq!(extract_body_title("No heading here\nJust body"), None);
    }

    #[test]
    fn extract_body_title_none_when_empty_h1() {
        assert_eq!(extract_body_title("# \n\nBody text"), None);
    }

    #[test]
    fn extract_body_title_uses_first_h1() {
        assert_eq!(
            extract_body_title("## Not this\n# First\n# Second"),
            Some("First".to_string())
        );
    }

    #[test]
    fn ensure_title_preserves_changed_title() {
        let body = "# New Title\n\nBody text\n";
        let (result_body, title) = ensure_title(body, "Old Title");
        assert_eq!(title, "New Title");
        assert!(result_body.contains("# New Title"));
        assert!(!result_body.contains("Old Title"));
    }

    #[test]
    fn ensure_title_restores_deleted_title() {
        let body = "Body text without heading\n";
        let (result_body, title) = ensure_title(body, "Original Title");
        assert_eq!(title, "Original Title");
        assert!(result_body.starts_with("# Original Title\n"));
        assert!(result_body.contains("Body text without heading"));
    }

    #[test]
    fn ensure_title_restores_when_h1_emptied() {
        let body = "# \n\nBody text\n";
        let (result_body, title) = ensure_title(body, "Original Title");
        assert_eq!(title, "Original Title");
        assert!(result_body.contains("# Original Title"));
    }

    #[test]
    fn replace_title_changes_existing_h1() {
        let body = "# Old Title\n\nBody\n";
        let result = replace_title(body, "New Title");
        assert!(result.contains("# New Title"));
        assert!(!result.contains("Old Title"));
        assert!(result.contains("Body"));
    }

    #[test]
    fn replace_title_inserts_h1_when_missing() {
        let body = "Body without heading\n";
        let result = replace_title(body, "Inserted Title");
        assert!(result.starts_with("# Inserted Title\n"));
        assert!(result.contains("Body without heading"));
    }

    #[test]
    fn title_roundtrip_through_parse_and_render() {
        let contents =
            "---\ntask \"proj-abc\" {\n  status \"todo\"\n}\n---\n\n# My Task\n\n## Summary\n";
        let path = write_temp_doc(contents);
        let doc = parse_doc(&path).expect("parse");
        assert_eq!(doc.title, "My Task");
        let rendered = render_doc(&doc);
        let path2 = write_temp_doc(&rendered);
        let doc2 = parse_doc(&path2).expect("re-parse");
        assert_eq!(doc2.title, "My Task");
        fs::remove_file(&path).unwrap();
        fs::remove_file(&path2).unwrap();
    }

    #[test]
    fn title_falls_back_to_id_when_no_h1() {
        let contents = "---\ntask \"proj-abc\" {\n  status \"todo\"\n}\n---\n\nBody only\n";
        let path = write_temp_doc(contents);
        let doc = parse_doc(&path).expect("parse");
        assert_eq!(doc.title, "proj-abc");
        fs::remove_file(&path).unwrap();
    }
}

/// One comment of a rune, where [`comments`] found it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommentSpan {
    /// The comment, without surrounding blank lines.
    pub text: String,
    /// Indices of its non-blank lines in the text given to [`comments`].
    pub lines: Vec<usize>,
}

/// The comments of a rune's text (its body, or the whole file): the
/// entries of its `## Comments` section, found as `runes comment` finds it
/// ([`crate::merge::comments_heading`]: exactly `## Comments`, outside a
/// code fence), ending at the next `#` or `##` heading outside a fence,
/// split on the `---` lines `runes comment` puts between entries (outside
/// fences). Use this rather than splitting the section by hand.
pub fn comments(text: &str) -> Vec<CommentSpan> {
    let lines: Vec<&str> = text.lines().collect();
    let Some(start) = crate::merge::comments_heading(lines.iter().copied()) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let mut current: Vec<usize> = Vec::new();
    let mut fence: Option<&str> = None;
    let flush = |current: &mut Vec<usize>, out: &mut Vec<CommentSpan>| {
        let text = current
            .iter()
            .map(|&i| lines[i])
            .collect::<Vec<_>>()
            .join("\n")
            .trim()
            .to_string();
        if !text.is_empty() {
            out.push(CommentSpan {
                text,
                lines: current
                    .iter()
                    .copied()
                    .filter(|&i| !lines[i].trim().is_empty())
                    .collect(),
            });
        }
        current.clear();
    };
    for (i, line) in lines.iter().enumerate().skip(start + 1) {
        let trimmed = line.trim_start();
        let marker = ["```", "~~~"].into_iter().find(|m| trimmed.starts_with(m));
        match (fence, marker) {
            (None, Some(m)) => fence = Some(m),
            (Some(open), Some(m)) if open == m => fence = None,
            _ => {}
        }
        if fence.is_none() && marker.is_none() {
            if line.starts_with("# ") || line.starts_with("## ") {
                break;
            }
            if line.trim_end() == "---" {
                flush(&mut current, &mut out);
                continue;
            }
        }
        current.push(i);
    }
    flush(&mut current, &mut out);
    out
}

#[cfg(test)]
mod comment_tests {
    use super::comments;

    #[test]
    fn comments_split_on_rules_outside_fences() {
        let body = "# T\n\n## Description\n\nx\n\n## Comments\n\nfirst\n\n---\n\nsecond\n```\n---\n```\n\n---\n\nthird\n\n## After\n\nnot a comment\n";
        let got = comments(body);
        let texts: Vec<_> = got.iter().map(|c| c.text.as_str()).collect();
        assert_eq!(texts, ["first", "second\n```\n---\n```", "third"]);
        assert_eq!(got[0].lines, vec![8]);
        assert_eq!(got[1].lines, vec![12, 13, 14, 15]);
        assert!(comments("# T\n\nno comments\n").is_empty());
        // A `## Comments` inside a fence is not the section.
        assert!(comments("```\n## Comments\nx\n```\n").is_empty());
    }
}
