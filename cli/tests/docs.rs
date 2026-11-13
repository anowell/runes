//! Keeps the docs honest: evidence they cite exists (rn-zl3).

use std::fs;
use std::path::{Path, PathBuf};

/// The docs whose citations are checked.
const DOCS: &[&str] = &["README.md", "AGENTS.md", "docs/framing.md", "docs/schema.md"];

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .to_path_buf()
}

fn read(rel: &str) -> String {
    fs::read_to_string(repo().join(rel)).unwrap_or_else(|e| panic!("{rel}: {e}"))
}

/// The text of every `code span` in `text`, fenced blocks included.
fn code_spans(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut parts = text.split('`');
    parts.next();
    while let Some(span) = parts.next() {
        if !span.is_empty() && !span.contains('\n') {
            out.push(span.to_string());
        }
        parts.next();
    }
    out
}

/// A span that names a file or directory of this repository.
fn repo_path(span: &str) -> Option<&str> {
    let roots = ["cli/", "core/", "benches/", "docs/"];
    let is_path = roots.iter().any(|r| span.starts_with(r))
        && !span.contains([' ', '<', '$', '*', ':'])
        && (span.ends_with('/') || Path::new(span).extension().is_some());
    is_path.then_some(span)
}

/// A span that names a Rust function (a test, mostly): `snake_case_name`
/// with at least two underscores, or `module::path::name`.
fn function_name(span: &str) -> Option<&str> {
    let last = span.rsplit("::").next()?;
    let snake = !last.is_empty()
        && last.starts_with(|c: char| c.is_ascii_lowercase())
        && last
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    let named = span.contains("::") || last.matches('_').count() >= 2;
    (snake && named && !span.contains(['/', ' '])).then_some(last)
}

fn rust_sources(dir: &Path, out: &mut String) {
    for entry in fs::read_dir(dir).unwrap().flatten() {
        let path = entry.path();
        let name = entry.file_name();
        if name == "target" || name.to_string_lossy().starts_with('.') {
            continue;
        }
        if path.is_dir() {
            rust_sources(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push_str(&fs::read_to_string(&path).unwrap());
        }
    }
}

/// Every repository path and Rust function a doc cites in a code span
/// exists. Markdown links to repository files are checked too.
#[test]
fn docs_claims_point_to_existing_evidence() {
    let mut sources = String::new();
    for dir in ["cli", "core", "benches"] {
        rust_sources(&repo().join(dir), &mut sources);
    }
    let mut missing = Vec::new();
    let mut checked = 0;
    for doc in DOCS {
        let text = read(doc);
        let base = Path::new(doc).parent().unwrap();
        for span in code_spans(&text) {
            if let Some(path) = repo_path(&span) {
                checked += 1;
                if !repo().join(path).exists() {
                    missing.push(format!("{doc}: path `{path}`"));
                }
            } else if let Some(name) = function_name(&span) {
                checked += 1;
                if !sources.contains(&format!("fn {name}(")) {
                    missing.push(format!("{doc}: function `{span}`"));
                }
            }
        }
        for link in text.split("](").skip(1) {
            let target = link.split([')', '#']).next().unwrap_or("");
            if target.is_empty() || target.contains("://") {
                continue;
            }
            checked += 1;
            if !repo().join(base).join(target).exists() {
                missing.push(format!("{doc}: link ({target})"));
            }
        }
    }
    assert!(checked > 20, "only {checked} citations found");
    assert!(missing.is_empty(), "cited but missing:\n{}", missing.join("\n"));
}

#[test]
fn citation_shapes() {
    assert_eq!(repo_path("core/tests/licences.rs"), Some("core/tests/licences.rs"));
    assert_eq!(repo_path("core/src/engine/"), Some("core/src/engine/"));
    assert_eq!(repo_path("cli/tests/support::TestEnv"), None);
    assert_eq!(repo_path("<project>/.kinds/<kind>.md"), None);
    assert_eq!(function_name("reads_never_walk_history"), Some("reads_never_walk_history"));
    assert_eq!(
        function_name("model::tests::cross_replica_id_collision_rate"),
        Some("cross_replica_id_collision_rate")
    );
    assert_eq!(function_name("rune_links"), None);
    assert_eq!(function_name("user.email"), None);
}

/// The README's "What is measured" table states gated `standard`-tier
/// targets exactly as `benches/targets.kdl` sets them.
#[test]
fn readme_benchmark_table_matches_targets() {
    let readme = read("README.md");
    let section = readme
        .split("\n## What is measured")
        .nth(1)
        .expect("README has a What is measured section");
    let section = section.split("\n## ").next().unwrap();
    let targets = read("benches/targets.kdl");
    let mut rows = 0;
    let mut wrong = Vec::new();
    for line in section.lines().filter(|l| l.starts_with("| `")) {
        let cells: Vec<&str> = line.split('|').map(str::trim).collect();
        let name = cells[1].trim_matches('`');
        let p95 = cells[3].trim_end_matches(" ms");
        rows += 1;
        let want = format!("target \"{name}\" tier=\"standard\" p95-ms={p95} gate=#true");
        if !targets.lines().any(|t| t.starts_with(&want)) {
            wrong.push(format!("{name} {p95} ms: no line `{want}`"));
        }
    }
    assert!(rows >= 10, "only {rows} rows read");
    assert!(wrong.is_empty(), "README table drifted:\n{}", wrong.join("\n"));
}
