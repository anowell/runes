//! Keeps the docs honest: evidence they cite exists (rn-zl3).

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Output;

mod support;
use support::TestEnv;

/// The docs whose citations are checked.
const DOCS: &[&str] = &[
    "README.md",
    "AGENTS.md",
    "docs/framing.md",
    "docs/schema.md",
    "docs/configuration.md",
    "docs/exchange-protocol.md",
];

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
    assert!(
        missing.is_empty(),
        "cited but missing:\n{}",
        missing.join("\n")
    );
}

#[test]
fn citation_shapes() {
    assert_eq!(
        repo_path("core/tests/licences.rs"),
        Some("core/tests/licences.rs")
    );
    assert_eq!(repo_path("core/src/engine/"), Some("core/src/engine/"));
    assert_eq!(repo_path("cli/tests/support::TestEnv"), None);
    assert_eq!(repo_path("<project>/.kinds/<kind>.md"), None);
    assert_eq!(
        function_name("reads_never_walk_history"),
        Some("reads_never_walk_history")
    );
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
    assert!(
        wrong.is_empty(),
        "README table drifted:\n{}",
        wrong.join("\n")
    );
}

/// Words split like a shell would, for the quoted titles quickstart shows.
fn shell_words(command: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut quoted = false;
    let mut any = false;
    for c in command.chars() {
        match c {
            '"' => {
                quoted = !quoted;
                any = true;
            }
            ' ' if !quoted => {
                if any {
                    words.push(std::mem::take(&mut word));
                    any = false;
                }
            }
            _ => {
                word.push(c);
                any = true;
            }
        }
    }
    if any {
        words.push(word);
    }
    words
}

/// Every `runes ...` invocation a guide shows: code spans that start with
/// `runes`, and lines that do, up to the comment or column gap after them.
fn invocations(text: &str) -> Vec<String> {
    let mut out: Vec<String> = code_spans(text)
        .into_iter()
        .filter(|s| s == "runes" || s.starts_with("runes "))
        .collect();
    for line in text.lines() {
        let line = line.trim_start();
        if line != "runes" && !line.starts_with("runes ") {
            continue;
        }
        let end = [line.find("  "), line.find(" #")]
            .into_iter()
            .flatten()
            .min()
            .unwrap_or(line.len());
        let command = &line[..end];
        // The header line: `runes - A local-first ...`.
        if command.starts_with("runes - ") {
            continue;
        }
        out.push(command.to_string());
    }
    out
}

/// The arguments of an invocation, placeholders filled: `<id>` becomes a
/// value and `[-m <msg>]` its contents.
fn invocation_args(command: &str) -> Vec<String> {
    shell_words(command.trim_start_matches("runes"))
        .into_iter()
        .map(|w| w.trim_matches(|c| c == '[' || c == ']').to_string())
        .map(|w| {
            if w.starts_with('<') {
                "x".to_string()
            } else {
                w
            }
        })
        .filter(|w| !w.is_empty())
        .collect()
}

/// Every `--flag` a guide names, in commands or in prose.
fn long_flags(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    for (i, _) in text.match_indices("--") {
        let rest = &text[i + 2..];
        let name: String = rest
            .chars()
            .take_while(|c| c.is_ascii_lowercase() || *c == '-')
            .collect();
        let before = text[..i].chars().last();
        if name.len() > 1 && before.is_none_or(|c| !c.is_alphanumeric() && c != '-') {
            out.push(format!("--{name}"));
        }
    }
    out.sort();
    out.dedup();
    out
}

fn run(env: &TestEnv, dir: &Path, args: &[&str]) -> Output {
    env.runes()
        .current_dir(dir)
        .args(args)
        .output()
        .expect("run runes")
}

fn stdout_ok(env: &TestEnv, dir: &Path, args: &[&str]) -> String {
    let out = run(env, dir, args);
    assert!(
        out.status.success(),
        "runes {}: {}",
        args.join(" "),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

/// Every guide `runes quickstart` writes (both audiences, before and after
/// setup) and the skill `runes init` installs names only subcommands and
/// flags the clap definition has: each invocation parses up to `--help`,
/// and each `--flag` named in prose appears in some command's help.
#[test]
fn quickstart_mentions_only_existing_commands() {
    let env = TestEnv::new("quickstart-commands");
    let home = env.home().to_path_buf();
    let work = home.join("work");
    fs::create_dir_all(&work).unwrap();

    let mut guides = Vec::new();
    for audience in ["--agent", "--human"] {
        guides.push(stdout_ok(&env, &work, &["quickstart", audience]));
    }
    stdout_ok(
        &env,
        &work,
        &["config", "set", "user.email", "test@runes.dev", "--global"],
    );
    stdout_ok(&env, &work, &["store", "init", "proj", "--default"]);
    stdout_ok(&env, &work, &["init", "--project", "demo"]);
    for audience in ["--agent", "--human"] {
        guides.push(stdout_ok(&env, &work, &["quickstart", audience]));
    }
    for skill in [
        ".claude/skills/runes/SKILL.md",
        ".agents/skills/runes/SKILL.md",
    ] {
        guides.push(fs::read_to_string(home.join(skill)).expect("skill installed"));
    }

    // Every subcommand's help, for the flags prose names.
    let top = stdout_ok(&env, &work, &["--help"]);
    let mut helps = top.clone();
    let commands: Vec<String> = top
        .split("Commands:")
        .nth(1)
        .unwrap()
        .split("Options:")
        .next()
        .unwrap()
        .lines()
        .filter_map(|l| l.split_whitespace().next().map(str::to_string))
        .filter(|c| c != "help")
        .collect();
    assert!(commands.len() > 10, "{commands:?}");
    for command in &commands {
        let help = stdout_ok(&env, &work, &[command, "--help"]);
        for line in help.split("Commands:").nth(1).unwrap_or("").lines() {
            if let Some(sub) = line.split_whitespace().next().filter(|s| *s != "help") {
                if line.starts_with("  ") && !sub.starts_with('-') {
                    helps.push_str(&stdout_ok(&env, &work, &[command, sub, "--help"]));
                }
            }
        }
        helps.push_str(&help);
    }

    let mut bad = Vec::new();
    let mut seen = 0;
    for guide in &guides {
        for command in invocations(guide) {
            let mut args = invocation_args(&command);
            args.push("--help".into());
            let args: Vec<&str> = args.iter().map(String::as_str).collect();
            seen += 1;
            let out = run(&env, &work, &args);
            if !out.status.success() {
                bad.push(format!(
                    "`{command}`: {}",
                    String::from_utf8_lossy(&out.stderr)
                        .lines()
                        .next()
                        .unwrap_or("")
                ));
            }
        }
        for flag in long_flags(guide) {
            if !helps.contains(&format!("{flag} ")) && !helps.contains(&format!("{flag}\n")) {
                bad.push(format!("flag {flag} is in no command's help"));
            }
        }
    }
    bad.sort();
    bad.dedup();
    assert!(seen > 50, "only {seen} invocations found");
    assert!(
        bad.is_empty(),
        "quickstart names what clap lacks:\n{}",
        bad.join("\n")
    );
}

#[test]
fn invocation_parsing() {
    assert_eq!(
        invocations("  runes list open      runes that aren't closed\n  runes edit <id> --title \"New title\"        # rename\n"),
        vec!["runes list open", "runes edit <id> --title \"New title\""]
    );
    assert_eq!(invocations("Run `runes init` here"), vec!["runes init"]);
    assert!(invocations("runes - A local-first issue tracker").is_empty());
    assert_eq!(
        invocation_args("runes commit [-m <msg>]"),
        vec!["commit", "-m", "x"]
    );
    assert_eq!(
        invocation_args("runes new \"Fix login bug\" --kind bug"),
        vec!["new", "Fix login bug", "--kind", "bug"]
    );
    assert_eq!(
        long_flags("--commit, -e or --no-commit; a-- b --x"),
        vec!["--commit", "--no-commit"]
    );
}

/// The exit codes `docs/schema.md` and `README.md` name for pull, push and
/// sync are the code's (`cli/src/sync.rs`), and every one the code has is
/// documented.
#[test]
fn exit_codes_in_docs_match_the_code() {
    let code = read("cli/src/sync.rs");
    let mut table: Vec<(String, i32)> = code
        .lines()
        .filter_map(|l| l.trim().strip_prefix("pub const EXIT_"))
        .filter_map(|rest| {
            let (name, value) = rest.split_once(": i32 = ")?;
            Some((name.to_string(), value.trim_end_matches(';').parse().ok()?))
        })
        .collect();
    table.sort_by_key(|(_, n)| *n);
    assert!(table.len() >= 6, "{table:?}");
    let schema = read("docs/schema.md");
    let section = schema
        .split("\n### Exit codes")
        .nth(1)
        .expect("schema.md has an Exit codes section")
        .split("\n### ")
        .next()
        .unwrap();
    let documented: Vec<(i32, String)> = section
        .lines()
        .filter(|l| l.starts_with("| ") && !l.starts_with("| Exit"))
        .filter_map(|l| {
            let cells: Vec<&str> = l.split('|').map(str::trim).collect();
            Some((
                cells[1].parse().ok()?,
                cells[2].trim_matches('`').to_string(),
            ))
        })
        .collect();
    let codes: Vec<i32> = documented.iter().map(|(n, _)| *n).collect();
    let want: Vec<i32> = table.iter().map(|(_, n)| *n).collect();
    assert_eq!(
        codes, want,
        "schema.md exit codes vs cli/src/sync.rs {table:?}"
    );
    // Each JSON code next to its exit is the one `error_kind` gives.
    for (n, json_code) in &documented {
        if json_code.starts_with('(') {
            continue;
        }
        assert!(
            code.contains(&format!("(\"{json_code}\", EXIT_")),
            "exit {n}: `{json_code}` is no code in sync.rs"
        );
    }
    // The README's list names the same codes.
    let readme = read("README.md");
    for n in &want {
        assert!(
            readme.contains(&format!("; {n} ")) || readme.contains(&format!(" {n} the")),
            "README does not name exit {n}"
        );
    }
}

/// Every key the JSON tables of `docs/schema.md` name (a code span in a
/// table row of the "JSON output" section) is written by the code as a JSON
/// key somewhere: `"key"` appears in the CLI's or the core's sources.
#[test]
fn json_keys_in_schema_exist_in_the_code() {
    let schema = read("docs/schema.md");
    let section = schema
        .split("\n## JSON output")
        .nth(1)
        .expect("schema.md has a JSON output section")
        .split("\n## Listing width")
        .next()
        .unwrap();
    let mut sources = String::new();
    for dir in ["cli/src", "core/src"] {
        rust_sources(&repo().join(dir), &mut sources);
    }
    let mut missing = Vec::new();
    let mut checked = 0;
    let mut by_command = false;
    for line in section.lines().filter(|l| l.starts_with('|')) {
        if line.starts_with("| Command") {
            by_command = true;
        } else if line.starts_with("| Key") || line.starts_with("| Exit") {
            by_command = false;
        }
        // In the per-command table the first cell names commands.
        let cells = if by_command {
            line.splitn(3, '|').nth(2).unwrap_or("")
        } else {
            line
        };
        for span in code_spans(cells) {
            let key = span.trim_end_matches('?');
            let is_key = key.len() > 1
                && key.starts_with(|c: char| c.is_ascii_lowercase())
                && key.chars().all(|c| c.is_ascii_alphanumeric());
            if !is_key {
                continue;
            }
            checked += 1;
            if !sources.contains(&format!("\"{key}\"")) {
                missing.push(key.to_string());
            }
        }
    }
    missing.sort();
    missing.dedup();
    assert!(checked > 60, "only {checked} keys read");
    assert!(
        missing.is_empty(),
        "keys documented but never written: {missing:?}"
    );
}
