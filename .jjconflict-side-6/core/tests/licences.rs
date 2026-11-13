//! Every third-party crate in the build is under a licence Runes
//! (GPL-3.0-or-later) can link, read from `cargo metadata`.

use std::process::Command;

/// Licences a dependency may carry (SPDX ids).
const ALLOWED: &[&str] = &[
    "MIT",
    "Apache-2.0",
    "Apache-2.0 WITH LLVM-exception",
    "BSD-2-Clause",
    "BSD-3-Clause",
    "ISC",
    "Zlib",
    "Unlicense",
    "MPL-2.0",
    "CC0-1.0",
    "Unicode-3.0",
    "GPL-2.0-or-later",
    "GPL-3.0",
    "GPL-3.0-only",
    "GPL-3.0-or-later",
];

/// Known exceptions, each with the rune that owns it.
const EXCEPTIONS: &[(&str, &str, &str)] = &[(
    "pijul-macros",
    "GPL-2.0",
    "rn-4wp: proc-macro crate of pijul-core, GPL-2.0-only; runs at build time, not linked",
)];

fn allowed_term(term: &str) -> bool {
    ALLOWED.contains(&term.trim().trim_matches(|c| c == '(' || c == ')'))
}

/// An SPDX expression is acceptable when one of its `OR` alternatives has
/// every `AND` part allowed. Old `A/B` spellings mean `A OR B`.
fn allowed(expr: &str) -> bool {
    // A top-level `(A OR B) AND C`: each AND part must hold on its own.
    if expr.contains(") AND ") || expr.contains("AND (") {
        return expr.split(" AND ").all(|part| {
            part.trim()
                .trim_matches(|c| c == '(' || c == ')')
                .split(" OR ")
                .any(allowed_term)
        });
    }
    expr.replace('/', " OR ")
        .split(" OR ")
        .any(|alt| alt.split(" AND ").all(allowed_term))
}

#[test]
fn licences() {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let output = Command::new(cargo)
        .args(["metadata", "--format-version", "1", "--offline"])
        // Every feature: optional crates (jj-lib for `migrate-jj`) count.
        .arg("--all-features")
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("run cargo metadata");
    assert!(
        output.status.success(),
        "cargo metadata failed (run `cargo fetch` once): {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let meta: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let members: Vec<&str> = meta["workspace_members"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    let resolved: Vec<&str> = meta["resolve"]["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|n| n["id"].as_str())
        .collect();
    let mut bad = Vec::new();
    let mut checked = 0;
    for package in meta["packages"].as_array().unwrap() {
        let id = package["id"].as_str().unwrap();
        if members.contains(&id) || !resolved.contains(&id) {
            continue;
        }
        checked += 1;
        let name = package["name"].as_str().unwrap();
        let licence = package["license"].as_str().unwrap_or("");
        if EXCEPTIONS
            .iter()
            .any(|(n, l, _)| *n == name && *l == licence)
        {
            continue;
        }
        if !allowed(licence) {
            bad.push(format!("{name} {}: {licence:?}", package["version"]));
        }
        // Pijul's other crates (and its SSH stack) stay out of the build.
        if (name.starts_with("pijul-") && name != "pijul-core" && name != "pijul-macros")
            || name == "libpijul"
            || name.starts_with("thrussh")
        {
            bad.push(format!("{name}: only pijul-core may be linked from Pijul"));
        }
    }
    assert!(checked > 50, "only {checked} packages checked");
    assert!(bad.is_empty(), "licences not allowed:\n{}", bad.join("\n"));
}

#[test]
fn licence_expressions() {
    assert!(allowed("MIT OR Apache-2.0"));
    assert!(allowed("MIT/Apache-2.0"));
    assert!(allowed("(MIT OR Apache-2.0) AND Unicode-3.0"));
    assert!(allowed("MIT OR Apache-2.0 OR LGPL-2.1-or-later"));
    assert!(!allowed("GPL-2.0"));
    assert!(!allowed("GPL-2.0-only"));
    assert!(!allowed("(MIT OR Apache-2.0) AND GPL-2.0-only"));
    assert!(!allowed(""));
    assert!(!allowed("LGPL-2.1-only"));
}
