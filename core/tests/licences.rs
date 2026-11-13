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
    "rn-4wp, Licence: proc-macro crate that pijul-core depends on, published GPL-2.0-only. \
     Open question, not resolved: whether its licence reaches a distributed binary",
)];

/// The licence every workspace member declares (LICENSE, rn-zl3).
const OWN_LICENCE: &str = "GPL-3.0-or-later";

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

/// Pijul's other crates (and its SSH stack) stay out of the build.
fn forbidden(name: &str) -> bool {
    (name.starts_with("pijul-") && name != "pijul-core" && name != "pijul-macros")
        || name == "libpijul"
        || name.starts_with("thrussh")
}

/// Problems in `cargo metadata --all-features` output: a workspace member
/// not declaring [`OWN_LICENCE`], a resolved
/// third-party package under a licence not allowed, a forbidden crate in
/// the resolve graph, or one a workspace member declares in any form
/// (optional, behind a feature, any kind, any target), resolved or not.
///
/// Not visible here: C code that `-sys` crates bundle, which cargo
/// metadata reports under the Rust crate's licence. The one in this build
/// is `libgit2-sys` (pijul-core's `git2` feature): libgit2 is GPL-2.0 with
/// a linking exception, which permits linking it into Runes.
fn problems(meta: &serde_json::Value) -> (Vec<String>, usize) {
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
        let name = package["name"].as_str().unwrap();
        if members.contains(&id) {
            if package["license"].as_str() != Some(OWN_LICENCE) {
                bad.push(format!("{name} must declare license = \"{OWN_LICENCE}\""));
            }
            for dep in package["dependencies"].as_array().into_iter().flatten() {
                let dep_name = dep["name"].as_str().unwrap_or("");
                if forbidden(dep_name) {
                    bad.push(format!(
                        "{name} declares {dep_name}: only pijul-core may be linked from Pijul"
                    ));
                }
            }
            continue;
        }
        if !resolved.contains(&id) {
            continue;
        }
        checked += 1;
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
        if forbidden(name) {
            bad.push(format!("{name}: only pijul-core may be linked from Pijul"));
        }
    }
    (bad, checked)
}

#[test]
fn licences() {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    // Every feature of every member: an optional dependency behind a
    // feature that is off by default is still checked.
    let output = Command::new(cargo)
        .args([
            "metadata",
            "--format-version",
            "1",
            "--offline",
            "--all-features",
        ])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .expect("run cargo metadata");
    assert!(
        output.status.success(),
        "cargo metadata failed (run `cargo fetch` once): {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let meta: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let (bad, checked) = problems(&meta);
    assert!(checked > 50, "only {checked} packages checked");
    assert!(bad.is_empty(), "licences not allowed:\n{}", bad.join("\n"));
}

/// A forbidden crate a member only declares (optional, behind a feature
/// that is off) is caught even when it is not in the resolve graph.
#[test]
fn a_feature_gated_forbidden_dependency_is_caught() {
    let meta = serde_json::json!({
        "workspace_members": ["path+file:///w/core#runes-core@0.1.0"],
        "resolve": {"nodes": [{"id": "path+file:///w/core#runes-core@0.1.0"}]},
        "packages": [{
            "id": "path+file:///w/core#runes-core@0.1.0",
            "name": "runes-core",
            "license": "GPL-3.0-or-later",
            "dependencies": [
                {"name": "pijul-core", "optional": false, "kind": null},
                {"name": "pijul-remote", "optional": true, "kind": null}
            ]
        }]
    });
    let (bad, _) = problems(&meta);
    assert_eq!(bad.len(), 1, "{bad:?}");
    assert!(bad[0].contains("pijul-remote"), "{bad:?}");
}

/// A workspace member without the project's licence is reported.
#[test]
fn a_member_without_the_project_licence_is_caught() {
    let meta = serde_json::json!({
        "workspace_members": ["path+file:///w/cli#runes@0.1.0"],
        "resolve": {"nodes": [{"id": "path+file:///w/cli#runes@0.1.0"}]},
        "packages": [{
            "id": "path+file:///w/cli#runes@0.1.0",
            "name": "runes",
            "license": null,
            "dependencies": []
        }]
    });
    let (bad, _) = problems(&meta);
    assert_eq!(bad.len(), 1, "{bad:?}");
    assert!(bad[0].contains("GPL-3.0-or-later"), "{bad:?}");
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
