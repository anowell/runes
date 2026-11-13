//! The test harness can never reach the real user's state.

use std::fs;
use std::path::Path;
use std::process::Output;

mod support;
use support::TestEnv;

fn entries(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .map(|e| e.file_name().to_string_lossy().to_string())
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

fn assert_refused(output: &Output, fake_real: &Path) {
    assert_eq!(
        output.status.code(),
        Some(70),
        "expected exit 70, got {:?}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("RUNES_TEST_GUARD"), "stderr: {stderr}");
    assert!(
        entries(fake_real).is_empty(),
        "guarded run wrote into the real home: {:?}",
        entries(fake_real)
    );
}

/// Writing commands that would create state in the home they resolve.
const WRITES: &[&[&str]] = &[
    &["config", "set", "user.email", "x@runes.dev", "--global"],
    &["init", "--project", "demo"],
    &["list"],
];

#[test]
fn isolation_guard_refuses_real_home() {
    // The fake "real" home stands in for the password-database home.
    let fake_real = TestEnv::new("guard-real");
    let other = TestEnv::new("guard-other");
    let work = other.home().join("work");
    fs::create_dir_all(&work).unwrap();

    for args in WRITES {
        // HOME is the real home and RUNES_HOME is unset: the runes home
        // defaults to <real home>/.runes.
        let output = other
            .runes()
            .env("RUNES_TEST_REAL_HOME", fake_real.home())
            .env("HOME", fake_real.home())
            .env_remove("RUNES_HOME")
            .current_dir(&work)
            .args(*args)
            .output()
            .unwrap();
        assert_refused(&output, fake_real.home());

        // RUNES_HOME points into the real home's .runes.
        let output = other
            .runes()
            .env("RUNES_TEST_REAL_HOME", fake_real.home())
            .env("RUNES_HOME", fake_real.home().join(".runes"))
            .current_dir(&work)
            .args(*args)
            .output()
            .unwrap();
        assert_refused(&output, fake_real.home());

        // RUNES_HOME is isolated but HOME (skills, pijul and git config) is not.
        let output = other
            .runes()
            .env("RUNES_TEST_REAL_HOME", fake_real.home())
            .env("HOME", fake_real.home())
            .current_dir(&work)
            .args(*args)
            .output()
            .unwrap();
        assert_refused(&output, fake_real.home());
    }
}

/// An isolated home is not enough: a store path from a flag or a local config
/// can still point into the real `~/.runes`.
#[test]
fn isolation_guard_refuses_store_paths_in_the_real_home() {
    let fake_real = TestEnv::new("guard-store-real");
    let env = TestEnv::new("guard-store");
    let work = env.home().join("work");
    fs::create_dir_all(work.join(".runes")).unwrap();
    let victim = fake_real
        .home()
        .join(".runes")
        .join("stores")
        .join("victim");
    let guarded = |args: &[&str]| {
        env.runes()
            .env("RUNES_TEST_REAL_HOME", fake_real.home())
            .current_dir(&work)
            .args(args)
            .output()
            .unwrap()
    };

    let victim_str = victim.to_string_lossy().to_string();
    let output = guarded(&["store", "init", "victim", "--path", &victim_str]);
    assert_refused(&output, fake_real.home());

    // A local config naming a store inside the real home.
    fs::write(
        work.join(".runes").join("config.kdl"),
        format!("store \"victim\" {{\n  path \"{victim_str}\"\n  backend \"pijul\"\n}}\n"),
    )
    .unwrap();
    for args in [
        &[
            "new",
            "--store",
            "victim",
            "--project",
            "vp",
            "Leak",
            "--commit",
        ][..],
        &["list", "--store", "victim"][..],
    ] {
        assert_refused(&guarded(args), fake_real.home());
    }
}

#[test]
fn isolation_guard_allows_an_isolated_home() {
    let fake_real = TestEnv::new("guard-allow-real");
    let env = TestEnv::new("guard-allow");
    let output = env
        .runes()
        .env("RUNES_TEST_REAL_HOME", fake_real.home())
        .args(["config", "set", "user.email", "x@runes.dev", "--global"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(env.runes_home().join("config.kdl").is_file());
    assert!(entries(fake_real.home()).is_empty());
}

/// The guard's real-home source is the password database, not the HOME variable: with
/// the guard on and no override, this test process's own environment (an
/// isolated child) must still run.
#[test]
fn isolation_guard_uses_the_password_database() {
    let env = TestEnv::new("guard-passwd");
    let output = env.runes().args(["config", "list"]).output().unwrap();
    assert_ne!(
        output.status.code(),
        Some(70),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// No test obtains the real home: a test can only reach `~/.runes` or the
/// pijul identity dir through the HOME variable, the password database, or a literal
/// path, and none of those appear in test code.
#[test]
fn tests_do_not_reference_real_home() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    // Split so this file does not match itself.
    let forbidden = [
        ["env::var(\"", "HOME\")"].concat(),
        ["env::var_os(\"", "HOME\")"].concat(),
        ["Application", " Support"].concat(),
        ["home", "_dir("].concat(),
        ["getpw", "uid"].concat(),
        ["\"/Us", "ers/"].concat(),
        ["$", "HOME"].concat(),
    ];
    let mut hits = Vec::new();
    let mut files = Vec::new();
    for dir in ["cli/tests", "core/tests"] {
        collect_rs(&root.join(dir), &mut files);
    }
    assert!(!files.is_empty(), "no test files found under {root:?}");
    for file in files {
        let text = fs::read_to_string(&file).unwrap();
        for (n, line) in text.lines().enumerate() {
            for pattern in &forbidden {
                if line.contains(pattern.as_str()) {
                    hits.push(format!("{}:{}: {line}", file.display(), n + 1));
                }
            }
        }
    }
    assert!(
        hits.is_empty(),
        "tests reference the real home:\n{}",
        hits.join("\n")
    );
}

fn collect_rs(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    let Ok(rd) = fs::read_dir(dir) else { return };
    for entry in rd.filter_map(|e| e.ok()) {
        let path = entry.path();
        if path.is_dir() {
            collect_rs(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}
