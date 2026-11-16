//! Runes latency benchmarks: fixtures, scenarios, targets and the runner.
//!
//! `cargo bench -p runes-bench -- --tier small` builds (or reuses) the tier's
//! fixture, copies it into an isolated home, runs every scenario against the
//! workspace's release `runes` binary, writes
//! `<target>/bench-results/latest.json`, and exits non-zero if a gated
//! target in `benches/targets.kdl` misses.

pub mod catchup;
pub mod detection;
pub mod fixture;
pub mod incoming;
pub mod merge;
pub mod scenarios;
pub mod targets;

use std::path::{Path, PathBuf};

/// Agent markers and variables that would reach real state or change
/// behaviour; cleared for the benchmark process and everything it spawns.
const CLEARED_ENV_VARS: &[&str] = &[
    "RUNES_AGENT",
    "AI_AGENT",
    "AGENT",
    "CLAUDECODE",
    "CLAUDE_CODE_ENTRYPOINT",
    "GEMINI_CLI",
    "CODEX_SANDBOX",
    "CODEX_THREAD_ID",
    "CURSOR_AGENT",
    "CURSOR_EXTENSION_HOST_ROLE",
    "AUGMENT_AGENT",
    "OPENCODE",
    "OPENCODE_CLIENT",
    "JUNIE_DATA",
    "JUNIE_SHIM_PATH",
    "CLINE_ACTIVE",
    "RUNES_USER",
    "RUNES_PROJECT",
    "RUNES_TEST_REAL_HOME",
    "JJ_CONFIG",
    "GIT_DIR",
    "GIT_WORK_TREE",
    "VISUAL",
    "EDITOR",
];

/// Point this process (and so every child) at `home`, then fail loudly if
/// the result still resolves to the real user's home.
///
/// Call before spawning threads: it mutates the process environment.
pub fn isolate_process(home: &Path) -> Result<(), String> {
    std::fs::create_dir_all(home).map_err(|e| e.to_string())?;
    for var in CLEARED_ENV_VARS {
        std::env::remove_var(var);
    }
    std::env::set_var("HOME", home);
    std::env::set_var("RUNES_HOME", home.join(".runes"));
    std::env::set_var("XDG_CONFIG_HOME", home.join(".config"));
    std::env::set_var("PIJUL_CONFIG_DIR", home.join(".config").join("pijul"));
    std::env::set_var("GIT_CONFIG_GLOBAL", "/dev/null");
    std::env::set_var("GIT_CONFIG_NOSYSTEM", "1");
    std::env::set_var("RUNES_TEST_GUARD", "1");
    match runes_core::paths::test_guard_violation() {
        None => Ok(()),
        Some(reason) => Err(format!("refusing to benchmark: {reason}")),
    }
}

/// The cargo target dir: `CARGO_TARGET_DIR`, else three levels above this
/// executable (`<target>/release/deps/latency-…`).
pub fn target_dir() -> PathBuf {
    if let Some(dir) = std::env::var_os("CARGO_TARGET_DIR") {
        return PathBuf::from(dir);
    }
    let exe = std::env::current_exe().expect("current exe");
    exe.ancestors()
        .nth(3)
        .map(Path::to_path_buf)
        .expect("bench executable under <target>/<profile>/deps")
}

pub fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("benches/ sits in the workspace")
        .to_path_buf()
}
