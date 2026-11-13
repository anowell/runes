//! Isolated environment for integration tests.
//!
//! Every process a test spawns (runes, jj, git, pijul) goes through
//! [`TestEnv::apply`], so it sees a temporary `HOME` and `RUNES_HOME`, no
//! global or system Git config, a pijul config dir inside the home, no agent
//! markers, and `RUNES_TEST_GUARD=1`:
//! a runes binary that would still resolve to the real user's home exits 70
//! before touching anything.

#![allow(dead_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Agent markers cleared before each run: the test runner may itself be an
/// agent shell. A test that wants one sets it explicitly.
pub const AGENT_ENV_VARS: &[&str] = &[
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
];

/// Variables that would point a child at real state or change its behaviour.
const CLEARED_ENV_VARS: &[&str] = &[
    "RUNES_USER",
    "RUNES_PROJECT",
    "RUNES_THEME",
    "RUNES_TEST_REAL_HOME",
    "JJ_CONFIG",
    "JJ_USER",
    "JJ_EMAIL",
    "GIT_DIR",
    "GIT_WORK_TREE",
    "VISUAL",
    "EDITOR",
];

/// A temp home. One made by [`TestEnv::new`] is removed when dropped, unless
/// the test is panicking (so a failure leaves its files to inspect).
pub struct TestEnv {
    home: PathBuf,
    owned: bool,
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        if self.owned && !std::thread::panicking() {
            let _ = fs::remove_dir_all(&self.home);
        }
    }
}

impl std::ops::Deref for TestEnv {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.home
    }
}

impl AsRef<Path> for TestEnv {
    fn as_ref(&self) -> &Path {
        &self.home
    }
}

impl TestEnv {
    /// A fresh, empty home under the system temp dir.
    pub fn new(test_name: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock drift")
            .as_nanos();
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let home = std::env::temp_dir().join(format!(
            "runes-tests-{test_name}-{}-{nanos}-{n}",
            std::process::id()
        ));
        fs::create_dir_all(&home).expect("create temp home");
        Self { home, owned: true }
    }

    /// The environment of an existing temp home made by [`TestEnv::new`];
    /// dropping it leaves the home in place.
    pub fn at(home: &Path) -> Self {
        Self {
            home: home.to_path_buf(),
            owned: false,
        }
    }

    pub fn home(&self) -> &Path {
        &self.home
    }

    pub fn runes_home(&self) -> PathBuf {
        self.home.join(".runes")
    }

    /// Point `cmd` at this home and strip everything that could reach the
    /// caller's real state.
    pub fn apply<'a>(&self, cmd: &'a mut Command) -> &'a mut Command {
        for var in AGENT_ENV_VARS.iter().chain(CLEARED_ENV_VARS) {
            cmd.env_remove(var);
        }
        cmd.env("HOME", &self.home)
            .env("RUNES_HOME", self.runes_home())
            .env("XDG_CONFIG_HOME", self.home.join(".config"))
            .env("PIJUL_CONFIG_DIR", self.pijul_config_dir())
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("RUNES_TEST_GUARD", "1")
    }

    /// `program` under this environment, run from the temp home unless the
    /// test picks another directory: inheriting the cargo working directory
    /// would let a `.runes/config.kdl` in the checkout leak into the test.
    pub fn command(&self, program: impl AsRef<std::ffi::OsStr>) -> Command {
        let mut cmd = Command::new(program);
        self.apply(&mut cmd).current_dir(&self.home);
        cmd
    }

    /// The runes binary under test, with a test identity set.
    pub fn runes(&self) -> Command {
        let mut cmd = self.command(env!("CARGO_BIN_EXE_runes"));
        cmd.env("RUNES_USER", "Test User <test@runes.dev>");
        cmd
    }
}

impl TestEnv {
    /// pijul's config dir for this home (`PIJUL_CONFIG_DIR`).
    pub fn pijul_config_dir(&self) -> PathBuf {
        self.home.join(".config").join("pijul")
    }

    /// Write a freshly generated, unencrypted pijul identity named `default`.
    pub fn write_pijul_identity(&self) {
        let secret = libpijul::key::SKey::generate(None);
        let author = pijul_config::Author {
            username: "test".to_string(),
            display_name: "Test User".to_string(),
            email: "test@runes.dev".to_string(),
            ..Default::default()
        };
        let identity = pijul_identity::Complete::new(
            "default".to_string(),
            pijul_identity::Config::from(author),
            secret.public_key(),
            None,
        );
        let dir = self.pijul_config_dir().join("identities").join("default");
        fs::create_dir_all(&dir).expect("create pijul identity dir");
        fs::write(
            dir.join("identity.toml"),
            toml::to_string_pretty(&identity).expect("serialize identity"),
        )
        .expect("write identity.toml");
        fs::write(
            dir.join("secret_key.json"),
            serde_json::to_string_pretty(&secret.save(None)).expect("serialize key"),
        )
        .expect("write secret_key.json");
    }
}
