//! Remotes over a real OpenSSH server (rn-esd). Each test starts its own
//! unprivileged `/usr/sbin/sshd` on 127.0.0.1 and a random port, with a fresh
//! host key, an `authorized_keys` of its own and `SetEnv` giving the far side
//! a temp `HOME` and `RUNES_HOME`; clients reach it with the system `ssh`
//! through `RUNES_SSH="ssh -F <temp config>"` (an identity, a pre-seeded
//! `UserKnownHostsFile`, `StrictHostKeyChecking yes`, no agent), and the far
//! side runs the `runes` under test (`RUNES_REMOTE_RUNES`, or a forced
//! command). No process reads or writes the real `~/.ssh` or `~/.runes`.
//!
//! A test skips, printing why, when `sshd`, `ssh` or `ssh-keygen` is missing
//! or `sshd` cannot start; `RUNES_REQUIRE_SSHD=1` makes that a failure.
//! Timings print to stderr (`--nocapture` shows them).

use std::collections::BTreeMap;
use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

mod support;
use runes_core::engine::{Author, ChangeHash, ChangeMeta, Engine};
use runes_core::layout;
use runes_core::model::{new_rune_doc, render_doc};
use support::TestEnv;

const SSHD: &str = "/usr/sbin/sshd";
const BIN: &str = env!("CARGO_BIN_EXE_runes");

/// Skip the calling test, saying why (or fail under `RUNES_REQUIRE_SSHD`).
fn skip(why: &str) {
    if std::env::var_os("RUNES_REQUIRE_SSHD").is_some() {
        panic!("real sshd required but unavailable: {why}");
    }
    eprintln!("SKIPPED (real ssh): {why}");
}

fn which(name: &str) -> Option<PathBuf> {
    std::env::var_os("PATH").and_then(|paths| {
        std::env::split_paths(&paths)
            .map(|p| p.join(name))
            .find(|p| p.is_file())
    })
}

fn chmod(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

/// A program run with `HOME` set to `home` and nothing of the caller's ssh
/// setup (agent, askpass) in reach.
fn isolated(program: &Path, home: &Path) -> Command {
    let mut cmd = Command::new(program);
    cmd.env("HOME", home)
        .env_remove("SSH_AUTH_SOCK")
        .env_remove("SSH_ASKPASS")
        .env_remove("SSH_ASKPASS_REQUIRE")
        .env_remove("DISPLAY")
        .current_dir(home)
        .stdin(Stdio::null());
    cmd
}

/// A fresh ed25519 key pair at `path` (and `path.pub`): its public line.
fn keygen(keygen: &Path, home: &Path, path: &Path, passphrase: &str) -> String {
    let out = isolated(keygen, home)
        .args([
            "-q",
            "-t",
            "ed25519",
            "-C",
            "runes-test",
            "-N",
            passphrase,
            "-f",
        ])
        .arg(path)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    fs::read_to_string(path.with_extension("pub"))
        .unwrap()
        .trim()
        .to_string()
}

/// A port free a moment ago (sshd retries on another if it is taken).
fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[derive(Default)]
struct Options {
    /// `authorized_keys` options for the plain client key (`@FAR@` stands
    /// for the far side's home).
    forced: Option<String>,
    /// Extra `SetEnv` entries for the far side.
    env: Vec<(String, String)>,
}

/// One sshd, its keys and the far side's home; killed on drop.
struct Sshd {
    child: Child,
    port: u16,
    user: String,
    ssh: PathBuf,
    keygen: PathBuf,
    /// The far side's `HOME`.
    far: PathBuf,
    host_line: String,
    log: PathBuf,
    /// The authorized client key.
    client_key: PathBuf,
    /// Holds everything; removed on drop (kept when a test panics).
    _dir: TestEnv,
}

impl Drop for Sshd {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Sshd {
    fn start(name: &str) -> Option<Self> {
        Self::start_with(name, Options::default())
    }

    fn start_with(name: &str, opts: Options) -> Option<Self> {
        if !Path::new(SSHD).is_file() {
            skip(&format!("{SSHD} is missing"));
            return None;
        }
        let (Some(ssh), Some(keygen_bin)) = (which("ssh"), which("ssh-keygen")) else {
            skip("ssh or ssh-keygen is not on PATH");
            return None;
        };
        let dir = TestEnv::new(&format!("ssh-{name}"));
        // sshd_config and RUNES_SSH take these paths unquoted.
        if dir.to_string_lossy().contains(char::is_whitespace) {
            skip("the temp dir has whitespace in its path");
            return None;
        }
        let user = String::from_utf8(Command::new("id").arg("-un").output().unwrap().stdout)
            .unwrap()
            .trim()
            .to_string();
        let far = dir.join("far");
        fs::create_dir_all(&far).unwrap();
        let host_key = dir.join("host_key");
        let host_pub = keygen(&keygen_bin, &dir, &host_key, "");
        let host_line = host_pub
            .split_whitespace()
            .take(2)
            .collect::<Vec<_>>()
            .join(" ");
        let client_key = dir.join("client_key");
        let client_pub = keygen(&keygen_bin, &dir, &client_key, "");
        let prefix = opts
            .forced
            .map(|o| format!("{} ", o.replace("@FAR@", &far.to_string_lossy())))
            .unwrap_or_default();
        fs::write(
            dir.join("authorized_keys"),
            format!("{prefix}{client_pub}\n"),
        )
        .unwrap();
        let far_runes = far.join(".runes");
        let mut set_env = format!(
            "HOME={} RUNES_HOME={} RUNES_TEST_GUARD=1 RUNES_EXCHANGE_TIMEOUT_MS=20000",
            far.display(),
            far_runes.display()
        );
        for (k, v) in &opts.env {
            set_env.push_str(&format!(" {k}={v}"));
        }
        let log = dir.join("sshd.log");
        let mut last_log = String::new();
        for _attempt in 0..5 {
            let port = free_port();
            let config = dir.join("sshd_config");
            fs::write(
                &config,
                format!(
                    "Port {port}\n\
                     ListenAddress 127.0.0.1\n\
                     HostKey {host}\n\
                     AuthorizedKeysFile {dir}/authorized_keys\n\
                     PasswordAuthentication no\n\
                     KbdInteractiveAuthentication no\n\
                     PubkeyAuthentication yes\n\
                     UsePAM no\n\
                     StrictModes no\n\
                     PermitUserRC no\n\
                     PermitUserEnvironment no\n\
                     PrintMotd no\n\
                     PrintLastLog no\n\
                     PidFile {dir}/sshd.pid\n\
                     SetEnv {set_env}\n",
                    host = host_key.display(),
                    dir = dir.display(),
                ),
            )
            .unwrap();
            let child = isolated(Path::new(SSHD), &dir)
                .arg("-D")
                .arg("-e")
                .arg("-f")
                .arg(&config)
                .stdout(Stdio::null())
                .stderr(fs::File::create(&log).unwrap())
                .spawn();
            let mut child = match child {
                Ok(c) => c,
                Err(e) => {
                    skip(&format!("cannot run {SSHD}: {e}"));
                    return None;
                }
            };
            let start = Instant::now();
            loop {
                last_log = fs::read_to_string(&log).unwrap_or_default();
                if last_log.contains("Server listening on") {
                    return Some(Self {
                        child,
                        port,
                        user,
                        ssh,
                        keygen: keygen_bin,
                        far,
                        host_line,
                        log,
                        client_key,
                        _dir: dir,
                    });
                }
                if let Ok(Some(_)) = child.try_wait() {
                    break;
                }
                if start.elapsed() > Duration::from_secs(10) {
                    let _ = child.kill();
                    let _ = child.wait();
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            if !last_log.contains("Bind to port") && !last_log.contains("Address already in use") {
                break;
            }
        }
        skip(&format!("sshd did not start: {}", last_log.trim()));
        None
    }

    /// The far side's `RUNES_HOME`, as its own test environment.
    fn far_env(&self) -> TestEnv {
        TestEnv::at(&self.far)
    }

    fn far_store(&self, name: &str) -> PathBuf {
        self.far.join(".runes").join("stores").join(name)
    }

    /// `runes` run on the far side's home, locally (setup and checks).
    fn far_ok(&self, args: &[&str]) -> String {
        let out = self.far_env().runes().args(args).output().unwrap();
        assert!(
            out.status.success(),
            "far runes {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }

    /// A store `s` on the far side with one rune.
    fn far_store_with_a_rune(&self) -> PathBuf {
        let path = self.far_store("s");
        self.far_ok(&[
            "store",
            "init",
            "s",
            "--path",
            &path.to_string_lossy(),
            "--default",
        ]);
        self.far_ok(&["new", "--project", "s:proj", "First rune", "--commit"]);
        path
    }

    fn url(&self, path: &Path) -> String {
        format!(
            "ssh://{}@127.0.0.1:{}{}",
            self.user,
            self.port,
            path.display()
        )
    }

    fn known_hosts_line(&self) -> String {
        format!("[127.0.0.1]:{} {}\n", self.port, self.host_line)
    }

    fn log_text(&self) -> String {
        fs::read_to_string(&self.log).unwrap_or_default()
    }

    fn logins(&self) -> usize {
        self.log_text().matches("Accepted publickey").count()
    }

    /// Wait until every session that logged in has ended (sshd logs both).
    fn wait_sessions_end(&self, within: Duration) {
        let start = Instant::now();
        loop {
            let log = self.log_text();
            let ended = log.matches("Disconnected from user").count()
                + log.matches("Connection closed by user").count();
            if ended >= log.matches("Accepted publickey").count() {
                return;
            }
            assert!(
                start.elapsed() < within,
                "a far-side session did not end within {within:?}:\n{log}"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// A client machine with the authorized key and the right host key.
    fn client(&self, name: &str, email: &str) -> Client {
        self.client_with(name, email, ClientKey::Authorized, HostKey::Known)
    }

    fn client_with(&self, name: &str, email: &str, key: ClientKey, host: HostKey) -> Client {
        let env = TestEnv::new(&format!("ssh-client-{name}"));
        let key_path = match key {
            ClientKey::Authorized => self.client_key.clone(),
            ClientKey::Other => {
                let p = env.join("other_key");
                keygen(&self.keygen, &env, &p, "");
                p
            }
            ClientKey::Passphrase => {
                let p = env.join("locked_key");
                keygen(&self.keygen, &env, &p, "a passphrase nobody types");
                p
            }
        };
        let known = env.join("known_hosts");
        let strict = match host {
            HostKey::Known => {
                fs::write(&known, self.known_hosts_line()).unwrap();
                "StrictHostKeyChecking yes\n"
            }
            HostKey::Wrong => {
                let other = env.join("impostor_host_key");
                let line = keygen(&self.keygen, &env, &other, "");
                let line: Vec<&str> = line.split_whitespace().take(2).collect();
                fs::write(
                    &known,
                    format!("[127.0.0.1]:{} {}\n", self.port, line.join(" ")),
                )
                .unwrap();
                "StrictHostKeyChecking yes\n"
            }
            // Nothing known and ssh's default checking (ask): only
            // BatchMode keeps ssh from asking.
            HostKey::Unknown => {
                fs::write(&known, "").unwrap();
                ""
            }
        };
        chmod(&key_path, 0o600);
        let config = env.join("ssh_config");
        fs::write(
            &config,
            format!(
                "Host *\n\
                 IdentityFile {key}\n\
                 IdentitiesOnly yes\n\
                 IdentityAgent none\n\
                 UserKnownHostsFile {known}\n\
                 GlobalKnownHostsFile /dev/null\n\
                 {strict}\
                 UpdateHostKeys no\n\
                 ControlMaster no\n\
                 ControlPath none\n",
                key = key_path.display(),
                known = known.display(),
            ),
        )
        .unwrap();
        Client {
            env,
            email: email.to_string(),
            ssh_line: format!("{} -F {}", self.ssh.display(), config.display()),
            extra: Vec::new(),
        }
    }
}

enum ClientKey {
    Authorized,
    Other,
    Passphrase,
}

enum HostKey {
    Known,
    Wrong,
    Unknown,
}

/// One client machine: a Runes home and a person, with store `s`.
struct Client {
    env: TestEnv,
    email: String,
    ssh_line: String,
    extra: Vec<(String, String)>,
}

impl Client {
    fn store(&self) -> PathBuf {
        self.env.runes_home().join("stores").join("s")
    }

    fn cmd(&self, args: &[&str]) -> Command {
        let mut cmd = self.env.runes();
        cmd.env("RUNES_USER", &self.email)
            .env("RUNES_SSH", &self.ssh_line)
            .env("RUNES_REMOTE_RUNES", BIN)
            .env("RUNES_EXCHANGE_TIMEOUT_MS", "20000")
            .env_remove("SSH_AUTH_SOCK")
            .env_remove("SSH_ASKPASS")
            .env_remove("DISPLAY")
            .stdin(Stdio::null());
        for (k, v) in &self.extra {
            cmd.env(k, v);
        }
        cmd.args(args);
        cmd
    }

    fn run(&self, args: &[&str]) -> Output {
        run_bounded(self.cmd(args), Duration::from_secs(120))
    }

    fn ok(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert!(
            out.status.success(),
            "runes {} failed ({}):\n{}\n{}",
            args.join(" "),
            out.status,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }

    fn json(&self, args: &[&str]) -> (i32, serde_json::Value) {
        let mut all = args.to_vec();
        all.push("--json");
        let out = self.run(&all);
        let json = serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
            panic!(
                "{e}: {}\n{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            )
        });
        (out.status.code().unwrap_or(-1), json)
    }

    fn clone_from(&self, url: &str) {
        self.ok(&[
            "store",
            "clone",
            url,
            "--name",
            "s",
            "--path",
            &self.store().to_string_lossy(),
        ]);
    }

    fn new_rune(&self, title: &str) -> String {
        let out = self.ok(&["new", "--project", "s:proj", title, "--commit"]);
        out.lines()
            .next()
            .unwrap()
            .trim()
            .trim_start_matches("Created ")
            .split_whitespace()
            .next()
            .unwrap()
            .to_string()
    }

    fn rune_file(&self, id: &str) -> PathBuf {
        let shown: serde_json::Value =
            serde_json::from_str(&self.ok(&["show", &format!("s:{id}"), "--json"])).unwrap();
        self.store().join(shown["path"].as_str().unwrap())
    }

    fn edit(&self, id: &str, old: &str, new: &str) {
        let path = self.rune_file(id);
        let text = fs::read_to_string(&path).unwrap();
        assert!(text.contains(old), "{old:?} not in {text}");
        fs::write(&path, text.replacen(old, new, 1)).unwrap();
        self.ok(&["commit", &format!("s:{id}"), "-m", "edit"]);
    }
}

/// Run `cmd` to its end, killing it (and failing) if it takes longer than
/// `limit`: no ssh failure may hang a command.
fn run_bounded(mut cmd: Command, limit: Duration) -> Output {
    let mut child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let start = Instant::now();
    while child.try_wait().unwrap().is_none() {
        if start.elapsed() > limit {
            let _ = child.kill();
            let out = child.wait_with_output().unwrap();
            panic!(
                "command hung for {limit:?}: {:?}\n{}",
                cmd,
                String::from_utf8_lossy(&out.stderr)
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    child.wait_with_output().unwrap()
}

fn changes(store: &Path) -> Vec<ChangeHash> {
    let mut v = Engine::open(store).unwrap().change_set().unwrap();
    v.sort();
    v
}

/// Every file of a store's tree but `.pijul`, by relative path.
fn tree(store: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let rel = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .to_string();
            if rel == ".pijul-runes" {
                continue;
            }
            if entry.file_type().unwrap().is_dir() {
                walk(root, &path, out);
            } else {
                out.insert(rel, fs::read(&path).unwrap());
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(store, store, &mut out);
    out
}

/// What an interrupted exchange may leave in a store: received files not
/// yet applied, an apply's markers, a clone's partial sibling.
fn leftovers(store: &Path) -> Vec<String> {
    let mut found = Vec::new();
    let pijul = store.join(".pijul-runes");
    if let Ok(dir) = fs::read_dir(pijul.join("runes-incoming")) {
        found.extend(dir.map(|e| e.unwrap().file_name().to_string_lossy().to_string()));
    }
    for marker in ["runes-applying", "runes-applying.output"] {
        if pijul.join(marker).exists() {
            found.push(marker.to_string());
        }
    }
    if let Some(parent) = store.parent() {
        for e in fs::read_dir(parent).unwrap() {
            let name = e.unwrap().file_name().to_string_lossy().to_string();
            if name.contains(".partial-") {
                found.push(name);
            }
        }
    }
    found
}

/// `n` new runes in store `root`, one change each, recorded in one go
/// through the engine (faster than `n` processes), next to `beside`.
fn add_bulk(root: &Path, beside: &Path, prefix: &str, n: usize) {
    let engine = Engine::open(root).unwrap();
    let lock = engine.lock_write().unwrap();
    let dir = beside.strip_prefix(root).unwrap().parent().unwrap();
    let author = Author::new("Bulk", "bulk@example.com");
    let mut groups = Vec::new();
    for i in 0..n {
        let short = format!("{prefix}{i}");
        let id = format!("proj-{short}");
        let title = format!("Bulk {prefix} {i}");
        let rel = dir.join(layout::rune_file_name(&short, &title));
        let doc = new_rune_doc(&id, "task", &title, "Bulk.\n", None);
        fs::write(root.join(&rel), render_doc(&doc)).unwrap();
        groups.push((
            vec![rel],
            ChangeMeta::new(format!("Add {id}"), author.clone()),
        ));
    }
    engine.record_each(&lock, &groups).unwrap();
}

fn error_of(json: &serde_json::Value) -> (String, String) {
    (
        json["error"]["code"]
            .as_str()
            .unwrap_or_default()
            .to_string(),
        json["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .to_string(),
    )
}

/// `store publish` creates the store on the far side; `store clone` copies
/// it into a second home; concurrent edits on both converge through push,
/// pull and sync, to byte-identical trees on all three.
#[test]
fn publish_clone_and_sync_converge() {
    let Some(sshd) = Sshd::start("converge") else {
        return;
    };
    let a = sshd.client("converge-a", "ana@example.com");
    a.ok(&[
        "store",
        "init",
        "s",
        "--path",
        &a.store().to_string_lossy(),
        "--default",
    ]);
    let shared = a.new_rune("Shared rune");
    let other = a.new_rune("Other rune");
    // Two first comments made apart both add the `## Comments` heading, a
    // prose conflict (reported, not a transport matter): start with one.
    a.ok(&["comment", &format!("s:{shared}"), "-m", "Before the split"]);
    let url = sshd.url(&sshd.far_store("s"));
    a.ok(&["store", "remote", "add", "origin", &url]);
    let published = a.ok(&["store", "publish", "origin"]);
    assert!(published.contains("Published store 's'"), "{published}");
    assert_eq!(changes(&sshd.far_store("s")), changes(&a.store()));
    assert_eq!(sshd.logins(), 1);

    let b = sshd.client("converge-b", "bo@example.com");
    b.clone_from(&url);
    assert_eq!(changes(&b.store()), changes(&a.store()));
    assert_eq!(tree(&b.store()), tree(&a.store()));

    // Concurrent edits, different parts of the same runes.
    a.edit(&shared, "status \"todo\"", "status \"wip\"");
    a.ok(&["comment", &format!("s:{shared}"), "-m", "From Ana"]);
    a.new_rune("Ana's new rune");
    b.ok(&["comment", &format!("s:{shared}"), "-m", "From Bo"]);
    b.edit(
        &other,
        "# Other rune\n",
        "# Other rune\n\nBo's paragraph.\n",
    );
    b.new_rune("Bo's new rune");

    let (code, json) = a.json(&["push"]);
    assert_eq!(code, 0, "{json}");
    assert!(json["pushed"].as_u64().unwrap() >= 3, "{json}");
    let (code, json) = b.json(&["pull"]);
    assert_eq!(code, 0, "{json}");
    assert!(json["pulled"].as_u64().unwrap() >= 3, "{json}");
    let (code, json) = b.json(&["sync"]);
    assert_eq!(code, 0, "{json}");
    let (code, json) = a.json(&["sync"]);
    assert_eq!(code, 0, "{json}");
    assert!(json["conflicts"].as_array().unwrap().is_empty(), "{json}");

    let far = sshd.far_store("s");
    assert_eq!(changes(&a.store()), changes(&far));
    assert_eq!(changes(&b.store()), changes(&far));
    assert_eq!(tree(&a.store()), tree(&far));
    assert_eq!(tree(&b.store()), tree(&far));
    let text = String::from_utf8(
        tree(&far)[&a
            .rune_file(&shared)
            .strip_prefix(a.store())
            .unwrap()
            .to_string_lossy()
            .to_string()]
            .clone(),
    )
    .unwrap();
    assert!(
        text.contains("From Ana") && text.contains("From Bo") && text.contains("status \"wip\""),
        "{text}"
    );
    // A further sync moves nothing.
    let (code, json) = b.json(&["sync"]);
    assert_eq!(
        (code, &json["pulled"], &json["pushed"]),
        (0, &0.into(), &0.into()),
        "{json}"
    );
    sshd.wait_sessions_end(Duration::from_secs(10));
    assert!(leftovers(&far).is_empty(), "{:?}", leftovers(&far));
}

/// A key whose `authorized_keys` entry forces `runes serve --stdio <path>`
/// under `restrict`: the far side serves the pinned store whatever path the
/// client asks for, and clone, push and pull work.
#[test]
fn forced_command_serves_the_pinned_store() {
    // `@FAR@` is replaced by the far side's home once it exists.
    let Some(sshd) = Sshd::start_with(
        "forced",
        Options {
            forced: Some(format!(
                "command=\"{BIN} serve --stdio @FAR@/.runes/stores/s\",restrict"
            )),
            ..Options::default()
        },
    ) else {
        return;
    };
    let far = sshd.far_store_with_a_rune();
    let a = sshd.client("forced-a", "ana@example.com");
    // The path asked for is ignored: the key serves only the pinned store.
    let url = sshd.url(Path::new("/nowhere/at/all"));
    a.clone_from(&url);
    assert_eq!(changes(&a.store()), changes(&far));
    a.new_rune("Through a forced command");
    let (code, json) = a.json(&["push"]);
    assert_eq!(code, 0, "{json}");
    sshd.far_ok(&[
        "new",
        "--project",
        "s:proj",
        "Made on the far side",
        "--commit",
    ]);
    let (code, json) = a.json(&["pull"]);
    assert_eq!(code, 0, "{json}");
    assert_eq!(json["pulled"], 1, "{json}");
    assert_eq!(changes(&a.store()), changes(&far));
    assert_eq!(tree(&a.store()), tree(&far));
}

/// A forced command with `serve --read-only` (what a hub gives a key with
/// read access): clone and pull work; a push is refused with the far
/// side's reason (exit 1, code `error`) and leaves the far store as it was.
#[test]
fn read_only_forced_command_refuses_pushes() {
    let Some(sshd) = Sshd::start_with(
        "read-only",
        Options {
            forced: Some(format!(
                "command=\"{BIN} serve --stdio --read-only @FAR@/.runes/stores/s\",restrict"
            )),
            ..Options::default()
        },
    ) else {
        return;
    };
    let far = sshd.far_store_with_a_rune();
    let a = sshd.client("ro-a", "ana@example.com");
    a.clone_from(&sshd.url(&far));
    assert_eq!(changes(&a.store()), changes(&far));
    let before = tree(&far);
    a.new_rune("Never lands");
    let (code, json) = a.json(&["push"]);
    assert_eq!(code, 1, "{json}");
    let (kind, msg) = error_of(&json);
    assert_eq!(kind, "error", "{json}");
    assert!(
        msg.contains("remote: push refused (read-only): this store is served read-only to you"),
        "{msg}"
    );
    assert!(!msg.contains(&far.to_string_lossy().to_string()), "{msg}");
    sshd.wait_sessions_end(Duration::from_secs(10));
    assert_eq!(tree(&far), before);
    let (code, json) = a.json(&["pull"]);
    assert_eq!(code, 0, "{json}");
}

/// 2,000 changes pushed and pulled over ssh (timings printed, not gated).
#[test]
fn two_thousand_changes_push_and_pull() {
    let Some(sshd) = Sshd::start("bulk") else {
        return;
    };
    let far = sshd.far_store_with_a_rune();
    let url = sshd.url(&far);
    let a = sshd.client("bulk-a", "ana@example.com");
    let b = sshd.client("bulk-b", "bo@example.com");
    a.clone_from(&url);
    b.clone_from(&url);
    let first = a.rune_file(&a.new_rune("Anchor"));
    let t = Instant::now();
    add_bulk(&a.store(), &first, "a", 2000);
    eprintln!("real-ssh: recorded 2000 changes in {:?}", t.elapsed());
    let t = Instant::now();
    let (code, json) = a.json(&["push"]);
    let push = t.elapsed();
    assert_eq!(code, 0, "{json}");
    // The anchor rune and the 2000, plus the claim of Ana's signing key.
    let pushed = json["pushed"].as_u64().unwrap();
    assert!(pushed >= 2001, "{json}");
    let t = Instant::now();
    let (code, json) = b.json(&["pull"]);
    let pull = t.elapsed();
    assert_eq!(code, 0, "{json}");
    assert_eq!(json["pulled"], pushed, "{json}");
    eprintln!("real-ssh: push of {pushed} changes {push:?}, pull of {pushed} changes {pull:?}");
    assert_eq!(changes(&b.store()), changes(&far));
    assert_eq!(tree(&b.store()), tree(&far));
    assert_eq!(tree(&a.store()), tree(&far));
}

/// Change files a store holds.
fn change_files(store: &Path) -> usize {
    fs::read_dir(store.join(".pijul-runes").join("changes"))
        .unwrap()
        .map(|d| fs::read_dir(d.unwrap().path()).unwrap().count())
        .sum()
}

/// Kill a `runes push` once `when` says so (polled every 2 ms, at most 60
/// s); whether it was still running when killed.
fn kill_push_when(client: &Client, mut when: impl FnMut() -> bool) -> bool {
    let mut child = client
        .cmd(&["push"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let start = Instant::now();
    while !when() && start.elapsed() < Duration::from_secs(60) {
        std::thread::sleep(Duration::from_millis(2));
    }
    let running = child.try_wait().unwrap().is_none();
    let _ = child.kill();
    let _ = child.wait();
    running
}

/// A push killed mid-transfer, twice (while its first batch is in flight,
/// then once that batch has landed and the second is due), then retried:
/// nothing is lost, the far side holds only whole changes the client has,
/// is left with no partial state, and its session ends by itself.
#[test]
fn interrupted_push_then_retry() {
    let Some(sshd) = Sshd::start("interrupt") else {
        return;
    };
    let far = sshd.far_store_with_a_rune();
    let a = sshd.client("interrupt-a", "ana@example.com");
    a.clone_from(&sshd.url(&far));
    let first = a.rune_file(&a.new_rune("Anchor"));
    // More than one `put` batch (1000 changes).
    add_bulk(&a.store(), &first, "k", 1500);
    let before = changes(&far);
    let all = changes(&a.store());
    let check = |what: &str| {
        sshd.wait_sessions_end(Duration::from_secs(30));
        let now = changes(&far);
        assert!(
            now.iter().all(|h| all.contains(h)),
            "{what}: a change the client never had"
        );
        assert!(
            leftovers(&far).is_empty(),
            "{what}: leftovers {:?}",
            leftovers(&far)
        );
        eprintln!(
            "real-ssh: {what}: the far side holds {} of {} new changes",
            now.len() - before.len(),
            all.len() - before.len()
        );
        now
    };

    // 1. In flight: 50 ms after the far side accepted the login.
    let logins = sshd.logins();
    let mut seen: Option<Instant> = None;
    let running = kill_push_when(&a, || {
        if sshd.logins() > logins {
            let at = *seen.get_or_insert_with(Instant::now);
            return at.elapsed() > Duration::from_millis(50);
        }
        false
    });
    assert!(running, "the push ended before the kill");
    check("killed in flight");

    // 2. Between batches: as soon as the first batch's files land.
    let held = change_files(&far);
    let running = kill_push_when(&a, || change_files(&far) > held);
    assert!(running, "the push ended before the kill");
    let now = check("killed between batches");
    assert!(
        now.len() > before.len() && now.len() < all.len(),
        "{} {}",
        now.len(),
        all.len()
    );

    let t = Instant::now();
    let (code, json) = a.json(&["push"]);
    assert_eq!(code, 0, "{json}");
    eprintln!(
        "real-ssh: retried push sent {} changes in {:?}",
        json["pushed"],
        t.elapsed()
    );
    assert_eq!(changes(&far), all);
    assert_eq!(tree(&far), tree(&a.store()));
    sshd.wait_sessions_end(Duration::from_secs(10));
    assert!(leftovers(&far).is_empty(), "{:?}", leftovers(&far));
}

/// Nothing listening on the port: exit 4 (`unreachable`), ssh's reason in
/// the message, promptly.
#[test]
fn unreachable_server_exits_4() {
    let Some(sshd) = Sshd::start("unreachable") else {
        return;
    };
    let far = sshd.far_store_with_a_rune();
    let a = sshd.client("unreachable-a", "ana@example.com");
    a.clone_from(&sshd.url(&far));
    let closed = free_port();
    let url = format!("ssh://{}@127.0.0.1:{closed}{}", sshd.user, far.display());
    a.ok(&["store", "remote", "add", "dead", &url]);
    for cmd in ["pull", "push", "sync"] {
        let t = Instant::now();
        let (code, json) = a.json(&[cmd, "--remote", "dead"]);
        assert_eq!(code, 4, "{json}");
        let (kind, msg) = error_of(&json);
        assert_eq!(kind, "unreachable", "{json}");
        assert!(
            msg.contains("cannot reach the remote") && msg.contains("Connection refused"),
            "{msg}"
        );
        assert!(t.elapsed() < Duration::from_secs(15));
    }
    // ssh refused at once can exit before runes writes its first request:
    // that write must fail and be reported, never kill runes by SIGPIPE
    // (it did, with no output, in about one run of the suite in four).
    for _ in 0..20 {
        let out = a.run(&["push", "--remote", "dead"]);
        assert_eq!(out.status.code(), Some(4), "{:?}", out.status);
        assert!(String::from_utf8_lossy(&out.stderr).contains("Connection refused"));
    }
}

/// A listener that accepts and never speaks (no ssh banner): the command
/// gives up after the exchange's idle timeout with exit 4, not a hang.
#[test]
fn silent_listener_is_unreachable_not_a_hang() {
    let Some(sshd) = Sshd::start("silent") else {
        return;
    };
    let far = sshd.far_store_with_a_rune();
    let mut a = sshd.client("silent-a", "ana@example.com");
    a.clone_from(&sshd.url(&far));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let held = std::thread::spawn(move || {
        let mut conns = Vec::new();
        for c in listener.incoming().take(1) {
            conns.push(c);
            std::thread::sleep(Duration::from_secs(8));
        }
    });
    let url = format!("ssh://{}@127.0.0.1:{port}{}", sshd.user, far.display());
    a.ok(&["store", "remote", "add", "silent", &url]);
    a.extra
        .push(("RUNES_EXCHANGE_TIMEOUT_MS".into(), "2000".into()));
    let t = Instant::now();
    let (code, json) = a.json(&["pull", "--remote", "silent"]);
    assert!(t.elapsed() < Duration::from_secs(8), "{:?}", t.elapsed());
    assert_eq!(code, 4, "{json}");
    let (kind, msg) = error_of(&json);
    assert_eq!(kind, "unreachable", "{json}");
    assert!(msg.contains("no answer"), "{msg}");
    let _ = held.join();
}

/// A far side whose host key is not the one known here: ssh refuses it, the
/// command fails closed (exit 4, `host-key`), says what to do, writes
/// nothing to the far side and leaves known_hosts as it was. An unknown
/// host key is refused the same way.
#[test]
fn host_key_mismatch_fails_closed() {
    let Some(sshd) = Sshd::start("hostkey") else {
        return;
    };
    let far = sshd.far_store_with_a_rune();
    let before = changes(&far);
    for host in [HostKey::Wrong, HostKey::Unknown] {
        let a = sshd.client_with("hostkey-a", "ana@example.com", ClientKey::Authorized, host);
        a.ok(&[
            "store",
            "init",
            "s",
            "--path",
            &a.store().to_string_lossy(),
            "--default",
        ]);
        a.new_rune("Must not land");
        a.ok(&["store", "remote", "add", "origin", &sshd.url(&far)]);
        let known = fs::read(a.env.join("known_hosts")).unwrap();
        let t = Instant::now();
        let (code, json) = a.json(&["sync"]);
        assert!(t.elapsed() < Duration::from_secs(15));
        assert_eq!(code, 4, "{json}");
        let (kind, msg) = error_of(&json);
        assert_eq!(kind, "host-key", "{json}");
        assert!(msg.contains("Host key verification failed"), "{msg}");
        assert!(msg.contains("ssh-keygen -R '[127.0.0.1]:"), "{msg}");
        assert!(msg.contains("fingerprint"), "{msg}");
        assert_eq!(fs::read(a.env.join("known_hosts")).unwrap(), known);
        let out = a.run(&["store", "clone", &sshd.url(&far), "--name", "t"]);
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains("host key"));
    }
    assert_eq!(sshd.logins(), 0);
    assert_eq!(changes(&far), before);
}

/// A key the far side does not authorize: exit 4, `auth`, saying so.
#[test]
fn wrong_key_is_an_auth_failure() {
    let Some(sshd) = Sshd::start("wrongkey") else {
        return;
    };
    let far = sshd.far_store_with_a_rune();
    let a = sshd.client_with(
        "wrongkey-a",
        "ana@example.com",
        ClientKey::Other,
        HostKey::Known,
    );
    a.ok(&[
        "store",
        "init",
        "s",
        "--path",
        &a.store().to_string_lossy(),
        "--default",
    ]);
    a.ok(&["store", "remote", "add", "origin", &sshd.url(&far)]);
    let (code, json) = a.json(&["pull"]);
    assert_eq!(code, 4, "{json}");
    let (kind, msg) = error_of(&json);
    assert_eq!(kind, "auth", "{json}");
    assert!(msg.contains("Permission denied"), "{msg}");
    assert!(msg.contains("authorized_keys"), "{msg}");
    assert_eq!(sshd.logins(), 0);
}

/// With stdin closed and nothing to answer a prompt, ssh is never asked to
/// prompt (BatchMode): an unknown host key under ssh's default checking and
/// a key locked by a passphrase both fail promptly, and an askpass program
/// forced on is never run.
#[test]
fn batch_mode_never_prompts() {
    let Some(sshd) = Sshd::start("batch") else {
        return;
    };
    let far = sshd.far_store_with_a_rune();
    for (key, host, kind) in [
        (ClientKey::Authorized, HostKey::Unknown, "host-key"),
        (ClientKey::Passphrase, HostKey::Known, "auth"),
    ] {
        let mut a = sshd.client_with("batch-a", "ana@example.com", key, host);
        a.ok(&[
            "store",
            "init",
            "s",
            "--path",
            &a.store().to_string_lossy(),
            "--default",
        ]);
        a.ok(&["store", "remote", "add", "origin", &sshd.url(&far)]);
        let asked = a.env.join("asked");
        let askpass = a.env.join("askpass");
        fs::write(
            &askpass,
            format!("#!/bin/sh\ntouch {}\necho yes\n", asked.display()),
        )
        .unwrap();
        chmod(&askpass, 0o755);
        a.extra = vec![
            ("SSH_ASKPASS".into(), askpass.to_string_lossy().into()),
            ("SSH_ASKPASS_REQUIRE".into(), "force".into()),
            ("DISPLAY".into(), ":0".into()),
        ];
        let mut cmd = a.cmd(&["pull", "--json"]);
        cmd.stdin(Stdio::null());
        let t = Instant::now();
        let out = run_bounded(cmd, Duration::from_secs(30));
        assert!(t.elapsed() < Duration::from_secs(15));
        let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(out.status.code(), Some(4), "{json}");
        assert_eq!(error_of(&json).0, kind, "{json}");
        assert!(!asked.exists(), "ssh ran the askpass program");
    }
    assert_eq!(sshd.logins(), 0);
}

/// Store names that a shell would read as code never reach one: `store
/// clone` and `store publish` refuse them by the store-name rule before
/// ssh runs, and a path given anyway (a clone with `--name`) reaches the
/// far side quoted, as the literal path. A store whose path really holds
/// such characters is served through the far side's shell intact.
#[test]
fn shell_characters_in_store_names_are_never_code() {
    let Some(sshd) = Sshd::start("names") else {
        return;
    };
    sshd.far_store_with_a_rune();
    let a = sshd.client("names-a", "ana@example.com");
    a.ok(&[
        "store",
        "init",
        "s",
        "--path",
        &a.store().to_string_lossy(),
        "--default",
    ]);
    a.new_rune("Local");
    // No `/` in the payload (it would split the name); `cd` goes to the far
    // side's temp `HOME`, so a payload that ran would write only there.
    let pwned = sshd.far.join("PWNED");
    let touch = "cd;touch PWNED";
    let stores = sshd.far.join(".runes").join("stores");
    let names = [
        "a b".to_string(),
        format!("x;{touch}"),
        format!("$({touch})"),
        format!("`{touch}`"),
        format!("it's;{touch};'"),
        format!("q\"{touch}\""),
        format!("a|{touch}"),
        format!("a&&{touch}"),
    ];
    for (i, name) in names.iter().enumerate() {
        let url = format!(
            "ssh://{}@127.0.0.1:{}{}/{name}",
            sshd.user,
            sshd.port,
            stores.display()
        );
        let logins = sshd.logins();
        // Clone names the new store after the URL: refused client-side.
        let out = a.run(&["store", "clone", &url]);
        assert!(!out.status.success(), "{name}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains("store name"), "{name}: {err}");
        // Publish creates a store of that name on the far side: refused
        // client-side too.
        let remote = format!("r{i}");
        a.ok(&["store", "remote", "add", &remote, &url]);
        let out = a.run(&["store", "publish", &remote]);
        assert!(!out.status.success(), "{name}");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains("store name"), "{name}: {err}");
        assert_eq!(sshd.logins(), logins, "ssh ran for {name}");
        // A pull from it reaches the far side, which sees the literal path
        // and refuses it as no store of its own.
        let (code, json) = a.json(&["pull", "--remote", &remote]);
        assert_ne!(code, 0, "{json}");
        assert_eq!(sshd.logins(), logins + 1);
        let msg = error_of(&json).1;
        assert!(
            msg.contains("is not a store this Runes home serves"),
            "{msg}"
        );
        assert!(msg.contains(name.as_str()), "{name:?} not literal in {msg}");
    }
    sshd.wait_sessions_end(Duration::from_secs(10));
    assert!(!pwned.exists(), "a store name ran as shell code");
    assert_eq!(
        fs::read_dir(&stores).unwrap().count(),
        1,
        "no store was created on the far side"
    );

    // A real store at such a path, served through the far side's shell.
    let odd = sshd
        .far
        .join(format!("odd dir; it's $({touch}) `{touch}` \"q\""));
    sshd.far_ok(&["store", "init", "odd", "--path", &odd.to_string_lossy()]);
    sshd.far_ok(&[
        "new",
        "--project",
        "odd:proj",
        "In an odd place",
        "--commit",
    ]);
    let b = sshd.client("names-b", "bo@example.com");
    let url = format!(
        "ssh://{}@127.0.0.1:{}{}",
        sshd.user,
        sshd.port,
        odd.display()
    );
    b.clone_from(&url);
    assert_eq!(changes(&b.store()), changes(&odd));
    b.new_rune("Back to the odd place");
    let (code, json) = b.json(&["push"]);
    assert_eq!(code, 0, "{json}");
    assert_eq!(changes(&b.store()), changes(&odd));
    assert!(!pwned.exists());
}

/// Two clients push at the same time, both reaching the far side's `put`
/// before either applies (a barrier on the far side): both land.
#[test]
fn two_clients_push_at_once() {
    let barrier_env = TestEnv::new("ssh-barrier");
    let barrier = barrier_env.join("put-barrier");
    fs::create_dir_all(&barrier).unwrap();
    let Some(sshd) = Sshd::start_with(
        "concurrent",
        Options {
            env: vec![(
                "RUNES_TEST_PUT_BARRIER".into(),
                barrier.to_string_lossy().into(),
            )],
            ..Options::default()
        },
    ) else {
        return;
    };
    let far = sshd.far_store_with_a_rune();
    let url = sshd.url(&far);
    let clients: Vec<Client> = (0..2)
        .map(|i| {
            let c = sshd.client(&format!("concurrent-{i}"), &format!("u{i}@example.com"));
            c.clone_from(&url);
            let anchor = c.rune_file(&c.new_rune(&format!("Client {i}")));
            add_bulk(&c.store(), &anchor, &format!("c{i}x"), 50);
            c
        })
        .collect();
    let children: Vec<Child> = clients
        .iter()
        .map(|c| {
            c.cmd(&["push"])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    for child in children {
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
    assert_eq!(fs::read_dir(&barrier).unwrap().count(), 2, "both met");
    for c in &clients {
        let (code, json) = c.json(&["pull"]);
        assert_eq!(code, 0, "{json}");
    }
    assert_eq!(changes(&clients[0].store()), changes(&far));
    assert_eq!(changes(&clients[1].store()), changes(&far));
    assert_eq!(tree(&clients[0].store()), tree(&far));
    assert_eq!(tree(&clients[1].store()), tree(&far));
    let listed: serde_json::Value =
        serde_json::from_str(&sshd.far_ok(&["list", "--all", "--project", "s:proj", "--json"]))
            .unwrap();
    assert_eq!(listed["items"].as_array().unwrap().len(), 103, "{listed}");
}
