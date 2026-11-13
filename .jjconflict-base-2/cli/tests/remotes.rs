//! Remotes through the CLI (rn-esd): clone, pull, push, sync and `serve
//! --stdio`, over a local path and over "ssh". The ssh here is a fake: a
//! shell script that logs its arguments, drops ssh's options and runs the
//! remote command locally (optionally failing, or cutting the stream short),
//! so no network or sshd is needed. Each "machine" is its own Runes home.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

mod support;
use runes_core::authorship::keys::load_claims;
use runes_core::engine::{ChangeHash, Engine, KnownKeys, Verdict};
use runes_core::exchange::{self, wire::Wire, ReportConflicts};
use support::TestEnv;

const FAKE_SSH: &str = r#"#!/bin/sh
# A stand-in for ssh: log the arguments, drop ssh's options, run the remote
# command here under the remote machine's Runes home.
printf '%s\n' "$*" >> "$FAKE_SSH_LOG"
while [ $# -gt 0 ]; do
  case "$1" in
    -o|-p) shift 2 ;;
    --) shift; break ;;
    *) break ;;
  esac
done
host="$1"; shift
n=$(cat "$FAKE_SSH_COUNT" 2>/dev/null || echo 0); n=$((n + 1)); echo "$n" > "$FAKE_SSH_COUNT"
if [ -n "$FAKE_SSH_FAIL_AT" ] && [ "$n" -ge "$FAKE_SSH_FAIL_AT" ]; then
  echo "ssh: connect to host $host port 22: Connection refused" >&2
  exit 255
fi
export RUNES_HOME="$FAKE_REMOTE_RUNES_HOME"
export HOME="$FAKE_REMOTE_USER_HOME"
if [ -n "$FAKE_SSH_TRUNCATE" ]; then
  sh -c "$*" | head -c "$FAKE_SSH_TRUNCATE"
  exit 0
fi
exec sh -c "$*"
"#;

/// One machine: a Runes home, a person, and at most one store, `s`.
struct Machine {
    env: TestEnv,
    user: String,
    /// The hub's home, which the fake ssh serves from.
    hub: Option<PathBuf>,
    extra: Vec<(String, String)>,
}

impl Machine {
    fn new(name: &str, user: &str) -> Self {
        Self {
            env: TestEnv::new(name),
            user: user.to_string(),
            hub: None,
            extra: Vec::new(),
        }
    }

    fn store(&self) -> PathBuf {
        self.env.runes_home().join("stores").join("s")
    }

    fn store_s(&self) -> String {
        self.store().to_string_lossy().to_string()
    }

    fn engine(&self) -> Engine {
        Engine::open(&self.store()).unwrap()
    }

    fn fake_ssh(&self) -> PathBuf {
        let path = self.env.join("fake-ssh");
        if !path.exists() {
            fs::write(&path, FAKE_SSH).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
            }
        }
        path
    }

    fn cmd(&self, args: &[&str]) -> Command {
        let mut cmd = self.env.runes();
        cmd.env("RUNES_USER", &self.user)
            .env("RUNES_SSH", self.fake_ssh())
            .env("RUNES_REMOTE_RUNES", env!("CARGO_BIN_EXE_runes"))
            .env("FAKE_SSH_LOG", self.env.join("ssh.log"))
            .env("FAKE_SSH_COUNT", self.env.join("ssh.count"))
            .env("RUNES_EXCHANGE_TIMEOUT_MS", "20000");
        if let Some(hub) = &self.hub {
            cmd.env("FAKE_REMOTE_RUNES_HOME", hub.join(".runes"))
                .env("FAKE_REMOTE_USER_HOME", hub);
        }
        for (k, v) in &self.extra {
            cmd.env(k, v);
        }
        cmd.args(args);
        cmd
    }

    fn run(&self, args: &[&str]) -> Output {
        self.cmd(args).output().unwrap()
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

    fn init(&self) {
        self.ok(&["store", "init", "s", "--path", &self.store_s(), "--default"]);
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

    /// Replace `old` with `new` in the rune's file, and commit unless `draft`.
    fn edit(&self, id: &str, old: &str, new: &str, draft: bool) {
        let path = self.rune_file(id);
        let text = fs::read_to_string(&path).unwrap();
        assert!(text.contains(old), "{old:?} not in {text}");
        fs::write(&path, text.replacen(old, new, 1)).unwrap();
        if !draft {
            self.ok(&["commit", &format!("s:{id}"), "-m", "edit"]);
        }
    }

    fn changes(&self) -> Vec<ChangeHash> {
        let mut v = self.engine().change_set().unwrap();
        v.sort();
        v
    }

    fn checkout(&self) -> std::collections::BTreeMap<String, Vec<u8>> {
        self.engine().checkout().unwrap()
    }

    fn sync_json(&self, args: &[&str]) -> (i32, serde_json::Value) {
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
}

/// A hub machine with store `s` and one shared rune, and `n` other
/// machines that clone it: even ones over a local path, odd ones over ssh.
/// People are named by email alone: a display name writes the store's
/// `.mailmap`, and two replicas creating it at once conflict (reported
/// separately; outside rn-esd).
fn network(name: &str, n: usize) -> (Machine, Vec<Machine>, String) {
    let hub = Machine::new(&format!("{name}-hub"), "hub@example.com");
    hub.init();
    let shared = hub.new_rune("Shared rune");
    let mut others = Vec::new();
    for i in 0..n {
        let mut m = Machine::new(&format!("{name}-{i}"), &format!("u{i}@example.com"));
        m.hub = Some(hub.env.to_path_buf());
        let url = if i % 2 == 0 {
            hub.store_s()
        } else if i % 4 == 1 {
            format!("fakehost:{}", hub.store_s())
        } else {
            format!("ssh://fakehost{}", hub.store_s())
        };
        m.ok(&[
            "store",
            "clone",
            &url,
            "--name",
            "s",
            "--path",
            &m.store_s(),
        ]);
        others.push(m);
    }
    (hub, others, shared)
}

#[test]
fn sync_no_remote_exits_2() {
    let m = Machine::new("no-remote", "Ana <ana@example.com>");
    m.init();
    let out = m.run(&["sync"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("no remote"));
    let (code, json) = m.sync_json(&["sync"]);
    assert_eq!(code, 2);
    assert_eq!(json["schema"], 1);
    assert_eq!(m.run(&["pull"]).status.code(), Some(2));
    assert_eq!(m.run(&["push"]).status.code(), Some(2));
}

#[test]
fn clone_from_local_path_is_identical_and_reuses_matching_definition() {
    let (hub, others, shared) = network("clone", 2);
    for m in &others {
        assert_eq!(m.changes(), hub.changes());
        assert_eq!(m.checkout(), hub.checkout());
        // The index knows the cloned rune.
        assert!(m
            .ok(&["list", "--all", "--project", "s:proj"])
            .contains(&shared));
        assert!(m.ok(&["store", "remote", "list"]).starts_with("origin\t"));
    }
    // Cloning a URL a store already has pulls into that store instead.
    let url = hub.store_s();
    let again = others[0].ok(&["store", "clone", &url]);
    assert!(again.contains("already has"), "{again}");
    assert_eq!(
        others[0].ok(&["store", "list"]).lines().count(),
        1,
        "no second store"
    );
}

#[test]
fn ssh_uses_batch_mode() {
    let (_hub, others, _) = network("batch", 2);
    let log = fs::read_to_string(others[1].env.join("ssh.log")).unwrap();
    let line = log.lines().next().unwrap();
    assert!(line.starts_with("-o BatchMode=yes -- fakehost "), "{line}");
    assert!(line.contains(" serve --stdio '"), "{line}");
}

/// Three replicas (local path, scp-style ssh, ssh URL) make changes and
/// sync in a fixed shuffled order; then every replica and the hub hold the
/// same changes and the same bytes.
#[test]
fn three_replica_sync_converges_over_both_transports() {
    let (hub, others, shared) = network("converge", 3);
    let mut own: Vec<String> = Vec::new();
    for (i, m) in others.iter().enumerate() {
        own.push(m.new_rune(&format!("From replica {i}")));
    }
    // Order of syncs: a fixed shuffle, each replica several times, with
    // edits between them (each edits a rune another replica made, after it
    // has pulled it).
    let order = [1usize, 0, 2, 2, 1, 0, 1, 2, 0];
    for (step, &i) in order.iter().enumerate() {
        let m = &others[i];
        let (code, json) = m.sync_json(&["sync"]);
        assert_eq!(code, 0, "step {step} replica {i}: {json}");
        if step == 4 {
            m.edit(&shared, "status \"todo\"", "status \"wip\"", false);
        }
        if step == 6 {
            let theirs = &own[(i + 1) % 3];
            if m.ok(&["list", "--all", "--project", "s:proj"])
                .contains(theirs.as_str())
            {
                m.ok(&[
                    "comment",
                    &format!("s:{theirs}"),
                    "-m",
                    "seen by a neighbour",
                ]);
            }
        }
    }
    for _ in 0..2 {
        for m in &others {
            let (code, json) = m.sync_json(&["sync"]);
            assert_eq!(code, 0, "{json}");
        }
    }
    let want = hub.changes();
    let bytes = hub.checkout();
    for (i, m) in others.iter().enumerate() {
        assert_eq!(m.changes(), want, "replica {i} changes");
        assert_eq!(m.checkout(), bytes, "replica {i} bytes");
    }
    for id in own.iter().chain([&shared]) {
        assert!(
            hub.ok(&["list", "--all", "--project", "s:proj"])
                .contains(id.as_str()),
            "{id}"
        );
    }
}

#[test]
fn sync_with_conflict_exits_3_and_lists_ids() {
    let (_hub, others, shared) = network("conflict", 2);
    let (a, b) = (&others[0], &others[1]);
    a.edit(&shared, "Shared rune", "Shared rune, as A sees it", false);
    b.edit(&shared, "Shared rune", "Shared rune, as B sees it", false);
    let (code, json) = a.sync_json(&["sync"]);
    assert_eq!(code, 0, "{json}");
    let (code, json) = b.sync_json(&["sync"]);
    assert_eq!(code, 3, "{json}");
    let conflicts: Vec<String> = json["conflicts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    assert!(conflicts.iter().any(|c| c.ends_with(&shared)), "{json}");
    // A's edit, and the claim for A's key.
    assert!(json["pulled"].as_u64().unwrap() >= 1, "{json}");
}

/// The pull of a sync works and its push fails (ssh refuses the second
/// connection): exit 1, and the report says what was pulled.
#[test]
fn sync_push_failure_after_pull_reports_partial() {
    let (_hub, mut others, _) = network("partial", 2);
    others[0].new_rune("Upstream");
    assert_eq!(others[0].sync_json(&["sync"]).0, 0);
    let b = &mut others[1];
    b.new_rune("Local only");
    let count = fs::read_to_string(b.env.join("ssh.count")).unwrap();
    let next: u32 = count.trim().parse::<u32>().unwrap() + 2;
    b.extra.push(("FAKE_SSH_FAIL_AT".into(), next.to_string()));
    let (code, json) = b.sync_json(&["sync"]);
    assert_eq!(code, 1, "{json}");
    assert!(json["pulled"].as_u64().unwrap() >= 1, "{json}");
    assert_eq!(json["pushed"], 0);
    let errors = json["errors"].as_array().unwrap();
    assert!(errors[0].as_str().unwrap().starts_with("push:"), "{json}");
}

/// The server's stream is cut mid-transfer: the pull fails and applies
/// nothing; the next pull converges.
#[test]
fn exchange_interrupted_transfer_resumes() {
    let (hub, mut others, _) = network("interrupt", 2);
    for i in 0..12 {
        hub.new_rune(&format!("Hub rune {i} {}", "x".repeat(200)));
    }
    let b = &mut others[1];
    let before = b.changes();
    b.extra.push(("FAKE_SSH_TRUNCATE".into(), "6000".into()));
    let out = b.run(&["pull"]);
    assert_eq!(
        out.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    assert_eq!(b.changes(), before, "nothing applied");
    b.extra.clear();
    let (code, json) = b.sync_json(&["pull"]);
    assert_eq!(code, 0, "{json}");
    assert_eq!(b.changes(), hub.changes());
    assert_eq!(b.checkout(), hub.checkout());
}

/// Two replicas push to one hub at the same time: both land.
#[test]
fn concurrent_pushes_both_land() {
    let (hub, others, _) = network("concurrent", 2);
    for (i, m) in others.iter().enumerate() {
        for k in 0..4 {
            m.new_rune(&format!("Replica {i} rune {k}"));
        }
    }
    let children: Vec<_> = others
        .iter()
        .map(|m| m.cmd(&["push"]).stdout(Stdio::piped()).spawn().unwrap())
        .collect();
    for child in children {
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stdout)
        );
    }
    for m in &others {
        assert_eq!(m.sync_json(&["pull"]).0, 0);
    }
    assert_eq!(others[0].changes(), hub.changes());
    assert_eq!(others[1].changes(), hub.changes());
    assert_eq!(others[0].checkout(), hub.checkout());
    let listed: serde_json::Value =
        serde_json::from_str(&hub.ok(&["list", "--all", "--project", "s:proj", "--json"])).unwrap();
    assert_eq!(listed.as_array().unwrap().len(), 9, "{listed}");
}

/// Push signs the pushing person's changes (an agent's change too, with
/// the person's key) and nothing else; the hub verifies them.
#[test]
fn push_signs_person_changes_only() {
    let (hub, mut others, _) = network("signs", 1);
    let a = &mut others[0];
    a.new_rune("By Ana's person");
    a.ok(&["config", "set", "user.email", "u0@example.com", "--global"]);
    a.user.clear();
    let mut agent = a.cmd(&["new", "--project", "s:proj", "By an agent", "--commit"]);
    agent.env_remove("RUNES_USER").env("CLAUDECODE", "1");
    assert!(agent.output().unwrap().status.success());
    a.user = "u0@example.com".into();
    let (code, json) = a.sync_json(&["push"]);
    assert_eq!(code, 0, "{json}");
    assert!(json["signed"].as_u64().unwrap() >= 3, "{json}");
    let engine = hub.engine();
    let known: KnownKeys = load_claims(&engine, &Default::default())
        .into_iter()
        .map(|(k, c)| (k, c.person))
        .collect();
    assert!(known.values().any(|p| p == "u0@example.com"), "{known:?}");
    let mut signed = 0;
    for info in engine.log(100, false).unwrap() {
        let verdict = engine.verify(info.hash, &known).unwrap();
        match info.authors[0].email.as_str() {
            "u0@example.com" => {
                assert!(matches!(verdict, Verdict::Signed { .. }), "{verdict:?}");
                signed += 1;
            }
            // The hub's own changes were never pushed by anyone.
            _ => assert_eq!(verdict, Verdict::Unsigned, "{:?}", info.authors),
        }
    }
    assert!(signed >= 3);
    for hash in engine.change_set().unwrap() {
        if engine.is_bookkeeping(hash).unwrap() {
            assert_eq!(engine.signature(hash).unwrap(), None);
        }
    }
}

/// A pull that changes a rune with an uncommitted edit keeps the edit and
/// says so; committing the edit as it is is refused (it would undo the
/// pulled change) until it is accepted with --over-pulled.
#[test]
fn pulled_change_under_a_draft_is_never_undone_silently() {
    let (_hub, others, shared) = network("draft", 2);
    let (a, b) = (&others[0], &others[1]);
    a.edit(&shared, "status \"todo\"", "status \"wip\"", false);
    assert_eq!(a.sync_json(&["push"]).0, 0);
    b.edit(&shared, "Shared rune", "Shared rune with my draft", true);
    let (code, json) = b.sync_json(&["pull"]);
    assert_eq!(code, 0, "{json}");
    let drafts = json["drafts_kept"].as_array().unwrap();
    assert!(
        drafts
            .iter()
            .any(|d| d.as_str().unwrap().ends_with(&shared)),
        "{json}"
    );
    let out = b.run(&["commit", &format!("s:{shared}")]);
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("changed underneath"), "{err}");
    // Folding the pulled change in by hand, then accepting, records both.
    b.edit(&shared, "status \"todo\"", "status \"wip\"", true);
    b.ok(&["commit", &format!("s:{shared}"), "--over-pulled"]);
    let text = fs::read_to_string(b.rune_file(&shared)).unwrap();
    assert!(
        text.contains("status \"wip\"") && text.contains("my draft"),
        "{text}"
    );
}

/// `runes serve --stdio` over plain pipes, with the library's client.
#[test]
fn serve_stdio_roundtrip() {
    let hub = Machine::new("serve-hub", "hub@example.com");
    hub.init();
    hub.new_rune("Served");
    let mut child = hub
        .cmd(&["serve", "--stdio", &hub.store_s()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let wire_in = child.stdout.take().unwrap();
    let wire_out = child.stdin.take().unwrap();
    let mut wire = Wire::new(wire_in, wire_out);
    let target = hub.env.join("clone");
    let report = exchange::clone(&target, &mut wire, "hub", &ReportConflicts).unwrap();
    assert!(report.fetched >= 3);
    drop(wire);
    assert!(child.wait().unwrap().success());
    let mut got = Engine::open(&target).unwrap().change_set().unwrap();
    got.sort();
    assert_eq!(got, hub.changes());
}

/// A hostile client: garbage on `serve`'s stdin ends the session with an
/// error and changes nothing.
#[test]
fn serve_refuses_garbage() {
    let hub = Machine::new("serve-garbage", "hub@example.com");
    hub.init();
    hub.new_rune("Untouched");
    let before = hub.changes();
    for input in [
        &b"99999999999999\n"[..],
        b"5\nhello",
        b"12\n{\"op\":\"put\"}",
        b"not a frame at all",
    ] {
        let mut child = hub
            .cmd(&["serve", "--stdio", &hub.store_s()])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(input).unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(
            !out.status.success(),
            "{:?}",
            String::from_utf8_lossy(input)
        );
    }
    assert_eq!(hub.changes(), before);
}

/// `store publish` creates the store at a new location and fills it.
#[test]
fn store_publish_creates_the_remote() {
    let m = Machine::new("publish", "Ana <ana@example.com>");
    m.init();
    m.new_rune("To publish");
    let target = m.env.join("published");
    m.ok(&[
        "store",
        "remote",
        "add",
        "origin",
        &target.to_string_lossy(),
    ]);
    m.ok(&["store", "publish", "origin"]);
    let mut got = Engine::open(&target).unwrap().change_set().unwrap();
    got.sort();
    assert_eq!(got, m.changes());
    m.ok(&["store", "remote", "remove", "origin"]);
    assert_eq!(m.ok(&["store", "remote", "list"]), "");
    let _ = Path::new(&target);
}
