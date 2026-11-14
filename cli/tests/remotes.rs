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
use runes_core::exchange::wire::{TimeoutReader, Wire};
use runes_core::exchange::{self, Peer};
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
/// People are named by email alone, so no `.mailmap` is written (see
/// `first_display_names_merge_as_a_set`).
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

/// No remote is exit 8 (exit 2 is a usage error for every command,
/// docs/schema.md "JSON output").
#[test]
fn sync_no_remote_exits_8() {
    let m = Machine::new("no-remote", "Ana <ana@example.com>");
    m.init();
    let out = m.run(&["sync"]);
    assert_eq!(out.status.code(), Some(8));
    assert!(String::from_utf8_lossy(&out.stderr).contains("no remote"));
    let (code, json) = m.sync_json(&["sync"]);
    assert_eq!(code, 8);
    assert_eq!(json["schema"], 1);
    assert_eq!(json["error"]["code"], "no-remote");
    assert_eq!(m.run(&["pull"]).status.code(), Some(8));
    assert_eq!(m.run(&["push"]).status.code(), Some(8));
    // A usage error stays 2.
    assert_eq!(m.run(&["sync", "--no-such-flag"]).status.code(), Some(2));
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
/// connection): exit 4 (unreachable), ssh's own message in the error, and
/// the report says what was pulled.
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
    assert_eq!(code, 4, "{json}");
    assert!(json["pulled"].as_u64().unwrap() >= 1, "{json}");
    assert_eq!(json["pushed"], 0);
    assert_eq!(json["error"]["code"], "unreachable", "{json}");
    let err = json["error"]["message"].as_str().unwrap();
    assert!(err.starts_with("push:"), "{json}");
    assert!(err.contains("Connection refused"), "{json}");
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
    // Both pushes reach the hub's `put` before either takes its lock (one
    // over a local path, one over ssh), so their applies overlap for certain.
    let barrier = hub.env.join("put-barrier");
    fs::create_dir_all(&barrier).unwrap();
    let children: Vec<_> = others
        .iter()
        .map(|m| {
            m.cmd(&["push"])
                .env("RUNES_TEST_PUT_BARRIER", &barrier)
                .stdout(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    for child in children {
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stdout)
        );
    }
    assert_eq!(fs::read_dir(&barrier).unwrap().count(), 2, "both met");
    for m in &others {
        assert_eq!(m.sync_json(&["pull"]).0, 0);
    }
    assert_eq!(others[0].changes(), hub.changes());
    assert_eq!(others[1].changes(), hub.changes());
    assert_eq!(others[0].checkout(), hub.checkout());
    let listed: serde_json::Value =
        serde_json::from_str(&hub.ok(&["list", "--all", "--project", "s:proj", "--json"])).unwrap();
    assert_eq!(listed["items"].as_array().unwrap().len(), 9, "{listed}");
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

/// A pull that changes a rune with an uncommitted edit keeps the edit,
/// folded on top of the pulled change, and says so; committing it then
/// records both: the pulled change is never undone (rn-ghj).
#[test]
fn pulled_change_under_a_draft_is_never_undone_silently() {
    let (_hub, others, shared) = network("draft", 2);
    let (a, b) = (&others[0], &others[1]);
    a.edit(&shared, "status \"todo\"", "status \"wip\"", false);
    assert_eq!(a.sync_json(&["push"]).0, 0);
    b.edit(&shared, "Shared rune", "Shared rune with my draft", true);
    let (code, json) = b.sync_json(&["pull"]);
    assert_eq!(code, 0, "{json}");
    let drafts = json["draftsKept"].as_array().unwrap();
    assert!(
        drafts
            .iter()
            .any(|d| d.as_str().unwrap().ends_with(&shared)),
        "{json}"
    );
    assert_eq!(json["merge"]["draftKept"], true, "{json}");
    let text = fs::read_to_string(b.rune_file(&shared)).unwrap();
    assert!(
        text.contains("status \"wip\"") && text.contains("my draft"),
        "{text}"
    );
    b.ok(&["commit", &format!("s:{shared}")]);
    assert_eq!(b.sync_json(&["push"]).0, 0);
    assert_eq!(a.sync_json(&["pull"]).0, 0);
    let text = fs::read_to_string(a.rune_file(&shared)).unwrap();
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
    let wire_in = TimeoutReader::new(
        child.stdout.take().unwrap(),
        std::time::Duration::from_secs(20),
    );
    let wire_out = child.stdin.take().unwrap();
    let mut wire = Wire::new(wire_in, wire_out);
    let target = hub.env.join("clone");
    let report = exchange::clone(&target, &mut wire, "hub").unwrap();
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

/// `--json` prints the report on every failure, early ones included
/// (rn-esd review finding 14).
#[test]
fn json_report_on_every_failure() {
    let (_hub, others, _) = network("jsonfail", 1);
    let a = &others[0];
    for args in [
        vec!["pull", "--store", "nope"],
        vec!["pull", "--remote", "nope"],
        vec!["push", "--remote", "nope"],
        vec!["sync", "--store", "nope"],
    ] {
        let (code, json) = a.sync_json(&args);
        assert_eq!(code, 1, "{args:?}: {json}");
        assert!(
            !json["error"]["message"].as_str().unwrap().is_empty(),
            "{json}"
        );
        assert_eq!(json["error"]["code"], "error");
    }
}

/// A far-side `runes` that is only a script: `body` is what it does.
fn far_side(m: &Machine, name: &str, body: &str) -> String {
    let path = m.env.join(name);
    fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    }
    path.to_string_lossy().into_owned()
}

/// Each way an ssh exchange can fail is told apart, in the message and the
/// exit code: ssh cannot connect (4), no `runes` on the far side (5), a
/// protocol mismatch (6), the peer closing the connection (7).
#[test]
fn ssh_failures_are_told_apart() {
    let (_hub, mut others, _) = network("kinds", 2);
    let b = &mut others[1];
    let mismatch = {
        let body = r#"{"error":"exchange: protocol version mismatch: this runes speaks 9 to 9, the peer 1 to 1"}"#;
        format!("printf '%s\\n%s' {} '{body}'; cat > /dev/null", body.len())
    };
    let cases = [
        (
            "FAKE_SSH_FAIL_AT",
            "1".to_string(),
            4,
            "unreachable",
            "Connection refused",
        ),
        (
            "RUNES_REMOTE_RUNES",
            b.env.join("missing/runes").to_string_lossy().into_owned(),
            5,
            "no-remote-runes",
            "could not be run there",
        ),
        (
            "RUNES_REMOTE_RUNES",
            far_side(b, "speaks-v9", &mismatch),
            6,
            "protocol",
            "protocol version mismatch",
        ),
        (
            "RUNES_REMOTE_RUNES",
            far_side(b, "says-nothing", "exit 0"),
            7,
            "closed",
            "closed the connection",
        ),
    ];
    for (var, value, code, kind, text) in cases {
        b.extra = vec![(var.to_string(), value)];
        let (got, json) = b.sync_json(&["pull"]);
        assert_eq!(got, code, "{var}: {json}");
        assert_eq!(json["error"]["code"], kind, "{json}");
        let err = json["error"]["message"].as_str().unwrap();
        assert!(err.contains(text), "{err}");
    }
    b.extra.clear();
}

/// `serve` serves only stores its Runes home knows, and `--init` creates
/// one only under `<home>/stores/` (rn-esd review finding 15).
#[test]
fn serve_is_scoped_to_known_stores() {
    let hub = Machine::new("serve-scope", "hub@example.com");
    hub.init();
    let outside = hub.env.join("outside");
    fs::create_dir_all(&outside).unwrap();
    let elsewhere = hub.env.join("elsewhere");
    let stores = hub.env.runes_home().join("stores");
    let escaping = format!("{}/../../escaped", stores.display());
    let s = |p: &Path| p.to_string_lossy().to_string();
    let refused = [
        (vec![s(&outside)], "unknown"),
        (vec!["--init".into(), s(&elsewhere)], "init outside stores"),
        (vec!["--init".into(), escaping], "init escaping"),
        (
            vec!["--init".into(), s(&stores.join(".hidden"))],
            "hidden name",
        ),
        (vec!["--init".into(), s(&stores.join("a b"))], "bad name"),
    ];
    for (rest, what) in refused {
        let mut args = vec!["serve", "--stdio"];
        args.extend(rest.iter().map(String::as_str));
        let out = hub.cmd(&args).stdin(Stdio::null()).output().unwrap();
        assert!(!out.status.success(), "{what}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("not a store this Runes home serves")
                || String::from_utf8_lossy(&out.stderr).contains("must be 1 to 64"),
            "{what}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    assert!(!elsewhere.exists());
    assert!(!hub.env.join("escaped").exists());
    // A new store under stores/ is served with --init, and then known.
    let fresh = stores.join("fresh");
    let mut child = hub
        .cmd(&["serve", "--stdio", "--init", &fresh.to_string_lossy()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let wire_in = TimeoutReader::new(
        child.stdout.take().unwrap(),
        std::time::Duration::from_secs(20),
    );
    let mut wire = Wire::new(wire_in, child.stdin.take().unwrap());
    let id = runes_core::engine::StoreId::new([9; 32], 2026);
    Peer::hello(&mut wire, Some(&id)).unwrap();
    Peer::bye(&mut wire).unwrap();
    drop(wire);
    assert!(child.wait().unwrap().success());
    assert!(fresh.join(".pijul-runes").is_dir());
}

/// Sync every machine in `order` until a whole round pulls and pushes
/// nothing; every sync must exit 0. Returns the rounds it took.
fn sync_until_quiet(machines: &[&Machine], order: &[usize]) -> usize {
    for round in 1..=6 {
        let mut moved = 0;
        for &i in order {
            let (code, json) = machines[i].sync_json(&["sync"]);
            assert_eq!(code, 0, "round {round}, machine {i}: {json}");
            assert_eq!(json["conflicts"], serde_json::json!([]), "{json}");
            moved += json["pulled"].as_u64().unwrap() + json["pushed"].as_u64().unwrap();
        }
        if moved == 0 {
            return round;
        }
    }
    panic!("syncs did not settle in 6 rounds");
}

/// The mailmap's bytes on every machine, which must be equal; and the same
/// change set everywhere.
fn one_mailmap(hub: &Machine, others: &[Machine]) -> String {
    let text = fs::read_to_string(hub.store().join(".mailmap")).unwrap();
    for m in others {
        assert_eq!(m.changes(), hub.changes());
        assert_eq!(
            fs::read_to_string(m.store().join(".mailmap")).unwrap(),
            text
        );
        let status = m.ok(&["store", "doctor", "s"]);
        assert!(!status.contains(".mailmap"), "{status}");
    }
    text
}

/// e2e H1 (and rn-esd review finding 8): people whose first commits on
/// different replicas each write `.mailmap` make concurrent inserts into
/// one shared empty file. The mailmap resolver merges them as a set of
/// sorted lines (docs/merge-protocol.md, The mailmap): every sync exits 0,
/// two and three replicas syncing in different orders end with the same
/// bytes, and a further sync moves nothing.
#[test]
fn first_display_names_merge_as_a_set() {
    let names = [
        "Cy C <u2@example.com>",
        "Ana A <u0@example.com>",
        "Bo B <u1@example.com>",
    ];
    let mut texts = Vec::new();
    for (n, order) in [
        (2, vec![0, 1]),
        (2, vec![1, 0]),
        (3, vec![0, 1, 2]),
        (3, vec![2, 0, 1]),
    ] {
        let tag = format!(
            "names{n}-{}",
            order.iter().map(|i| i.to_string()).collect::<String>()
        );
        let (hub, mut others, _) = network(&tag, n);
        for (i, m) in others.iter_mut().enumerate() {
            m.user = names[i].into();
        }
        for m in &others {
            m.new_rune("First");
        }
        let all: Vec<&Machine> = others.iter().collect();
        assert!(sync_until_quiet(&all, &order) <= 3);
        let text = one_mailmap(&hub, &others);
        let mut want: Vec<&str> = names[..n].to_vec();
        want.sort();
        assert_eq!(text, format!("{}\n", want.join("\n")), "{tag}");
        texts.push((n, text));
    }
    assert_eq!(texts[0].1, texts[1].1);
    assert_eq!(texts[2].1, texts[3].1);
}

/// e2e H1: one person on two machines writes the same mailmap line twice,
/// concurrently. It is kept once.
#[test]
fn same_person_on_two_machines_is_one_mailmap_line() {
    let (hub, mut others, _) = network("same-person", 2);
    for m in others.iter_mut() {
        m.user = "Ana A <ana@example.com>".into();
    }
    for m in &others {
        m.new_rune("First");
    }
    let all: Vec<&Machine> = others.iter().collect();
    sync_until_quiet(&all, &[0, 1]);
    assert_eq!(one_mailmap(&hub, &others), "Ana A <ana@example.com>\n");
}

/// e2e H1: one email given two names concurrently is a real disagreement.
/// Decided: the later of the two person changes by the ladder wins
/// (timestamp, then lower hash), like any single value; no conflict.
#[test]
fn one_email_two_names_takes_the_later_name() {
    let (hub, mut others, _) = network("two-names", 2);
    others[0].user = "Ana A <ana@example.com>".into();
    others[1].user = "Ana Ruiz <ana@example.com>".into();
    others[0].new_rune("First");
    std::thread::sleep(std::time::Duration::from_millis(1100));
    others[1].new_rune("Second");
    let all: Vec<&Machine> = others.iter().collect();
    sync_until_quiet(&all, &[0, 1]);
    assert_eq!(one_mailmap(&hub, &others), "Ana Ruiz <ana@example.com>\n");
    // Either order of syncing ends the same.
    let (hub, mut others, _) = network("two-names-rev", 2);
    others[0].user = "Ana A <ana@example.com>".into();
    others[1].user = "Ana Ruiz <ana@example.com>".into();
    others[0].new_rune("First");
    std::thread::sleep(std::time::Duration::from_millis(1100));
    others[1].new_rune("Second");
    let all: Vec<&Machine> = others.iter().collect();
    sync_until_quiet(&all, &[1, 0]);
    assert_eq!(one_mailmap(&hub, &others), "Ana Ruiz <ana@example.com>\n");
}

/// Changes a pull applies reach the index through its channel catch-up
/// (`engine/feed.rs`, rn-xzr): `list` and `show` without `--fresh` show
/// them, with the pulled change's attribution.
#[test]
fn pulled_changes_reach_the_index_without_fresh() {
    let (_hub, others, shared) = network("pull-index", 2);
    let (a, b) = (&others[0], &others[1]);
    // b's index exists, and is current, before the pull.
    let before = b.ok(&["list", "--project", "s:proj"]);
    assert!(before.contains(&shared), "{before}");
    let ids: Vec<String> = (0..4).map(|i| a.new_rune(&format!("Pulled {i}"))).collect();
    a.edit(&shared, "status \"todo\"", "status \"wip\"", false);
    assert_eq!(a.sync_json(&["push"]).0, 0);
    let (code, json) = b.sync_json(&["pull"]);
    assert_eq!(code, 0, "{json}");
    assert!(json["pulled"].as_u64().unwrap() >= 5, "{json}");
    let listed: serde_json::Value =
        serde_json::from_str(&b.ok(&["list", "--project", "s:proj", "--json"])).unwrap();
    let items = listed["items"].as_array().unwrap();
    for id in &ids {
        assert!(
            items.iter().any(|i| i["id"] == id.as_str()),
            "{id}: {listed}"
        );
    }
    let row = items.iter().find(|i| i["id"] == shared.as_str()).unwrap();
    assert_eq!(row["status"]["state"], "wip", "{row}");
    assert_eq!(row["modified"], false, "{row}");
    let shown: serde_json::Value =
        serde_json::from_str(&b.ok(&["show", &format!("s:{}", ids[0]), "--json"])).unwrap();
    assert_eq!(shown["title"], "Pulled 0");
    assert_eq!(shown["draft"], false, "{shown}");
    assert_eq!(
        shown["createdBy"]["authors"][0]["email"], "u0@example.com",
        "{shown}"
    );
}

/// Everything the CLI makes, a store's allow-rule accepts: a store with
/// two projects, a full bucket and its overflow (`.1`), a milestone with a
/// child, an archived rune, the built-in non-task kinds, a custom kind with
/// its template, a long title and an odd one, a moved rune, comments and
/// the mailmap clones through the exchange whole (rn-esd store rules).
#[test]
fn a_store_with_every_kind_of_object_clones_whole() {
    use runes_core::engine::{Author, ChangeMeta};
    let hub = Machine::new("every-object", "Ana <ana@example.com>");
    hub.init();
    let first = hub.new_rune("Seed");
    // Fill the seed's bucket with recorded runes, so the next `new` starts
    // its overflow bucket.
    let seed: serde_json::Value =
        serde_json::from_str(&hub.ok(&["show", &format!("s:{first}"), "--json"])).unwrap();
    let bucket_rel = PathBuf::from(seed["relPath"].as_str().unwrap())
        .parent()
        .unwrap()
        .to_path_buf();
    {
        let mut batch = Vec::new();
        for i in 1..runes_core::layout::BUCKET_CAPACITY {
            let rel = bucket_rel.join(format!("f{i:04}--filler.md"));
            fs::write(
                hub.store().join(&rel),
                format!("---\ntask \"proj-f{i:04}\" {{\n  status \"todo\"\n}}\n---\n\n# F\n"),
            )
            .unwrap();
            batch.push(rel);
        }
        let e = hub.engine();
        let lock = e.lock_write().unwrap();
        e.record(
            &lock,
            &batch,
            &ChangeMeta::new("fill", Author::new("f", "f@example.com")),
        )
        .unwrap();
    }
    let overflow = hub.new_rune("Overflow");
    let overflow_rel: serde_json::Value =
        serde_json::from_str(&hub.ok(&["show", &format!("s:{overflow}"), "--json"])).unwrap();
    assert!(
        overflow_rel["relPath"].as_str().unwrap().contains(".1/"),
        "{overflow_rel}"
    );
    let milestone = {
        let out = hub.ok(&[
            "new",
            "--project",
            "s:proj",
            "Release one",
            "--kind",
            "milestone",
            "--commit",
            "--json",
        ]);
        serde_json::from_str::<serde_json::Value>(&out).unwrap()["id"]
            .as_str()
            .unwrap()
            .to_string()
    };
    hub.ok(&[
        "new",
        "--project",
        "s:proj",
        "Child",
        "--parent",
        &milestone,
        "--commit",
    ]);
    let archived = hub.new_rune("Old news");
    hub.ok(&["archive", &format!("s:{archived}")]);
    hub.ok(&[
        "new",
        "--project",
        "s:proj",
        "A doc",
        "--kind",
        "doc",
        "--commit",
    ]);
    hub.ok(&[
        "new",
        "--project",
        "s:proj",
        "A decision",
        "--kind",
        "decision",
        "--commit",
    ]);
    // A custom kind: declared, with its template, then a rune of it.
    let kinds = hub.store().join("proj").join(".kinds");
    fs::create_dir_all(&kinds).unwrap();
    fs::write(kinds.join("schema.kdl"), "kind \"spike\"\n").unwrap();
    fs::write(kinds.join("spike.md"), "## Question\n\n## Answer\n").unwrap();
    hub.ok(&[
        "new",
        "--project",
        "s:proj",
        "A spike",
        "--kind",
        "spike",
        "--commit",
    ]);
    // `commit` records runes only; the kind files are recorded directly.
    {
        let e = hub.engine();
        let lock = e.lock_write().unwrap();
        let rels: Vec<PathBuf> = ["proj/.kinds/schema.kdl", "proj/.kinds/spike.md"]
            .iter()
            .map(PathBuf::from)
            .collect();
        e.record(
            &lock,
            &rels,
            &ChangeMeta::new("kinds", Author::new("Ana", "ana@example.com")),
        )
        .unwrap()
        .unwrap();
    }
    hub.ok(&[
        "new",
        "--project",
        "s:proj",
        &"Long title ".repeat(40),
        "--commit",
    ]);
    hub.ok(&[
        "new",
        "--project",
        "s:proj",
        "¿Qué? -- Ünïcode & <tags> !!",
        "--commit",
    ]);
    let moved = hub.new_rune("Moving");
    hub.ok(&["new", "--project", "s:other", "Elsewhere", "--commit"]);
    hub.ok(&["move", &format!("s:{moved}"), "--project", "other"]);
    hub.ok(&["comment", &format!("s:{first}"), "-m", "a comment"]);
    hub.ok(&["commit", "--store", "s"]);

    // Names the allow-rule refuses are refused when made, never at a pull.
    for args in [
        vec!["new", "--project", "s:BadProj", "Upper", "--commit"],
        vec!["new", "--project", "s:a.b", "Dotted", "--commit"],
        vec![
            "new",
            "--project",
            "s:proj",
            "Upper id",
            "--id",
            "ABC",
            "--commit",
        ],
    ] {
        let out = hub.run(&args);
        assert!(!out.status.success(), "{args:?}");
    }

    let m = Machine::new("every-object-clone", "Bo <bo@example.com>");
    m.ok(&[
        "store",
        "clone",
        &hub.store_s(),
        "--name",
        "s",
        "--path",
        &m.store_s(),
    ]);
    assert_eq!(m.changes(), hub.changes());
    assert_eq!(m.checkout(), hub.checkout());
    let files = hub.checkout();
    assert!(
        files.keys().any(|p| p.ends_with("/_milestone.md")),
        "{:?}",
        files.keys()
    );
    assert!(files.keys().any(|p| p.starts_with("proj/.kinds/")));
    assert!(files.keys().any(|p| p.starts_with("other/")));
}
