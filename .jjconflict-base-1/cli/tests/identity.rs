//! Authorship as rn-a2j decided it, through the CLI (rn-zoy): who a change
//! is by, the key it names, the store's key claims, and how `log` and `show`
//! attribute a change.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

mod support;
use runes_core::authorship::keys::{load_claims, KeyClaim, PersonKeys, CLAIMS_DIR};
use runes_core::authorship::sshsig::PublicKey;
use runes_core::authorship::{ON_BEHALF_OF, ROLE, ROLE_AGENT, SESSION};
use runes_core::engine::{Author, ChangeInfo, ChangeMeta, Engine};
use support::TestEnv;

const ANA: &str = "Ana Ruiz <ana@example.com>";

struct Home {
    env: TestEnv,
    store: PathBuf,
}

impl Home {
    fn new(name: &str) -> Self {
        let env = TestEnv::new(name);
        let store = env.runes_home().join("stores").join("test");
        let home = Self { env, store };
        home.ok(
            &[],
            &[
                "store",
                "init",
                "test",
                "--path",
                &home.store_s(),
                "--default",
            ],
        );
        home
    }

    fn store_s(&self) -> String {
        self.store.to_string_lossy().to_string()
    }

    /// `runes` with no identity in the environment, then `envs`.
    fn cmd(&self, envs: &[(&str, &str)], args: &[&str]) -> Command {
        let mut cmd = self.env.runes();
        cmd.env_remove("RUNES_USER").args(args);
        for (k, v) in envs {
            cmd.env(k, v);
        }
        cmd
    }

    fn ok(&self, envs: &[(&str, &str)], args: &[&str]) -> String {
        let out = self.cmd(envs, args).output().unwrap();
        check(args, &out)
    }

    fn new_rune(&self, envs: &[(&str, &str)], title: &str) -> String {
        let out = self.ok(envs, &["new", "--project", "test:proj", title, "--commit"]);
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

    fn keys_dir(&self) -> PathBuf {
        self.env.runes_home().join("keys")
    }

    fn public_key(&self, slug: &str) -> PublicKey {
        let person = runes_core::identity::Identity::parse(slug);
        let path = runes_core::authorship::keys::PersonKeys::new(&self.env.runes_home())
            .public_path(&person);
        let line = fs::read_to_string(path).unwrap();
        PublicKey::from_openssh(&line).unwrap()
    }

    fn log(&self) -> Vec<ChangeInfo> {
        Engine::open(&self.store).unwrap().log(100, true).unwrap()
    }

    fn head(&self) -> ChangeInfo {
        self.log().into_iter().next().unwrap()
    }

    /// The store's backed claims, as this machine sees them.
    fn claims(&self) -> std::collections::BTreeMap<String, KeyClaim> {
        let own = PersonKeys::new(&self.env.runes_home()).own_public_keys();
        load_claims(&Engine::open(&self.store).unwrap(), &own)
    }

    /// Sign every change by `email`'s key on this machine, as push does.
    fn sign_all(&self, email: &str) {
        let engine = Engine::open(&self.store).unwrap();
        let key = PersonKeys::new(&self.env.runes_home())
            .secret(&runes_core::identity::Identity::parse(email))
            .unwrap();
        let hashes: Vec<_> = engine
            .log(1000, false)
            .unwrap()
            .iter()
            .map(|c| c.hash)
            .collect();
        let lock = engine.lock_write().unwrap();
        engine.sign_unsigned(&lock, &hashes, &key).unwrap();
    }
}

fn check(args: &[&str], out: &Output) -> String {
    assert!(
        out.status.success(),
        "runes {} failed:\n{}\n{}",
        args.join(" "),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout.clone()).unwrap()
}

fn user(who: &str) -> [(&'static str, &str); 1] {
    [("RUNES_USER", who)]
}

#[test]
fn person_change_has_one_author() {
    let home = Home::new("person-one-author");
    home.new_rune(&user(ANA), "Person change");
    let head = home.head();
    assert_eq!(head.authors.len(), 1, "{:?}", head.authors);
    let person = &head.authors[0];
    assert_eq!(
        (person.name.as_str(), person.email.as_str()),
        ("Ana Ruiz", "ana@example.com")
    );
    assert_eq!(person.key, home.public_key("ana@example.com").to_base64());
    assert!(person.extra.is_empty(), "{:?}", person.extra);
}

#[test]
fn agent_change_has_person_then_agent_entry() {
    let home = Home::new("agent-two-authors");
    home.ok(
        &[],
        &["config", "set", "user.email", "ana@example.com", "--global"],
    );
    let agent = [("CLAUDECODE", "1"), ("RUNES_SESSION", "session-7")];
    home.new_rune(&agent, "Agent change");
    let head = home.head();
    assert_eq!(head.authors.len(), 2, "{:?}", head.authors);
    assert_eq!(head.authors[0].email, "ana@example.com");
    assert_eq!(
        head.authors[0].key,
        home.public_key("ana@example.com").to_base64()
    );
    let entry = &head.authors[1];
    assert_eq!(
        (
            entry.name.as_str(),
            entry.email.as_str(),
            entry.key.as_str()
        ),
        ("claude", "", "")
    );
    let expected = [
        (ON_BEHALF_OF, "ana@example.com"),
        (ROLE, ROLE_AGENT),
        (SESSION, "session-7"),
    ];
    let got: Vec<(&str, &str)> = entry
        .extra
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    assert_eq!(got, expected);
    // No new change names an `agents.localhost` identity any more.
    assert!(home
        .log()
        .iter()
        .flat_map(|c| &c.authors)
        .all(|a| !a.email.contains("agents.localhost")));
}

/// Without `RUNES_SESSION`, one agent process's calls share a session id:
/// the anchor is the nearest non-shell ancestor (here, the test process).
#[test]
fn agent_session_is_stable_across_calls() {
    let home = Home::new("agent-session");
    home.ok(
        &[],
        &["config", "set", "user.email", "ana@example.com", "--global"],
    );
    home.new_rune(&[("CLAUDECODE", "1")], "One");
    home.new_rune(&[("CLAUDECODE", "1")], "Two");
    let sessions: Vec<String> = home
        .log()
        .iter()
        .filter_map(|c| c.authors.get(1))
        .map(|a| a.extra[SESSION].clone())
        .collect();
    assert!(sessions.len() >= 2, "{sessions:?}");
    assert!(sessions.iter().all(|s| *s == sessions[0]), "{sessions:?}");
}

/// Two agent processes get two sessions; one agent process's calls share
/// one. Each agent is a copy of this test binary running
/// `agent_session_helper`, which calls `runes` twice.
#[test]
fn different_agent_processes_get_different_sessions() {
    let home = Home::new("agent-sessions");
    home.ok(
        &[],
        &["config", "set", "user.email", "ana@example.com", "--global"],
    );
    for agent in ["first", "second"] {
        let mut cmd = home.env.command(std::env::current_exe().unwrap());
        cmd.args([
            "--exact",
            "agent_session_helper",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("RUNES_SESSION_HELPER", agent)
        .env("CLAUDECODE", "1");
        let out = cmd.output().unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    // Newest first: the second agent's two changes, then the first's.
    let sessions: Vec<String> = home
        .log()
        .iter()
        .filter(|c| c.message.starts_with("Add "))
        .filter_map(|c| Some(c.authors.get(1)?.extra[SESSION].clone()))
        .collect();
    assert_eq!(sessions.len(), 4, "{sessions:?}");
    assert_eq!(sessions[0], sessions[1], "{sessions:?}");
    assert_eq!(sessions[2], sessions[3], "{sessions:?}");
    assert_ne!(sessions[0], sessions[2], "{sessions:?}");
}

/// Not a test on its own: does nothing unless run by
/// `different_agent_processes_get_different_sessions`.
#[test]
fn agent_session_helper() {
    let Ok(agent) = std::env::var("RUNES_SESSION_HELPER") else {
        return;
    };
    for n in 0..2 {
        let out = Command::new(env!("CARGO_BIN_EXE_runes"))
            .args([
                "new",
                "--project",
                "test:proj",
                &format!("By agent {agent} {n}"),
                "--commit",
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[cfg(unix)]
#[test]
fn record_never_reads_secret_key() {
    use std::os::unix::fs::PermissionsExt;
    let home = Home::new("never-reads-secret");
    home.new_rune(&user(ANA), "First");
    let secret = runes_core::authorship::keys::PersonKeys::new(&home.env.runes_home())
        .secret_path(&runes_core::identity::Identity::parse("ana@example.com"));
    fs::set_permissions(&secret, fs::Permissions::from_mode(0o000)).unwrap();
    let before = home.log().len();
    home.new_rune(&user(ANA), "Second, secret key unreadable");
    assert_eq!(home.log().len(), before + 1);
    assert_eq!(
        home.head().authors[0].key,
        home.public_key("ana@example.com").to_base64()
    );
    fs::set_permissions(&secret, fs::Permissions::from_mode(0o600)).unwrap();
}

#[test]
fn key_created_once_per_person_per_machine() {
    let home = Home::new("key-once");
    home.new_rune(&user(ANA), "One");
    let key = home.public_key("ana@example.com");
    home.new_rune(&user(ANA), "Two");
    home.new_rune(&user("bo@example.com"), "Three");
    assert_eq!(home.public_key("ana@example.com"), key);
    let mut names: Vec<String> = fs::read_dir(home.keys_dir())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .collect();
    names.sort();
    let stems: Vec<&str> = names.iter().map(|n| n.split('-').next().unwrap()).collect();
    assert_eq!(
        stems,
        [
            "ana@example.com",
            "ana@example.com",
            "bo@example.com",
            "bo@example.com"
        ]
    );
    assert_eq!(names.iter().filter(|n| n.ends_with(".pub")).count(), 2);
    // One claim per key in the store, recorded once.
    let claims = home.claims();
    assert_eq!(claims.len(), 2);
    assert_eq!(claims[&key.to_base64()].person, "ana@example.com");
    let claim_changes = home
        .log()
        .into_iter()
        .filter(|c| c.paths.iter().any(|p| p.starts_with(CLAIMS_DIR)))
        .count();
    assert_eq!(claim_changes, 2);
}

/// Two processes that both find no key create it at once: they agree on
/// one key. (Different stores, so the store write lock does not serialize
/// them.) A barrier holds each process after it found no key until both
/// have, so their creations overlap.
#[test]
fn two_processes_creating_the_key_at_once_agree() {
    let home = Home::new("key-race");
    let barrier = home.env.runes_home().join("barrier");
    fs::create_dir_all(&barrier).unwrap();
    let barrier_s = barrier.to_string_lossy().to_string();
    let other = home.env.runes_home().join("stores").join("other");
    home.ok(
        &[],
        &["store", "init", "other", "--path", &other.to_string_lossy()],
    );
    let spawn = |project: &str| {
        home.cmd(
            &[("RUNES_USER", ANA), ("RUNES_TEST_KEY_BARRIER", &barrier_s)],
            &["new", "--project", project, "Race", "--commit"],
        )
        .spawn()
        .unwrap()
    };
    let (a, b) = (spawn("test:proj"), spawn("other:proj"));
    for child in [a, b] {
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success());
    }
    let key = home.public_key("ana@example.com").to_base64();
    for store in [&home.store, &other] {
        let head = Engine::open(store).unwrap().log(1, false).unwrap();
        assert_eq!(head[0].authors[0].key, key);
    }
    assert_eq!(fs::read_dir(home.keys_dir()).unwrap().count(), 2);
    assert_eq!(
        fs::read_dir(&barrier).unwrap().count(),
        2,
        "both processes found no key before either made one"
    );
}

/// A second machine: a replica of the store under another Runes home, with
/// its own key for the same person. Each machine records its claim; the
/// replicas merge without conflict, and `log` maps either key to the person.
#[test]
fn second_machine_key_file_recorded_and_concurrent_key_files_merge_clean() {
    let a = Home::new("machine-a");
    let b_env = TestEnv::new("machine-b");
    let b_store = b_env.runes_home().join("stores").join("test");
    copy_dir(&a.store, &b_store);
    let b = Home {
        env: b_env,
        store: b_store,
    };
    b.ok(
        &[],
        &["store", "init", "test", "--path", &b.store_s(), "--default"],
    );

    // Same person on both machines. Only A writes the name to the mailmap,
    // so the two replicas do not both add `.mailmap`.
    a.new_rune(&user(ANA), "From A");
    let from_b = b.new_rune(&user("ana@example.com"), "From B");
    let (ka, kb) = (
        a.public_key("ana@example.com"),
        b.public_key("ana@example.com"),
    );
    assert_ne!(ka, kb, "one key per machine");
    let claim_b = b
        .log()
        .into_iter()
        .find(|c| {
            c.paths.contains(
                &KeyClaim::path(&kb, "ana@example.com")
                    .to_string_lossy()
                    .to_string(),
            )
        })
        .expect("B recorded its key claim as a change of its own");
    assert_eq!(claim_b.authors[0].key, kb.to_base64());
    // B's changes reach A signed, as push leaves them.
    b.sign_all("ana@example.com");

    let ea = Engine::open(&a.store).unwrap();
    let eb = Engine::open(&b.store).unwrap();
    let lock = ea.lock_write().unwrap();
    ea.apply_from(&lock, &eb).unwrap();
    drop(lock);
    let claims = a.claims();
    assert_eq!(claims.len(), 2, "{claims:?}");
    for key in [ka, kb] {
        assert_eq!(claims[&key.to_base64()].person, "ana@example.com");
    }
    for (path, bytes) in ea.checkout().unwrap() {
        let text = String::from_utf8_lossy(&bytes);
        assert!(!text.contains(">>>>>>>"), "conflict in {path}: {text}");
        assert_eq!(fs::read(a.store.join(&path)).unwrap(), bytes, "{path}");
    }

    // A change whose person entry is a key alone, as Pijul writes it, by B's
    // key: `log` names the person through the claim, and the mailmap names
    // them.
    fs::write(a.store.join("notes.txt"), "pijul-style change\n").unwrap();
    let lock = ea.lock_write().unwrap();
    let key_only = Author {
        key: kb.to_base64(),
        ..Author::default()
    };
    ea.record(
        &lock,
        &[PathBuf::from("notes.txt")],
        &ChangeMeta::new("Key-only author", key_only),
    )
    .unwrap()
    .unwrap();
    drop(lock);
    drop(ea);
    let log = a.ok(&[], &["log", "--all", "--no-pager"]);
    let line = log
        .lines()
        .find(|l| l.contains("Key-only author"))
        .unwrap_or_else(|| panic!("{log}"));
    assert!(line.contains("Ana Ruiz"), "{line}");
    let line = log
        .lines()
        .find(|l| l.contains(&format!("Add {from_b}")))
        .unwrap_or_else(|| panic!("{log}"));
    assert!(line.contains("Ana Ruiz"), "{line}");
}

#[test]
fn log_shows_person_via_agent_with_mailmap_display_name() {
    let home = Home::new("log-via");
    home.ok(
        &[],
        &["config", "set", "user.email", "ana@example.com", "--global"],
    );
    // A person's change records the name in the mailmap.
    let by_ana = home.new_rune(&user(ANA), "By Ana");
    let id = home.new_rune(&[("CLAUDECODE", "1")], "By claude for Ana");
    let log = home.ok(&[], &["log", "--all", "--no-pager"]);
    assert!(log.contains("Ana Ruiz via claude"), "{log}");
    assert!(
        log.lines().any(|l| l.contains(&format!("Add {by_ana}"))
            && l.contains("Ana Ruiz")
            && !l.contains(" via ")),
        "{log}"
    );
    let shown = home.ok(&[], &["show", &format!("test:{id}")]);
    assert!(
        shown.contains("created_by \"Ana Ruiz via claude\""),
        "{shown}"
    );
    // In JSON: the person as recorded (no display mapping), then the agent
    // entry (docs/schema.md, `log`).
    let json: serde_json::Value =
        serde_json::from_str(&home.ok(&[], &["show", &format!("test:{id}"), "--json"])).unwrap();
    assert_eq!(
        json["createdBy"]["authors"],
        serde_json::json!([
            {"name": "ana@example.com", "email": "ana@example.com"},
            {"name": "claude", "role": "agent"}
        ]),
        "{json}"
    );
    // `--changed-by` matches the agent as well as the person.
    let by_agent = home.ok(
        &[],
        &["log", "--all", "--no-pager", "--changed-by", "claude"],
    );
    assert!(
        by_agent.contains("Ana Ruiz via claude") && !by_agent.contains(&by_ana),
        "{by_agent}"
    );
}

/// Review rn-zoy finding 3: `log` and `show` say which changes carry a
/// valid signature, which an invalid one, and which none, in text and JSON.
#[test]
fn log_and_show_mark_signature_state() {
    use runes_core::authorship::keys::PersonKeys;
    use runes_core::identity::Identity;
    let home = Home::new("verify-marks");
    let signed_id = home.new_rune(&user(ANA), "Signed one");
    let engine = Engine::open(&home.store).unwrap();
    let signed = engine.log(1, false).unwrap()[0].hash;
    let invalid_id = home.new_rune(&user(ANA), "Invalid one");
    let invalid = engine.log(1, false).unwrap()[0].hash;
    let unsigned_id = home.new_rune(&user(ANA), "Unsigned one");
    {
        let lock = engine.lock_write().unwrap();
        let key = PersonKeys::new(&home.env.runes_home())
            .secret(&Identity::parse(ANA))
            .unwrap();
        engine.sign_unsigned(&lock, &[signed], &key).unwrap();
        let garbage = "-----BEGIN SSH SIGNATURE-----\nAAAA\n-----END SSH SIGNATURE-----\n";
        engine.set_signature(&lock, invalid, Some(garbage)).unwrap();
    }
    drop(engine);
    let log = home.ok(&[], &["log", "--all", "--no-pager"]);
    let line = |id: &str| {
        log.lines()
            .find(|l| l.contains(id))
            .unwrap_or_else(|| panic!("{id} not in {log}"))
            .to_string()
    };
    assert!(line(&signed_id).contains("Ana Ruiz (signed)"), "{log}");
    assert!(line(&invalid_id).contains("(invalid signature)"), "{log}");
    let plain = line(&unsigned_id);
    assert!(
        !plain.contains("(signed)") && !plain.contains("invalid"),
        "{log}"
    );

    let json: serde_json::Value =
        serde_json::from_str(&home.ok(&[], &["log", "--all", "--json"])).unwrap();
    let state = |id: &str| {
        json["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["runes"].as_array().unwrap().iter().any(|r| r == id))
            .map(|e| {
                (
                    e["verification"]["state"].clone(),
                    e["authors"][0]["email"].clone(),
                )
            })
            .unwrap()
    };
    assert_eq!(state(&signed_id).0, "signed");
    assert_eq!(state(&signed_id).1, "ana@example.com");
    assert_eq!(state(&invalid_id).0, "invalid");
    assert_eq!(state(&unsigned_id).0, "unsigned");

    let shown = home.ok(&[], &["show", &format!("test:{signed_id}")]);
    assert!(
        shown.contains("created_by \"Ana Ruiz (signed)\""),
        "{shown}"
    );
    let shown: serde_json::Value =
        serde_json::from_str(&home.ok(&[], &["show", &format!("test:{invalid_id}"), "--json"]))
            .unwrap();
    assert_eq!(shown["createdBy"]["verification"]["state"], "invalid");
    assert_eq!(shown["createdBy"]["authors"][0]["email"], "ana@example.com");
}

/// Review rn-zoy finding 5: a claim counts only when the key it names
/// recorded it (signed, or a key of this machine), and a claim someone else
/// recorded for my key does not stop mine.
#[test]
fn key_claims_need_the_key_and_cannot_be_squatted() {
    use runes_core::authorship::sshsig::SecretKey;
    let home = Home::new("claim-squat");
    // Mallory's machine is not this one: her key's secret is not here.
    let mallory = SecretKey::from_seed(&[3; 32]).public();
    home.new_rune(&user(ANA), "Ana first");
    let ana = home.public_key("ana@example.com");
    // Mallory works in her own replica; her changes arrive by exchange.
    let peer_dir = home.env.runes_home().join("mallory-replica");
    copy_dir(&home.store, &peer_dir);
    let peer = Engine::open(&peer_dir).unwrap();
    let squat = |key: &PublicKey, person: &str, file: &str| {
        let rel = KeyClaim::path(key, person);
        let claim = KeyClaim {
            person: person.into(),
            machine: "m".into(),
        };
        fs::write(peer_dir.join(&rel), claim.render(key)).unwrap();
        let lock = peer.lock_write().unwrap();
        let author = Author {
            key: key.to_base64(),
            ..Author::default()
        };
        peer.record(&lock, &[rel], &ChangeMeta::new(file, author))
            .unwrap()
            .unwrap();
    };
    // Unsigned claims by a key that is not this machine's: ignored.
    squat(&mallory, "ana@example.com", "mallory claims to be ana");
    // A claim naming Mallory for Ana's key: a different file, and not
    // backed (unsigned, and its person is not the key's own claim).
    squat(&ana, "mallory@example.com", "mallory squats ana's key");
    let engine = Engine::open(&home.store).unwrap();
    {
        let lock = engine.lock_write().unwrap();
        engine.apply_from(&lock, &peer).unwrap();
    }
    let claims = home.claims();
    assert!(!claims.contains_key(&mallory.to_base64()), "{claims:?}");
    // Ana's own claim was recorded here; the squat arrived unsigned.
    assert_eq!(claims[&ana.to_base64()].person, "ana@example.com");
    assert_eq!(claims.len(), 1, "{claims:?}");
    // From another machine (no own keys), only signed claims count: none yet.
    assert!(load_claims(&engine, &Default::default()).is_empty());
    drop(engine);
    // Signing Ana's changes (push) backs her claim for everyone; Mallory's
    // squat on Ana's key stays unsigned, so others see Ana.
    home.sign_all("ana@example.com");
    let engine = Engine::open(&home.store).unwrap();
    let elsewhere = load_claims(&engine, &Default::default());
    assert_eq!(elsewhere[&ana.to_base64()].person, "ana@example.com");
    assert_eq!(elsewhere.len(), 1, "{elsewhere:?}");
}

/// Review rn-zoy finding 6: control characters never enter an author entry
/// or the config, and author text from peers is escaped on display.
#[test]
fn control_characters_are_refused_and_escaped() {
    let home = Home::new("ctrl-chars");
    let refused = |envs: &[(&str, &str)], args: &[&str], what: &str| {
        let out = home.cmd(envs, args).output().unwrap();
        assert!(!out.status.success(), "{what} was accepted");
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            err.contains("control character") || err.contains("RUNES_SESSION"),
            "{what}: {err}"
        );
    };
    let new = ["new", "--project", "test:proj", "T", "--commit"];
    home.ok(
        &[],
        &["config", "set", "user.email", "ana@example.com", "--global"],
    );
    refused(
        &user("Evil\x1b[2J X\nAuthor: Bob <evil@x>"),
        &new,
        "an escape in the person",
    );
    refused(
        &[("CLAUDECODE", "1"), ("RUNES_SESSION", "s\x1b[31mRED")],
        &new,
        "an escape in the session",
    );
    let long = "x".repeat(200_000);
    refused(
        &[("CLAUDECODE", "1"), ("RUNES_SESSION", long.as_str())],
        &new,
        "an overlong session",
    );
    refused(
        &[],
        &["config", "set", "--global", "user.name", "Ana\x1b[1mBold"],
        "an escape in config",
    );
    // The config still parses afterwards.
    home.ok(&[], &["config", "list"]);

    // A peer's change with escapes and a newline in its author entry.
    home.new_rune(&user(ANA), "First");
    fs::write(home.store.join("peer.txt"), "x\n").unwrap();
    let engine = Engine::open(&home.store).unwrap();
    let lock = engine.lock_write().unwrap();
    let mut agent = Author::new("bot\x1b[2J\nAuthor: Bob", "");
    agent.extra.insert(ROLE.into(), ROLE_AGENT.into());
    engine
        .record(
            &lock,
            &[PathBuf::from("peer.txt")],
            &ChangeMeta {
                authors: vec![Author::new("Eve\x1b[31m", "eve@x"), agent],
                ..ChangeMeta::new("peer change", Author::default())
            },
        )
        .unwrap()
        .unwrap();
    drop(lock);
    drop(engine);
    let log = home.ok(&[], &["log", "--all", "--no-pager"]);
    assert!(!log.contains('\x1b'), "{log:?}");
    assert!(!log.lines().any(|l| l.starts_with("Author: Bob")), "{log}");
    assert!(log.contains("peer change"), "{log}");
}

/// Review rn-zoy finding 12: nothing a first change on a machine puts in
/// shared history names the host or the local user account.
#[test]
fn shared_history_names_neither_host_nor_account() {
    let home = Home::new("no-host");
    home.new_rune(&user(ANA), "First on this machine");
    home.new_rune(&[("CLAUDECODE", "1"), ("RUNES_USER", ANA)], "By an agent");
    let host = Command::new("hostname").output().unwrap();
    let host = String::from_utf8_lossy(&host.stdout).trim().to_string();
    let short = host
        .trim_end_matches(".local")
        .split('.')
        .next()
        .unwrap_or("")
        .to_string();
    let account = std::env::var("USER").unwrap_or_default();
    let needles: Vec<String> = [host, short, account]
        .into_iter()
        .filter(|n| n.len() >= 4)
        .collect();
    assert!(!needles.is_empty(), "nothing to look for");
    let engine = Engine::open(&home.store).unwrap();
    let mut all = Vec::new();
    for info in engine.log(1000, true).unwrap() {
        all.push(format!("{:?}", info.authors));
        all.push(info.message.clone());
        for path in &info.paths {
            all.push(path.clone());
            if let Ok(text) = fs::read_to_string(home.store.join(path)) {
                all.push(text);
            }
        }
    }
    let text = all.join("\n").to_lowercase();
    for needle in &needles {
        assert!(
            !text.contains(&needle.to_lowercase()),
            "{needle:?} found in:\n{text}"
        );
    }
}

fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else if entry.file_name() != "runes.lock" {
            fs::copy(entry.path(), &target).unwrap();
        }
    }
}
