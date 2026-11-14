//! Embedding the exchange server (rn-esd): what a hub gets from core
//! without private access. The acceptance test is a small in-test hub whose
//! receive policy accepts a change only if it is held already, signed by
//! one of the pusher's registered keys, or genuine Runes bookkeeping
//! (merge resolutions included), and refuses the whole push otherwise.
//! Library only: no binary, no network.

use runes_core::authorship::sshsig::SecretKey;
use runes_core::authorship::trust::{KeyRegistry, Trust};
use runes_core::engine::{
    verify_change_bytes, Author, ChangeHash, ChangeMeta, Engine, Invalid, KnownKeys,
    SignatureState, StoreId, Verdict,
};
use runes_core::exchange::wire::{self, read_frame, write_frame, Wire};
use runes_core::exchange::{
    self, Peer, PushContext, ReceivePolicy, ReceivedChange, Refusal, ServeOptions, Server,
    PROTOCOL_MAX,
};
use runes_core::layout;
use runes_core::view::Verification;
use std::fs;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

struct TempStore {
    root: PathBuf,
    engine: Engine,
}

fn temp_root(name: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let root = std::env::temp_dir().join(format!(
        "runes-embed-{name}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&root);
    root
}

impl TempStore {
    fn new(name: &str) -> Self {
        let root = temp_root(name);
        fs::create_dir_all(&root).unwrap();
        let engine = Engine::init_with_id(&root, &StoreId::new([9; 32], 2026)).unwrap();
        Self { root, engine }
    }

    fn rel(&self, short: &str) -> PathBuf {
        let epoch = self.engine.store_id().unwrap().epoch_year;
        let dir = layout::place(&self.root, "rn", epoch, layout::today_utc()).unwrap();
        dir.join(format!("{short}--t.md"))
    }

    /// A new rune by `author`, recorded (and signed with `key`, if given).
    fn new_rune(&self, short: &str, author: &Author, key: Option<&SecretKey>) -> PathBuf {
        let rel = self.rel(short);
        let lock = self.engine.lock_write().unwrap();
        layout::prepare(&self.engine, &lock, &rel).unwrap();
        fs::write(self.root.join(&rel), rune(short, "todo")).unwrap();
        let h = self
            .engine
            .record(
                &lock,
                std::slice::from_ref(&rel),
                &ChangeMeta::new("new", author.clone()),
            )
            .unwrap()
            .unwrap();
        if let Some(key) = key {
            self.engine.sign_unsigned(&lock, &[h], key).unwrap();
        }
        rel
    }

    /// Set the rune's status, recorded by `author` (signed with `key`).
    fn set_status(&self, rel: &Path, status: &str, author: &Author, key: &SecretKey) {
        let short = rel.file_name().unwrap().to_string_lossy();
        let short = short.split("--").next().unwrap().to_string();
        fs::write(self.root.join(rel), rune(&short, status)).unwrap();
        let lock = self.engine.lock_write().unwrap();
        let h = self
            .engine
            .record(
                &lock,
                &[rel.to_path_buf()],
                &ChangeMeta::new("status", author.clone()),
            )
            .unwrap()
            .unwrap();
        self.engine.sign_unsigned(&lock, &[h], key).unwrap();
    }

    fn changes(&self) -> Vec<ChangeHash> {
        let mut v = self.engine.change_set().unwrap();
        v.sort();
        v
    }
}

impl Drop for TempStore {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

fn rune(short: &str, status: &str) -> String {
    format!("---\ntask \"rn-{short}\" {{\n  status \"{status}\"\n}}\n---\n\n# {short}\n\nbody\n")
}

fn person(name: &str, email: &str, key: &SecretKey) -> Author {
    Author {
        key: key.public().to_base64(),
        ..Author::new(name, email)
    }
}

/// The change files of what `from` has and `to` lacks, in log order.
fn missing(from: &TempStore, to: &TempStore) -> Vec<(ChangeHash, Vec<u8>)> {
    let mut log = Vec::new();
    let mut at = 0;
    loop {
        let page = from.engine.log_page(at, 1000).unwrap();
        log.extend(page.hashes);
        at = page.next;
        if page.done {
            break;
        }
    }
    to.engine
        .lacks(&log)
        .unwrap()
        .into_iter()
        .map(|h| (h, from.engine.change_bytes(h).unwrap()))
        .collect()
}

/// Every path under `root` but the lock and the incoming lists.
fn tree(root: &Path) -> Vec<String> {
    fn walk(root: &Path, dir: &Path, out: &mut Vec<String>) {
        for e in fs::read_dir(dir).unwrap().flatten() {
            let p = e.path();
            out.push(p.strip_prefix(root).unwrap().to_string_lossy().into_owned());
            if p.is_dir() {
                walk(root, &p, out);
            }
        }
    }
    let mut out = Vec::new();
    walk(root, root, &mut out);
    out.retain(|p| !p.contains("runes-incoming") && !p.ends_with("runes.lock"));
    out.sort();
    out
}

/// What a policy was told: pusher, store, protocol, created.
type Session = (Option<String>, StoreId, u64, bool);

/// What a hub would do: judge each change against the pusher's registered
/// keys, which the session's options carry (the transport named the pusher;
/// the wire carries no identity).
struct Hub {
    /// Every batch the policy saw.
    seen: Mutex<Vec<Vec<ReceivedChange>>>,
    /// What each call was told about its session.
    sessions: Mutex<Vec<Session>>,
    /// Accept changes signed by any registered user (relayed), not only by
    /// the pusher.
    relay: bool,
}

impl ReceivePolicy for Hub {
    fn review(&self, ctx: &PushContext<'_>, batch: &[ReceivedChange]) -> Result<(), Refusal> {
        self.seen.lock().unwrap().push(batch.to_vec());
        self.sessions.lock().unwrap().push((
            ctx.pusher.map(str::to_string),
            ctx.store,
            ctx.protocol,
            ctx.created,
        ));
        if ctx.pusher.is_none() {
            return Err(Refusal::new("anonymous", "who?"));
        }
        let known = match (self.relay, ctx.registry) {
            (true, Some(registry)) => registry.known(),
            _ => ctx.pusher_keys(),
        };
        for c in batch.iter().filter(|c| !c.held) {
            match c.verdict(&known) {
                Verdict::Bookkeeping | Verdict::Signed { .. } => {}
                Verdict::Unsigned => {
                    return Err(Refusal::change("unsigned", c.hash, "unsigned"));
                }
                Verdict::Invalid(why) => return Err(Refusal::change("invalid", c.hash, why)),
            }
        }
        Ok(())
    }
}

/// The hub's policy and its registry: `(user, key, email)` rows.
fn hub(users: &[(&str, &SecretKey, &str)]) -> (Arc<Hub>, Arc<KeyRegistry>) {
    hub_with(users, false)
}

fn hub_with(users: &[(&str, &SecretKey, &str)], relay: bool) -> (Arc<Hub>, Arc<KeyRegistry>) {
    let mut registry = KeyRegistry::new();
    for (user, key, email) in users {
        registry.register(*user, *email, [key.public().to_base64()]);
    }
    (
        Arc::new(Hub {
            seen: Mutex::new(Vec::new()),
            sessions: Mutex::new(Vec::new()),
            relay,
        }),
        Arc::new(registry),
    )
}

fn options(pusher: &str, (policy, registry): &(Arc<Hub>, Arc<KeyRegistry>)) -> ServeOptions {
    ServeOptions {
        pusher: Some(pusher.to_string()),
        registry: Some(registry.clone()),
        policy: Some(policy.clone()),
        ..ServeOptions::default()
    }
}

fn server(store: &TempStore, pusher: &str, hub: &(Arc<Hub>, Arc<KeyRegistry>)) -> Server {
    let mut s = Server::with_options(&store.root, options(pusher, hub));
    let id = store.engine.store_id().unwrap();
    Peer::hello(&mut s, Some(&id)).unwrap();
    s
}

fn ana_key() -> SecretKey {
    SecretKey::from_seed(&[1; 32])
}

fn bo_key() -> SecretKey {
    SecretKey::from_seed(&[2; 32])
}

/// A store and a hub replica of it holding the root alone.
fn setup(name: &str) -> (TempStore, TempStore) {
    let client = TempStore::new(&format!("{name}-client"));
    let hub_store = TempStore::new(&format!("{name}-hub"));
    (client, hub_store)
}

#[test]
fn hub_accepts_signed_changes_and_fixed_bookkeeping() {
    let (a, h) = setup("accept");
    let ana = ana_key();
    let policy = hub(&[("ana", &ana, "ana@example.com")]);
    a.new_rune("aaaaa", &person("Ana", "ana@example.com", &ana), Some(&ana));
    let batch = missing(&a, &h);
    let report = server(&h, "ana", &policy).put(&batch).unwrap();
    assert_eq!(report.applied.len(), batch.len());
    // The hub trusts Ana's key; the store holds no claim for it, which the
    // reply reports as it always has (the policy does not change it).
    assert_eq!(report.signatures.len(), 1, "{:?}", report.signatures);
    assert_eq!(a.changes(), h.changes());
    let seen = policy.0.seen.lock().unwrap();
    let judged = &seen[0];
    assert_eq!(judged.len(), batch.len());
    // The project and bucket directories are fixed bookkeeping; the rune
    // is Ana's, signed.
    let books: Vec<_> = judged.iter().filter(|c| c.bookkeeping).collect();
    assert_eq!(books.len(), batch.len() - 1, "{judged:?}");
    assert!(books.iter().all(|c| c.authors == vec![Author::runes()]));
    let rune = judged.iter().find(|c| !c.bookkeeping).unwrap();
    assert_eq!(
        rune.signature,
        SignatureState::Valid {
            key: ana.public().to_base64()
        }
    );
    assert_eq!(rune.authors[0].email, "ana@example.com");
    assert!(!rune.held && !rune.amended);
}

/// The whole push is refused, the peer is told which change and why, and
/// nothing of it is left: no change file, no file, no directory.
#[test]
fn a_refused_push_leaves_nothing_behind() {
    let (a, h) = setup("refuse");
    let ana = ana_key();
    let mallory = SecretKey::from_seed(&[3; 32]);
    let policy = hub(&[("ana", &ana, "ana@example.com")]);
    a.new_rune("bbbbb", &person("Ana", "ana@example.com", &ana), Some(&ana));
    // Unsigned, then signed by a key the hub does not give Ana, then
    // claiming to be Ana with Mallory's key.
    let unsigned = a.new_rune("ccccc", &Author::new("Ana", "ana@example.com"), None);
    let before = tree(&h.root);
    let batch = missing(&a, &h);
    let err = server(&h, "ana", &policy)
        .put(&batch)
        .unwrap_err()
        .to_string();
    let last = batch.last().unwrap().0;
    assert!(
        err.starts_with(&format!("push refused (unsigned): change {last}: unsigned")),
        "{err}"
    );
    assert!(err.ends_with("nothing of this push was applied"), "{err}");
    assert_eq!(tree(&h.root), before);
    assert!(h.engine.lacks(&[last]).unwrap() == vec![last]);
    for (c, _) in &batch {
        assert!(!h.engine.change_file(*c).exists(), "{c}");
    }
    let _ = unsigned;

    let (m, h2) = setup("refuse-key");
    m.new_rune(
        "ddddd",
        &person("Ana", "ana@example.com", &mallory),
        Some(&mallory),
    );
    let before = tree(&h2.root);
    let err = server(&h2, "ana", &policy)
        .put(&missing(&m, &h2))
        .unwrap_err()
        .to_string();
    assert!(err.starts_with("push refused (invalid): change "), "{err}");
    assert!(err.contains("unknown key"), "{err}");
    assert_eq!(tree(&h2.root), before);
    // The same push by another user whose key it is: their email differs.
    let policy = hub(&[("mal", &mallory, "mallory@example.com")]);
    let err = server(&h2, "mal", &policy)
        .put(&missing(&m, &h2))
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("the signing key is mallory@example.com's"),
        "{err}"
    );
    assert_eq!(tree(&h2.root), before);
}

/// A change by a person posing as Runes (`runes` as its author, content
/// Runes never builds) is not bookkeeping.
#[test]
fn forged_bookkeeping_is_not_bookkeeping() {
    let (a, h) = setup("forged");
    let ana = ana_key();
    let policy = hub(&[("ana", &ana, "ana@example.com")]);
    let rel = a.new_rune("eeeee", &Author::runes(), None);
    let batch = missing(&a, &h);
    let err = server(&h, "ana", &policy)
        .put(&batch)
        .unwrap_err()
        .to_string();
    assert!(err.contains(&Invalid::NotBookkeeping.to_string()), "{err}");
    let seen = policy.0.seen.lock().unwrap();
    let forged = seen[0].iter().find(|c| c.message == "new").unwrap();
    assert!(!forged.bookkeeping);
    assert_eq!(forged.authors, vec![Author::runes()]);
    assert!(!h.root.join(rel).exists());
}

/// A merge resolution built on the client is recognised as genuine
/// bookkeeping when its inputs arrive in the same push (in any order), and
/// is not when they are missing from the store and the push alike.
#[test]
fn resolutions_are_judged_against_the_store_and_the_batch() {
    let ana = ana_key();
    let bo = bo_key();
    let ana_p = person("Ana", "ana@example.com", &ana);
    let bo_p = person("Bo", "bo@example.com", &bo);
    let a = TempStore::new("res-a");
    let b = TempStore::new("res-b");
    let h = TempStore::new("res-hub");
    let x = a.new_rune("fffff", &ana_p, Some(&ana));
    exchange::pull(&b.engine, &mut Server::new(&a.root, false), "a").unwrap();
    exchange::pull(&h.engine, &mut Server::new(&a.root, false), "a").unwrap();
    a.set_status(&x, "wip", &ana_p, &ana);
    b.set_status(&x, "closed", &bo_p, &bo);
    let r = exchange::pull(&b.engine, &mut Server::new(&a.root, false), "a").unwrap();
    assert_eq!(r.outcome.applied.merge.report.resolutions.len(), 1);
    let batch = missing(&b, &h);
    assert_eq!(batch.len(), 3, "two edits and the resolution");
    let resolution = *batch
        .iter()
        .map(|(c, _)| c)
        .find(|c| {
            a.engine.lacks(&[**c]).unwrap().len() == 1 && b.engine.signature(**c).unwrap().is_none()
        })
        .unwrap();
    // Bo pushes Ana's edit too: this hub accepts any registered user's.
    let policy = hub_with(
        &[
            ("bo", &bo, "bo@example.com"),
            ("ana", &ana, "ana@example.com"),
        ],
        true,
    );
    // The resolution first: its inputs come later in the same batch.
    let mut reordered = batch.clone();
    reordered.sort_by_key(|(c, _)| *c != resolution);
    // Missing inputs: the resolution alone is not genuine.
    let alone: Vec<_> = batch
        .iter()
        .filter(|(c, _)| *c == resolution)
        .cloned()
        .collect();
    assert!(server(&h, "bo", &policy).put(&alone).is_err());
    {
        let seen = policy.0.seen.lock().unwrap();
        let judged = seen.last().unwrap();
        assert_eq!(judged.len(), 1);
        assert!(!judged[0].bookkeeping);
        assert_eq!(judged[0].signature, SignatureState::Unsigned);
    }
    assert!(!h.engine.change_file(resolution).exists());
    let report = server(&h, "bo", &policy).put(&reordered).unwrap();
    assert_eq!(report.applied.len(), 3);
    let seen = policy.0.seen.lock().unwrap();
    let judged = seen.last().unwrap();
    let r = judged.iter().find(|c| c.hash == resolution).unwrap();
    assert!(r.bookkeeping, "{judged:?}");
    assert_eq!(r.verdict(&KnownKeys::new()), Verdict::Bookkeeping);
    assert!(runes_core::merge::is_genuine_resolution(
        &h.engine, resolution
    ));
    assert_eq!(
        fs::read(h.root.join(&x)).unwrap(),
        fs::read(b.root.join(&x)).unwrap()
    );
}

/// A change the store holds is reported `held`, and a policy may let it
/// pass whoever pushes it.
#[test]
fn held_changes_are_reported_held() {
    let (a, h) = setup("held");
    let ana = ana_key();
    let policy = hub(&[("ana", &ana, "ana@example.com")]);
    a.new_rune("ggggg", &person("Ana", "ana@example.com", &ana), Some(&ana));
    let batch = missing(&a, &h);
    server(&h, "ana", &policy).put(&batch).unwrap();
    let other = hub(&[]);
    let report = server(&h, "someone", &other).put(&batch).unwrap();
    assert!(report.applied.is_empty());
    let seen = other.0.seen.lock().unwrap();
    assert!(seen[0].iter().all(|c| c.held));
}

/// The policy runs only after the checks: a batch with a change that does
/// not match its hash never reaches it.
#[test]
fn hostile_batches_never_reach_the_policy() {
    let (a, h) = setup("hostile");
    let ana = ana_key();
    let policy = hub(&[("ana", &ana, "ana@example.com")]);
    a.new_rune("hhhhh", &person("Ana", "ana@example.com", &ana), Some(&ana));
    let mut batch = missing(&a, &h);
    let before = tree(&h.root);
    let n = batch[0].1.len();
    batch[0].1[n - 2] ^= 0xff;
    assert!(server(&h, "ana", &policy).put(&batch).is_err());
    let mut truncated = missing(&a, &h);
    truncated[0].1.truncate(20);
    assert!(server(&h, "ana", &policy).put(&truncated).is_err());
    assert!(policy.0.seen.lock().unwrap().is_empty());
    assert_eq!(tree(&h.root), before);
}

#[test]
fn bytes_verify_as_the_saved_file_does() {
    let a = TempStore::new("bytes");
    let ana = ana_key();
    a.new_rune("iiiii", &person("Ana", "ana@example.com", &ana), Some(&ana));
    let known: KnownKeys = [(ana.public().to_base64(), "ana@example.com".to_string())].into();
    for h in a.engine.change_set().unwrap() {
        let bytes = a.engine.change_bytes(h).unwrap();
        assert_eq!(
            verify_change_bytes(&bytes, h, &known, 2026),
            a.engine.verify(h, &known).unwrap(),
            "{h}"
        );
        let mut bad = bytes.clone();
        let n = bad.len();
        bad[n - 2] ^= 0xff;
        assert!(matches!(
            verify_change_bytes(&bad, h, &known, 2026),
            Verdict::Invalid(Invalid::Tampered | Invalid::Malformed(_))
        ));
        assert!(matches!(
            verify_change_bytes(&bytes[..10], h, &known, 2026),
            Verdict::Invalid(Invalid::Malformed(_))
        ));
    }
}

/// A client over a real byte stream: the serving thread runs
/// `wire::serve` with `options`; returns the client's push result.
fn push_over_wire(
    client: &TempStore,
    server_root: &Path,
    options: ServeOptions,
) -> runes_core::Result<exchange::PushReport> {
    use std::os::unix::net::UnixStream;
    let (near, far) = UnixStream::pair().unwrap();
    let root = server_root.to_path_buf();
    let serving = std::thread::spawn(move || {
        let mut server = Server::with_options(&root, options);
        let mut r = Reader(far.try_clone().unwrap());
        let mut w = far;
        let _ = wire::serve(&mut server, &mut r, &mut w);
    });
    let mut peer = Wire::new(Reader(near.try_clone().unwrap()), near);
    let out = exchange::push(&client.engine, &mut peer, "hub", None);
    drop(peer);
    serving.join().unwrap();
    out
}

/// A stream half that frames are read from.
struct Reader(std::os::unix::net::UnixStream);

impl std::io::Read for Reader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.0.read(buf)
    }
}

impl wire::FrameRead for Reader {}

#[test]
fn read_only_refuses_push_and_publish_and_serves_reads() {
    let (a, h) = setup("ro");
    a.new_rune("jjjjj", &Author::new("Ana", "ana@example.com"), None);
    let before = tree(&h.root);
    let read_only = ServeOptions {
        read_only: true,
        ..ServeOptions::default()
    };
    // The client sends its frames, then reads the refusal.
    let err = push_over_wire(&a, &h.root, read_only.clone())
        .unwrap_err()
        .to_string();
    assert_eq!(err, format!("remote: {}", exchange::READ_ONLY));
    assert_eq!(tree(&h.root), before);
    // Reads still work: the client pulls from the read-only server.
    let mut s = Server::with_options(&a.root, read_only.clone());
    let r = exchange::pull(&h.engine, &mut s, "a").unwrap();
    assert!(r.fetched > 0);
    // Publishing (init) is refused at hello, before anything is created.
    let fresh = temp_root("ro-fresh");
    let mut s = Server::with_options(
        &fresh,
        ServeOptions {
            init: true,
            ..read_only
        },
    );
    let id = a.engine.store_id().unwrap();
    let err = Peer::hello(&mut s, Some(&id)).unwrap_err().to_string();
    assert!(err.contains("read-only"), "{err}");
    assert!(!fresh.exists());
}

/// A refusal reaches a client over the wire as `remote: push refused
/// (<code>): change <hash>: <why>`, and the pusher identity reaches the
/// policy.
#[test]
fn a_policy_refusal_reaches_the_client() {
    let (a, h) = setup("wire-refuse");
    let ana = ana_key();
    a.new_rune("kkkkk", &Author::new("Ana", "ana@example.com"), None);
    let policy = hub(&[("ana", &ana, "ana@example.com")]);
    let before = tree(&h.root);
    let err = push_over_wire(&a, &h.root, options("ana", &policy))
        .unwrap_err()
        .to_string();
    assert!(
        err.starts_with("remote: push refused (unsigned): change "),
        "{err}"
    );
    assert_eq!(tree(&h.root), before);
    assert_eq!(policy.0.seen.lock().unwrap().len(), 1);
}

fn session(server: &mut Server, input: Vec<u8>) -> Vec<serde_json::Value> {
    let mut out = Vec::new();
    let _ = wire::serve(server, &mut Cursor::new(input), &mut out);
    let mut frames = Vec::new();
    let mut r = Cursor::new(out);
    while let Some(f) = read_frame(&mut r, usize::MAX).unwrap() {
        frames.push(serde_json::from_slice(&f).unwrap_or(serde_json::Value::Null));
    }
    frames
}

/// No message sent to the peer names the server's path for the store.
#[test]
fn no_server_path_reaches_the_peer() {
    let missing_root = temp_root("nowhere");
    let mut input = Vec::new();
    let hello = serde_json::json!({"op": "hello", "versions": [1, PROTOCOL_MAX]});
    write_frame(&mut input, hello.to_string().as_bytes()).unwrap();
    let frames = session(&mut Server::new(&missing_root, false), input);
    let err = frames[0]["error"].as_str().unwrap();
    assert_eq!(err, exchange::NO_STORE_MESSAGE);
    assert_eq!(exchange::refusal_code(err), Some(exchange::NO_STORE));
    assert!(!err.contains(&*missing_root.to_string_lossy()));
    // Any message naming the store's path, as given or resolved.
    let a = TempStore::new("scrub");
    let s = Server::new(&a.root, false);
    let real = a.root.canonicalize().unwrap();
    let msg = format!(
        "x {}/a.md y {}/.pijul/changes/b z",
        a.root.display(),
        real.display()
    );
    let public = s.public_message(&msg);
    assert_eq!(public, "x <store>/a.md y <store>/.pijul/changes/b z");
}

/// `init` creates a store only where there is nothing: a missing or empty
/// directory. Anything else is refused with code `not-empty`, nothing is
/// written, and the message names no path.
#[test]
fn init_refuses_what_is_not_a_store() {
    let a = TempStore::new("init-src");
    let id = a.engine.store_id().unwrap();
    let init = ServeOptions {
        init: true,
        ..ServeOptions::default()
    };
    let refused = |root: &Path| {
        let before = tree(root);
        let mut s = Server::with_options(root, init.clone());
        let err = Peer::hello(&mut s, Some(&id)).unwrap_err().to_string();
        assert_eq!(err, exchange::NOT_EMPTY_MESSAGE);
        assert_eq!(exchange::refusal_code(&err), Some(exchange::NOT_EMPTY));
        assert_eq!(tree(root), before);
        assert!(!runes_core::engine::is_store(root));
    };
    let with_file = temp_root("init-file");
    fs::create_dir_all(&with_file).unwrap();
    fs::write(with_file.join("README"), "not a store").unwrap();
    refused(&with_file);
    let with_dir = temp_root("init-dir");
    fs::create_dir_all(with_dir.join("empty")).unwrap();
    refused(&with_dir);
    let a_file = temp_root("init-is-file");
    fs::write(&a_file, "x").unwrap();
    let mut s = Server::with_options(&a_file, init.clone());
    let err = Peer::hello(&mut s, Some(&id)).unwrap_err().to_string();
    assert_eq!(err, exchange::NOT_EMPTY_MESSAGE);
    // Over the wire: the code and no path.
    let mut input = Vec::new();
    let hello =
        serde_json::json!({"op": "hello", "versions": [1, PROTOCOL_MAX], "store": id.to_text()});
    write_frame(&mut input, hello.to_string().as_bytes()).unwrap();
    let frames = session(&mut Server::with_options(&with_file, init.clone()), input);
    let err = frames[0]["error"].as_str().unwrap();
    assert_eq!(err, exchange::NOT_EMPTY_MESSAGE);
    assert!(!err.contains(&*with_file.to_string_lossy()));
    // A missing directory and an empty one are created.
    for root in [temp_root("init-missing"), temp_root("init-empty")] {
        if root.to_string_lossy().contains("empty") {
            fs::create_dir_all(&root).unwrap();
        }
        let mut s = Server::with_options(&root, init.clone());
        assert_eq!(Peer::hello(&mut s, Some(&id)).unwrap(), id);
        assert!(runes_core::engine::is_store(&root));
        fs::remove_dir_all(&root).unwrap();
    }
    for p in [&with_file, &with_dir] {
        fs::remove_dir_all(p).unwrap();
    }
    fs::remove_file(&a_file).unwrap();
    // Codes of other refusals parse the same way; other messages have none.
    assert_eq!(
        exchange::refusal_code(exchange::READ_ONLY),
        Some("read-only")
    );
    assert_eq!(
        exchange::refusal_code("remote: push refused (unknown-key): change X: y"),
        Some("unknown-key")
    );
    assert_eq!(exchange::refusal_code("refused (x y): z"), None);
    assert_eq!(exchange::refusal_code("nothing to see"), None);
}

/// The policy is told the session as the embedder set it up: the pusher
/// and their registered keys (from the embedder's registry, not the wire),
/// the store, the protocol version, and whether this session created the
/// store.
#[test]
fn the_policy_is_told_the_session() {
    let a = TempStore::new("ctx-src");
    let ana = ana_key();
    let bo = bo_key();
    let policy = hub(&[
        ("ana", &ana, "ana@example.com"),
        ("bo", &bo, "bo@example.com"),
    ]);
    a.new_rune("lllll", &person("Ana", "ana@example.com", &ana), Some(&ana));
    let id = a.engine.store_id().unwrap();
    // Published by this session.
    let fresh = temp_root("ctx-fresh");
    let mut s = Server::with_options(
        &fresh,
        ServeOptions {
            init: true,
            ..options("ana", &policy)
        },
    );
    Peer::hello(&mut s, Some(&id)).unwrap();
    let mut log = a.engine.log_page(0, 1000).unwrap().hashes;
    log.sort();
    let batch: Vec<_> = log
        .iter()
        .map(|h| (*h, a.engine.change_bytes(*h).unwrap()))
        .collect();
    s.put(&batch).unwrap();
    // A later session on the same store, by someone else.
    let mut later = Server::with_options(&fresh, options("bo", &policy));
    Peer::hello(&mut later, Some(&id)).unwrap();
    later.put(&batch).unwrap();
    let sessions = policy.0.sessions.lock().unwrap().clone();
    assert_eq!(
        sessions,
        vec![
            (Some("ana".to_string()), id, PROTOCOL_MAX, true),
            (Some("bo".to_string()), id, PROTOCOL_MAX, false),
        ]
    );
    // What `pusher_keys` reads.
    let engine = Engine::open(&fresh).unwrap();
    let ctx = |pusher, registry| PushContext {
        pusher,
        engine: &engine,
        registry,
        store: id,
        protocol: PROTOCOL_MAX,
        created: false,
    };
    let keys = ctx(Some("ana"), Some(&*policy.1)).pusher_keys();
    assert_eq!(
        keys,
        KnownKeys::from([(ana.public().to_base64(), "ana@example.com".to_string())])
    );
    assert!(ctx(None, Some(&*policy.1)).pusher_keys().is_empty());
    assert!(ctx(Some("ana"), None).pusher_keys().is_empty());
    assert!(ctx(Some("eve"), Some(&*policy.1)).pusher_keys().is_empty());
    drop(engine);
    fs::remove_dir_all(&fresh).unwrap();
}

/// Key trust without files: the store's claims overlaid with a host's
/// registry, built in memory. Attribution and verification follow it.
#[test]
fn trust_takes_a_registry_without_files() {
    let a = TempStore::new("trust");
    let ana = ana_key();
    let rel = a.new_rune(
        "mmmmm",
        &person("Ana R", "ana@example.com", &ana),
        Some(&ana),
    );
    let h = *a
        .changes()
        .iter()
        .find(|h| a.engine.signature(**h).unwrap().is_some())
        .unwrap();
    let authors = a.engine.change_info(h).unwrap().authors;
    // The store holds no claim for Ana's key: not trusted.
    let none = Trust::new(&a.engine, &Default::default(), &KeyRegistry::new());
    assert!(none.known().is_empty());
    assert!(matches!(
        none.verify(&a.engine, h),
        Verification::Invalid(_)
    ));
    // A host vouches for it.
    let mut registry = KeyRegistry::new();
    registry.register("ana", "ana@example.com", [ana.public().to_base64()]);
    let trust = Trust::new(&a.engine, &Default::default(), &registry);
    assert_eq!(
        trust.person(&ana.public().to_base64()).as_deref(),
        Some("ana@example.com")
    );
    assert_eq!(
        trust.verify(&a.engine, h),
        Verification::Signed {
            person: "ana@example.com".into()
        }
    );
    assert_eq!(
        trust.verify_mending(&a.engine, h),
        trust.verify(&a.engine, h)
    );
    let who = trust.attribute(&authors);
    assert_eq!(
        (who.name.as_str(), who.email.as_str()),
        ("Ana R", "ana@example.com")
    );
    // A registry saying the key is someone else's wins over the entry's text.
    let mut other = KeyRegistry::new();
    other.register("x", "someone@example.com", [ana.public().to_base64()]);
    let trust_other = Trust::new(&a.engine, &Default::default(), &other);
    assert_eq!(trust_other.attribute(&authors).email, "someone@example.com");
    assert_eq!(
        Trust::of_keys(registry.known()).verify(&a.engine, h),
        trust.verify(&a.engine, h)
    );
    // A cut change file: `verify` writes nothing; `verify_mending` notes it
    // for the next pull.
    let file = a.engine.change_file(h);
    let bytes = fs::read(&file).unwrap();
    fs::write(&file, &bytes[..bytes.len() / 2]).unwrap();
    let read_only = trust.verify(&a.engine, h);
    assert!(
        matches!(read_only, Verification::Unreadable(_)),
        "{read_only:?}"
    );
    assert!(matches!(
        trust.verify_mending(&a.engine, h),
        Verification::Unreadable(_)
    ));
    assert!(a.engine.damaged().unwrap().contains(&h));
    let _ = rel;
}
