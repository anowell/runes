//! Embedding the exchange server (rn-esd): what a hub gets from core
//! without private access. The acceptance test is a small in-test hub whose
//! receive policy accepts a change only if it is held already, signed by
//! one of the pusher's registered keys, or genuine Runes bookkeeping
//! (merge resolutions included), and refuses the whole push otherwise.
//! Library only: no binary, no network.

use runes_core::authorship::sshsig::SecretKey;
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

/// What a hub would do: the registered keys of the pusher (the session's
/// opaque identity names them) → their email.
struct Hub {
    users: Vec<(String, KnownKeys)>,
    /// Every batch the policy saw.
    seen: Mutex<Vec<Vec<ReceivedChange>>>,
}

impl ReceivePolicy for Hub {
    fn review(&self, ctx: &PushContext<'_>, batch: &[ReceivedChange]) -> Result<(), Refusal> {
        self.seen.lock().unwrap().push(batch.to_vec());
        let user = ctx
            .pusher
            .ok_or_else(|| Refusal::new("anonymous", "who?"))?;
        let known = self
            .users
            .iter()
            .find(|(u, _)| u == user)
            .map(|(_, k)| k.clone())
            .unwrap_or_default();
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

fn hub(users: &[(&str, &SecretKey, &str)]) -> Arc<Hub> {
    let mut by_user: Vec<(String, KnownKeys)> = Vec::new();
    for (user, key, email) in users {
        let entry = match by_user.iter_mut().find(|(u, _)| u == user) {
            Some(e) => e,
            None => {
                by_user.push((user.to_string(), KnownKeys::new()));
                by_user.last_mut().unwrap()
            }
        };
        entry.1.insert(key.public().to_base64(), email.to_string());
    }
    Arc::new(Hub {
        users: by_user,
        seen: Mutex::new(Vec::new()),
    })
}

fn server(store: &TempStore, pusher: &str, policy: Arc<Hub>) -> Server {
    let mut s = Server::with_options(
        &store.root,
        ServeOptions {
            pusher: Some(pusher.to_string()),
            policy: Some(policy),
            ..ServeOptions::default()
        },
    );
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
    let report = server(&h, "ana", policy.clone()).put(&batch).unwrap();
    assert_eq!(report.applied.len(), batch.len());
    // The hub trusts Ana's key; the store holds no claim for it, which the
    // reply reports as it always has (the policy does not change it).
    assert_eq!(report.signatures.len(), 1, "{:?}", report.signatures);
    assert_eq!(a.changes(), h.changes());
    let seen = policy.seen.lock().unwrap();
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
    let err = server(&h, "ana", policy.clone())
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
    let err = server(&h2, "ana", policy.clone())
        .put(&missing(&m, &h2))
        .unwrap_err()
        .to_string();
    assert!(err.starts_with("push refused (invalid): change "), "{err}");
    assert!(err.contains("unknown key"), "{err}");
    assert_eq!(tree(&h2.root), before);
    // The same push by another user whose key it is: their email differs.
    let policy = hub(&[("mal", &mallory, "mallory@example.com")]);
    let err = server(&h2, "mal", policy)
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
    let err = server(&h, "ana", policy.clone())
        .put(&batch)
        .unwrap_err()
        .to_string();
    assert!(err.contains(&Invalid::NotBookkeeping.to_string()), "{err}");
    let seen = policy.seen.lock().unwrap();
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
    let policy = hub(&[
        ("bo", &bo, "bo@example.com"),
        ("bo", &ana, "ana@example.com"),
    ]);
    // The resolution first: its inputs come later in the same batch.
    let mut reordered = batch.clone();
    reordered.sort_by_key(|(c, _)| *c != resolution);
    // Missing inputs: the resolution alone is not genuine.
    let alone: Vec<_> = batch
        .iter()
        .filter(|(c, _)| *c == resolution)
        .cloned()
        .collect();
    assert!(server(&h, "bo", policy.clone()).put(&alone).is_err());
    {
        let seen = policy.seen.lock().unwrap();
        let judged = seen.last().unwrap();
        assert_eq!(judged.len(), 1);
        assert!(!judged[0].bookkeeping);
        assert_eq!(judged[0].signature, SignatureState::Unsigned);
    }
    assert!(!h.engine.change_file(resolution).exists());
    let report = server(&h, "bo", policy.clone()).put(&reordered).unwrap();
    assert_eq!(report.applied.len(), 3);
    let seen = policy.seen.lock().unwrap();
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
    server(&h, "ana", policy.clone()).put(&batch).unwrap();
    let other = hub(&[]);
    let report = server(&h, "someone", other.clone()).put(&batch).unwrap();
    assert!(report.applied.is_empty());
    let seen = other.seen.lock().unwrap();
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
    assert!(server(&h, "ana", policy.clone()).put(&batch).is_err());
    let mut truncated = missing(&a, &h);
    truncated[0].1.truncate(20);
    assert!(server(&h, "ana", policy.clone()).put(&truncated).is_err());
    assert!(policy.seen.lock().unwrap().is_empty());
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
    let err = push_over_wire(
        &a,
        &h.root,
        ServeOptions {
            pusher: Some("ana".into()),
            policy: Some(policy.clone()),
            ..ServeOptions::default()
        },
    )
    .unwrap_err()
    .to_string();
    assert!(
        err.starts_with("remote: push refused (unsigned): change "),
        "{err}"
    );
    assert_eq!(tree(&h.root), before);
    assert_eq!(policy.seen.lock().unwrap().len(), 1);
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
    assert_eq!(err, "no runes store at the path served");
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
