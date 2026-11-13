//! A hostile *server* (rn-esd review findings 4, 5, 9, 16): the client side
//! of pull, push and clone must be as defensive as the server side. Each
//! case is a scripted peer or byte stream; every one must end in an error
//! (or a harmless result) quickly, with bounded memory, and leave the
//! client's store as it was.

use runes_core::engine::{Author, ChangeHash, ChangeMeta, Engine, LogPage, LogPosition, StoreId};
use runes_core::exchange::wire::{self, read_frame, write_frame, TimeoutReader, Wire};
use runes_core::exchange::{self, Peer, PutReport, ReportConflicts, Server};
use runes_core::layout;
use runes_core::Result;
use std::fs;
use std::io::{Cursor, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

struct TempStore {
    root: PathBuf,
    engine: Engine,
}

impl TempStore {
    fn new(name: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "runes-hostile-{name}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let engine = Engine::init_with_id(&root, &StoreId::new([7; 32], 2026)).unwrap();
        Self { root, engine }
    }

    fn new_rune(&self, short: &str) -> PathBuf {
        let epoch = self.engine.store_id().unwrap().epoch_year;
        let dir = layout::place(&self.root, "rn", epoch, layout::today_utc()).unwrap();
        let rel = dir.join(format!("{short}--t.md"));
        let lock = self.engine.lock_write().unwrap();
        layout::prepare(&self.engine, &lock, &rel).unwrap();
        fs::write(
            self.root.join(&rel),
            format!("---\ntask \"rn-{short}\" {{\n  status \"todo\"\n}}\n---\n\n# {short}\n"),
        )
        .unwrap();
        self.engine
            .record(
                &lock,
                std::slice::from_ref(&rel),
                &ChangeMeta::new("new", Author::new("T", "t@runes.dev")),
            )
            .unwrap();
        rel
    }

    fn server(&self) -> Server {
        Server::new(&self.root, false, Box::new(ReportConflicts))
    }

    fn snapshot(&self) -> Vec<String> {
        fn walk(root: &Path, dir: &Path, out: &mut Vec<String>) {
            for e in fs::read_dir(dir).unwrap().flatten() {
                let p = e.path();
                let rel = p.strip_prefix(root).unwrap().to_string_lossy().into_owned();
                if rel.contains("runes-incoming") || rel.ends_with("runes.lock") {
                    continue;
                }
                out.push(rel);
                if p.is_dir() {
                    walk(root, &p, out);
                }
            }
        }
        let mut out = Vec::new();
        walk(&self.root, &self.root, &mut out);
        out.sort();
        out
    }
}

impl Drop for TempStore {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

/// An honest server with one behaviour replaced.
type LogFn<'a> = Box<dyn FnMut(u64, usize) -> Result<LogPage> + 'a>;
type GetFn<'a> = Box<dyn FnMut(&[ChangeHash]) -> Result<Vec<Vec<u8>>> + 'a>;

struct Hostile<'a> {
    honest: Server,
    log: Option<LogFn<'a>>,
    state: Option<LogPosition>,
    get: Option<GetFn<'a>>,
    lacks: Option<Vec<ChangeHash>>,
    put: Option<PutReport>,
}

impl<'a> Hostile<'a> {
    fn new(store: &TempStore) -> Self {
        Self {
            honest: store.server(),
            log: None,
            state: None,
            get: None,
            lacks: None,
            put: None,
        }
    }
}

impl Peer for Hostile<'_> {
    fn hello(&mut self, store: Option<&StoreId>) -> Result<StoreId> {
        Peer::hello(&mut self.honest, store)
    }
    fn state(&mut self) -> Result<LogPosition> {
        match &self.state {
            Some(s) => Ok(s.clone()),
            None => self.honest.state(),
        }
    }
    fn position(&mut self, state: &str) -> Result<Option<u64>> {
        self.honest.position(state)
    }
    fn log(&mut self, from: u64, limit: usize) -> Result<LogPage> {
        match &mut self.log {
            Some(f) => f(from, limit),
            None => self.honest.log(from, limit),
        }
    }
    fn lacks(&mut self, hashes: &[ChangeHash]) -> Result<Vec<ChangeHash>> {
        match &self.lacks {
            Some(l) => Ok(l.clone()),
            None => self.honest.lacks(hashes),
        }
    }
    fn get(&mut self, hashes: &[ChangeHash]) -> Result<Vec<Vec<u8>>> {
        match &mut self.get {
            Some(f) => f(hashes),
            None => self.honest.get(hashes),
        }
    }
    fn put(&mut self, changes: &[(ChangeHash, Vec<u8>)]) -> Result<PutReport> {
        match &self.put {
            Some(r) => Ok(r.clone()),
            None => self.honest.put(changes),
        }
    }
}

fn fresh_hash(n: u64) -> ChangeHash {
    let mut bytes = [0u8; 32];
    bytes[..8].copy_from_slice(&n.to_le_bytes());
    // A valid base32 hash text: "A" padding is fine for parsing.
    let text = data_encoding_hash(&bytes);
    ChangeHash::parse(&text).unwrap()
}

/// The base32 text of a Blake3 hash value, as Pijul writes it.
fn data_encoding_hash(bytes: &[u8; 32]) -> String {
    let mut h = pijul_core::pristine::Hasher::default();
    h.update(bytes);
    pijul_core::Base32::to_base32(&h.finish())
}

fn pull_from(client: &TempStore, peer: &mut dyn Peer) -> Result<exchange::PullReport> {
    exchange::pull(&client.engine, peer, "evil", &ReportConflicts)
}

/// A log that never advances, or advances forever, or lies about its
/// length, ends the pull at once (finding 4b).
#[test]
fn a_looping_or_lying_log_ends_the_pull() {
    let hub = TempStore::new("loop-hub");
    hub.new_rune("aaaaa");
    let client = TempStore::new("loop-client");
    let before = client.snapshot();
    let cases: Vec<LogFn> = vec![
        // Fresh hashes, `next` never moves.
        Box::new(|from, limit| {
            Ok(LogPage {
                hashes: (0..limit as u64)
                    .map(|i| fresh_hash(from * 100_000 + i))
                    .collect(),
                next: from,
                state: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into(),
                done: false,
            })
        }),
        // `next` jumps past what was listed.
        Box::new(|from, _| {
            Ok(LogPage {
                hashes: vec![fresh_hash(from)],
                next: from + 50,
                state: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into(),
                done: false,
            })
        }),
        // Empty pages forever.
        Box::new(|from, _| {
            Ok(LogPage {
                hashes: vec![],
                next: from,
                state: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into(),
                done: false,
            })
        }),
        // One hash listed twice.
        Box::new(|from, _| {
            let h = fresh_hash(1);
            Ok(LogPage {
                hashes: vec![h],
                next: from + 1,
                state: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".into(),
                done: false,
            })
        }),
    ];
    for mut log in cases {
        let calls = std::cell::Cell::new(0);
        let mut peer = Hostile::new(&hub);
        peer.state = Some(LogPosition {
            changes: 4,
            state: hub.engine.channel_position().unwrap().state,
        });
        peer.log = Some(Box::new(|from, limit| {
            calls.set(calls.get() + 1);
            assert!(calls.get() < 100, "the client kept paging");
            log(from, limit)
        }));
        let start = Instant::now();
        assert!(pull_from(&client, &mut peer).is_err());
        assert!(start.elapsed() < Duration::from_secs(5));
        assert_eq!(client.snapshot(), before);
    }
    // A claimed length past the session cap is refused before paging.
    let mut peer = Hostile::new(&hub);
    peer.state = Some(LogPosition {
        changes: u64::MAX,
        state: hub.engine.channel_position().unwrap().state,
    });
    let err = pull_from(&client, &mut peer).unwrap_err().to_string();
    assert!(err.contains("claims"), "{err}");
}

/// A `get` reply with the wrong count, or bytes that are not the changes
/// asked for: refused, nothing applied, no change file left (findings 4, 6).
#[test]
fn bad_get_replies_apply_nothing_and_leave_nothing() {
    let hub = TempStore::new("get-hub");
    hub.new_rune("bbbbb");
    hub.new_rune("ccccc");
    let client = TempStore::new("get-client");
    let before = client.snapshot();
    let honest = hub.server();
    let mut honest_peer = hub.server();
    Peer::hello(&mut honest_peer, None).unwrap();
    let _ = honest;
    let cases: Vec<GetFn> = vec![
        Box::new(|h| Ok(vec![Vec::new(); h.len() + 1])),
        Box::new(|h| Ok(vec![vec![0u8; 100]; h.len()])),
        Box::new(move |h| {
            // Valid change files, in the wrong order.
            let mut v = honest_peer.get(h)?;
            v.reverse();
            Ok(v)
        }),
    ];
    for get in cases {
        let mut peer = Hostile::new(&hub);
        peer.get = Some(get);
        assert!(pull_from(&client, &mut peer).is_err());
        // The next exchange sweeps what a failed one saved.
        client.engine.sweep_incoming().unwrap();
        let lock = client.engine.lock_write().unwrap();
        let _ = &lock;
        drop(lock);
        let after = client.snapshot();
        let stray: Vec<_> = after
            .iter()
            .filter(|p| !before.contains(p))
            .filter(|p| p.ends_with(".change"))
            .collect();
        assert!(
            stray.iter().all(|p| {
                let name = Path::new(p)
                    .file_stem()
                    .unwrap()
                    .to_string_lossy()
                    .to_string();
                ChangeHash::parse(&name)
                    .is_some_and(|h| client.engine.lacks(&[h]).unwrap().is_empty())
            }) || stray.is_empty(),
            "{stray:?}"
        );
        assert_eq!(client.engine.change_set().unwrap().len(), 1);
    }
}

/// A push whose reply names arbitrary paths: they are data. The library
/// hands them back as they came; the CLI labels them by name only (see
/// `cli/src/sync.rs` tests) and never opens them (finding 4a). A `lacks`
/// reply naming changes that were not asked about is refused.
#[test]
fn push_replies_are_data_and_checked() {
    let hub = TempStore::new("put-hub");
    let client = TempStore::new("put-client");
    client.new_rune("ddddd");
    let mut peer = Hostile::new(&hub);
    peer.put = Some(PutReport {
        conflicts: vec![
            PathBuf::from("/dev/zero"),
            PathBuf::from("../../etc/passwd"),
        ],
        state: hub.engine.channel_position().unwrap().state,
        ..PutReport::default()
    });
    let r = exchange::push(&client.engine, &mut peer, "evil", None).unwrap();
    assert_eq!(r.report.conflicts.len(), 2);
    // A state that is not one is refused, not kept as a hint.
    let mut peer = Hostile::new(&hub);
    peer.put = Some(PutReport {
        state: "Z".into(),
        ..PutReport::default()
    });
    let fresh = TempStore::new("put-client-2");
    fresh.new_rune("fffff");
    assert!(exchange::push(&fresh.engine, &mut peer, "evil", None).is_err());
    let mut peer = Hostile::new(&hub);
    peer.lacks = Some(vec![fresh_hash(42)]);
    let err = exchange::push(&fresh.engine, &mut peer, "evil-2", None)
        .unwrap_err()
        .to_string();
    assert!(err.contains("not asked"), "{err}");
}

fn frame(v: serde_json::Value) -> Vec<u8> {
    let mut out = Vec::new();
    write_frame(&mut out, v.to_string().as_bytes()).unwrap();
    out
}

/// Replies over the wire: every list is bounded, duplicates are refused,
/// and an error text is cut and escaped (findings 4, 5, 10).
#[test]
fn wire_replies_are_bounded() {
    let many: Vec<String> = (0..wire::PAGE as u64 + 1)
        .map(|i| fresh_hash(i).to_string())
        .collect();
    let dup = vec![fresh_hash(1).to_string(); 2];
    for reply in [
        serde_json::json!({"hashes": many}),
        serde_json::json!({"hashes": dup}),
        serde_json::json!({"hashes": ["not a hash"]}),
    ] {
        let mut w = Wire::new(Cursor::new(frame(reply)), Vec::new());
        assert!(w.lacks(&[fresh_hash(1)]).is_err());
    }
    let paths = vec!["x"; wire::PAGE + 1];
    for reply in [
        serde_json::json!({"state": "S", "conflicts": paths}),
        serde_json::json!({"state": "S", "conflicts": ["x".repeat(wire::MAX_TEXT + 1)]}),
        serde_json::json!({"state": "S", "conflicts": "not a list"}),
        serde_json::json!({"state": "S", "applied": dup}),
    ] {
        let mut w = Wire::new(Cursor::new(frame(reply)), Vec::new());
        assert!(w.put(&[]).is_err());
    }
    let mut w = Wire::new(
        Cursor::new(frame(serde_json::json!({"error": "evil\u{1b}[2J\nFAKE"}))),
        Vec::new(),
    );
    let err = w.state().unwrap_err().to_string();
    assert!(!err.contains('\u{1b}') && !err.contains('\n'), "{err:?}");
    // A log page longer than asked.
    let page = serde_json::json!({"hashes": [fresh_hash(1).to_string(), fresh_hash(2).to_string()], "next": 2, "state": "S", "done": true});
    let mut w = Wire::new(Cursor::new(frame(page)), Vec::new());
    assert!(w.log(0, 1).is_err());
}

/// One byte at a time keeps neither side waiting forever: a frame must
/// arrive at the minimum rate, and a session ends at its deadline
/// (finding 9). The announced length is not allocated up front.
#[test]
fn slow_peers_are_cut_off() {
    struct Trickle {
        head: Vec<u8>,
        sent: usize,
        every: Duration,
    }
    impl Read for Trickle {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            if self.sent >= self.head.len() {
                std::thread::sleep(self.every);
                out[0] = b'x';
                return Ok(1);
            }
            out[0] = self.head[self.sent];
            self.sent += 1;
            Ok(1)
        }
    }
    // A 30 MB frame trickling at 20 bytes a second, with a 300 ms idle
    // timeout and a minimum rate of 30 MB/s: cut off at about 1.3 s.
    let r = Trickle {
        head: b"30000000\n".to_vec(),
        sent: 0,
        every: Duration::from_millis(50),
    };
    let mut r = TimeoutReader::with_limits(
        r,
        Duration::from_millis(300),
        Duration::from_secs(3600),
        30_000_000,
    );
    let start = Instant::now();
    let err = read_frame(&mut r, 32 << 20).unwrap_err().to_string();
    assert!(err.contains("too slowly"), "{err}");
    assert!(start.elapsed() < Duration::from_secs(5));
    // Small frames, each in time, but the session runs past its deadline.
    struct Chatty;
    impl Read for Chatty {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            std::thread::sleep(Duration::from_millis(20));
            let f = b"2\n{}";
            let n = out.len().min(f.len());
            out[..n].copy_from_slice(&f[..n]);
            Ok(n)
        }
    }
    let mut r = TimeoutReader::with_limits(
        Chatty,
        Duration::from_millis(300),
        Duration::from_millis(400),
        1,
    );
    let start = Instant::now();
    let err = loop {
        if let Err(e) = read_frame(&mut r, 1024) {
            break e.to_string();
        }
        assert!(start.elapsed() < Duration::from_secs(5), "never cut off");
    };
    assert!(err.contains("took too long"), "{err}");
}

/// The server refuses a `get` of the same change many times, and a `get`
/// larger than a reply may be, before reading any file (finding 5).
#[test]
fn server_get_is_bounded_before_reading() {
    let hub = TempStore::new("amp-hub");
    hub.new_rune("eeeee");
    let h = *hub.engine.change_set().unwrap().last().unwrap();
    let mut s = hub.server();
    Peer::hello(&mut s, None).unwrap();
    let err = s.get(&[h, h]).unwrap_err().to_string();
    assert!(err.contains("twice"), "{err}");
    let mut input = Vec::new();
    write_frame(
        &mut input,
        serde_json::json!({"op": "hello", "versions": [1, 1]})
            .to_string()
            .as_bytes(),
    )
    .unwrap();
    write_frame(
        &mut input,
        serde_json::json!({"op": "get", "hashes": vec![h.to_string(); 400]})
            .to_string()
            .as_bytes(),
    )
    .unwrap();
    let mut out = Vec::new();
    let mut server = hub.server();
    assert!(wire::serve(&mut server, &mut Cursor::new(input), &mut out).is_err());
    assert!(out.len() < 4096, "nothing but the error was sent");
}

/// A clone that fails part way leaves nothing at the target, nothing a
/// store listing would pick up, and can simply be retried (finding 13).
#[test]
fn a_failed_clone_leaves_nothing_and_retries() {
    let hub = TempStore::new("clone-hub");
    hub.new_rune("bbbbb");
    hub.new_rune("ccccc");
    let home = TempStore::new("clone-home");
    let target = home.root.join("stores").join("copy");
    let mut peer = Hostile::new(&hub);
    peer.get = Some(Box::new(|h| Ok(vec![vec![0u8; 100]; h.len()])));
    assert!(exchange::clone(&target, &mut peer, "origin", &ReportConflicts).is_err());
    assert!(!target.exists());
    let left: Vec<_> = fs::read_dir(target.parent().unwrap())
        .unwrap()
        .flatten()
        .map(|e| e.file_name())
        .collect();
    assert!(left.is_empty(), "{left:?}");
    // A dead process's partial is swept by the next clone.
    let stale = target.with_file_name(".copy.partial-999999");
    fs::create_dir_all(stale.join(".pijul")).unwrap();
    let mut honest = hub.server();
    let report = exchange::clone(&target, &mut honest, "origin", &ReportConflicts).unwrap();
    assert!(report.fetched >= 2);
    assert!(!stale.exists());
    let mut got = Engine::open(&target).unwrap().change_set().unwrap();
    let mut want = hub.engine.change_set().unwrap();
    got.sort();
    want.sort();
    assert_eq!(got, want);
}
