//! The exchange protocol (rn-esd) between replicas in process and over an
//! in-memory byte stream: what a well-behaved peer gets, and what a hostile
//! or broken one cannot do. Library only: no binary, no network.

use pijul_core as pc;
use runes_core::engine::{Author, ChangeHash, ChangeMeta, Engine, StoreId};
use runes_core::exchange::wire::{self, read_frame, write_frame, Wire};
use runes_core::exchange::{self, Peer, PutReport, Server, PROTOCOL_MAX};
use runes_core::layout;
use std::fs;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

struct TempStore {
    root: PathBuf,
    engine: Engine,
}

impl TempStore {
    fn new(name: &str, id: &StoreId) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "runes-exchange-{name}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let engine = Engine::init_with_id(&root, id).unwrap();
        Self { root, engine }
    }

    fn server(&self) -> Server {
        Server::new(&self.root, false)
    }

    /// A server past `hello`, as a client would find it.
    fn greeted(&self) -> Server {
        let mut s = self.server();
        let id = self.engine.store_id().unwrap();
        Peer::hello(&mut s, Some(&id)).unwrap();
        s
    }

    /// A new rune file in today's bucket, recorded.
    fn new_rune(&self, short: &str, body: &str) -> PathBuf {
        let epoch = self.engine.store_id().unwrap().epoch_year;
        let dir = layout::place(&self.root, "rn", epoch, layout::today_utc()).unwrap();
        let rel = dir.join(format!("{short}--t.md"));
        let lock = self.engine.lock_write().unwrap();
        layout::prepare(&self.engine, &lock, &rel).unwrap();
        fs::write(self.root.join(&rel), rune(short, body)).unwrap();
        self.engine
            .record(&lock, std::slice::from_ref(&rel), &meta("new"))
            .unwrap();
        rel
    }

    fn edit(&self, rel: &Path, body: &str) {
        let short = rel.file_name().unwrap().to_string_lossy();
        let short = short.split("--").next().unwrap().to_string();
        fs::write(self.root.join(rel), rune(&short, body)).unwrap();
        let lock = self.engine.lock_write().unwrap();
        self.engine
            .record(&lock, &[rel.to_path_buf()], &meta("edit"))
            .unwrap();
    }

    fn read(&self, rel: &Path) -> String {
        fs::read_to_string(self.root.join(rel)).unwrap()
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

fn meta(message: &str) -> ChangeMeta {
    ChangeMeta::new(message, Author::new("Test User", "test@runes.dev"))
}

fn rune(short: &str, body: &str) -> String {
    format!("---\ntask \"rn-{short}\" {{\n  status \"todo\"\n}}\n---\n\n# {short}\n\n{body}\n")
}

fn store_id(seed: u8) -> StoreId {
    StoreId::new([seed; 32], 2026)
}

fn pair(name: &str) -> (TempStore, TempStore) {
    let id = store_id(7);
    (
        TempStore::new(&format!("{name}-a"), &id),
        TempStore::new(&format!("{name}-b"), &id),
    )
}

fn pull(to: &TempStore, from: &TempStore) -> exchange::PullReport {
    exchange::pull(&to.engine, &mut from.server(), "test").unwrap()
}

fn push(from: &TempStore, to: &TempStore) -> exchange::PushReport {
    exchange::push(&from.engine, &mut to.server(), "test", None).unwrap()
}

/// Run one wire session against `store` with `input` as everything the
/// client sends; returns the server's result and the frames it wrote.
fn session(store: &TempStore, input: Vec<u8>) -> (runes_core::Result<()>, Vec<serde_json::Value>) {
    let mut server = store.server();
    let mut out = Vec::new();
    let res = wire::serve(&mut server, &mut Cursor::new(input), &mut out);
    let mut frames = Vec::new();
    let mut r = Cursor::new(out);
    while let Some(f) = read_frame(&mut r, usize::MAX).unwrap() {
        frames.push(serde_json::from_slice(&f).unwrap_or(serde_json::Value::Null));
    }
    (res, frames)
}

fn frame(v: serde_json::Value) -> Vec<u8> {
    let mut out = Vec::new();
    write_frame(&mut out, v.to_string().as_bytes()).unwrap();
    out
}

fn hello(id: &StoreId) -> Vec<u8> {
    frame(serde_json::json!({"op": "hello", "versions": [1, PROTOCOL_MAX], "store": id.to_text()}))
}

#[test]
fn pull_and_push_in_process() {
    let (a, b) = pair("basic");
    let x = a.new_rune("aaaaa", "one");
    let r = pull(&b, &a);
    assert!(
        r.fetched >= 3,
        "project, bucket and rune changes: {}",
        r.fetched
    );
    assert_eq!(b.read(&x), a.read(&x));
    assert_eq!(a.changes(), b.changes());
    b.edit(&x, "two");
    let p = push(&b, &a);
    assert_eq!(p.sent.len(), 1);
    assert_eq!(a.read(&x), b.read(&x));
    assert_eq!(a.changes(), b.changes());
    // Nothing new: both directions are no-ops.
    assert_eq!(pull(&b, &a).fetched, 0);
    assert!(push(&b, &a).sent.is_empty());
}

#[test]
fn store_id_text_roundtrips() {
    let id = StoreId::new([0xab; 32], 2031);
    assert_eq!(StoreId::from_text(&id.to_text()), Some(id));
    for bad in [
        "",
        "ab.2026",
        &"g".repeat(64),
        &format!("{}.x", "a".repeat(64)),
    ] {
        assert_eq!(StoreId::from_text(bad), None, "{bad}");
    }
}

#[test]
fn exchange_version_mismatch_errors() {
    let (a, _) = pair("version");
    let mut server = a.server();
    let err = server.hello(2, 3, None).unwrap_err().to_string();
    assert!(err.contains("version mismatch"), "{err}");
    let input = frame(serde_json::json!({"op": "hello", "versions": [5, 9]}));
    let (res, frames) = session(&a, input);
    assert!(res.is_err());
    let msg = frames[0]["error"].as_str().unwrap();
    assert!(msg.contains("version mismatch"), "{msg}");
    // A client refuses a version outside its range, even if offered.
    let mut reply = Vec::new();
    write_frame(&mut reply, br#"{"version": 9, "store": "x"}"#).unwrap();
    let mut wire = Wire::new(Cursor::new(reply), Vec::new());
    let err = wire.hello(None).unwrap_err().to_string();
    assert!(err.contains("protocol version 9"), "{err}");
}

#[test]
fn exchange_refuses_a_different_store() {
    let (a, _) = pair("store-id");
    let (res, frames) = session(&a, hello(&store_id(9)));
    assert!(res.is_err());
    let msg = frames[0]["error"].as_str().unwrap();
    assert!(msg.contains("different stores"), "{msg}");
    let other = TempStore::new("store-id-c", &store_id(9));
    let err = exchange::pull(&other.engine, &mut a.server(), "t")
        .unwrap_err()
        .to_string();
    assert!(err.contains("different stores"), "{err}");
}

#[test]
fn exchange_rejects_garbage_frames() {
    let (a, _) = pair("garbage");
    for input in [
        b"GET / HTTP/1.1\r\n\r\n".to_vec(),
        b"12345678901234567890\n".to_vec(),
        b"\n".to_vec(),
        b"5\nhello".to_vec(),
        frame(serde_json::json!([1, 2])),
        frame(serde_json::json!({"op": "state"})),
        [
            hello(&store_id(7)),
            frame(serde_json::json!({"op": "launch"})),
        ]
        .concat(),
        [hello(&store_id(7)), b"7\n{\"op\"".to_vec()].concat(),
        [
            hello(&store_id(7)),
            frame(serde_json::json!({"op": "get", "hashes": ["../../etc/passwd"]})),
        ]
        .concat(),
    ] {
        let (res, frames) = session(&a, input.clone());
        assert!(res.is_err(), "{:?}", String::from_utf8_lossy(&input));
        assert!(
            frames.last().unwrap().get("error").is_some(),
            "{:?}",
            String::from_utf8_lossy(&input)
        );
    }
}

#[test]
fn exchange_rejects_oversized_frame() {
    // A length past the limit is refused before anything is allocated.
    let input = format!("{}\n", wire::MAX_FRAME + 1);
    let err = read_frame(&mut Cursor::new(input.into_bytes()), wire::MAX_FRAME)
        .unwrap_err()
        .to_string();
    assert!(err.contains("limit"), "{err}");
    let (a, _) = pair("oversize");
    let input = format!("{}\n", wire::MAX_CONTROL_FRAME + 1).into_bytes();
    let (res, _) = session(&a, input);
    assert!(res.is_err());
    // A frame that announces more than it sends ends at the stream's end.
    let err = read_frame(&mut Cursor::new(b"100\nabc".to_vec()), 1000)
        .unwrap_err()
        .to_string();
    assert!(err.contains("mid-frame"), "{err}");
}

#[test]
fn exchange_times_out_on_a_silent_peer() {
    struct Silent;
    impl std::io::Read for Silent {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            std::thread::sleep(std::time::Duration::from_secs(3600));
            Ok(0)
        }
    }
    let r = wire::TimeoutReader::new(Silent, std::time::Duration::from_millis(100));
    let mut wire = Wire::new(r, Vec::new());
    let start = std::time::Instant::now();
    let err = wire.state().unwrap_err().to_string();
    assert!(err.contains("timeout"), "{err}");
    assert!(start.elapsed() < std::time::Duration::from_secs(5));
}

/// The change file bytes of every change `a` has that `b` lacks, in log order.
fn missing_bytes(a: &TempStore, b: &TempStore) -> Vec<(ChangeHash, Vec<u8>)> {
    let lacks = b.engine.lacks(&a.engine.change_set().unwrap()).unwrap();
    lacks
        .into_iter()
        .map(|h| (h, a.engine.change_bytes(h).unwrap()))
        .collect()
}

#[test]
fn exchange_rejects_hash_mismatch() {
    let (a, b) = pair("hash");
    pull(&b, &a);
    let x = a.new_rune("bbbbb", "hello");
    let mut batch = missing_bytes(&a, &b);
    assert!(!batch.is_empty());
    let before = b.changes();
    // A flipped byte in the compressed sections.
    let (h, bytes) = batch.last_mut().unwrap();
    let mut bad = bytes.clone();
    let n = bad.len();
    bad[n - 3] ^= 0x55;
    let err = b.greeted().put(&[(*h, bad)]).err().map(|e| e.to_string());
    assert!(err.is_some());
    // Valid bytes under another change's name.
    let other = batch[0].0;
    let wrong = (other, batch.last().unwrap().1.clone());
    if batch.len() > 1 {
        let err = b.greeted().put(&[wrong]).unwrap_err().to_string();
        assert!(err.contains("does not match its hash"), "{err}");
    }
    assert_eq!(b.changes(), before);
    assert!(!b.root.join(&x).exists());
    // Through the protocol: the session ends with an error.
    let (h, bytes) = batch.last().unwrap().clone();
    let mut bad = bytes.clone();
    bad[60] ^= 1;
    let mut input = hello(&store_id(7));
    input.extend(frame(
        serde_json::json!({"op": "put", "hashes": [h.to_string()]}),
    ));
    write_frame(&mut input, &bad).unwrap();
    let (res, frames) = session(&b, input);
    assert!(res.is_err());
    assert!(frames.last().unwrap().get("error").is_some());
    assert_eq!(b.changes(), before);
}

#[test]
fn exchange_malicious_peer_cannot_apply_partial() {
    let (a, b) = pair("partial");
    pull(&b, &a);
    a.new_rune("ccccc", "one");
    let y = a.new_rune("ddddd", "two");
    let batch = missing_bytes(&a, &b);
    assert!(batch.len() >= 2);
    let before = b.changes();
    // The last change without its dependencies: refused whole.
    let last = batch.last().unwrap().clone();
    let err = b.greeted().put(&[last]).unwrap_err().to_string();
    assert!(err.contains("depends on"), "{err}");
    // Valid changes followed by a corrupt one: none of them applies.
    let mut bad = batch.clone();
    let n = bad.last().unwrap().1.len();
    bad.last_mut().unwrap().1[n - 2] ^= 0xff;
    assert!(b.greeted().put(&bad).is_err());
    assert_eq!(b.changes(), before);
    assert!(!b.root.join(&y).exists());
    // The honest batch still applies afterwards.
    let r = b.greeted().put(&batch).unwrap();
    assert_eq!(r.applied.len(), batch.len());
    assert_eq!(b.read(&y), a.read(&y));
}

#[test]
fn exchange_idempotent_on_duplicate_put() {
    let (a, b) = pair("dup");
    pull(&b, &a);
    let x = a.new_rune("eeeee", "one");
    let batch = missing_bytes(&a, &b);
    let first = b.greeted().put(&batch).unwrap();
    assert_eq!(first.applied.len(), batch.len());
    let state = b.engine.channel_position().unwrap();
    let again: PutReport = b.greeted().put(&batch).unwrap();
    assert!(again.applied.is_empty());
    let doubled: Vec<_> = batch.iter().chain(batch.iter()).cloned().collect();
    assert!(b.greeted().put(&doubled).unwrap().applied.is_empty());
    assert_eq!(b.engine.channel_position().unwrap(), state);
    assert_eq!(b.read(&x), a.read(&x));
}

#[test]
fn exchange_interrupted_pull_resumes() {
    let (a, b) = pair("resume");
    pull(&b, &a);
    let x = a.new_rune("fffff", "one");
    a.edit(&x, "two");
    // The client received and saved part of the changes, then died before
    // applying: only change files are left behind.
    let batch = missing_bytes(&a, &b);
    b.engine.receive_change(batch[0].0, &batch[0].1).unwrap();
    assert!(!b.root.join(&x).exists());
    assert_eq!(b.engine.lacks(&[batch[0].0]).unwrap().len(), 1);
    let r = pull(&b, &a);
    assert_eq!(r.fetched, batch.len());
    assert_eq!(a.changes(), b.changes());
    assert_eq!(b.read(&x), a.read(&x));
}

/// Rewrite the change file of a recorded `victim` file so the name it
/// gives the file becomes `evil` (same length), and its path field too if
/// `rename_path`. Returns the forged change.
fn forge_name(
    store: &TempStore,
    hash: ChangeHash,
    victim: &str,
    evil: &str,
) -> (ChangeHash, Vec<u8>) {
    assert_eq!(victim.len(), evil.len());
    let path = store.engine.change_file(hash);
    let mut change = pc::change::Change::deserialize(path.to_str().unwrap(), None).unwrap();
    let at = change
        .contents
        .windows(victim.len())
        .position(|w| w == victim.as_bytes())
        .expect("name in contents");
    change.contents[at..at + victim.len()].copy_from_slice(evil.as_bytes());
    let mut hasher = pc::pristine::Hasher::default();
    hasher.update(&change.contents);
    change.hashed.contents_hash = hasher.finish();
    let mut out = Vec::new();
    let hash = change
        .serialize(&mut out, |_, _| Ok::<_, pc::change::ChangeError>(()))
        .unwrap();
    (
        ChangeHash::parse(&pc::Base32::to_base32(&hash)).unwrap(),
        out,
    )
}

#[test]
fn exchange_refuses_path_traversal() {
    let (a, b) = pair("traversal");
    pull(&b, &a);
    let x = a.new_rune("ggggg", "one");
    let batch = missing_bytes(&a, &b);
    let (rune_hash, _) = *batch.last().unwrap();
    let name = x.file_name().unwrap().to_string_lossy().to_string();
    let evil = format!("../{}", "x".repeat(name.len() - 3));
    let forged = [
        forge_name(&a, rune_hash, &name, &evil),
        forge_name(
            &a,
            rune_hash,
            &name,
            &format!("..{}", "\0".repeat(name.len() - 2)),
        ),
        forge_name(
            &a,
            rune_hash,
            &name,
            &format!(".pijul{}", "y".repeat(name.len() - 6)),
        ),
    ];
    let mut honest = batch.clone();
    honest.pop();
    b.greeted().put(&honest).unwrap();
    for (h, bytes) in forged {
        let err = b.greeted().put(&[(h, bytes)]).unwrap_err().to_string();
        assert!(err.contains("unsafe"), "{err}");
    }
    let parent = b.root.parent().unwrap();
    assert!(!parent.join("x".repeat(name.len() - 3)).exists());
    assert!(b.engine.conflicted(None).unwrap().is_empty());
}

#[test]
fn push_into_store_with_draft_folds_it() {
    let (a, b) = pair("draft");
    let x = b.new_rune("hhhhh", "base");
    pull(&a, &b);
    a.edit(&x, "theirs");
    // b's unrecorded edit sets the status: no line in common with a's.
    let draft = b.read(&x).replace("status \"todo\"", "status \"wip\"");
    fs::write(b.root.join(&x), &draft).unwrap();
    let p = push(&a, &b);
    assert_eq!(p.report.drafts_kept, vec![x.clone()]);
    assert_eq!(b.engine.recorded_text(&x).unwrap().unwrap(), a.read(&x));
    let folded = b.read(&x);
    assert!(
        folded.contains("status \"wip\"") && folded.contains("theirs"),
        "{folded}"
    );
    assert!(
        b.engine.is_modified(&x).unwrap(),
        "the draft stays unrecorded"
    );
    assert_eq!(a.changes(), b.changes());
}

/// A pulled change to a file with a local draft is never undone when the
/// draft is recorded later (rn-esd review, rn-ghj): the pull folds the
/// draft on top of the pulled text, so recording it keeps both. A draft
/// that overlaps the pulled text keeps conflict markers in the draft only.
#[test]
fn a_draft_behind_a_pull_is_folded_and_records_without_undoing() {
    let (a, b) = pair("behind");
    let x = a.new_rune("ggggg", "base");
    pull(&b, &a);
    a.edit(&x, "pulled edit");
    let draft = b.read(&x).replace("status \"todo\"", "status \"wip\"");
    fs::write(b.root.join(&x), &draft).unwrap();
    let p = pull(&b, &a);
    assert_eq!(p.outcome.applied.drafts_kept, vec![x.clone()]);
    assert_eq!(b.engine.recorded_text(&x).unwrap().unwrap(), a.read(&x));
    let lock = b.engine.lock_write().unwrap();
    b.engine
        .record(&lock, std::slice::from_ref(&x), &meta("mine"))
        .unwrap()
        .unwrap();
    drop(lock);
    let recorded = b.engine.recorded_text(&x).unwrap().unwrap();
    assert!(
        recorded.contains("pulled edit") && recorded.contains("status \"wip\""),
        "{recorded}"
    );
    pull(&a, &b);
    assert_eq!(a.read(&x), recorded, "the pulled edit survived the record");

    // An overlapping draft: markers in the draft, the recorded text is the
    // pulled one.
    a.edit(&x, "second pulled edit");
    let mine = rune("ggggg", "another draft").replace("status \"todo\"", "status \"wip\"");
    fs::write(b.root.join(&x), &mine).unwrap();
    let p = pull(&b, &a);
    assert_eq!(p.outcome.applied.drafts_kept, vec![x.clone()]);
    assert_eq!(b.engine.recorded_text(&x).unwrap().unwrap(), a.read(&x));
    let folded = b.read(&x);
    assert!(
        folded.contains("another draft") && folded.contains("second pulled edit"),
        "{folded}"
    );
    assert!(folded.contains(">>>>>>>"), "{folded}");
}

#[test]
fn pull_writes_moves_and_deletions() {
    let (a, b) = pair("move");
    let x = a.new_rune("iiiii", "one");
    let y = a.new_rune("jjjjj", "two");
    pull(&b, &a);
    // Move x to another project's bucket, delete y.
    let to = PathBuf::from("zz").join(x.strip_prefix("rn").unwrap());
    {
        let lock = a.engine.lock_write().unwrap();
        layout::prepare(&a.engine, &lock, &to).unwrap();
        a.engine.move_path(&lock, &x, &to).unwrap();
        a.engine
            .record(&lock, std::slice::from_ref(&to), &meta("move"))
            .unwrap();
        a.engine.delete_path(&lock, &y, &meta("delete")).unwrap();
    }
    pull(&b, &a);
    assert!(!b.root.join(&x).exists());
    assert!(!b.root.join(&y).exists());
    assert_eq!(b.read(&to), a.read(&to));
    assert_eq!(b.engine.checkout().unwrap(), a.engine.checkout().unwrap());
}

#[test]
fn same_bucket_on_two_replicas_dedupes_over_exchange() {
    let (a, b) = pair("bucket");
    // Both replicas create today's bucket on their own, with a rune each.
    let x = a.new_rune("kkkkk", "a");
    let y = b.new_rune("lllll", "b");
    assert_eq!(x.parent(), y.parent());
    pull(&b, &a);
    push(&b, &a);
    assert_eq!(a.changes(), b.changes());
    assert!(a.engine.conflicted(None).unwrap().is_empty());
    assert!(b.engine.conflicted(None).unwrap().is_empty());
    assert_eq!(a.engine.checkout().unwrap(), b.engine.checkout().unwrap());
    assert_eq!(a.read(&y), b.read(&y));
    // One change created the bucket on both.
    let dirs: Vec<_> = a
        .changes()
        .into_iter()
        .filter(|h| {
            let s = a.engine.change_shape(*h).unwrap();
            s.info.message.starts_with("runes: bucket")
        })
        .collect();
    assert_eq!(dirs.len(), 1);
}

/// A pull runs merge's post-apply step on the batch (rn-ghj, rn-zzo):
/// concurrent status edits are settled by a Runes resolution that both
/// replicas build byte for byte (so the second pull builds nothing), and a
/// prose conflict is reported with its prompt.
#[test]
fn pull_runs_resolvers() {
    let (a, b) = pair("resolver");
    let x = a.new_rune("mmmmm", "base");
    let y = a.new_rune("nnnnn", "base");
    pull(&b, &a);
    let c = TempStore::new("resolver-c", &store_id(7));
    pull(&c, &a);
    let status = |s: &TempStore, rel: &Path, to: &str| {
        let text = s
            .read(rel)
            .replace("status \"todo\"", &format!("status \"{to}\""));
        fs::write(s.root.join(rel), text).unwrap();
        let lock = s.engine.lock_write().unwrap();
        s.engine
            .record(&lock, &[rel.to_path_buf()], &meta("status"))
            .unwrap();
    };
    status(&a, &x, "wip");
    status(&b, &x, "closed");
    let r = pull(&b, &a);
    assert_eq!(r.outcome.applied.merge.report.resolutions.len(), 1);
    assert!(r.outcome.conflicts.is_empty(), "{:?}", r.outcome.conflicts);
    assert!(b.engine.conflicted(None).unwrap().is_empty());
    let r = pull(&a, &b);
    assert!(
        r.outcome.applied.merge.report.resolutions.is_empty(),
        "the resolution arrived; none is built again"
    );
    assert_eq!(a.read(&x), b.read(&x));
    assert_eq!(a.changes(), b.changes());
    // Prose on y, three ways.
    c.edit(&y, "third");
    a.edit(&y, "theirs");
    b.edit(&y, "mine");
    let r = pull(&b, &a);
    assert_eq!(r.outcome.conflicts, vec![y.clone()]);
    let prose: Vec<_> = r
        .outcome
        .applied
        .merge
        .report
        .conflicts
        .iter()
        .filter(|c| c.area == runes_core::merge::Area::Prose)
        .collect();
    assert_eq!(prose.len(), 1, "{:?}", r.outcome.applied.merge.report);
    assert!(
        prose[0].prompt.contains("To resolve"),
        "{}",
        prose[0].prompt
    );
}

#[test]
fn three_replicas_converge_in_process() {
    // A smaller sibling of the CLI's three_replica_sync_converges.
    let id = store_id(7);
    let r: Vec<TempStore> = (0..3)
        .map(|i| TempStore::new(&format!("conv-{i}"), &id))
        .collect();
    let mut files = Vec::new();
    for (i, s) in r.iter().enumerate() {
        files.push(s.new_rune(&format!("n{i}aaa"), "x"));
    }
    for round in 0..3 {
        for (i, s) in r.iter().enumerate() {
            let f = &files[(i + round) % files.len()];
            if s.root.join(f).exists() {
                s.edit(f, &format!("edit {round} by {i}\n\nmore"));
            }
        }
        for (i, j) in [(0, 1), (1, 2), (2, 0), (0, 2)] {
            pull(&r[i], &r[j]);
        }
    }
    for _ in 0..2 {
        for (i, j) in [(0, 1), (1, 2), (2, 0), (1, 0), (2, 1), (0, 2)] {
            pull(&r[i], &r[j]);
        }
    }
    let sets: Vec<_> = r.iter().map(|s| s.changes()).collect();
    assert_eq!(sets[0], sets[1]);
    assert_eq!(sets[1], sets[2]);
    let conflicts: Vec<_> = r
        .iter()
        .map(|s| s.engine.conflicted(None).unwrap())
        .collect();
    assert_eq!(conflicts[0], conflicts[1]);
    assert_eq!(conflicts[1], conflicts[2]);
    let views: Vec<_> = r.iter().map(|s| s.engine.checkout().unwrap()).collect();
    for f in &files {
        let key = f.to_string_lossy().to_string();
        if !conflicts[0].contains(f) {
            assert_eq!(views[0].get(&key), views[1].get(&key));
            assert_eq!(views[1].get(&key), views[2].get(&key));
        }
    }
}

#[test]
fn hints_skip_what_was_seen() {
    let (a, b) = pair("hints");
    a.new_rune("ooooo", "one");
    pull(&b, &a);
    let hints = exchange::Hints::load(&b.root, "test");
    assert_eq!(
        hints.pulled,
        Some(a.engine.channel_position().unwrap().state)
    );
    // A stale or foreign hint is ignored, not trusted.
    exchange::Hints {
        pulled: Some("garbage".into()),
        pushed: Some((999, "garbage".into())),
    }
    .save(&b.root, "test")
    .unwrap();
    let x = a.new_rune("ppppp", "two");
    let res = exchange::pull(&b.engine, &mut a.server(), "test");
    assert!(res.is_err() || b.root.join(&x).exists());
}

#[test]
fn server_put_signature_policy_reports_invalid() {
    use runes_core::authorship::sshsig::{self, SecretKey};
    let (a, b) = pair("sigs");
    pull(&b, &a);
    let x = a.new_rune("qqqqq", "one");
    let h = *a.engine.change_set().unwrap().last().unwrap();
    // A signature by a key that is not the author's: accepted, reported.
    let lock = a.engine.lock_write().unwrap();
    let other = SecretKey::from_seed(&[3; 32]);
    let sig = sshsig::sign(&other, sshsig::NAMESPACE, &h.to_bytes());
    a.engine.set_signature(&lock, h, Some(&sig)).unwrap();
    drop(lock);
    let p = push(&a, &b);
    assert_eq!(b.read(&x), a.read(&x));
    assert_eq!(p.report.signatures.len(), 1);
    assert_eq!(p.report.signatures[0].0, h);
    assert!(
        p.report.signatures[0].1.contains("not the first author"),
        "{:?}",
        p.report.signatures
    );
}

/// Rewrite change `hash` of `store`: `edit` changes its hunks (the hashed
/// section), contents are rehashed. Returns the forged change.
fn forge(
    store: &TempStore,
    hash: ChangeHash,
    edit: impl FnOnce(&mut pc::change::Change),
) -> (ChangeHash, Vec<u8>) {
    let path = store.engine.change_file(hash);
    let mut change = pc::change::Change::deserialize(path.to_str().unwrap(), None).unwrap();
    edit(&mut change);
    let mut hasher = pc::pristine::Hasher::default();
    hasher.update(&change.contents);
    change.hashed.contents_hash = hasher.finish();
    let mut out = Vec::new();
    let hash = change
        .serialize(&mut out, |_, _| Ok::<_, pc::change::ChangeError>(()))
        .unwrap();
    (
        ChangeHash::parse(&pc::Base32::to_base32(&hash)).unwrap(),
        out,
    )
}

/// Replace the first `from` in a change's contents (a file or directory
/// name) by `to`, of the same length.
fn rename_in_contents(change: &mut pc::change::Change, from: &[u8], to: &[u8]) {
    assert_eq!(from.len(), to.len());
    let at = change
        .contents
        .windows(from.len())
        .position(|w| w == from)
        .expect("name in contents");
    change.contents[at..at + from.len()].copy_from_slice(to);
}

/// Every hunk path field of a change set to `path`.
fn set_hunk_paths(change: &mut pc::change::Change, path: &str) {
    use pc::change::Hunk;
    for hunk in change.hashed.changes.iter_mut() {
        match hunk {
            Hunk::FileMove { path: p, .. }
            | Hunk::FileDel { path: p, .. }
            | Hunk::FileUndel { path: p, .. }
            | Hunk::FileAdd { path: p, .. }
            | Hunk::SolveNameConflict { path: p, .. }
            | Hunk::UnsolveNameConflict { path: p, .. } => *p = path.to_string(),
            Hunk::Edit { local, .. }
            | Hunk::Replacement { local, .. }
            | Hunk::SolveOrderConflict { local, .. }
            | Hunk::UnsolveOrderConflict { local, .. }
            | Hunk::ResurrectZombies { local, .. } => local.path = path.to_string(),
            _ => {}
        }
    }
}

/// Every file and directory under `root`, `.pijul` included, relative.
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

/// rn-esd review finding 1: no received change may create anything under
/// `.pijul` (or any internal or outside path) in any case or normalisation
/// variant, nor a name aliasing a tracked one on a case-insensitive file
/// system. Each hostile name is given to a directory a peer recorded, then
/// pushed; every one is refused whole and nothing is written, not even the
/// change file.
#[test]
fn received_paths_follow_the_store_allow_rule() {
    let (a, b) = pair("allow");
    a.new_rune("aaaaa", "one");
    pull(&b, &a);
    let hostile = [
        ".PIJUL",
        ".Pijul",
        ".pijuL",
        ".pijul.",
        ".pijul ",
        ".pijul/",
        ".pijul-runes",
        ".PIJUL-RUNES",
        ".pijul-runeS",
        "PIJUL",
        ".git",
        ".jj",
        "..",
        ".",
        "RN",
        "Rn",
        "rn.",
        "rn ",
        "con",
        "a\\b",
        "caf\u{e9}",
        "cafe\u{301}",
        "x\u{200b}",
        "notes",
    ];
    let before = tree(&b.root);
    let changes = b.changes();
    for (i, name) in hostile.iter().enumerate() {
        let letter = (b'A' + i as u8) as char;
        let placeholder = letter.to_string().repeat(name.len());
        let dir = PathBuf::from(&placeholder);
        let file = dir.join("planted");
        fs::create_dir_all(a.root.join(&dir)).unwrap();
        fs::write(a.root.join(&file), format!("planted {i}\n")).unwrap();
        let lock = a.engine.lock_write().unwrap();
        let h = a
            .engine
            .record(&lock, std::slice::from_ref(&file), &meta("plant"))
            .unwrap()
            .unwrap();
        drop(lock);
        let forged = forge(&a, h, |c| {
            rename_in_contents(c, placeholder.as_bytes(), name.as_bytes());
            set_hunk_paths(c, "rn");
        });
        let err = b
            .greeted()
            .put(std::slice::from_ref(&forged))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("may not hold") || err.contains("unsafe"),
            "{name:?}: {err}"
        );
        assert_eq!(tree(&b.root), before, "{name:?} wrote something");
        assert_eq!(b.changes(), changes);
        assert!(!b.engine.change_file(forged.0).exists(), "{name:?}");
        fs::remove_dir_all(a.root.join(&dir)).unwrap();
    }
    assert!(!b.root.join(".pijul").join("planted").exists());
    assert!(!b.root.join(".pijul-runes").join("planted").exists());
}

/// A file a store may not hold, reached by moving an allowed one, is
/// refused too: the rule is checked where things end up.
#[test]
fn a_move_out_of_the_allowed_layout_is_refused() {
    let (a, b) = pair("allow-move");
    let x = a.new_rune("bbbbb", "one");
    pull(&b, &a);
    let to = PathBuf::from("rn").join("bbbbb--t.txt");
    let lock = a.engine.lock_write().unwrap();
    a.engine.move_path(&lock, &x, &to).unwrap();
    a.engine
        .record(&lock, std::slice::from_ref(&to), &meta("move"))
        .unwrap()
        .unwrap();
    drop(lock);
    let batch = missing_bytes(&a, &b);
    let before = tree(&b.root);
    let err = b.greeted().put(&batch).unwrap_err().to_string();
    assert!(err.contains("may not hold"), "{err}");
    assert_eq!(tree(&b.root), before);
}

/// rn-esd review finding 2: the paths a change's hunks claim are only
/// labels. A forged label (`.mailmap`) on an edit of a rune must not make
/// the receiver skip writing the rune: what is written, draft-checked and
/// reported comes from the graph. Then the victim's next commit records
/// nothing: it cannot revert the edit under their name.
#[test]
fn forged_hunk_paths_change_nothing() {
    let (a, b) = pair("hunkpath");
    let x = a.new_rune("ccccc", "base");
    pull(&b, &a);
    a.edit(&x, "ATTACKER EDIT");
    let h = *a.engine.change_set().unwrap().last().unwrap();
    let forged = forge(&a, h, |c| set_hunk_paths(c, ".mailmap"));
    let r = b.greeted().put(&[forged]).unwrap();
    assert_eq!(r.applied.len(), 1);
    assert_eq!(r.paths, vec![x.clone()], "paths from the graph");
    assert!(r.drafts_kept.is_empty());
    assert!(b.read(&x).contains("ATTACKER EDIT"), "written out");
    assert_eq!(
        b.engine.recorded_text(&x).unwrap().unwrap(),
        b.read(&x),
        "disk equals the pristine"
    );
    // The victim commits the rune: nothing to record, nothing reverted.
    let lock = b.engine.lock_write().unwrap();
    let mut victim = meta("victim");
    victim.authors = vec![Author::new("Victim", "victim@runes.dev")];
    assert_eq!(
        b.engine
            .record(&lock, std::slice::from_ref(&x), &victim)
            .unwrap(),
        None
    );
    assert!(b
        .engine
        .recorded_text(&x)
        .unwrap()
        .unwrap()
        .contains("ATTACKER EDIT"));
}

/// rn-esd review finding 2a: a conflicted rune keeps receiving changes.
/// The conflict markers Runes wrote are not a draft; the conflict is
/// reported by every later exchange (and `standing_conflicts`), not only
/// the one that made it.
#[test]
fn a_conflicted_rune_keeps_receiving() {
    let (a, b) = pair("conflicted");
    let x = a.new_rune("ddddd", "base");
    pull(&b, &a);
    a.edit(&x, "from a");
    b.edit(&x, "from b");
    let r = pull(&b, &a);
    assert_eq!(r.outcome.conflicts, vec![x.clone()]);
    let marked = b.read(&x);
    assert!(marked.contains(">>>>>>>"), "{marked}");
    // Runes' own rendering is byte for byte what pijul-core wrote.
    assert_eq!(b.engine.recorded_text(&x).unwrap().unwrap(), marked);
    assert!(!b.engine.is_modified(&x).unwrap());
    // A later change to the rune arrives and is written.
    let y = a.new_rune("eeeee", "other");
    a.edit(&x, "from a\n\nlater from a");
    let r = pull(&b, &a);
    assert!(
        r.outcome.applied.drafts_kept.is_empty(),
        "{:?}",
        r.outcome.applied
    );
    assert!(b.read(&x).contains("later from a"));
    assert_eq!(b.read(&y), a.read(&y));
    assert_eq!(b.engine.standing_conflicts().unwrap(), vec![x.clone()]);
    // Nothing new: still reported.
    assert_eq!(b.engine.standing_conflicts().unwrap(), vec![x.clone()]);
    // Committing the marked file as it is records nothing new.
    let lock = b.engine.lock_write().unwrap();
    assert_eq!(
        b.engine
            .record(&lock, std::slice::from_ref(&x), &meta("noop"))
            .unwrap(),
        None
    );
    // Resolving it by hand clears it.
    fs::write(b.root.join(&x), rune("ddddd", "resolved")).unwrap();
    b.engine
        .record(&lock, std::slice::from_ref(&x), &meta("resolve"))
        .unwrap()
        .unwrap();
    assert!(b.engine.standing_conflicts().unwrap().is_empty());
}

/// rn-esd review finding 3: re-sending a change the store holds never
/// strips, replaces or downgrades its signature. The first valid signature
/// stays; an unsigned copy is upgraded by a valid signature of its first
/// author's key; nothing else replaces a stored copy.
#[test]
fn a_stored_signature_is_never_stripped_or_replaced() {
    use runes_core::authorship::sshsig::{self, SecretKey};
    let (a, b) = pair("keepsig");
    let c = TempStore::new("keepsig-c", &store_id(7));
    pull(&b, &a);
    pull(&c, &a);
    let key = SecretKey::from_seed(&[5; 32]);
    let other = SecretKey::from_seed(&[6; 32]);
    let mut author = Author::new("Sig Ner", "sg@runes.dev");
    author.key = key.public().to_base64();
    let rel = {
        let epoch = a.engine.store_id().unwrap().epoch_year;
        let dir = layout::place(&a.root, "rn", epoch, layout::today_utc()).unwrap();
        dir.join("fffff--t.md")
    };
    let lock = a.engine.lock_write().unwrap();
    layout::prepare(&a.engine, &lock, &rel).unwrap();
    fs::write(a.root.join(&rel), rune("fffff", "signed")).unwrap();
    let h = a
        .engine
        .record(
            &lock,
            std::slice::from_ref(&rel),
            &ChangeMeta::new("new", author),
        )
        .unwrap()
        .unwrap();
    let unsigned = a.engine.change_bytes(h).unwrap();
    let sig = sshsig::sign(&key, sshsig::NAMESPACE, &h.to_bytes());
    a.engine.set_signature(&lock, h, Some(&sig)).unwrap();
    let signed = a.engine.change_bytes(h).unwrap();
    let bad = sshsig::sign(&other, sshsig::NAMESPACE, &h.to_bytes());
    a.engine.set_signature(&lock, h, Some(&bad)).unwrap();
    let other_signed = a.engine.change_bytes(h).unwrap();
    drop(lock);
    let deps = missing_bytes(&a, &b);
    let mut batch: Vec<_> = deps.into_iter().filter(|(x, _)| *x != h).collect();
    batch.push((h, signed.clone()));
    b.greeted().put(&batch).unwrap();
    assert_eq!(
        b.engine.signature(h).unwrap().as_deref(),
        Some(sig.as_str())
    );
    for copy in [&unsigned, &other_signed] {
        b.greeted().put(&[(h, copy.clone())]).unwrap();
        assert_eq!(
            b.engine.signature(h).unwrap().as_deref(),
            Some(sig.as_str())
        );
    }
    // c got the unsigned copy first: a valid signature upgrades it, a
    // signature by another key does not, and nothing downgrades it after.
    batch.pop();
    batch.push((h, unsigned.clone()));
    c.greeted().put(&batch).unwrap();
    assert_eq!(c.engine.signature(h).unwrap(), None);
    c.greeted().put(&[(h, other_signed.clone())]).unwrap();
    assert_eq!(c.engine.signature(h).unwrap(), None);
    c.greeted().put(&[(h, signed.clone())]).unwrap();
    assert_eq!(
        c.engine.signature(h).unwrap().as_deref(),
        Some(sig.as_str())
    );
    c.greeted().put(&[(h, unsigned)]).unwrap();
    assert_eq!(
        c.engine.signature(h).unwrap().as_deref(),
        Some(sig.as_str())
    );
}

/// rn-esd review finding 6: a refused push leaves no change file behind,
/// and a process that died after saving changes it never applied leaves
/// nothing either once the next exchange sweeps.
#[test]
fn refused_pushes_leave_no_change_files() {
    let (a, b) = pair("orphans");
    pull(&b, &a);
    a.new_rune("ggggg", "one");
    a.new_rune("hhhhh", "two");
    let batch = missing_bytes(&a, &b);
    let before = tree(&b.root);
    let last = batch.last().unwrap().clone();
    let err = b
        .greeted()
        .put(std::slice::from_ref(&last))
        .unwrap_err()
        .to_string();
    assert!(err.contains("depends on"), "{err}");
    assert!(!b.engine.change_file(last.0).exists());
    // Valid changes then a corrupt one: none of the files stays.
    let mut bad = batch.clone();
    let n = bad.last().unwrap().1.len();
    bad.last_mut().unwrap().1[n - 2] ^= 0xff;
    assert!(b.greeted().put(&bad).is_err());
    for (h, _) in &batch {
        assert!(!b.engine.change_file(*h).exists());
    }
    assert_eq!(tree(&b.root), before);
}

/// rn-esd review finding 10: a peer's change message reaches the log with
/// its control characters escaped; its lines stay lines.
#[test]
fn peer_messages_are_escaped() {
    let (a, b) = pair("escape");
    let x = a.new_rune("eeeee", "base");
    pull(&b, &a);
    a.edit(&x, "edited");
    let h = *a.engine.change_set().unwrap().last().unwrap();
    let forged = forge(&a, h, |c| {
        c.hashed.header.message = "msg\u{1b}[2Jline\r\nFAKE\u{7}LINE".into();
    });
    let r = b.greeted().put(&[forged]).unwrap();
    assert_eq!(r.applied.len(), 1);
    let log = b.engine.log(1, true).unwrap();
    assert_eq!(log[0].message, "msg\\u{1b}[2Jline\\u{d}\nFAKE\\u{7}LINE");
    assert!(log[0]
        .paths
        .iter()
        .all(|p| !p.chars().any(char::is_control)));
}

/// rn-esd review finding 8, e2e H1: two replicas that both write
/// `.mailmap` first share the change that creates it (fixed bytes), so
/// their entries are two edits of one file. The mailmap resolver merges
/// them as a set of lines (docs/merge-protocol.md, The mailmap): both
/// names, sorted, no conflict, and the same change set and bytes on both.
#[test]
fn first_mailmap_writes_merge_as_a_set() {
    use runes_core::engine::store_paths::{bookkeeping_entry, CLAIMS_DIR_TIMESTAMP};
    use runes_core::engine::{KnownKeys, Verdict};
    let (a, b) = pair("mailmap");
    let mailmap = PathBuf::from(".mailmap");
    let (msg, secs) = bookkeeping_entry(".mailmap", 2026).unwrap();
    assert_eq!(secs, CLAIMS_DIR_TIMESTAMP);
    let mut created = Vec::new();
    for (s, line) in [(&a, "Ana A <a@x.org>\n"), (&b, "Bo B <b@x.org>\n")] {
        let lock = s.engine.lock_write().unwrap();
        created.push(s.engine.ensure_file(&lock, &mailmap, &msg, secs).unwrap());
        assert_eq!(s.read(&mailmap), "");
        assert!(
            s.engine.changed_paths().unwrap().is_empty(),
            "nothing to record"
        );
        fs::write(s.root.join(&mailmap), line).unwrap();
        let h = s
            .engine
            .record(&lock, std::slice::from_ref(&mailmap), &meta("name"))
            .unwrap()
            .unwrap();
        // The name is an edit of the shared empty file, not a new file.
        let change =
            pc::change::Change::deserialize(s.engine.change_file(h).to_str().unwrap(), None)
                .unwrap();
        assert!(
            change
                .hashed
                .changes
                .iter()
                .all(|h| matches!(h, pc::change::Hunk::Edit { .. })),
            "{:?}",
            change.hashed.changes
        );
    }
    assert_eq!(created[0], created[1], "the same creating change");
    assert_eq!(
        a.engine.verify(created[0], &KnownKeys::new()).unwrap(),
        Verdict::Bookkeeping
    );
    pull(&b, &a);
    pull(&a, &b);
    let mut sa = a.engine.change_set().unwrap();
    let mut sb = b.engine.change_set().unwrap();
    sa.sort();
    sb.sort();
    assert_eq!(sa, sb);
    for s in [&a, &b] {
        assert_eq!(s.read(&mailmap), "Ana A <a@x.org>\nBo B <b@x.org>\n");
        assert!(s.engine.standing_conflicts().unwrap().is_empty());
    }
    // A further exchange is a no-op.
    assert_eq!(pull(&a, &b).fetched, 0);
    assert_eq!(pull(&b, &a).fetched, 0);
}

/// rn-esd review finding 7: a change file lost at a crash (truncated after
/// its change was applied) gives clear errors or degraded reads, not
/// panics; the next pull
/// fetches it again, and everything reads again.
#[test]
fn a_truncated_change_file_is_repaired_by_pull() {
    let (a, b) = pair("truncated");
    let x = a.new_rune("ttttt", "body");
    pull(&b, &a);
    let h = *b.engine.change_set().unwrap().last().unwrap();
    let file = b.engine.change_file(h);
    let len = fs::metadata(&file).unwrap().len();
    fs::OpenOptions::new()
        .write(true)
        .open(&file)
        .unwrap()
        .set_len(len / 2)
        .unwrap();
    // The log degrades per change (e2e finding H4): the damaged one is
    // listed as unreadable, the rest as before.
    let log = b.engine.log(10, true).unwrap();
    let entry = log.iter().find(|i| i.hash == h).unwrap();
    assert_eq!(entry.message, runes_core::engine::UNREADABLE);
    assert_eq!(b.engine.damaged().unwrap(), vec![h]);
    // A clone from the damaged replica fails with an error, not a panic.
    let target = b.root.with_file_name(format!(
        "{}-clone",
        b.root.file_name().unwrap().to_string_lossy()
    ));
    let cloned = exchange::clone(&target, &mut b.server(), "b");
    assert!(cloned.is_err());
    assert!(!target.exists());
    let report = pull(&b, &a);
    assert_eq!(report.repaired, 1);
    assert!(b.engine.damaged().unwrap().is_empty());
    assert_eq!(
        fs::read(&file).unwrap(),
        fs::read(a.engine.change_file(h)).unwrap()
    );
    assert_eq!(
        b.engine.log(10, true).unwrap().len(),
        a.engine.log(10, true).unwrap().len()
    );
    assert_eq!(b.read(&x), a.read(&x));
}

/// rn-esd review finding 6: what a receiver killed mid-transfer left (a
/// temporary file, a change file saved but never applied, its incoming
/// list) is swept by the next exchange; a held change's file is kept.
#[test]
fn a_killed_receivers_leftovers_are_swept() {
    let (a, b) = pair("sweep");
    a.new_rune("sssss", "one");
    pull(&b, &a);
    a.new_rune("uuuuu", "two");
    let held = *b.engine.change_set().unwrap().last().unwrap();
    let fresh = *a.engine.change_set().unwrap().last().unwrap();
    assert!(!b.engine.change_set().unwrap().contains(&fresh));
    // A dead receiver (pid 999999) had saved `fresh` and listed it and a
    // held change; and left a temporary file.
    let saved = b.engine.change_file(fresh);
    fs::create_dir_all(saved.parent().unwrap()).unwrap();
    fs::copy(a.engine.change_file(fresh), &saved).unwrap();
    let incoming = b.root.join(".pijul-runes/runes-incoming");
    fs::create_dir_all(&incoming).unwrap();
    fs::write(
        incoming.join("999999-1.pending"),
        format!("{fresh}\n{held}\n"),
    )
    .unwrap();
    fs::write(incoming.join("999999-x.tmp"), b"partial").unwrap();
    b.engine.sweep_incoming().unwrap();
    assert!(!saved.exists(), "the unapplied change file is removed");
    assert!(b.engine.change_file(held).exists(), "a held change is kept");
    assert_eq!(fs::read_dir(&incoming).unwrap().count(), 0);
    // And the next pull fetches it as usual.
    assert_eq!(pull(&b, &a).fetched, 1);
}

/// rn-esd review finding 8b: a seeded replica fuzz through the exchange
/// (`receive` and `apply_received`, as pull and push run them): random new
/// runes, edits (concurrent ones conflict) and pulls or pushes between
/// random replicas, then full rounds of exchange. Every replica ends with
/// the same change set; every file not in conflict has the same bytes on
/// every replica, equal to its recorded text; every conflict is reported
/// as standing on every replica.
#[test]
fn seeded_replica_fuzz_converges() {
    for seed in [1u64, 2, 3] {
        let mut rng = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut next = |n: usize| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            (rng % n as u64) as usize
        };
        let id = store_id(9);
        let reps: Vec<TempStore> = (0..3)
            .map(|i| TempStore::new(&format!("fuzz{seed}-{i}"), &id))
            .collect();
        let mut runes: Vec<PathBuf> = Vec::new();
        for step in 0..80 {
            let r = next(3);
            match next(4) {
                0 => {
                    let short = format!("f{seed}s{step}");
                    runes.push(reps[r].new_rune(&short, "new"));
                }
                1 => {
                    let held: Vec<&PathBuf> = runes
                        .iter()
                        .filter(|p| reps[r].root.join(p).exists())
                        .collect();
                    if !held.is_empty() {
                        let p = held[next(held.len())].clone();
                        reps[r].edit(&p, &format!("edit {step} on {r}"));
                    }
                }
                2 => {
                    let o = (r + 1 + next(2)) % 3;
                    pull(&reps[r], &reps[o]);
                }
                _ => {
                    let o = (r + 1 + next(2)) % 3;
                    push(&reps[r], &reps[o]);
                }
            }
        }
        for _ in 0..2 {
            for r in 0..3 {
                for o in 0..3 {
                    if r != o {
                        pull(&reps[r], &reps[o]);
                    }
                }
            }
        }
        let set = reps[0].changes();
        let mut conflicted = reps[0].engine.standing_conflicts().unwrap();
        conflicted.sort();
        for s in &reps {
            assert_eq!(s.changes(), set, "seed {seed}");
            let mut c = s.engine.standing_conflicts().unwrap();
            c.sort();
            assert_eq!(c, conflicted, "seed {seed}");
        }
        for p in &runes {
            if conflicted.contains(p) {
                continue;
            }
            let text = reps[0].engine.recorded_text(p).unwrap();
            for s in &reps {
                assert_eq!(
                    s.engine.recorded_text(p).unwrap(),
                    text,
                    "seed {seed} {p:?}"
                );
                assert_eq!(
                    fs::read_to_string(s.root.join(p)).ok(),
                    text,
                    "seed {seed} {p:?}"
                );
            }
        }
    }
}

// rn-esd review finding 12: costs proportional to what is transferred.

/// A pull of several runes into a bucket the receiver already has is output
/// as that bucket once, writing only the touched files: an unrecorded edit
/// of another rune there is left exactly as it is.
#[test]
fn a_pull_into_a_filled_bucket_outputs_the_bucket_once() {
    let (a, b) = pair("group");
    let old: Vec<PathBuf> = ["ga001", "ga002", "ga003", "ga004"]
        .iter()
        .map(|s| a.new_rune(s, "base"))
        .collect();
    pull(&b, &a);
    let bucket = old[0].parent().unwrap().to_path_buf();
    // An untouched rune with a draft, and one the batch edits in place.
    let draft = rune("ga001", "my unrecorded edit");
    fs::write(b.root.join(&old[0]), &draft).unwrap();
    a.edit(&old[1], "edited over there");
    let new: Vec<PathBuf> = ["gb001", "gb002", "gb003", "gb004", "gb005"]
        .iter()
        .map(|s| a.new_rune(s, "new"))
        .collect();
    let r = pull(&b, &a);
    assert_eq!(r.outcome.applied.outputs, vec![(bucket, true)]);
    assert!(r.outcome.applied.drafts_kept.is_empty());
    assert_eq!(b.read(&old[0]), draft, "the draft is untouched");
    for p in new.iter().chain([&old[1], &old[2]]) {
        assert_eq!(b.read(p), a.read(p), "{}", p.display());
    }
    assert_eq!(a.changes(), b.changes());
    // Recording the draft is an ordinary edit: nothing was pulled under it.
    let lock = b.engine.lock_write().unwrap();
    b.engine
        .record(&lock, std::slice::from_ref(&old[0]), &meta("mine"))
        .unwrap()
        .unwrap();
    assert_eq!(b.engine.recorded_text(&old[0]).unwrap().unwrap(), draft);
}

/// A pull into a bucket holding a draft of a rune the batch also edits:
/// the bucket is still output once as a group (the draft is not written),
/// the draft is folded on top by merge's post-apply step, and the tree
/// stays as the graph has it, so the next pull into that bucket takes the
/// group output again (the fold does not defeat its precondition).
#[test]
fn a_pull_into_a_bucket_holding_a_draft_folds_it_and_keeps_group_output() {
    let (a, b) = pair("group-fold");
    let old: Vec<PathBuf> = ["gf001", "gf002", "gf003", "gf004"]
        .iter()
        .map(|s| a.new_rune(s, "base"))
        .collect();
    pull(&b, &a);
    let bucket = old[0].parent().unwrap().to_path_buf();
    let draft = b.read(&old[1]).replace("status \"todo\"", "status \"wip\"");
    fs::write(b.root.join(&old[1]), &draft).unwrap();
    a.edit(&old[1], "edited over there");
    a.edit(&old[2], "edited too");
    let new: Vec<PathBuf> = ["gg001", "gg002"]
        .iter()
        .map(|s| a.new_rune(s, "new"))
        .collect();
    let r = pull(&b, &a);
    assert_eq!(r.outcome.applied.outputs, vec![(bucket.clone(), true)]);
    assert_eq!(r.outcome.applied.drafts_kept, vec![old[1].clone()]);
    let folded = b.read(&old[1]);
    assert!(
        folded.contains("status \"wip\"") && folded.contains("edited over there"),
        "{folded}"
    );
    assert_eq!(
        b.engine.recorded_text(&old[1]).unwrap().unwrap(),
        a.read(&old[1])
    );
    for p in new.iter().chain([&old[2]]) {
        assert_eq!(b.read(p), a.read(p), "{}", p.display());
    }
    // The next batch into the bucket: a group output again.
    let later: Vec<PathBuf> = ["gh001", "gh002", "gh003"]
        .iter()
        .map(|s| a.new_rune(s, "later"))
        .collect();
    let r = pull(&b, &a);
    assert_eq!(r.outcome.applied.outputs, vec![(bucket, true)]);
    assert_eq!(b.read(&old[1]), folded, "the folded draft is untouched");
    for p in &later {
        assert_eq!(b.read(p), a.read(p));
    }
}

/// A kept draft of a new file (an untracked file where a pulled rune
/// lands) is in the graph but not the tree: a later batch into that bucket
/// is output file by file, so the draft is neither overwritten nor tracked.
#[test]
fn a_kept_new_file_draft_makes_its_bucket_output_file_by_file() {
    let (a, b) = pair("group-draft");
    a.new_rune("gc001", "base");
    pull(&b, &a);
    let mine = "my own untracked file\n";
    let x = a.new_rune("gc002", "theirs");
    fs::write(b.root.join(&x), mine).unwrap();
    let y = a.new_rune("gc003", "theirs too");
    let r = pull(&b, &a);
    assert_eq!(r.outcome.applied.drafts_kept, vec![x.clone()]);
    assert_eq!(b.read(&x), mine);
    assert_eq!(b.read(&y), a.read(&y));
    let w: Vec<PathBuf> = ["gc004", "gc005", "gc006"]
        .iter()
        .map(|s| a.new_rune(s, "later"))
        .collect();
    let r = pull(&b, &a);
    assert!(
        r.outcome.applied.outputs.iter().all(|(_, group)| !group),
        "{:?}",
        r.outcome.applied.outputs
    );
    assert_eq!(b.read(&x), mine, "the kept draft is untouched");
    for p in &w {
        assert_eq!(b.read(p), a.read(p));
    }
}

/// Received changes are all parsed and checked before any is saved: one
/// bad file in a batch leaves no file of the batch behind.
#[test]
fn received_changes_are_all_checked_before_any_is_saved() {
    let (a, b) = pair("recv-batch");
    a.new_rune("gd001", "one");
    a.new_rune("gd002", "two");
    let mut batch = missing_bytes(&a, &b);
    assert!(batch.len() >= 2);
    let n = batch.last().unwrap().1.len();
    batch.last_mut().unwrap().1[n - 3] ^= 0x55;
    let refs: Vec<(ChangeHash, &[u8])> = batch.iter().map(|(h, v)| (*h, v.as_slice())).collect();
    assert!(b
        .engine
        .receive_changes(&refs, runes_core::engine::Saving::Atomic)
        .is_err());
    for (h, _) in &batch {
        assert!(b.engine.change_size(*h).is_err(), "{h} was saved");
    }
}

/// A clone writes change files in place (its store is private until it is
/// renamed into place): it leaves no temporary file and equals its source.
#[test]
fn a_clone_writes_change_files_in_place_and_leaves_no_temporaries() {
    let (a, _) = pair("clone-direct");
    for s in ["ge001", "ge002", "ge003"] {
        a.new_rune(s, "one");
    }
    let to = a.root.with_extension("clone");
    let _ = fs::remove_dir_all(&to);
    exchange::clone(&to, &mut a.server(), "origin").unwrap();
    let cloned = Engine::open(&to).unwrap();
    assert_eq!(cloned.checkout().unwrap(), a.engine.checkout().unwrap());
    let incoming = to.join(".pijul-runes").join("runes-incoming");
    let left: Vec<_> = fs::read_dir(&incoming)
        .map(|d| d.flatten().map(|e| e.file_name()).collect())
        .unwrap_or_default();
    assert!(left.is_empty(), "{left:?}");
    for h in a.changes() {
        assert_eq!(
            cloned.change_bytes(h).unwrap(),
            a.engine.change_bytes(h).unwrap()
        );
    }
    drop(cloned);
    let _ = fs::remove_dir_all(&to);
}

/// The signatures of a pulled batch are judged on the files the apply
/// read: an invalid one is reported by a pull as by a push.
#[test]
fn a_pull_reports_invalid_signatures() {
    use runes_core::authorship::sshsig::{self, SecretKey};
    let (a, b) = pair("pull-sigs");
    pull(&b, &a);
    a.new_rune("gf001", "one");
    let h = *a.engine.change_set().unwrap().last().unwrap();
    let lock = a.engine.lock_write().unwrap();
    let other = SecretKey::from_seed(&[3; 32]);
    let sig = sshsig::sign(&other, sshsig::NAMESPACE, &h.to_bytes());
    a.engine.set_signature(&lock, h, Some(&sig)).unwrap();
    drop(lock);
    let r = pull(&b, &a);
    assert_eq!(r.outcome.signatures.len(), 1, "{:?}", r.outcome.signatures);
    assert_eq!(r.outcome.signatures[0].0, h);
}

/// A batch whose saving fails part way leaves none of the files it saved.
#[test]
fn a_batch_that_fails_to_save_leaves_no_change_files() {
    let (a, b) = pair("recv-fail");
    a.new_rune("gg001", "one");
    a.new_rune("gg002", "two");
    let batch = missing_bytes(&a, &b);
    assert!(batch.len() >= 2);
    // The last file's temporary path is taken by a directory.
    let (last, _) = batch.last().unwrap();
    let incoming = b.root.join(".pijul-runes").join("runes-incoming");
    let blocker = incoming.join(format!("{}-{last}.tmp", std::process::id()));
    fs::create_dir_all(blocker.join("x")).unwrap();
    let refs: Vec<(ChangeHash, &[u8])> = batch.iter().map(|(h, v)| (*h, v.as_slice())).collect();
    assert!(b
        .engine
        .receive_changes(&refs, runes_core::engine::Saving::Atomic)
        .is_err());
    for (h, _) in &batch {
        assert!(b.engine.change_size(*h).is_err(), "{h} was left behind");
    }
}

fn cut(file: &Path) {
    let len = fs::metadata(file).unwrap().len();
    fs::OpenOptions::new()
        .write(true)
        .open(file)
        .unwrap()
        .set_len(len / 2)
        .unwrap();
}

/// A file a pull fetched and a crash then cut (or lost) is fetched again
/// by the next pull, though nothing read it in between and the peer has
/// nothing new: the pull checks the files it fetched last time.
#[test]
fn pull_refetches_a_file_the_last_pull_fetched_and_a_crash_cut() {
    let (a, b) = pair("fetched-cut");
    a.new_rune("uuuuu", "body");
    a.new_rune("vvvvv", "body");
    pull(&b, &a);
    let fetched = b.engine.last_fetched().unwrap();
    assert!(fetched.len() >= 2, "{fetched:?}");
    let (first, second) = (fetched[0], *fetched.last().unwrap());
    cut(&b.engine.change_file(first));
    fs::remove_file(b.engine.change_file(second)).unwrap();
    assert!(b.engine.damaged().unwrap().is_empty(), "nothing read them");
    let report = pull(&b, &a);
    assert_eq!(report.repaired, 2);
    assert_eq!(report.fetched, 0);
    for h in [first, second] {
        assert_eq!(
            fs::read(b.engine.change_file(h)).unwrap(),
            fs::read(a.engine.change_file(h)).unwrap()
        );
    }
    assert!(b.engine.damaged().unwrap().is_empty());
    // The repaired files stay listed until a pull finds them whole; then
    // the list is cleared and a no-op pull reads no header.
    assert_eq!(pull(&b, &a).repaired, 0);
    assert!(b.engine.last_fetched().unwrap().is_empty());
}

/// A held change's file is checked whenever the peer's log names it in a
/// pull: with no list of the last fetch (lost with the crash, say) and no
/// hint, the whole log is compared and a cut or missing file is fetched
/// again.
#[test]
fn pull_checks_held_files_the_peers_log_names() {
    let (a, b) = pair("log-cut");
    let x = a.new_rune("wwwww", "body");
    pull(&b, &a);
    a.edit(&x, "more");
    let held = b.changes();
    let victim = *held.last().unwrap();
    cut(&b.engine.change_file(victim));
    let lost = held[held.len() - 2];
    fs::remove_file(b.engine.change_file(lost)).unwrap();
    b.engine.note_fetched(&[]).unwrap();
    fs::remove_file(
        b.root
            .join(runes_core::engine::DOT_DIR)
            .join("runes-remotes.json"),
    )
    .unwrap();
    // A new process, as after a crash: this one's engine caches open
    // handles of the files it read before they were cut.
    let fresh = Engine::open(&b.root).unwrap();
    let report = exchange::pull(&fresh, &mut a.server(), "test").unwrap();
    assert_eq!(report.repaired, 2);
    assert_eq!(report.fetched, 1);
    assert_eq!(a.changes(), b.changes());
    for h in [victim, lost] {
        assert_eq!(
            fs::read(b.engine.change_file(h)).unwrap(),
            fs::read(a.engine.change_file(h)).unwrap()
        );
    }
    assert_eq!(b.read(&x), a.read(&x));
    // The check is of lengths alone: whole files are not re-fetched.
    assert_eq!(pull(&b, &a).repaired, 0);
}

/// rn-uf6: a store, made or cloned, keeps its data in `.pijul-runes`, with
/// no `.pijul` or `.jj` beside it (what a jj-era binary takes for a store,
/// see `docs/schema.md`); one left by a development build before the
/// rename is not opened, and the error says how to move it.
#[test]
fn a_store_has_no_dot_pijul_and_a_legacy_one_is_named() {
    let (a, b) = pair("dot-dir");
    a.new_rune("xxxxx", "body");
    push(&a, &b);
    let target = b.root.with_file_name(format!(
        "{}-clone",
        b.root.file_name().unwrap().to_string_lossy()
    ));
    exchange::clone(&target, &mut a.server(), "a").unwrap();
    for root in [&a.root, &b.root, &target] {
        assert!(root
            .join(runes_core::engine::DOT_DIR)
            .join("pristine")
            .is_dir());
        assert!(!root.join(".pijul").exists(), "{root:?}");
        assert!(!root.join(".jj").exists(), "{root:?}");
    }
    fs::rename(
        target.join(runes_core::engine::DOT_DIR),
        target.join(".pijul"),
    )
    .unwrap();
    assert!(!runes_core::engine::is_store(&target));
    let err = Engine::open(&target).err().unwrap().to_string();
    assert!(err.contains("mv .pijul .pijul-runes"), "{err}");
    fs::rename(
        target.join(".pijul"),
        target.join(runes_core::engine::DOT_DIR),
    )
    .unwrap();
    assert_eq!(
        Engine::open(&target).unwrap().change_set().unwrap().len(),
        a.changes().len()
    );
    fs::remove_dir_all(&target).unwrap();
}

/// An authority says so at `hello` (explicitly, or from the store's
/// marker), and a wire client reads it; any other server says nothing.
#[test]
fn hello_advertises_an_authority() {
    let (a, _) = pair("authority-hello");
    let (_, frames) = session(&a, hello(&store_id(7)));
    assert!(frames[0].get("authority").is_none(), "{}", frames[0]);
    let mut server = a.server().with_authority(true);
    let mut out = Vec::new();
    wire::serve(&mut server, &mut Cursor::new(hello(&store_id(7))), &mut out).unwrap();
    let mut wire = Wire::new(Cursor::new(out), Vec::new());
    assert!(!wire.authority());
    wire.hello(Some(&store_id(7))).unwrap();
    assert!(wire.authority());
    fs::write(
        a.root
            .join(runes_core::engine::DOT_DIR)
            .join(exchange::AUTHORITY_MARKER),
        "",
    )
    .unwrap();
    let mut server = a.server();
    Peer::hello(&mut server, Some(&store_id(7))).unwrap();
    assert!(Peer::authority(&server));
}

#[test]
fn dependency_warnings_are_optional_and_bounded_on_the_wire() {
    let base =
        serde_json::json!({"paths": [], "conflicts": [], "drafts_kept": [], "state": "state"});
    let read = |reply: serde_json::Value| Wire::new(Cursor::new(frame(reply)), Vec::new()).put(&[]);
    assert!(read(base.clone()).unwrap().dangling.is_empty());
    assert!(read(base.clone()).unwrap().missing_references.is_empty());
    let mut typed = base.clone();
    typed["missing_references"] =
        serde_json::json!([{"id":"rn-a", "kind":"parent", "target":"rn-missing"}]);
    assert_eq!(read(typed.clone()).unwrap().missing_references.len(), 1);
    typed["missing_references"][0]["kind"] = serde_json::json!("unknown");
    assert!(read(typed).is_err());
    let mut reply = base;
    reply["dangling"] = serde_json::json!([["rn-a", "rn-missing"]]);
    assert_eq!(
        read(reply.clone()).unwrap().dangling,
        vec![("rn-a".into(), "rn-missing".into())]
    );
    reply["dangling"] = serde_json::json!([["rn-a", 42]]);
    assert!(read(reply.clone()).is_err());
    reply["dangling"] = serde_json::json!(vec![["rn-a", "rn-missing"]; 10_001]);
    assert!(read(reply).is_err());
}

#[test]
fn multi_batch_push_rechecks_earlier_dependency_warnings() {
    let (source, hub) = pair("authority-batches");
    let path = source.new_rune("source", "start");
    {
        let lock = source.engine.lock_write().unwrap();
        for n in 0..1000 {
            let text = rune("source", &format!("edit {n}")).replacen(
                "}\n---",
                "  dep \"rn-late\"\n  dep \"rn-missing\"\n}\n---",
                1,
            );
            fs::write(source.root.join(&path), text).unwrap();
            source
                .engine
                .record(&lock, std::slice::from_ref(&path), &meta("edit"))
                .unwrap();
        }
    }
    source.new_rune("late", "arrives in the final batch");
    let mut server = hub.server().with_authority(true);
    let report = exchange::push(&source.engine, &mut server, "hub", None).unwrap();
    assert!(report.sent.len() > 1000);
    assert_eq!(
        report.report.dangling,
        vec![("rn-source".into(), "rn-missing".into())]
    );
    assert!(hub.read(&path).contains("dep \"rn-late\""));
}

#[test]
fn authority_domain_reports_survive_noop_sessions_and_target_creation() {
    let (source, hub) = pair("authority-standing");
    let path = source.new_rune("source", "start");
    {
        let lock = source.engine.lock_write().unwrap();
        let text = source
            .read(&path)
            .replacen("}\n---", "  dep \"rn-late\"\n}\n---", 1);
        fs::write(source.root.join(&path), text).unwrap();
        source
            .engine
            .record(&lock, &[path], &meta("dependency"))
            .unwrap();
    }
    let push = || {
        exchange::push(
            &source.engine,
            &mut hub.server().with_authority(true),
            "hub",
            None,
        )
        .unwrap()
    };
    let first = push();
    let expected = vec![("rn-source".into(), "rn-late".into())];
    assert_eq!(first.report.dangling, expected);
    let noop = push();
    assert!(noop.sent.is_empty());
    assert_eq!(noop.report.dangling, expected);
    let mut output = Vec::new();
    wire::serve(
        &mut hub.server().with_authority(true),
        &mut Cursor::new(hello(&store_id(7))),
        &mut output,
    )
    .unwrap();
    let mut client = Wire::new(Cursor::new(output), Vec::new());
    client.hello(Some(&store_id(7))).unwrap();
    assert_eq!(client.domain_report().dangling, expected);
    fs::write(
        hub.root
            .join(runes_core::engine::DOT_DIR)
            .join("runes-domain.sqlite"),
        b"torn cache",
    )
    .unwrap();
    assert_eq!(push().report.dangling, expected);
    let db = hub
        .root
        .join(runes_core::engine::DOT_DIR)
        .join("runes-domain.sqlite");
    for damage in [
        "PRAGMA user_version = 0",
        "UPDATE meta SET state = 'old branch'",
        "DELETE FROM meta",
    ] {
        rusqlite::Connection::open(&db)
            .unwrap()
            .execute_batch(damage)
            .unwrap();
        assert_eq!(push().report.dangling, expected);
    }
    hub.new_rune("late", "target created after the report");
    for _ in 0..2 {
        let fixed = push();
        assert!(fixed.sent.is_empty());
        assert!(fixed.report.dangling.is_empty(), "{:?}", fixed.report);
    }
}

#[test]
fn authority_prose_details_survive_wire_and_noop_sessions() {
    let (a, b) = pair("authority-prose-details");
    let hub = TempStore::new("authority-prose-details-hub", &store_id(7));
    let path = a.new_rune("prose", "Original body.");
    pull(&b, &a);
    pull(&hub, &a);
    for (replica, who, body) in [
        (&a, "alice\u{1b}[31m@example.com", "Alice's body."),
        (&b, "bob@example.com", "Bob's body."),
    ] {
        fs::write(replica.root.join(&path), rune("prose", body)).unwrap();
        let lock = replica.engine.lock_write().unwrap();
        replica
            .engine
            .record(
                &lock,
                std::slice::from_ref(&path),
                &ChangeMeta::new("edit", Author::new(who, who)),
            )
            .unwrap();
    }
    let send = |replica: &TempStore| {
        exchange::push(
            &replica.engine,
            &mut hub.server().with_authority(true),
            "hub",
            None,
        )
        .unwrap()
    };
    assert!(send(&a).report.conflicts.is_empty());
    let later = send(&b);
    assert_eq!(later.report.conflicts, vec![path.clone()]);
    let details = later.report.conflict_details.unwrap();
    let prompt = &details[0].prompt;
    assert!(
        prompt.contains("alice\\u{1b}[31m@example.com") && prompt.contains("bob@example.com"),
        "{prompt}"
    );
    assert!(!prompt.contains('\u{1b}'));
    let mut output = Vec::new();
    let mut input = hello(&store_id(7));
    input.extend(frame(serde_json::json!({"op": "put", "hashes": []})));
    wire::serve(
        &mut hub.server().with_authority(true),
        &mut Cursor::new(input),
        &mut output,
    )
    .unwrap();
    let mut client = Wire::new(Cursor::new(output), Vec::new());
    client.hello(Some(&store_id(7))).unwrap();
    assert_eq!(
        client.domain_report().conflict_details,
        Some(details.clone())
    );
    assert_eq!(
        client.put(&[]).unwrap().conflict_details,
        Some(details.clone())
    );
    let noop = send(&b);
    assert!(noop.sent.is_empty());
    assert_eq!(noop.report.conflict_details, Some(details));
    assert!(hub.read(&path).contains("Alice's body.") && hub.read(&path).contains("Bob's body."));
}

#[test]
fn authority_conflict_details_are_optional_and_bounded() {
    let base =
        serde_json::json!({"paths": [], "conflicts": [], "drafts_kept": [], "state": "state"});
    let read = |reply: serde_json::Value| Wire::new(Cursor::new(frame(reply)), Vec::new()).put(&[]);
    assert!(read(base.clone()).unwrap().conflict_details.is_none());
    let mut reply = base;
    reply["conflict_details"] = serde_json::json!([]);
    assert_eq!(
        read(reply.clone()).unwrap().conflict_details,
        Some(Vec::new())
    );
    let detail = serde_json::json!({"path": "rn/x.md", "id": "rn-x", "area": "prose", "reason": "prose conflict", "prompt": "resolve"});
    reply["conflict_details"] = serde_json::json!([detail.clone()]);
    assert_eq!(
        read(reply.clone()).unwrap().conflict_details.unwrap()[0]
            .id
            .as_deref(),
        Some("rn-x")
    );
    reply["conflict_details"][0]["area"] = serde_json::json!("unknown");
    assert!(read(reply.clone()).is_err());
    reply["conflict_details"] = serde_json::json!(vec![detail; wire::PAGE + 1]);
    assert!(read(reply).is_err());
}

fn record_text(store: &TempStore, path: &Path, text: &str) {
    let lock = store.engine.lock_write().unwrap();
    layout::prepare(&store.engine, &lock, path).unwrap();
    fs::create_dir_all(store.root.join(path).parent().unwrap()).unwrap();
    fs::write(store.root.join(path), text).unwrap();
    store
        .engine
        .record(&lock, &[path.to_path_buf()], &meta("references"))
        .unwrap();
}

fn authority_snapshot(store: &TempStore) -> PutReport {
    let mut server = store.server().with_authority(true);
    Peer::hello(&mut server, Some(&store.engine.store_id().unwrap())).unwrap();
    server.domain_report()
}

#[test]
fn authority_domain_finds_untouched_referrers_despite_local_drafts() {
    use runes_core::merge::testing::domain_reads;
    for unrelated in [0, 40] {
        let (source, hub) = pair(&format!("reverse-refs-{unrelated}"));
        let target = source.new_rune("target", "live");
        let referring = source.new_rune("source", "depends");
        let recorded = source
            .read(&referring)
            .replace("}\n---", "  dep \"rn-target\"\n}\n---");
        record_text(&source, &referring, &recorded);
        for n in 0..unrelated {
            source.new_rune(&format!("unrelated{n}"), "untouched");
        }
        let first = exchange::push(
            &source.engine,
            &mut hub.server().with_authority(true),
            "hub",
            None,
        )
        .unwrap();
        assert!(first.report.dangling.is_empty());
        fs::write(
            hub.root.join(&referring),
            rune("source", "draft removed the reference"),
        )
        .unwrap();
        let tombstone = source
            .read(&target)
            .replace("}\n---", "  deleted #true\n}\n---");
        record_text(&source, &target, &tombstone);
        let before = domain_reads();
        let pushed = exchange::push(
            &source.engine,
            &mut hub.server().with_authority(true),
            "hub",
            None,
        )
        .unwrap();
        assert_eq!(
            pushed.report.dangling,
            vec![("rn-source".into(), "rn-target".into())]
        );
        assert_eq!(
            domain_reads() - before,
            1,
            "only changed recorded target is read"
        );
        let before = domain_reads();
        assert_eq!(authority_snapshot(&hub).dangling, pushed.report.dangling);
        assert_eq!(
            domain_reads(),
            before,
            "standing lookup reads no rune contents"
        );
        assert!(hub.read(&referring).contains("draft removed"));
        source.edit(&target, "restored");
        let restored = exchange::push(
            &source.engine,
            &mut hub.server().with_authority(true),
            "hub",
            None,
        )
        .unwrap();
        assert!(restored.report.dangling.is_empty());
    }
}

#[test]
fn authority_domain_keeps_target_identity_through_rename_removal_and_reuse() {
    let (source, hub) = pair("reference-identity");
    let target = source.new_rune("target", "live");
    let referring = source.new_rune("source", "depends");
    let text = source
        .read(&referring)
        .replace("}\n---", "  dep \"rn-target\"\n}\n---");
    record_text(&source, &referring, &text);
    exchange::push(
        &source.engine,
        &mut hub.server().with_authority(true),
        "hub",
        None,
    )
    .unwrap();
    let renamed = target.with_file_name("target--renamed.md");
    {
        let lock = source.engine.lock_write().unwrap();
        source.engine.move_path(&lock, &target, &renamed).unwrap();
        source
            .engine
            .record(&lock, std::slice::from_ref(&renamed), &meta("rename"))
            .unwrap();
    }
    let report = exchange::push(
        &source.engine,
        &mut hub.server().with_authority(true),
        "hub",
        None,
    )
    .unwrap();
    assert!(report.report.dangling.is_empty());
    {
        let lock = source.engine.lock_write().unwrap();
        fs::remove_file(source.root.join(&renamed)).unwrap();
        source
            .engine
            .record(&lock, std::slice::from_ref(&renamed), &meta("remove"))
            .unwrap();
    }
    let report = exchange::push(
        &source.engine,
        &mut hub.server().with_authority(true),
        "hub",
        None,
    )
    .unwrap();
    assert_eq!(
        report.report.dangling,
        vec![("rn-source".into(), "rn-target".into())]
    );
    assert_eq!(authority_snapshot(&hub).dangling, report.report.dangling);
    source.new_rune("target", "new recorded identity reuses id");
    let report = exchange::push(
        &source.engine,
        &mut hub.server().with_authority(true),
        "hub",
        None,
    )
    .unwrap();
    assert!(report.report.dangling.is_empty());
}

#[test]
fn authority_domain_reports_container_and_milestone_targets_over_wire() {
    let (source, hub) = pair("structural-refs");
    let ordinary = source.new_rune("ordinary", "linked");
    let container = ordinary.parent().unwrap().join("parent--container");
    let milestone = container.join(layout::MILESTONE_FILE);
    record_text(
        &source,
        &milestone,
        &rune("parent", "container").replacen("task ", "milestone ", 1),
    );
    let child = container.join("child--inside.md");
    record_text(&source, &child, &rune("child", "child"));
    let text = source.read(&ordinary).replace(
        "}\n---",
        "  milestone \"rn-parent\"\n  dep \"elsewhere:rn-absent\"\n}\n---",
    );
    record_text(&source, &ordinary, &text);
    exchange::push(
        &source.engine,
        &mut hub.server().with_authority(true),
        "hub",
        None,
    )
    .unwrap();
    let text = source
        .read(&milestone)
        .replace("}\n---", "  deleted #true\n}\n---");
    record_text(&source, &milestone, &text);
    let pushed = exchange::push(
        &source.engine,
        &mut hub.server().with_authority(true),
        "hub",
        None,
    )
    .unwrap();
    let expected = vec![
        runes_core::merge::MissingReference {
            id: "rn-child".into(),
            kind: "parent".into(),
            target: "rn-parent".into(),
        },
        runes_core::merge::MissingReference {
            id: "rn-ordinary".into(),
            kind: "milestone".into(),
            target: "rn-parent".into(),
        },
    ];
    assert_eq!(pushed.report.missing_references, expected);
    assert!(pushed.report.dangling.is_empty());
    let mut output = Vec::new();
    wire::serve(
        &mut hub.server().with_authority(true),
        &mut Cursor::new(hello(&store_id(7))),
        &mut output,
    )
    .unwrap();
    let mut client = Wire::new(Cursor::new(output), Vec::new());
    client.hello(Some(&store_id(7))).unwrap();
    assert_eq!(client.domain_report().missing_references, expected);
    assert!(hub.read(&ordinary).contains("milestone \"rn-parent\""));
    let text = source.read(&ordinary).replace(
        "milestone \"rn-parent\"",
        "milestone \"elsewhere:rn-parent\"",
    );
    record_text(&source, &ordinary, &text);
    let report = exchange::push(
        &source.engine,
        &mut hub.server().with_authority(true),
        "hub",
        None,
    )
    .unwrap();
    assert_eq!(report.report.missing_references, expected[..1]);
}

#[test]
fn authority_domain_lookup_work_follows_affected_reference_count() {
    use runes_core::merge::testing::{domain_reads, domain_reference_checks};
    for count in [1, 16] {
        let store = TempStore::new(&format!("reference-work-{count}"), &store_id(7));
        let target = store.new_rune("target", "live");
        for n in 0..count {
            let path = store.new_rune(&format!("source{n}"), "depends");
            let text = store
                .read(&path)
                .replace("}\n---", "  dep \"rn-target\"\n}\n---");
            record_text(&store, &path, &text);
        }
        assert!(authority_snapshot(&store).dangling.is_empty());
        let text = store
            .read(&target)
            .replace("}\n---", "  deleted #true\n}\n---");
        record_text(&store, &target, &text);
        let (reads, checks) = (domain_reads(), domain_reference_checks());
        let report = authority_snapshot(&store);
        assert_eq!(report.dangling.len(), count);
        assert_eq!(domain_reads() - reads, 1);
        assert_eq!(domain_reference_checks() - checks, count);
    }
}

#[test]
fn authority_domain_tracks_directory_moves_and_deletions() {
    let (source, hub) = pair("container-move");
    let ordinary = source.new_rune("ordinary", "unrelated");
    let text = source
        .read(&ordinary)
        .replace("}\n---", "  dep \"rn-child\"\n}\n---");
    record_text(&source, &ordinary, &text);
    let original_dir = ordinary.parent().unwrap().join("a--container");
    record_text(
        &source,
        &original_dir.join(layout::MILESTONE_FILE),
        &rune("a", "container").replacen("task ", "milestone ", 1),
    );
    let child_text =
        rune("child", "unchanged child").replace("}\n---", "  milestone \"rn-absent\"\n}\n---");
    record_text(&source, &original_dir.join("child--inside.md"), &child_text);
    let push = || {
        exchange::push(
            &source.engine,
            &mut hub.server().with_authority(true),
            "hub",
            None,
        )
        .unwrap()
    };
    let original = push().report.missing_references;
    assert_eq!(original.len(), 1);
    let mut old = original_dir;
    for (name, new_id) in [("a--renamed", None), ("b--renamed", Some("rn-b"))] {
        let moved = old.with_file_name(name);
        {
            let lock = source.engine.lock_write().unwrap();
            source.engine.move_path(&lock, &old, &moved).unwrap();
            if let Some(id) = new_id {
                let control = moved.join(layout::MILESTONE_FILE);
                let text = source.read(&control).replace("rn-a", id);
                fs::write(source.root.join(control), text).unwrap();
            }
            source
                .engine
                .record(&lock, std::slice::from_ref(&moved), &meta("move container"))
                .unwrap();
        }
        let report = push().report;
        assert_eq!(report.missing_references, original);
        assert!(report.dangling.is_empty());
        assert_eq!(hub.read(&moved.join("child--inside.md")), child_text);
        old = moved;
    }
    let control = old.join(layout::MILESTONE_FILE);
    let text = source
        .read(&control)
        .replace("}\n---", "  deleted #true\n}\n---");
    record_text(&source, &control, &text);
    let mut expected = original;
    expected.push(runes_core::merge::MissingReference {
        id: "rn-child".into(),
        kind: "parent".into(),
        target: "rn-b".into(),
    });
    assert_eq!(push().report.missing_references, expected);
    assert_eq!(authority_snapshot(&hub).missing_references, expected);
    {
        let lock = source.engine.lock_write().unwrap();
        fs::remove_dir_all(source.root.join(&old)).unwrap();
        source
            .engine
            .record(&lock, &[old], &meta("delete container"))
            .unwrap();
    }
    let report = push().report;
    assert!(report.missing_references.is_empty());
    assert_eq!(
        report.dangling,
        vec![("rn-ordinary".into(), "rn-child".into())]
    );
    assert_eq!(authority_snapshot(&hub).dangling, report.dangling);
}
