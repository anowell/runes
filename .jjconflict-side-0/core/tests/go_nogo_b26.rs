//! Fixed-content directory changes on pijul-core beta.26, ported from the
//! WP0.5 go/no-go spike's experiment C (`dir_change`, `fixed_root_change`;
//! results in rn-6at's comments) onto the engine API.
//!
//! Shown here: project and bucket directories made by their own
//! fixed-content change hash identically on every replica of a store,
//! whatever else the replicas did first, and replicas that each made them
//! and added runes inside merge with no name conflict. Not shown: equal
//! hashes across pijul-core versions (the version is pinned, rn-j5m); that a
//! signature stays outside the hash (the spike showed it; Runes records
//! unsigned).

use runes_core::engine::{Author, ChangeHash, ChangeMeta, Engine, StoreId, WriteLock};
use runes_core::layout;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

struct TempStore {
    root: PathBuf,
}

impl TempStore {
    fn new(name: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "runes-gonogo-{name}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        Self { root }
    }
    fn write(&self, rel: &str, text: &str) {
        let path = self.root.join(rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }
}

impl Drop for TempStore {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

const ID: [u8; 32] = *b"runes-store-0001-uuid-goes-here!";

fn store_id() -> StoreId {
    StoreId::new(ID, 2026)
}

fn rune(id: &str) -> String {
    format!("---\ntask \"{id}\" {{\n  status \"todo\"\n}}\n---\n\n# {id}\n")
}

/// Record `rel` as `who`.
fn add(s: &TempStore, e: &Engine, lock: &WriteLock, rel: &str, who: &str) -> ChangeHash {
    s.write(rel, &rune(rel));
    layout::prepare(e, lock, Path::new(rel)).unwrap();
    e.record(
        lock,
        &[PathBuf::from(rel)],
        &ChangeMeta::new(format!("add {rel}"), Author::new(who, format!("{who}@x"))),
    )
    .unwrap()
    .unwrap()
}

/// Every `.md` file on disk under the store, as bytes.
fn disk(root: &Path) -> std::collections::BTreeMap<String, Vec<u8>> {
    let mut out = std::collections::BTreeMap::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(&dir).unwrap().flatten() {
            if entry.file_name().to_string_lossy().starts_with('.') {
                continue;
            }
            let path = entry.path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                let rel = path
                    .strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .to_string();
                out.insert(rel, fs::read(&path).unwrap());
            }
        }
    }
    out
}

/// Exchange changes both ways until both replicas hold the same.
fn sync(a: &Engine, b: &Engine) {
    let (la, lb) = (a.lock_write().unwrap(), b.lock_write().unwrap());
    b.apply_from(&lb, a).unwrap();
    a.apply_from(&la, b).unwrap();
}

/// The working copy is exactly what a full output of the channel writes:
/// no conflict renamed anything (`rn.<hash>` paths) or added markers.
fn assert_clean(s: &TempStore, e: &Engine) {
    let checkout = e.checkout().unwrap();
    // A name conflict shows as `<name>.<CHANGE HASH PREFIX>`.
    let renamed = |part: &str| {
        part.rsplit_once('.').is_some_and(|(_, tail)| {
            tail.len() >= 8
                && tail
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        })
    };
    assert!(
        !checkout.keys().any(|p| p.split('/').any(renamed)),
        "conflict-renamed paths: {:?}",
        checkout.keys().collect::<Vec<_>>()
    );
    assert_eq!(checkout, disk(&s.root));
}

#[test]
fn bucket_change_hash_identical_across_replicas() {
    let stores: Vec<TempStore> = (0..3).map(|i| TempStore::new(&format!("b{i}"))).collect();
    let mut hashes = Vec::new();
    for (i, s) in stores.iter().enumerate() {
        let e = Engine::init_with_id(&s.root, &store_id()).unwrap();
        let lock = e.lock_write().unwrap();
        // Different identities and different unrelated earlier history.
        for k in 0..i {
            add(
                s,
                &e,
                &lock,
                &format!("other{k}/note{i}--x.md"),
                &format!("user{i}"),
            );
        }
        let project = layout::ensure_project(&e, &lock, "rn").unwrap();
        let bucket = layout::ensure_bucket(&e, &lock, "rn", "0bc")
            .unwrap()
            .unwrap();
        hashes.push((project, bucket));
    }
    assert!(hashes.windows(2).all(|w| w[0] == w[1]), "{hashes:?}");
}

#[test]
fn suffixed_bucket_change_hash_identical() {
    let (a, b) = (TempStore::new("sa"), TempStore::new("sb"));
    let ea = Engine::init_with_id(&a.root, &store_id()).unwrap();
    let eb = Engine::init_with_id(&b.root, &store_id()).unwrap();
    let (la, lb) = (ea.lock_write().unwrap(), eb.lock_write().unwrap());
    // Opposite creation orders.
    let a0 = layout::ensure_bucket(&ea, &la, "rn", "0bc").unwrap();
    let a1 = layout::ensure_bucket(&ea, &la, "rn", "0bc.1").unwrap();
    let b1 = layout::ensure_bucket(&eb, &lb, "rn", "0bc.1").unwrap();
    let b0 = layout::ensure_bucket(&eb, &lb, "rn", "0bc").unwrap();
    assert_eq!(a0, b0);
    assert_eq!(a1, b1);
    assert_ne!(a0, a1);
}

#[test]
fn project_dir_change_identical_across_replicas() {
    let (a, b) = (TempStore::new("pa"), TempStore::new("pb"));
    let ea = Engine::init_with_id(&a.root, &store_id()).unwrap();
    let eb = Engine::init_with_id(&b.root, &store_id()).unwrap();
    let la = ea.lock_write().unwrap();
    let lb = eb.lock_write().unwrap();
    add(&b, &eb, &lb, "zz/first--x.md", "bob");
    assert_eq!(
        layout::ensure_project(&ea, &la, "rn").unwrap(),
        layout::ensure_project(&eb, &lb, "rn").unwrap()
    );
    // Another store id is another store: its directories differ too.
    let c = TempStore::new("pc");
    let ec = Engine::init_with_id(&c.root, &StoreId::new([9; 32], 2026)).unwrap();
    let lc = ec.lock_write().unwrap();
    assert_ne!(
        layout::ensure_project(&ec, &lc, "rn").unwrap(),
        layout::ensure_project(&ea, &la, "rn").unwrap()
    );
}

#[test]
fn fixed_change_has_empty_metadata_and_no_signature() {
    let s = TempStore::new("shape");
    let e = Engine::init_with_id(&s.root, &store_id()).unwrap();
    let lock = e.lock_write().unwrap();
    let project = layout::ensure_project(&e, &lock, "rn").unwrap();
    let bucket = layout::ensure_bucket(&e, &lock, "rn", "0bc")
        .unwrap()
        .unwrap();
    let root = e.log(100, false).unwrap();
    assert!(
        root.is_empty(),
        "bookkeeping changes stay out of the log: {root:?}"
    );

    let p = e.change_shape(project).unwrap();
    assert!(p.metadata_empty && !p.unhashed);
    assert_eq!(p.info.authors, vec![Author::new("runes", "")]);
    assert_eq!(p.info.message, "runes: project rn");
    assert_eq!(p.info.timestamp, 1_767_225_600); // 2026-01-01T00:00:00Z
    assert_eq!(
        p.info.deps.len(),
        1,
        "only the root change: {:?}",
        p.info.deps
    );
    assert_eq!(p.info.paths, vec!["rn".to_string()]);

    let b = e.change_shape(bucket).unwrap();
    assert!(b.metadata_empty && !b.unhashed);
    assert_eq!(b.info.authors, vec![Author::new("runes", "")]);
    assert_eq!(b.info.message, "runes: bucket rn/0bc");
    assert_eq!(b.info.timestamp, 1_794_441_600); // 2026-11-12T00:00:00Z
    assert_eq!(b.info.deps, vec![project], "only the project's change");
    assert_eq!(b.info.paths, vec!["rn/0bc".to_string()]);
}

#[test]
fn concurrent_bucket_creation_merges_clean() {
    let stores: Vec<TempStore> = (0..3).map(|i| TempStore::new(&format!("c{i}"))).collect();
    let engines: Vec<Engine> = stores
        .iter()
        .map(|s| Engine::init_with_id(&s.root, &store_id()).unwrap())
        .collect();
    // Each replica starts the same buckets and adds a rune; one also starts
    // the same-day overflow bucket.
    for (i, (s, e)) in stores.iter().zip(&engines).enumerate() {
        let lock = e.lock_write().unwrap();
        add(s, e, &lock, &format!("rn/0bc/r{i}--x.md"), &format!("u{i}"));
        if i == 1 {
            add(s, e, &lock, "rn/0bc.1/s1--x.md", "u1");
        }
    }
    for _ in 0..2 {
        for i in 0..3 {
            for j in 0..3 {
                if i != j {
                    let lock = engines[j].lock_write().unwrap();
                    engines[j].apply_from(&lock, &engines[i]).unwrap();
                }
            }
        }
    }
    let states: Vec<String> = engines
        .iter()
        .map(|e| e.channel_position().unwrap().state)
        .collect();
    assert!(states.windows(2).all(|w| w[0] == w[1]), "{states:?}");
    for (s, e) in stores.iter().zip(&engines) {
        assert_clean(s, e);
        let files = disk(&s.root);
        for rel in [
            "rn/0bc/r0--x.md",
            "rn/0bc/r1--x.md",
            "rn/0bc/r2--x.md",
            "rn/0bc.1/s1--x.md",
        ] {
            assert!(files.contains_key(rel), "{rel} missing: {:?}", files.keys());
        }
    }
}

/// Two replicas initialised separately from the same store id share their
/// root change, so their directories and runes merge cleanly (rn-cjn's
/// fixed root).
#[test]
fn replicas_initialised_separately_from_one_store_id_merge_clean() {
    let (a, b) = (TempStore::new("ia"), TempStore::new("ib"));
    let ea = Engine::init_with_id(&a.root, &store_id()).unwrap();
    let eb = Engine::init_with_id(&b.root, &store_id()).unwrap();
    assert_eq!(ea.store_id().unwrap(), store_id());
    {
        let la = ea.lock_write().unwrap();
        add(&a, &ea, &la, "rn/0bc/aa--x.md", "alice");
        let lb = eb.lock_write().unwrap();
        add(&b, &eb, &lb, "rn/0bc/bb--x.md", "bob");
    }
    sync(&ea, &eb);
    assert_clean(&a, &ea);
    assert_clean(&b, &eb);
    assert_eq!(disk(&a.root), disk(&b.root));
    assert_eq!(disk(&a.root).len(), 2);
}

#[test]
fn bucket_creation_idempotent_when_change_file_exists() {
    let (a, b) = (TempStore::new("da"), TempStore::new("db"));
    let ea = Engine::init_with_id(&a.root, &store_id()).unwrap();
    let eb = Engine::init_with_id(&b.root, &store_id()).unwrap();
    let la = ea.lock_write().unwrap();
    let project = layout::ensure_project(&ea, &la, "rn").unwrap();
    let bucket = layout::ensure_bucket(&ea, &la, "rn", "0bc")
        .unwrap()
        .unwrap();
    // b finds both change files already saved (another process got as far
    // as saving them), but not applied.
    for hash in [project, bucket] {
        let dst = eb.change_file(hash);
        fs::create_dir_all(dst.parent().unwrap()).unwrap();
        fs::copy(ea.change_file(hash), &dst).unwrap();
    }
    let lb = eb.lock_write().unwrap();
    assert_eq!(
        layout::ensure_bucket(&eb, &lb, "rn", "0bc").unwrap(),
        Some(bucket)
    );
    assert!(eb.is_tracked(Path::new("rn/0bc")).unwrap());
    // Again on the same store: nothing new.
    let before = eb.channel_position().unwrap();
    assert_eq!(
        layout::ensure_bucket(&eb, &lb, "rn", "0bc").unwrap(),
        Some(bucket)
    );
    assert_eq!(eb.channel_position().unwrap(), before);
    add(&b, &eb, &lb, "rn/0bc/x1--y.md", "bob");
    assert_clean(&b, &eb);
}

/// The hash is a function of the directory, its parent, the timestamp and
/// the message: change any one and it differs.
#[test]
fn fixed_change_hash_inputs() {
    let s = TempStore::new("inputs");
    let e = Engine::init_with_id(&s.root, &store_id()).unwrap();
    let lock = e.lock_write().unwrap();
    layout::ensure_project(&e, &lock, "rn").unwrap();
    let base = e
        .ensure_dir(
            &lock,
            Path::new("rn/0bc"),
            "runes: bucket rn/0bc",
            1_794_441_600,
        )
        .unwrap();
    let t = TempStore::new("inputs2");
    let f = Engine::init_with_id(&t.root, &store_id()).unwrap();
    let lf = f.lock_write().unwrap();
    layout::ensure_project(&f, &lf, "rn").unwrap();
    let later = f
        .ensure_dir(
            &lf,
            Path::new("rn/0bc"),
            "runes: bucket rn/0bc",
            1_794_441_601,
        )
        .unwrap();
    let u = TempStore::new("inputs3");
    let g = Engine::init_with_id(&u.root, &store_id()).unwrap();
    let lg = g.lock_write().unwrap();
    layout::ensure_project(&g, &lg, "rn").unwrap();
    let message = g
        .ensure_dir(
            &lg,
            Path::new("rn/0bc"),
            "runes: bucket rn/0bc ",
            1_794_441_600,
        )
        .unwrap();
    assert_ne!(base, later);
    assert_ne!(base, message);
    // An existing directory is left alone, whatever the arguments.
    assert_eq!(
        e.ensure_dir(&lock, Path::new("rn/0bc"), "other", 0)
            .unwrap(),
        base
    );
}

/// The control: the same directories created by ordinary records on two
/// replicas are two different changes, and syncing them gives a name
/// conflict (the engine renames one side `<name>.<hash>`).
#[test]
fn ordinary_directory_creation_conflicts() {
    let (a, b) = (TempStore::new("oa"), TempStore::new("ob"));
    let ea = Engine::init_with_id(&a.root, &store_id()).unwrap();
    let eb = Engine::init_with_id(&b.root, &store_id()).unwrap();
    for (s, e, who) in [(&a, &ea, "alice"), (&b, &eb, "bob")] {
        let rel = format!("rn/0bc/{who}--x.md");
        s.write(&rel, &rune(&rel));
        let lock = e.lock_write().unwrap();
        e.record(
            &lock,
            &[PathBuf::from(&rel)],
            &ChangeMeta::new("add", Author::new(who, "")),
        )
        .unwrap();
    }
    sync(&ea, &eb);
    let paths: Vec<String> = ea.checkout().unwrap().into_keys().collect();
    assert!(
        paths.iter().any(|p| p.starts_with("rn.")),
        "expected a name conflict: {paths:?}"
    );
}
