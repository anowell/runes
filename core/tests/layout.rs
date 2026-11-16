//! Layout (rn-6at): id → path by file names, placement into buckets, and
//! buckets filled from two replicas at once.

use runes_core::engine::{Author, ChangeMeta, Engine, StoreId};
use runes_core::layout::{self, Bucket, BUCKET_CAPACITY};
use runes_core::model;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

struct Temp {
    root: PathBuf,
}

impl Temp {
    fn new(name: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "runes-layout-{name}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        Self { root }
    }
    fn write(&self, rel: &str) {
        let path = self.root.join(rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, rune(rel)).unwrap();
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

fn rune(rel: &str) -> String {
    let id = layout::path_id(Path::new(rel)).unwrap_or_else(|| "rn-none".into());
    format!("---\ntask \"{id}\" {{\n  status \"todo\"\n}}\n---\n\n# {rel}\n")
}

fn paths(v: &[&str]) -> Vec<PathBuf> {
    v.iter().map(PathBuf::from).collect()
}

/// A project in buckets, with a milestone and its child, plus runes from
/// before buckets: flat under the project and under `_archive/`.
fn mixed_store() -> Temp {
    let t = Temp::new("mixed");
    for rel in [
        "rn/0bc/abcde--first.md",
        "rn/0bc/abd--three-char.md",
        "rn/0bc/mlstn--release/_milestone.md",
        "rn/0bc/mlstn--release/child--in-milestone.md",
        "rn/0bc.1/fghij--overflow.md",
        "rn/0bd/klmno--next-day.md",
        "rn/old--flat.md",
        "rn/_archive/arc--archived.md",
        "rn/_archive/mold--old-milestone/_milestone.md",
    ] {
        t.write(rel);
    }
    fs::create_dir_all(t.root.join("rn/.kinds")).unwrap();
    fs::write(t.root.join("rn/.kinds/abcde--trap.md"), "not a rune").unwrap();
    t
}

#[test]
fn resolve_reads_no_documents() {
    let t = mixed_store();
    let before = model::parse_count();
    let cases = [
        ("rn-abcde", vec!["rn/0bc/abcde--first.md"]),
        ("rn-mlstn", vec!["rn/0bc/mlstn--release/_milestone.md"]),
        (
            "rn-child",
            vec!["rn/0bc/mlstn--release/child--in-milestone.md"],
        ),
        ("rn-fghij", vec!["rn/0bc.1/fghij--overflow.md"]),
        ("rn-klmno", vec!["rn/0bd/klmno--next-day.md"]),
        ("rn-old", vec!["rn/old--flat.md"]),
        ("rn-arc", vec!["rn/_archive/arc--archived.md"]),
        (
            "rn-mold",
            vec!["rn/_archive/mold--old-milestone/_milestone.md"],
        ),
        ("rn-abc", vec![]),
        ("rn-nope", vec![]),
        ("zz-abcde", vec![]),
    ];
    for (id, want) in cases {
        assert_eq!(layout::resolve(&t.root, id).unwrap(), paths(&want), "{id}");
    }
    assert_eq!(model::parse_count(), before, "resolve parsed a document");
}

#[test]
fn batch_resolution_matches_independent_filename_lookups() {
    let t = mixed_store();
    for rel in [
        "rn/0bd/abcde--unrecorded-duplicate.md",
        "rn/_archive/child--conflicted.md",
        "zz/0bd/abcde--other-project.md",
        "rn/0bd/abcde--extra--long-id.md",
    ] {
        t.write(rel);
        fs::write(t.root.join(rel), ">>>>>>> 0\nnot parseable frontmatter\n").unwrap();
    }
    // The filename filter, not parsing or an index, must find every holder.
    // Overlapping accepted prefixes preserve the single-ID resolver semantics.
    let ids = [
        "rn-abcde",
        "rn-abcde--extra",
        "rn-child",
        "rn-mlstn",
        "rn-mold",
        "rn-old",
        "rn-arc",
        "rn-nope",
        "zz-abcde",
        "zz-nope",
        "rn-abcde",
    ];
    let before = model::parse_count();
    let batch = layout::resolve_many(&t.root, ids).unwrap();
    for id in ids {
        assert_eq!(batch[id], layout::resolve(&t.root, id).unwrap(), "{id}");
    }
    assert_eq!(batch["rn-abcde"].len(), 3);
    assert_eq!(batch["rn-child"].len(), 2);
    assert_eq!(model::parse_count(), before);
    assert!(layout::resolve_many(&t.root, []).unwrap().is_empty());
    assert!(layout::resolve_many(&t.root, ["invalid"]).is_err());
}

#[cfg(target_os = "linux")]
#[test]
fn batch_resolution_keeps_the_same_non_utf8_filename_filter() {
    use std::os::unix::ffi::OsStrExt;
    let t = mixed_store();
    let name = std::ffi::OsStr::from_bytes(b"abcde--\xff--draft.md");
    fs::write(t.root.join("rn/0bd").join(name), "draft").unwrap();
    let ids = ["rn-abcde", "rn-abcde--\u{fffd}"];
    let batch = layout::resolve_many(&t.root, ids).unwrap();
    for id in ids {
        assert_eq!(batch[id], layout::resolve(&t.root, id).unwrap(), "{id}");
    }
}

#[test]
fn three_char_ids_still_resolve() {
    let t = mixed_store();
    assert_eq!(
        layout::resolve_one(&t.root, "rn-abd").unwrap(),
        PathBuf::from("rn/0bc/abd--three-char.md")
    );
    assert_eq!(
        layout::resolve_one(&t.root, "rn-old").unwrap(),
        PathBuf::from("rn/old--flat.md")
    );
    assert!(model::parse_full_id("rn-abd").is_ok());
    assert!(model::parse_full_id("rn-abcdefgh").is_ok());
}

#[test]
fn duplicate_id_is_reported_with_paths() {
    let t = mixed_store();
    t.write("rn/0bd/abcde--copy.md");
    let err = layout::resolve_one(&t.root, "rn-abcde")
        .unwrap_err()
        .to_string();
    assert!(err.contains("Duplicate id 'rn-abcde'"), "{err}");
    assert!(err.contains("rn/0bc/abcde--first.md"), "{err}");
    assert!(err.contains("rn/0bd/abcde--copy.md"), "{err}");
    let missing = layout::resolve_one(&t.root, "rn-zzzzz")
        .unwrap_err()
        .to_string();
    assert!(missing.contains("No file found"), "{missing}");
}

#[test]
fn place_fills_the_latest_bucket_then_starts_today() {
    let t = Temp::new("place");
    let today = jiff::civil::date(2026, 11, 12);
    // An empty project starts today's bucket.
    assert_eq!(
        layout::place(&t.root, "rn", 2026, today).unwrap(),
        PathBuf::from("rn/0bc")
    );
    // The latest bucket by date, not by name order or mtime.
    t.write("rn/09u/a1--x.md");
    t.write("rn/0a1/a2--x.md");
    assert_eq!(
        layout::place(&t.root, "rn", 2026, today).unwrap(),
        PathBuf::from("rn/0a1")
    );
    for i in 0..BUCKET_CAPACITY - 1 {
        t.write(&format!("rn/0a1/f{i}--x.md"));
    }
    assert_eq!(
        layout::place(&t.root, "rn", 2026, today).unwrap(),
        PathBuf::from("rn/0bc")
    );
    // Full today: `.1`.
    fs::rename(t.root.join("rn/0a1"), t.root.join("rn/0bc")).unwrap();
    assert_eq!(
        layout::place(&t.root, "rn", 2026, today).unwrap(),
        PathBuf::from("rn/0bc.1")
    );
    // Hidden entries do not count.
    assert_eq!(
        layout::project_ids(&t.root, "rn").unwrap().len(),
        BUCKET_CAPACITY + 1
    );
}

/// Two replicas each add the 1000th rune: the bucket holds 1001, nothing
/// moves. Then each independently starts the same-day overflow bucket `.1`:
/// the same change, and the sync is clean.
#[test]
fn bucket_overfill_accepted() {
    let today = jiff::civil::date(2026, 11, 12);
    let id = StoreId::new([3; 32], 2026);
    let (a, b) = (Temp::new("oa"), Temp::new("ob"));
    let ea = Engine::init_with_id(&a.root, &id).unwrap();
    let eb = Engine::init_with_id(&b.root, &id).unwrap();
    let meta = |who: &str| ChangeMeta::new("add", Author::new(who, ""));
    {
        let la = ea.lock_write().unwrap();
        let bucket = layout::place(&a.root, "rn", 2026, today).unwrap();
        assert_eq!(bucket, PathBuf::from("rn/0bc"));
        let mut batch = Vec::new();
        for i in 0..BUCKET_CAPACITY - 1 {
            let rel = bucket.join(format!("f{i:04}--x.md"));
            a.write(&rel.to_string_lossy());
            batch.push(rel);
        }
        layout::prepare(&ea, &la, &batch[0]).unwrap();
        ea.record(&la, &batch, &meta("alice")).unwrap();
        let lb = eb.lock_write().unwrap();
        eb.apply_from(&lb, &ea).unwrap();
    }
    let add = |t: &Temp, e: &Engine, short: &str| -> PathBuf {
        let lock = e.lock_write().unwrap();
        let bucket = layout::place(&t.root, "rn", 2026, today).unwrap();
        let rel = bucket.join(format!("{short}--x.md"));
        t.write(&rel.to_string_lossy());
        layout::prepare(e, &lock, &rel).unwrap();
        e.record(&lock, std::slice::from_ref(&rel), &meta(short))
            .unwrap();
        rel
    };
    assert_eq!(add(&a, &ea, "aaaaa"), PathBuf::from("rn/0bc/aaaaa--x.md"));
    assert_eq!(add(&b, &eb, "bbbbb"), PathBuf::from("rn/0bc/bbbbb--x.md"));
    let sync = || {
        let (la, lb) = (ea.lock_write().unwrap(), eb.lock_write().unwrap());
        eb.apply_from(&lb, &ea).unwrap();
        ea.apply_from(&la, &eb).unwrap();
    };
    sync();
    for t in [&a, &b] {
        assert_eq!(fs::read_dir(t.root.join("rn/0bc")).unwrap().count(), 1001);
    }
    // Both now see a full bucket and start `.1` on their own.
    assert_eq!(add(&a, &ea, "ccccc"), PathBuf::from("rn/0bc.1/ccccc--x.md"));
    assert_eq!(add(&b, &eb, "ddddd"), PathBuf::from("rn/0bc.1/ddddd--x.md"));
    sync();
    for (t, e) in [(&a, &ea), (&b, &eb)] {
        let checkout = e.checkout().unwrap();
        assert!(checkout.contains_key("rn/0bc.1/ccccc--x.md"));
        assert!(checkout.contains_key("rn/0bc.1/ddddd--x.md"));
        assert!(
            !checkout
                .keys()
                .any(|p| p.starts_with("rn/0bc.1.") || p.starts_with("rn.")),
            "name conflict: {:?}",
            checkout.keys().filter(|p| !p.starts_with("rn/0bc/"))
        );
        assert!(
            e.changed_paths().unwrap().is_empty(),
            "{}",
            t.root.display()
        );
    }
    assert_eq!(
        ea.channel_position().unwrap().state,
        eb.channel_position().unwrap().state
    );
}

#[test]
fn bucket_names_round_trip_across_years() {
    let mut date = jiff::civil::date(2026, 1, 1);
    for _ in 0..(366 * 40) {
        let b = Bucket::new(date, 0);
        assert_eq!(Bucket::parse(&b.name(2026), 2026), Some(b), "{date}");
        date = date.tomorrow().unwrap();
    }
}
