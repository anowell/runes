//! What an embedder (a hub) reads without the CLI (rn-eg2, rn-esd): the
//! index at a location it names, from many threads, the store's recent
//! activity, and the JSON shapes of `runes_core::view`.
//!
//! `RUNES_HOME` points at a directory that must never appear: nothing here
//! may depend on the environment.

use runes_core::config::Store;
use runes_core::engine::{Author, ChangeMeta, Engine, StoreId};
use runes_core::index::{self, CacheFilter, Index, Page};
use runes_core::view::{self, Paths};
use runes_core::{layout, model};
use serde_json::json;
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Once;

fn untouched_home() -> PathBuf {
    std::env::temp_dir().join(format!("runes-view-home-{}", std::process::id()))
}

fn isolate() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        // SAFETY: set once, before any test reads it; every test of this
        // binary wants the same value.
        unsafe { std::env::set_var("RUNES_HOME", untouched_home()) };
    });
}

struct Fixture {
    dir: PathBuf,
    store: Store,
    engine: Engine,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }
}

fn fixture(name: &str) -> Fixture {
    isolate();
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "runes-view-{name}-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&dir);
    let root = dir.join("store");
    fs::create_dir_all(&root).unwrap();
    let engine = Engine::init_with_id(&root, &StoreId::new([4; 32], 2026)).unwrap();
    let store = Store::new("s", root).with_index(dir.join("index").join("s.sqlite"));
    Fixture { dir, store, engine }
}

fn rune(id: &str, title: &str, frontmatter: &str, body: &str) -> String {
    format!("---\ntask \"{id}\" {{\n  status \"todo\"\n{frontmatter}}}\n---\n\n# {title}\n\n{body}")
}

impl Fixture {
    fn rel(&self, short: &str) -> PathBuf {
        let dir = layout::place(&self.store.path, "rn", 2026, layout::today_utc()).unwrap();
        dir.join(format!("{short}--t.md"))
    }

    /// Write and record runes as one commit (a shared batch tag when more
    /// than one).
    fn commit(&self, files: &[(&Path, String)], batch: Option<&str>) {
        let lock = self.engine.lock_write().unwrap();
        for (rel, text) in files {
            layout::prepare(&self.engine, &lock, rel).unwrap();
            fs::write(self.store.path.join(rel), text).unwrap();
        }
        for (rel, _) in files {
            let meta = ChangeMeta {
                batch: batch.map(str::to_string),
                ..ChangeMeta::new("commit", Author::new("Ana", "ana@example.com"))
            };
            self.engine
                .record(&lock, &[rel.to_path_buf()], &meta)
                .unwrap();
        }
    }
}

#[test]
fn the_index_lives_where_the_caller_says() {
    let f = fixture("where");
    let a = f.rel("aaaaa");
    f.commit(&[(&a, rune("rn-aaaaa", "Alpha", "", "x\n"))], None);
    let ix = Index::open(&f.store).unwrap();
    let listing = ix.list(&CacheFilter::default(), &Page::default()).unwrap();
    assert_eq!(listing.rows.len(), 1);
    assert_eq!(listing.rows[0].title, "Alpha");
    assert!(f.dir.join("index").join("s.sqlite").is_file());
    // The module's functions find the same file.
    assert_eq!(
        index::lookup_path(&f.store, "rn-aaaaa").unwrap().as_deref(),
        Some(a.as_path())
    );
    assert_eq!(
        index::cache_path(&f.store).unwrap(),
        f.dir.join("index/s.sqlite")
    );
    assert!(
        !untouched_home().exists(),
        "nothing was written to RUNES_HOME"
    );
}

/// Handles move between threads; many threads read one index file while
/// the store changes, and each catches up.
#[test]
fn index_handles_serve_many_threads() {
    fn send<T: Send>() {}
    send::<Index>();
    let f = fixture("threads");
    let a = f.rel("bbbbb");
    f.commit(&[(&a, rune("rn-bbbbb", "First", "", "x\n"))], None);
    let store = f.store.clone();
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let store = store.clone();
            std::thread::spawn(move || {
                let ix = Index::open(&store).unwrap();
                let mut seen = 0;
                for _ in 0..20 {
                    seen = seen.max(
                        ix.list(&CacheFilter::default(), &Page::default())
                            .unwrap()
                            .rows
                            .len(),
                    );
                    ix.recent(5).unwrap();
                }
                (ix, seen)
            })
        })
        .collect();
    for i in 0..5 {
        let rel = f.rel(&format!("c{i}ccc"));
        f.commit(
            &[(&rel, rune(&format!("rn-c{i}ccc"), "More", "", "y\n"))],
            None,
        );
    }
    for h in handles {
        let (ix, seen) = h.join().unwrap();
        assert!(seen >= 1);
        // A handle made in another thread, used here: caught up.
        let rows = ix
            .list(&CacheFilter::default(), &Page::default())
            .unwrap()
            .rows;
        assert_eq!(rows.len(), 6);
    }
}

#[test]
fn recent_activity_reads_commits_with_their_runes() {
    let f = fixture("recent");
    let a = f.rel("ddddd");
    let b = f.rel("eeeee");
    f.commit(&[(&a, rune("rn-ddddd", "Delta", "", "x\n"))], None);
    f.commit(&[(&b, rune("rn-eeeee", "Echo", "", "x\n"))], None);
    // One commit of both runes: two changes, one batch.
    f.commit(
        &[
            (&a, rune("rn-ddddd", "Delta 2", "", "x\n")),
            (&b, rune("rn-eeeee", "Echo 2", "", "x\n")),
        ],
        Some("tag1"),
    );
    let ix = Index::open(&f.store).unwrap();
    let recent = ix.recent(2).unwrap();
    assert_eq!(recent.len(), 2);
    assert_eq!(recent[0].hashes.len(), 2, "{recent:?}");
    let ids: BTreeSet<_> = recent[0].runes.iter().map(|r| r.id.as_str()).collect();
    assert_eq!(ids, BTreeSet::from(["rn-ddddd", "rn-eeeee"]));
    let titles: BTreeSet<_> = recent[0].runes.iter().map(|r| r.title.as_str()).collect();
    assert_eq!(titles, BTreeSet::from(["Delta 2", "Echo 2"]));
    assert_eq!(recent[1].runes.len(), 1);
    assert_eq!(recent[1].runes[0].id, "rn-eeeee");
    assert_eq!(recent[0].change.authors[0].email, "ana@example.com");
    // Everything, bookkeeping included (the directories, the root).
    let all = index::recent(&f.store, 100).unwrap();
    assert!(all.len() > 3);
    assert!(all.last().unwrap().runes.is_empty());
    assert_eq!(ix.projects().unwrap(), vec![("rn".to_string(), 2)]);
}

/// The shapes: a summary without `path` for a server, references with
/// `deleted`, and comments credited from the history.
#[test]
fn shapes_for_a_server() {
    let f = fixture("shapes");
    let gone = f.rel("fffff");
    let main = f.rel("ggggg");
    f.commit(
        &[(
            &gone,
            rune(
                "rn-fffff",
                "Gone",
                "  archived #true\n  deleted #true\n",
                "x\n",
            ),
        )],
        None,
    );
    let body = "x\n\n## Comments\n\nfirst\n\n---\n\nsecond\n";
    f.commit(
        &[(
            &main,
            rune(
                "rn-ggggg",
                "Main",
                "  dep \"rn-fffff\"\n  relations {\n    informs \"rn-nobody\"\n  }\n",
                body,
            ),
        )],
        None,
    );
    // A server's own handle: no thread-cached index anywhere below.
    let ix = Index::open(&f.store).unwrap();
    let row = ix.settle_path(&main).unwrap().unwrap();
    let summary = view::summary(&f.store, &row, Paths::Omit);
    assert!(summary.get("path").is_none());
    assert_eq!(summary["relPath"], json!(main.to_string_lossy()));
    assert_eq!(
        summary["status"],
        json!({"state": "todo", "substate": null})
    );
    let with_path = view::summary(&f.store, &row, Paths::Absolute);
    assert_eq!(
        with_path["path"],
        json!(f.store.path.join(&main).display().to_string())
    );
    let doc = model::parse_doc(&f.store.path.join(&main)).unwrap();
    let comments = view::comments(&ix, ix.engine(), &main, &doc.body).unwrap();
    assert_eq!(comments.len(), 2);
    assert_eq!(comments[1].text, "second");
    let credited = comments[0].change.as_ref().unwrap();
    assert_eq!(credited.authors[0].email, "ana@example.com");
    let shown = view::show(
        Some(summary),
        view::ShowParts {
            store: &f.store,
            lookup: &ix,
            rel: &main,
            doc: &doc,
            revision: None,
            created_by: None,
            updated_by: None,
            comments: view::comments_json(&comments, &|_| None),
            paths: Paths::Omit,
        },
    )
    .unwrap();
    assert!(shown.get("path").is_none());
    assert_eq!(
        shown["deps"],
        json!([{"id": "rn-fffff", "status": {"state": "todo", "substate": null}, "deleted": true}])
    );
    assert_eq!(
        shown["relations"],
        json!([{"kind": "informs", "id": "rn-nobody", "status": null, "deleted": false}])
    );
    assert_eq!(shown["comments"][0]["text"], "first");
    assert_eq!(
        shown["comments"][0]["authors"],
        json!([{"name": "Ana", "email": "ana@example.com"}])
    );
    let target = view::incoming(&ix, "rn-fffff").unwrap();
    assert_eq!(target, view::incoming(&f.store, "rn-fffff").unwrap());
    assert_eq!(
        target,
        vec![("required-by".to_string(), "rn-ggggg".to_string())]
    );
    let keys: Vec<&str> = shown
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    // Summary keys first, then the detail in the documented order.
    assert_eq!(keys.first(), Some(&"id"));
    assert_eq!(keys.last(), Some(&"body"));
    assert!(!untouched_home().exists());
}

/// `deleted` of a reference is what the store recorded, not what the
/// working file says: a server never has working-copy edits of its own, and
/// a client's unrecorded edit is not yet part of the store.
#[test]
fn deleted_reads_the_recorded_text() {
    let f = fixture("recorded-deleted");
    let live = f.rel("hhhhh");
    let gone = f.rel("iiiii");
    f.commit(
        &[
            (&live, rune("rn-hhhhh", "Live", "", "x\n")),
            (
                &gone,
                rune(
                    "rn-iiiii",
                    "Gone",
                    "  archived #true\n  deleted #true\n",
                    "x\n",
                ),
            ),
        ],
        None,
    );
    let ix = Index::open(&f.store).unwrap();
    assert!(!view::target_deleted(&ix, "rn-hhhhh"));
    assert!(view::target_deleted(&ix, "rn-iiiii"));
    // Working files that disagree with what was recorded, not recorded.
    fs::write(
        f.store.path.join(&live),
        rune(
            "rn-hhhhh",
            "Live",
            "  archived #true\n  deleted #true\n",
            "x\n",
        ),
    )
    .unwrap();
    fs::write(
        f.store.path.join(&gone),
        rune("rn-iiiii", "Gone", "", "x\n"),
    )
    .unwrap();
    for lookup in [&ix as &dyn view::Lookup, &f.store as &dyn view::Lookup] {
        assert!(!view::target_deleted(lookup, "rn-hhhhh"));
        assert!(view::target_deleted(lookup, "rn-iiiii"));
        assert_eq!(
            view::reference(lookup, None, "rn-iiiii")["deleted"],
            json!(true)
        );
    }
    // Nor does a working file that is gone change it.
    fs::remove_file(f.store.path.join(&gone)).unwrap();
    assert!(view::target_deleted(&ix, "rn-iiiii"));
}
