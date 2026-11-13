//! `refs::rewrite` called directly on a store, as the jj migration (rn-uf6)
//! will call it for re-IDs: no CLI involved.
//!
//! The index lives under `RUNES_HOME`, so this binary holds this one test:
//! it sets the variable for its own process only.

use runes_core::config::Store;
use runes_core::engine::{Author, ChangeMeta, Engine};
use runes_core::{index, layout, refs};
use std::fs;
use std::path::PathBuf;

fn rune(id: &str, frontmatter: &str) -> String {
    format!("---\ntask \"{id}\" {{\n  status \"todo\"\n{frontmatter}}}\n---\n\n# {id}\n\nMentions \"{id}\".\n")
}

#[test]
fn refs_rewrite_is_reusable() {
    let root = std::env::temp_dir().join(format!("runes-refs-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    // SAFETY: the only test in this binary; nothing else reads the env.
    unsafe {
        std::env::set_var("RUNES_HOME", root.join("home"));
    }
    let store_path = root.join("store");
    let engine = Engine::init(&store_path).unwrap();
    let files = [
        ("a/old11--old.md", rune("a-old11", "")),
        (
            "a/dep22--dep.md",
            rune("a-dep22", "  dep \"a-old11\"\n  dep \"a-other\"\n"),
        ),
        (
            "b/rel33--rel.md",
            rune(
                "b-rel33",
                "  milestone \"a-old11\"\n  relations {\n    supersedes \"a-old11\"\n  }\n",
            ),
        ),
        ("b/none4--none.md", rune("b-none4", "  dep \"a-old111\"\n")),
    ];
    let lock = engine.lock_write().unwrap();
    for (rel, text) in &files {
        let path = store_path.join(rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, text).unwrap();
        layout::prepare(&engine, &lock, &PathBuf::from(rel)).unwrap();
    }
    let rels: Vec<PathBuf> = files.iter().map(|(r, _)| PathBuf::from(r)).collect();
    engine
        .record(
            &lock,
            &rels,
            &ChangeMeta::new("seed", Author::new("t", "t@x")),
        )
        .unwrap();
    drop(lock);
    let store = Store {
        name: "s".into(),
        path: store_path.clone(),
    };

    // The index knows the referrers of a-old11, across projects.
    let referrers: Vec<(String, String)> = index::referrers(&store, "a-old11")
        .unwrap()
        .into_iter()
        .map(|r| (r.id, r.kind))
        .collect();
    assert_eq!(
        referrers,
        vec![
            ("a-dep22".to_string(), "dep".to_string()),
            ("b-rel33".to_string(), "milestone".to_string()),
            ("b-rel33".to_string(), "supersedes".to_string()),
        ]
    );

    let changed = refs::rewrite(&store, "a-old11", "c-new55").unwrap();
    assert_eq!(
        changed,
        vec![
            PathBuf::from("a/dep22--dep.md"),
            PathBuf::from("b/rel33--rel.md")
        ]
    );
    let dep = fs::read_to_string(store_path.join("a/dep22--dep.md")).unwrap();
    assert!(dep.contains("dep \"c-new55\"\n  dep \"a-other\""), "{dep}");
    let rel = fs::read_to_string(store_path.join("b/rel33--rel.md")).unwrap();
    assert!(rel.contains("milestone \"c-new55\""), "{rel}");
    assert!(rel.contains("supersedes \"c-new55\""), "{rel}");
    // Bodies, prefixes of the id and the renamed rune itself are untouched.
    assert!(rel.contains("Mentions \"b-rel33\"."));
    let none = fs::read_to_string(store_path.join("b/none4--none.md")).unwrap();
    assert_eq!(none, files[3].1);
    // Nothing is recorded: that is the caller's.
    assert_eq!(engine.modified_paths().unwrap(), changed);
    // A second call finds nothing left to rewrite once the index has read
    // the files.
    index::refresh(&store, &changed, None).unwrap();
    assert!(refs::rewrite(&store, "a-old11", "c-new55")
        .unwrap()
        .is_empty());
    let _ = fs::remove_dir_all(&root);
}
