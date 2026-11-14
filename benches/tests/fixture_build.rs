//! A tiny fixture builds through runes-core and records every rune.

use runes_bench::fixture::{self, Spec};
use runes_core::engine::Engine;

/// Removes the test's directory however the test ends.
struct Cleanup(std::path::PathBuf);

impl Drop for Cleanup {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn tiny_fixture_builds_through_core() {
    let root = std::env::temp_dir().join(format!("runes-bench-fixture-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let _cleanup = Cleanup(root.clone());
    // The only test in this binary, so mutating the environment is safe.
    runes_bench::isolate_process(&root.join("home")).unwrap();

    let mut spec = Spec::new(12, 4);
    spec.deep_edits = 3;
    let built = fixture::ensure(fixture::Tier::Small, &spec, &root.join("fixtures")).unwrap();
    assert!(built.build_secs.is_some());
    for i in 1..=spec.runes {
        let text = std::fs::read_to_string(built.store.join(fixture::relpath(i))).unwrap();
        assert!(text.contains(&fixture::token(i)), "{text}");
    }
    assert!(built.store.join(".pijul-runes").is_dir());

    // One import change (12 runes < one chunk) plus one change per edit.
    let engine = Engine::open(&built.store).unwrap();
    let log = engine.log(100, false).unwrap();
    assert_eq!(log.len(), 1 + spec.edits + spec.deep_edits, "{log:?}");
    let deep = engine
        .history(&fixture::relpath(fixture::DEEP_RUNE), 100)
        .unwrap();
    assert!(deep.len() > spec.deep_edits, "{deep:?}");
    assert!(engine.changed_paths().unwrap().is_empty());

    // The second call reuses the cache.
    let again = fixture::ensure(fixture::Tier::Small, &spec, &root.join("fixtures")).unwrap();
    assert!(again.build_secs.is_none());
    assert_eq!(again.store, built.store);
}
