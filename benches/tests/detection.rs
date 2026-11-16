use runes_bench::{detection, fixture, targets::Outcome};
use std::path::PathBuf;

struct Cleanup(PathBuf);
impl Drop for Cleanup {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

#[test]
fn detection_benchmark_measures_all_thousand_and_refuses_unknown_hashes() {
    let root = std::env::temp_dir().join(format!("runes-detection-bench-{}", std::process::id()));
    let _cleanup = Cleanup(root.clone());
    runes_bench::isolate_process(&root.join("home")).unwrap();
    let mut spec = fixture::Spec::new(1000, 0);
    spec.deep_edits = 1;
    let fixture = fixture::ensure(fixture::Tier::Small, &spec, &root.join("fixtures")).unwrap();
    let db = root.join("index.sqlite");
    assert!(matches!(
        detection::run(&fixture.store, &db, 0),
        Outcome::Measured { runs: 30, .. }
    ));
    let path = fixture.store.join(fixture::relpath(1));
    let original = std::fs::read(&path).unwrap();
    let mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
    assert!(matches!(
        detection::run(&fixture.store, &db, 10),
        Outcome::Measured { runs: 30, .. }
    ));
    assert_eq!(std::fs::read(&path).unwrap(), original);
    assert_eq!(std::fs::metadata(&path).unwrap().modified().unwrap(), mtime);
    // A clean native fallback is correct runtime behavior, but must not count
    // as the claimed cached workload or silently time fewer than 1000 files.
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute(
            "UPDATE runes SET recorded = NULL WHERE path = ?1",
            [fixture::relpath(2).to_string_lossy().as_ref()],
        )
        .unwrap();
    assert!(matches!(
        detection::run(&fixture.store, &db, 10),
        Outcome::Errored(_)
    ));
    assert_eq!(std::fs::read(&path).unwrap(), original);
    assert_eq!(std::fs::metadata(&path).unwrap().modified().unwrap(), mtime);
}
