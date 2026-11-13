//! Property test for revision reads (rn-cjn review finding 1): random
//! histories of creates, edits anywhere in a file (replace, insert, delete a
//! line), moves, deletes and delete-then-recreate at the same path, checked
//! against a snapshot model after every change. A file's identity follows
//! its moves; a file recreated at a deleted file's path is a new identity.
//!
//! `RUNES_REVISION_SEEDS` and `RUNES_REVISION_STEPS` scale the run.

use runes_core::engine::{Author, ChangeHash, ChangeMeta, Engine};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

fn meta(message: &str) -> ChangeMeta {
    ChangeMeta::new(message, Author::new("Test User", "test@runes.dev"))
}

fn env_or(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn text(lines: &[String]) -> String {
    lines.join("\n") + "\n"
}

/// One recorded change and every identity's text right after it.
struct Snap {
    hash: ChangeHash,
    texts: BTreeMap<usize, Option<String>>,
    what: String,
}

struct Model {
    /// identity -> (current path, lines)
    live: BTreeMap<usize, (String, Vec<String>)>,
    ever: Vec<usize>,
    /// Snapshot indices of the changes that touched each identity.
    touches: BTreeMap<usize, Vec<usize>>,
    snaps: Vec<Snap>,
    deleted_paths: Vec<String>,
}

fn run_seed(seed: u64, steps: usize) -> Vec<String> {
    let root = std::env::temp_dir().join(format!("runes-revisions-{}-{seed}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(root.join("rn/sub")).unwrap();
    let e = Engine::init(&root).unwrap();
    let lock = e.lock_write().unwrap();
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut m = Model {
        live: BTreeMap::new(),
        ever: Vec::new(),
        touches: BTreeMap::new(),
        snaps: Vec::new(),
        deleted_paths: Vec::new(),
    };
    let mut next_id = 0usize;
    for step in 0..steps {
        let op = rng.below(12);
        let (id, hash, what) = if m.live.is_empty() || op == 0 || (op == 1 && m.live.len() < 4) {
            let id = next_id;
            next_id += 1;
            // Delete-and-recreate: a new file at a deleted file's path.
            let path = if op == 0 && !m.deleted_paths.is_empty() {
                m.deleted_paths.remove(rng.below(m.deleted_paths.len()))
            } else {
                format!("rn/r{id}--t{step}.md")
            };
            let lines: Vec<String> = (0..6).map(|i| format!("id{id} line{i} s{step}")).collect();
            fs::write(root.join(&path), text(&lines)).unwrap();
            let hash = e.record(&lock, &[PathBuf::from(&path)], &meta("create"));
            let what = format!("create {id} at {path}");
            m.live.insert(id, (path, lines));
            m.ever.push(id);
            (id, hash, what)
        } else {
            let ids: Vec<usize> = m.live.keys().copied().collect();
            let id = ids[rng.below(ids.len())];
            let (path, lines) = m.live.get_mut(&id).unwrap();
            match op {
                2..=7 => {
                    // Anywhere in the file, so edits rarely depend on each other.
                    let n = lines.len();
                    match rng.below(3) {
                        0 => lines[rng.below(n)] = format!("id{id} edit s{step}"),
                        1 => lines.insert(rng.below(n + 1), format!("id{id} ins s{step}")),
                        _ if n > 2 => {
                            lines.remove(rng.below(n));
                        }
                        _ => lines.push(format!("id{id} add s{step}")),
                    }
                    fs::write(root.join(&*path), text(lines)).unwrap();
                    let hash = e.record(&lock, &[PathBuf::from(&*path)], &meta("edit"));
                    (id, hash, format!("edit {id}"))
                }
                8 | 9 => {
                    let to = if rng.below(2) == 0 {
                        format!("rn/r{id}--m{step}.md")
                    } else {
                        format!("rn/sub/r{id}--m{step}.md")
                    };
                    e.move_path(&lock, Path::new(&*path), Path::new(&to))
                        .unwrap();
                    let hash = e.record(&lock, &[PathBuf::from(&to)], &meta("move"));
                    let what = format!("move {id} {path} -> {to}");
                    *path = to;
                    (id, hash, what)
                }
                _ => {
                    let path = path.clone();
                    let hash = e.delete_path(&lock, Path::new(&path), &meta("delete"));
                    m.live.remove(&id);
                    m.deleted_paths.push(path.clone());
                    (id, hash, format!("delete {id} at {path}"))
                }
            }
        };
        let Some(hash) = hash.unwrap() else { continue };
        let texts = m
            .ever
            .iter()
            .map(|i| (*i, m.live.get(i).map(|(_, l)| text(l))))
            .collect();
        m.touches.entry(id).or_default().push(m.snaps.len());
        m.snaps.push(Snap { hash, texts, what });
    }
    drop(lock);

    let before = e.channel_position().unwrap();
    let mut fails = Vec::new();
    let mut fail = |msg: String| {
        if fails.len() < 8 {
            fails.push(format!("seed {seed}: {msg}"));
        }
    };
    let ids: Vec<(usize, String)> = m.live.iter().map(|(i, (p, _))| (*i, p.clone())).collect();
    for (id, path) in &ids {
        let path = Path::new(path);
        for (k, snap) in m.snaps.iter().enumerate() {
            let want = snap.texts.get(id).cloned().flatten();
            match e.file_at(path, snap.hash, true) {
                Ok(got) if got == want => {}
                got => fail(format!(
                    "id {id} after #{k} ({}): want {want:?}, got {got:?}",
                    snap.what
                )),
            }
            let want_before = k
                .checked_sub(1)
                .and_then(|j| m.snaps[j].texts.get(id).cloned().flatten());
            match e.file_at(path, snap.hash, false) {
                Ok(got) if got == want_before => {}
                got => fail(format!(
                    "id {id} before #{k} ({}): want {want_before:?}, got {got:?}",
                    snap.what
                )),
            }
        }
        // The file's own versions, newest first, at the tip.
        let own = m.touches.get(id).cloned().unwrap_or_default();
        let want: Vec<(ChangeHash, Option<String>)> = own
            .iter()
            .rev()
            .map(|&k| (m.snaps[k].hash, m.snaps[k].texts[id].clone()))
            .collect();
        match e.file_versions(path, usize::MAX) {
            Ok(got) => {
                let got: Vec<_> = got.into_iter().map(|(i, t)| (i.hash, t)).collect();
                if got != want {
                    fail(format!("id {id} file_versions: want {want:?}, got {got:?}"));
                }
            }
            Err(err) => fail(format!("id {id} file_versions: {err}")),
        }
        // The text and line credits as of each of the file's own changes.
        for &k in &own {
            let want = m.snaps[k].texts[id].clone();
            match e.annotate(path, Some(m.snaps[k].hash)) {
                Ok(got) => {
                    let got_text = got.as_ref().map(|a| a.text.clone());
                    if got_text != want {
                        fail(format!(
                            "id {id} annotate #{k}: want {want:?}, got {got_text:?}"
                        ));
                    }
                    let lines = want.as_deref().map_or(0, |t| t.lines().count());
                    let credited: usize = got
                        .map(|a| a.credits.iter().map(|c| c.lines.len()).sum())
                        .unwrap_or(0);
                    if credited != lines {
                        fail(format!(
                            "id {id} annotate #{k}: {credited} of {lines} lines credited"
                        ));
                    }
                }
                Err(err) => fail(format!("id {id} annotate #{k}: {err}")),
            }
        }
    }
    // Reads commit nothing.
    assert_eq!(
        e.channel_position().unwrap(),
        before,
        "seed {seed}: a read changed the channel"
    );
    let _ = fs::remove_dir_all(&root);
    fails
}

#[test]
fn revision_reads_match_a_model_of_random_histories() {
    let seeds = env_or("RUNES_REVISION_SEEDS", 8) as u64;
    let steps = env_or("RUNES_REVISION_STEPS", 60);
    let mut fails = Vec::new();
    for seed in 1..=seeds {
        fails.extend(run_seed(seed, steps));
    }
    assert!(
        fails.is_empty(),
        "{} mismatches:\n{}",
        fails.len(),
        fails.join("\n")
    );
}
