//! The CLI on the bucketed layout (rn-6at): where new runes land, that a
//! rune keeps its directory, pre-bucket stores, and two processes starting
//! the next bucket at once.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Output;

mod support;
use runes_core::engine::{Author, ChangeMeta, Engine};
use runes_core::layout;
use support::TestEnv;

struct Store {
    env: TestEnv,
    path: PathBuf,
}

fn setup(name: &str) -> Store {
    let env = TestEnv::new(name);
    let path = env.home().join(".runes").join("stores").join("test");
    let out = env
        .runes()
        .args(["store", "init", "test", "--default", "--path"])
        .arg(&path)
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    Store { env, path }
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).to_string()
}

impl Store {
    fn ok(&self, args: &[&str]) -> String {
        let out = self.env.runes().args(args).output().unwrap();
        assert!(
            out.status.success(),
            "runes {} failed:\n{}",
            args.join(" "),
            stderr(&out)
        );
        String::from_utf8_lossy(&out.stdout).to_string()
    }

    fn new_rune(&self, project: &str, title: &str) -> String {
        let out = self.ok(&[
            "new",
            "--project",
            &format!("test:{project}"),
            title,
            "--commit",
            "--json",
        ]);
        let json: serde_json::Value = serde_json::from_str(&out).unwrap();
        json["id"].as_str().unwrap().to_string()
    }

    /// The rune's store-relative path, as `show --json` reports it.
    fn rel(&self, id: &str) -> PathBuf {
        let out = self.ok(&["show", &format!("test:{id}"), "--json"]);
        let json: serde_json::Value = serde_json::from_str(&out).unwrap();
        PathBuf::from(json["relPath"].as_str().unwrap())
    }

    fn engine(&self) -> Engine {
        Engine::open(&self.path).unwrap()
    }

    fn assert_clean(&self) {
        let pending = self.engine().changed_paths().unwrap();
        assert!(pending.is_empty(), "unrecorded: {pending:?}");
        // A name conflict shows as `<name>.<CHANGE HASH PREFIX>`.
        let renamed = |part: &str| {
            part.rsplit_once('.').is_some_and(|(_, tail)| {
                tail.len() >= 8
                    && tail
                        .bytes()
                        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            })
        };
        let checkout = self.engine().checkout().unwrap();
        assert!(
            !checkout.keys().any(|p| p.split('/').any(renamed)),
            "name conflict: {:?}",
            checkout.keys().collect::<Vec<_>>()
        );
    }
}

fn today_bucket(store: &Path) -> String {
    let epoch = Engine::open(store).unwrap().store_id().unwrap().epoch_year;
    layout::Bucket::new(layout::today_utc(), 0).name(epoch)
}

#[test]
fn new_rune_lands_in_todays_bucket_with_a_five_char_id() {
    let s = setup("layout-new");
    let id = s.new_rune("proj", "First rune");
    let short = id.strip_prefix("proj-").unwrap();
    assert_eq!(short.len(), 5, "{id}");
    let bucket = today_bucket(&s.path);
    assert_eq!(
        s.rel(&id),
        Path::new("proj")
            .join(&bucket)
            .join(format!("{short}--first-rune.md"))
    );
    // The bucket and project directories are bookkeeping changes: tracked,
    // and absent from the log.
    let e = s.engine();
    assert!(e.is_tracked(&Path::new("proj").join(&bucket)).unwrap());
    // (The person's key claim, rn-zoy, is a change of its own.)
    let log = e.log(10, false).unwrap();
    let log: Vec<_> = log
        .iter()
        .filter(|c| !c.message.starts_with("Key of "))
        .collect();
    assert_eq!(log.len(), 1, "{log:?}");
    // A milestone and its child share the bucket.
    let m = s.ok(&[
        "new",
        "--project",
        "test:proj",
        "Release",
        "--kind",
        "milestone",
        "--commit",
        "--json",
    ]);
    let m: serde_json::Value = serde_json::from_str(&m).unwrap();
    let m = m["id"].as_str().unwrap().to_string();
    assert_eq!(m.len(), "proj-".len() + 5, "{m}");
    let child = s.ok(&[
        "new",
        "--project",
        "test:proj",
        "Child",
        "--parent",
        &m,
        "--commit",
        "--json",
    ]);
    let child: serde_json::Value = serde_json::from_str(&child).unwrap();
    let child_rel = s.rel(child["id"].as_str().unwrap());
    assert_eq!(
        child_rel.parent().unwrap(),
        s.rel(&m).parent().unwrap(),
        "child sits in the milestone's container"
    );
    assert!(child_rel.starts_with(Path::new("proj").join(&bucket)));
    s.assert_clean();
}

#[test]
fn rune_keeps_bucket_on_retitle_close_archive() {
    let s = setup("layout-keep");
    let id = s.new_rune("proj", "Before");
    let target = format!("test:{id}");
    let dir = s.rel(&id).parent().unwrap().to_path_buf();
    s.ok(&["edit", &target, "--title", "After the rename"]);
    let renamed = s.rel(&id);
    assert_eq!(renamed.parent().unwrap(), dir);
    assert!(renamed.to_string_lossy().ends_with("--after-the-rename.md"));
    s.ok(&["edit", &target, "--status", "closed"]);
    s.ok(&["archive", &target]);
    let archived = s.rel(&id);
    assert_eq!(archived, renamed, "archive keeps the path");
    assert!(fs::read_to_string(s.path.join(&archived))
        .unwrap()
        .contains("archived #true"));
    let listed = s.ok(&["list", "--all", "--store", "test", "--project", "proj"]);
    assert!(!listed.contains(&id), "archived rune listed: {listed}");
    let only = s.ok(&[
        "list",
        "--all",
        "--archived",
        "--store",
        "test",
        "--project",
        "proj",
    ]);
    assert!(only.contains(&id), "{only}");
    // Into another project: that project's latest bucket, new id prefix.
    s.ok(&["move", &target, "--project", "test:other"]);
    let moved_id = id.replacen("proj-", "other-", 1);
    let moved = s.rel(&moved_id);
    assert_eq!(
        moved.parent().unwrap(),
        Path::new("other").join(today_bucket(&s.path))
    );
    s.assert_clean();
}

/// A store written before buckets: its flat runes stay where they are and
/// keep working; new runes go into buckets under the same project.
#[test]
fn flat_store_keeps_working_and_new_runes_are_bucketed() {
    let s = setup("layout-flat");
    let rel = PathBuf::from("proj/abc--legacy-rune.md");
    fs::create_dir_all(s.path.join("proj")).unwrap();
    fs::write(
        s.path.join(&rel),
        "---\ntask \"proj-abc\" {\n  status \"todo\"\n}\n---\n\n# Legacy rune\n",
    )
    .unwrap();
    {
        // Recorded the pre-bucket way: the project directory by an
        // ordinary change.
        let e = s.engine();
        let lock = e.lock_write().unwrap();
        e.record(
            &lock,
            std::slice::from_ref(&rel),
            &ChangeMeta::new("old", Author::new("o", "")),
        )
        .unwrap()
        .unwrap();
    }
    assert_eq!(s.rel("proj-abc"), rel);
    s.ok(&["comment", "test:proj-abc", "-m", "still here"]);
    s.ok(&["edit", "test:proj-abc", "--status", "wip"]);
    assert_eq!(s.rel("proj-abc"), rel);
    let id = s.new_rune("proj", "New one");
    assert_eq!(
        s.rel(&id).parent().unwrap(),
        Path::new("proj").join(today_bucket(&s.path))
    );
    let all = s.ok(&["list", "--all", "--store", "test", "--project", "proj"]);
    assert!(all.contains("proj-abc") && all.contains(&id), "{all}");
    s.assert_clean();
}

/// Two processes each add a rune when today's bucket is full: both land in
/// `.1`, whose directory change is made once, with no conflict.
#[test]
fn concurrent_new_starts_the_next_bucket_once() {
    let s = setup("layout-race");
    let first = s.new_rune("proj", "Seed");
    let bucket_rel = s.rel(&first).parent().unwrap().to_path_buf();
    let bucket = s.path.join(&bucket_rel);
    {
        // Fill the bucket with recorded runes.
        let mut batch = Vec::new();
        for i in 1..layout::BUCKET_CAPACITY {
            let rel = bucket_rel.join(format!("f{i:04}--filler.md"));
            fs::write(
                s.path.join(&rel),
                format!("---\ntask \"proj-f{i:04}\" {{\n  status \"todo\"\n}}\n---\n\n# F\n"),
            )
            .unwrap();
            batch.push(rel);
        }
        let e = s.engine();
        let lock = e.lock_write().unwrap();
        e.record(
            &lock,
            &batch,
            &ChangeMeta::new("fill", Author::new("f", "")),
        )
        .unwrap();
    }
    assert_eq!(
        fs::read_dir(&bucket).unwrap().count(),
        layout::BUCKET_CAPACITY
    );
    let children: Vec<_> = (0..4)
        .map(|i| {
            s.env
                .runes()
                .args(["new", "--project", "test:proj", &format!("Racer {i}")])
                .args(["--commit", "--json"])
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    let overflow = format!("{}.1", bucket_rel.file_name().unwrap().to_string_lossy());
    for child in children {
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "{}", stderr(&out));
        let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        let path = PathBuf::from(json["path"].as_str().unwrap());
        let dir = path
            .parent()
            .unwrap()
            .file_name()
            .unwrap()
            .to_string_lossy();
        assert_eq!(dir, overflow, "{path:?}");
    }
    let e = s.engine();
    assert!(e.is_tracked(&bucket_rel.with_file_name(&overflow)).unwrap());
    s.assert_clean();
}

fn spawn_new(s: &Store, title: &str, extra: &[&str], agent: bool) -> std::process::Child {
    let mut cmd = s.env.runes();
    cmd.args(["new", "--project", "test:proj", title, "--json"])
        .args(extra)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    if agent {
        // A detected agent gets an uncommitted draft.
        cmd.env("CLAUDECODE", "1");
    }
    cmd.spawn().unwrap()
}

/// Same `--id` from several processes at once: the id check and the write
/// happen under the store's write lock, so exactly one wins.
#[test]
fn concurrent_new_with_the_same_id_creates_it_once() {
    let s = setup("layout-same-id");
    s.new_rune("proj", "Seed");
    let children: Vec<_> = (0..8)
        .map(|i| {
            spawn_new(
                &s,
                &format!("Same {i}"),
                &["--id", "dupe1", "--commit"],
                false,
            )
        })
        .collect();
    let mut won = 0;
    for child in children {
        let out = child.wait_with_output().unwrap();
        if out.status.success() {
            won += 1;
        } else {
            assert!(stderr(&out).contains("already exists"), "{}", stderr(&out));
        }
    }
    assert_eq!(won, 1);
    assert_eq!(layout::resolve(&s.path, "proj-dupe1").unwrap().len(), 1);
    s.assert_clean();
}

/// Generated ids from several processes at once, committed and drafts
/// mixed: all succeed, all distinct, each in its own file.
#[test]
fn concurrent_new_without_id_gets_distinct_ids() {
    let s = setup("layout-distinct");
    s.new_rune("proj", "Seed");
    let children: Vec<_> = (0..8)
        .map(|i| spawn_new(&s, &format!("Racer {i}"), &[], i % 2 == 0))
        .collect();
    let mut ids = std::collections::BTreeSet::new();
    for child in children {
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "{}", stderr(&out));
        let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        let id = json["id"].as_str().unwrap().to_string();
        assert_eq!(layout::resolve(&s.path, &id).unwrap().len(), 1, "{id}");
        ids.insert(id);
    }
    assert_eq!(ids.len(), 8, "{ids:?}");
}

/// `commit <id> <id>` records just those runes, one change each; edits of
/// different shapes (insert mid-file, delete a line) land as written.
#[test]
fn commit_several_ids_records_one_change_each() {
    let s = setup("layout-commit-many");
    let a = s.new_rune("proj", "Alpha");
    let b = s.new_rune("proj", "Beta");
    let c = s.new_rune("proj", "Gamma");
    let (pa, pb, pc) = (
        s.path.join(s.rel(&a)),
        s.path.join(s.rel(&b)),
        s.path.join(s.rel(&c)),
    );
    let ta = fs::read_to_string(&pa)
        .unwrap()
        .replacen("# Alpha\n", "# Alpha\n\nInserted.\n", 1);
    let tb: String = fs::read_to_string(&pb)
        .unwrap()
        .lines()
        .filter(|l| !l.starts_with("## Acceptance"))
        .map(|l| format!("{l}\n"))
        .collect();
    let tc = fs::read_to_string(&pc).unwrap() + "draft\n";
    fs::write(&pa, &ta).unwrap();
    fs::write(&pb, &tb).unwrap();
    fs::write(&pc, &tc).unwrap();
    let before = s.engine().log(100, false).unwrap().len();
    s.ok(&["commit", &format!("test:{a}"), &format!("test:{b}")]);
    let e = s.engine();
    assert_eq!(e.log(100, false).unwrap().len(), before + 2);
    assert_eq!(e.recorded_text(&s.rel(&a)).unwrap().unwrap(), ta);
    assert_eq!(e.recorded_text(&s.rel(&b)).unwrap().unwrap(), tb);
    assert!(e.is_modified(&s.rel(&c)).unwrap(), "c was not named");
}
