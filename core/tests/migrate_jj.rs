//! The jj -> Pijul migration (rn-uf6), on small jj stores built here with
//! jj-lib. No jj binary, no network, no home directory.
#![cfg(feature = "migrate-jj")]

use runes_core::engine::Engine;
use runes_core::identity::Identity;
use runes_core::migrate::plan::{self, DuplicateClass};
use runes_core::migrate::run::{self, Hooks, Outcome, Params};
use runes_core::migrate::testkit::{rune, tree_checksum, JjBuilder};
use runes_core::migrate::{cutover, Blobs, Change, CommitIn, Uncommitted};
use runes_core::Result;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

const DAY: i64 = 86_400;
/// 2026-03-01T10:00:00Z
const T0: i64 = 1_772_359_200;
const ANN: (&str, &str) = ("Ann", "ann@example.com");
const CLAUDE: (&str, &str) = ("claude@agents.localhost", "claude@agents.localhost");
const CODEX: (&str, &str) = (
    "codex (on behalf of bo@example.com)",
    "codex@agents.localhost",
);

struct Home {
    _tmp: TempDir,
    root: PathBuf,
}

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

impl Home {
    fn new(name: &str) -> Self {
        let mut bytes = [0u8; 8];
        runes_core::engine::os_random(&mut bytes).unwrap();
        let root = std::env::temp_dir().join(format!(
            "runes-migrate-{name}-{}",
            bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()
        ));
        fs::create_dir_all(root.join("stores")).unwrap();
        fs::write(
            root.join("config.kdl"),
            "store proj {\n    backend jj\n    path \"x\"\n}\n",
        )
        .unwrap();
        Self {
            _tmp: TempDir(root.clone()),
            root,
        }
    }

    fn store(&self) -> PathBuf {
        self.root.join("stores/proj")
    }

    fn backups(&self) -> PathBuf {
        self.root.join("backups")
    }
}

#[derive(Default)]
struct Opts {
    dry_run: bool,
    uncommitted: Option<Uncommitted>,
    index_off_by: usize,
    move_head: bool,
}

fn migrate(home: &Home, opts: Opts) -> Result<Outcome> {
    let store = home.store();
    let config = home.root.join("config.kdl");
    let params = Params {
        name: "proj",
        store: &store,
        backups: &home.backups(),
        config: Some(&config),
        person: Some(Identity::parse("Ann <ann@example.com>")),
        uncommitted: opts.uncommitted.unwrap_or(Uncommitted::Refuse),
        dry_run: opts.dry_run,
        samples: 5,
    };
    let mut say = |_: &str| {};
    let rewrite = |path: &Path| -> Result<()> {
        let text = fs::read_to_string(path)?;
        fs::write(path, text.replace("    backend jj\n", ""))?;
        Ok(())
    };
    let off = opts.index_off_by;
    let index_count = move |path: &Path| -> Result<usize> {
        let n = runes_core::migrate::disk_files(path)?
            .keys()
            .filter(|p| p.ends_with(".md") && !p.starts_with(".pijul-runes/"))
            .count();
        Ok(n + off)
    };
    let store_for_hook = store.clone();
    let move_head = opts.move_head;
    let mut before_swap = move || {
        if move_head {
            let mut jj = JjBuilder::open(&store_for_hook).unwrap();
            jj.commit(
                ANN,
                T0 + 99 * DAY,
                "late",
                &[(
                    "rn/zzz--late.md",
                    Some(&rune("task", "rn-zzz", "Late", "x")),
                )],
            )
            .unwrap();
        }
    };
    let mut counter = 0u32;
    let mut alloc = |project: &str, taken: &dyn Fn(&str) -> bool| -> Result<String> {
        loop {
            counter += 1;
            let id = format!("{project}-new{counter:02}");
            if !taken(&id) {
                return Ok(id);
            }
        }
    };
    let mut hooks = Hooks {
        say: &mut say,
        rewrite_config: &rewrite,
        index_count: &index_count,
        before_swap: &mut before_swap,
        alloc: Some(&mut alloc),
    };
    run::migrate(&params, &mut hooks)
}

/// The migrated store's files.
fn files(home: &Home) -> BTreeMap<String, Vec<u8>> {
    Engine::open(&home.store()).unwrap().checkout().unwrap()
}

fn file_named(home: &Home, suffix: &str) -> (String, String) {
    let all = files(home);
    let (path, bytes) = all
        .iter()
        .find(|(p, _)| p.ends_with(suffix))
        .unwrap_or_else(|| panic!("no {suffix} in {:?}", all.keys().collect::<Vec<_>>()));
    (path.clone(), String::from_utf8(bytes.clone()).unwrap())
}

fn history_len(home: &Home, path: &str) -> usize {
    let engine = Engine::open(&home.store()).unwrap();
    engine
        .history(Path::new(path), usize::MAX)
        .unwrap()
        .into_iter()
        .filter(|c| c.authors.first().map(|a| a.name.as_str()) != Some("runes"))
        .count()
}

/// A store with a bit of everything: edits, a rename, a delete and
/// re-create, other files, unicode text, agent commits.
fn mixed_store(home: &Home) -> Vec<String> {
    let mut jj = JjBuilder::init(&home.store()).unwrap();
    let a1 = rune("task", "rn-abc", "First", "one");
    let a2 = rune("task", "rn-abc", "First", "one\ntwo");
    let b1 = rune("bug", "rn-bcd", "Café ü", "unicode ✓");
    let c1 = rune("task", "rn-cde", "Gone", "bye");
    let c2 = rune("task", "rn-cde", "Back", "again");
    let ids = vec![
        jj.commit(
            ANN,
            T0,
            "new rn-abc",
            &[
                ("rn/abc--first.md", Some(&a1)),
                (".mailmap", Some(b"x <y>\n")),
            ],
        )
        .unwrap(),
        jj.commit(
            CLAUDE,
            T0 + 60,
            "edit rn-abc",
            &[("rn/abc--first.md", Some(&a2))],
        )
        .unwrap(),
        jj.commit(
            CODEX,
            T0 + 120,
            "new rn-bcd",
            &[("rn/bcd--cafe-u.md", Some(&b1))],
        )
        .unwrap(),
        jj.commit(
            ANN,
            T0 + DAY,
            "rename rn-abc",
            &[
                ("rn/abc--first.md", None),
                (
                    "rn/abc--renamed.md",
                    Some(&rune("task", "rn-abc", "Renamed", "one\ntwo")),
                ),
            ],
        )
        .unwrap(),
        jj.commit(
            ANN,
            T0 + DAY + 1,
            "new rn-cde",
            &[
                ("rn/cde--gone.md", Some(&c1)),
                ("rn/.DS_Store", Some(b"\0\x01junk")),
            ],
        )
        .unwrap(),
        jj.commit(
            ANN,
            T0 + DAY + 2,
            "delete rn-cde",
            &[("rn/cde--gone.md", None)],
        )
        .unwrap(),
        jj.commit(
            ANN,
            T0 + 2 * DAY,
            "re-create rn-cde, schema",
            &[
                ("rn/cde--back.md", Some(&c2)),
                ("how/.kinds/schema.kdl", Some(b"kind x\n")),
            ],
        )
        .unwrap(),
    ];
    jj.finish().unwrap();
    ids
}

#[test]
fn migrate_linear_history_roundtrip() {
    let home = Home::new("roundtrip");
    let ids = mixed_store(&home);
    let before = tree_checksum(&home.store().join(".jj")).unwrap();
    let git_before = tree_checksum(&home.store().join(".git")).unwrap();
    let outcome = migrate(&home, Opts::default()).unwrap();
    let report = outcome.verify.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert_eq!(report.runes, 3);
    assert_eq!(report.changes, ids.len());

    let all = files(&home);
    let names: Vec<&str> = all.keys().map(String::as_str).collect();
    // 2026-03-01 with epoch 2026: bucket 031.
    assert_eq!(
        names,
        vec![
            ".mailmap",
            "how/.kinds/schema.kdl",
            "rn/031/abc--renamed.md",
            "rn/031/bcd--cafe-u.md",
            "rn/031/cde--back.md",
        ]
    );
    assert_eq!(
        all["rn/031/bcd--cafe-u.md"],
        rune("bug", "rn-bcd", "Café ü", "unicode ✓")
    );
    // Dates, messages, order.
    let engine = Engine::open(&home.store()).unwrap();
    let mut log = engine.log(usize::MAX, false).unwrap();
    log.reverse();
    let messages: Vec<&str> = log.iter().map(|c| c.message.as_str()).collect();
    assert_eq!(messages[0], "new rn-abc");
    assert_eq!(messages[6], "re-create rn-cde, schema");
    assert_eq!(log[0].timestamp, T0);
    assert_eq!(log[3].timestamp, T0 + DAY);
    // The source was never written (it now sits in the backup).
    let backup = outcome.swap.unwrap().backup_store();
    assert_eq!(tree_checksum(&backup.join(".jj")).unwrap(), before);
    assert_eq!(tree_checksum(&backup.join(".git")).unwrap(), git_before);
    // The disk matches the recorded tree, and junk stayed behind.
    assert!(!home.store().join("rn/.DS_Store").exists());
    assert!(engine.changed_paths().unwrap().is_empty());
}

/// A migrated store passes the exchange's checks (rn-esd): a clone takes
/// every path it holds under the store allow-rule and ends equal, and each
/// change is either a replayed one (unsigned, by people) or one of Runes'
/// own bookkeeping changes as Runes builds them now (path, message and
/// timestamp included), never one that only claims to be.
#[test]
fn migrated_store_clones_under_the_allow_rule_and_its_bookkeeping_is_genuine() {
    use runes_core::engine::{KnownKeys, Verdict};
    use runes_core::exchange::{self, Server};
    let home = Home::new("clone");
    mixed_store(&home);
    migrate(&home, Opts::default()).unwrap();
    let engine = Engine::open(&home.store()).unwrap();
    let epoch = engine.store_id().unwrap().epoch_year;
    for path in files(&home).keys() {
        assert!(
            runes_core::engine::store_paths::allowed(path, epoch),
            "{path}"
        );
    }

    let dest = home.root.join("stores/copy");
    let mut server = Server::new(engine.root(), false);
    exchange::clone(&dest, &mut server, "origin").unwrap();
    let copy = Engine::open(&dest).unwrap();
    assert_eq!(copy.checkout().unwrap(), engine.checkout().unwrap());
    let mut theirs = copy.change_set().unwrap();
    let mut ours = engine.change_set().unwrap();
    theirs.sort();
    ours.sort();
    assert_eq!(theirs, ours);

    let shown: Vec<_> = engine.log(usize::MAX, false).unwrap();
    let known = KnownKeys::new();
    let mut bookkeeping = 0;
    for hash in &ours {
        let verdict = engine.verify(*hash, &known).unwrap();
        if shown.iter().any(|c| c.hash == *hash) {
            assert_eq!(verdict, Verdict::Unsigned, "{hash}");
        } else {
            assert_eq!(verdict, Verdict::Bookkeeping, "{hash}");
            assert!(engine.is_bookkeeping(*hash).unwrap());
            bookkeeping += 1;
        }
        // The clone judges each change the same way.
        assert_eq!(copy.verify(*hash, &known).unwrap(), verdict, "{hash}");
    }
    // Root, `.mailmap`, projects `rn` and `how`, bucket `rn/031`.
    assert_eq!(bookkeeping, 5);
}

/// `.mailmap` in a migrated store comes from the same fixed-content change
/// a fresh store of that id makes for it (rn-esd review finding 8), so
/// `runes commit` does not add a second one and two replicas that write it
/// first edit one file. jj's text is an edit on top.
#[test]
fn migrated_mailmap_is_the_fixed_content_change() {
    use runes_core::engine::store_paths::{bookkeeping_entry, CLAIMS_DIR_TIMESTAMP};
    let home = Home::new("mailmap");
    mixed_store(&home);
    migrate(&home, Opts::default()).unwrap();
    let engine = Engine::open(&home.store()).unwrap();
    let mailmap = Path::new(".mailmap");
    let history = engine.history(mailmap, usize::MAX).unwrap();
    let first = history.last().unwrap();
    assert_eq!(first.message, "runes: file .mailmap");
    assert_eq!(first.timestamp, CLAIMS_DIR_TIMESTAMP);
    assert!(engine.is_bookkeeping(first.hash).unwrap());
    assert_eq!(history.len(), 2, "the fixed change, then jj's text");
    assert_eq!(history[0].message, "new rn-abc");
    assert_eq!(fs::read(home.store().join(".mailmap")).unwrap(), b"x <y>\n");

    // What `runes commit` would do finds the change already there.
    let id = engine.store_id().unwrap();
    let (message, secs) = bookkeeping_entry(".mailmap", id.epoch_year).unwrap();
    let before = engine.change_set().unwrap().len();
    let lock = engine.lock_write().unwrap();
    assert_eq!(
        engine.ensure_file(&lock, mailmap, &message, secs).unwrap(),
        first.hash
    );
    drop(lock);
    assert_eq!(engine.change_set().unwrap().len(), before);

    // A fresh store with the same id makes the identical change.
    let fresh_root = home.root.join("stores/fresh");
    fs::create_dir_all(&fresh_root).unwrap();
    let fresh = Engine::init_with_id(&fresh_root, &id).unwrap();
    let lock = fresh.lock_write().unwrap();
    assert_eq!(
        fresh.ensure_file(&lock, mailmap, &message, secs).unwrap(),
        first.hash
    );
}

/// Paths the store allow-rule refuses (a non-ASCII slug, a file a store
/// may not hold, even one deleted later) stop the migration before
/// anything is built, naming each; the dry run lists them.
#[test]
fn migrate_refuses_paths_a_store_may_not_hold() {
    let home = Home::new("refused");
    let mut jj = JjBuilder::init(&home.store()).unwrap();
    jj.commit(
        ANN,
        T0,
        "new",
        &[
            ("rn/abc--ok.md", Some(&rune("task", "rn-abc", "Ok", ""))),
            ("rn/bcd--café.md", Some(&rune("task", "rn-bcd", "Café", ""))),
            ("rn/notes.txt", Some(b"scratch\n")),
            ("README.md", Some(b"hi\n")),
        ],
    )
    .unwrap();
    jj.commit(ANN, T0 + 60, "tidy", &[("rn/notes.txt", None)])
        .unwrap();
    jj.finish().unwrap();
    let before = tree_checksum(&home.store()).unwrap();

    let dry = migrate(
        &home,
        Opts {
            dry_run: true,
            ..Opts::default()
        },
    )
    .unwrap();
    assert!(
        dry.plan_text.contains("paths a rune store may not hold: 3"),
        "{}",
        dry.plan_text
    );
    for path in ["README.md", "rn/031/bcd--café.md", "rn/notes.txt"] {
        assert!(dry.plan_text.contains(&format!("  {path}\n")), "{path}");
    }

    let err = migrate(&home, Opts::default()).err().unwrap().to_string();
    assert!(err.contains("3 path(s)"), "{err}");
    assert!(err.contains("rn/notes.txt"), "{err}");
    assert_eq!(tree_checksum(&home.store()).unwrap(), before);
    assert!(!cutover::migrating_path(&home.store()).exists());
    assert!(!home.backups().exists());
}

#[test]
fn migrate_moves_found_by_frontmatter_id() {
    let home = Home::new("moves");
    mixed_store(&home);
    migrate(&home, Opts::default()).unwrap();
    // Created, edited, renamed (with the title line edited): three changes.
    assert_eq!(history_len(&home, "rn/031/abc--renamed.md"), 3);
    // Deleted and re-created: a new file, its own history.
    assert_eq!(history_len(&home, "rn/031/cde--back.md"), 1);
}

#[test]
fn migrate_agent_commits_get_two_authors() {
    let home = Home::new("agents");
    mixed_store(&home);
    migrate(&home, Opts::default()).unwrap();
    let engine = Engine::open(&home.store()).unwrap();
    let mut log = engine.log(usize::MAX, false).unwrap();
    log.reverse();
    // A person alone.
    assert_eq!(log[0].authors.len(), 1);
    assert_eq!(log[0].authors[0].email, "ann@example.com");
    assert_eq!(log[0].authors[0].name, "Ann");
    // claude acting, nobody named: the person running the migration first.
    assert_eq!(log[1].authors.len(), 2);
    assert_eq!(log[1].authors[0].email, "ann@example.com");
    assert_eq!(log[1].authors[1].name, "claude");
    assert_eq!(log[1].authors[1].extra["role"], "agent");
    assert_eq!(log[1].authors[1].extra["on-behalf-of"], "ann@example.com");
    // codex on behalf of the person its name gives.
    assert_eq!(log[2].authors[0].email, "bo@example.com");
    assert_eq!(log[2].authors[1].name, "codex");
    assert_eq!(log[2].authors[1].extra["on-behalf-of"], "bo@example.com");
    // Nothing signed.
    assert!(log
        .iter()
        .all(|c| c.authors.iter().all(|a| a.key.is_empty())));
}

#[test]
fn migrate_long_history_rune() {
    let home = Home::new("long");
    let mut jj = JjBuilder::init(&home.store()).unwrap();
    for i in 0..300 {
        let body = format!("edit {i}");
        jj.commit(
            ANN,
            T0 + i,
            &format!("edit {i}"),
            &[(
                "rn/lng--long.md",
                Some(&rune("task", "rn-lng", "Long", &body)),
            )],
        )
        .unwrap();
    }
    jj.finish().unwrap();
    let report = migrate(&home, Opts::default()).unwrap().verify.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert_eq!(history_len(&home, "rn/031/lng--long.md"), 300);
}

#[test]
fn migrate_empty_store_and_empty_project() {
    let home = Home::new("empty");
    JjBuilder::init(&home.store()).unwrap().finish().unwrap();
    let outcome = migrate(&home, Opts::default()).unwrap();
    assert_eq!(outcome.verify.unwrap().runes, 0);
    assert!(files(&home).is_empty());

    // A project whose only rune was deleted keeps nothing but its directory.
    let home = Home::new("empty-project");
    let mut jj = JjBuilder::init(&home.store()).unwrap();
    jj.commit(
        ANN,
        T0,
        "new",
        &[("ep/abc--a.md", Some(&rune("task", "ep-abc", "A", "")))],
    )
    .unwrap();
    jj.commit(ANN, T0 + 1, "delete", &[("ep/abc--a.md", None)])
        .unwrap();
    jj.finish().unwrap();
    let report = migrate(&home, Opts::default()).unwrap().verify.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert!(files(&home).is_empty());
    assert_eq!(report.changes, 2);
}

#[test]
fn migrate_archive_becomes_a_flag_and_milestones_keep_containers() {
    let home = Home::new("archive");
    let mut jj = JjBuilder::init(&home.store()).unwrap();
    let a = rune("task", "rn-arc", "Old", "x");
    let m = rune("milestone", "rn-mab", "Release", "m");
    let c = rune("task", "rn-chi", "Child", "c");
    jj.commit(
        ANN,
        T0,
        "new",
        &[
            ("rn/arc--old.md", Some(&a)),
            ("rn/mab--release/_milestone.md", Some(&m)),
            ("rn/mab--release/chi--child.md", Some(&c)),
        ],
    )
    .unwrap();
    jj.commit(
        ANN,
        T0 + 1,
        "archive",
        &[
            ("rn/arc--old.md", None),
            ("rn/_archive/arc--old.md", Some(&a)),
        ],
    )
    .unwrap();
    jj.commit(
        ANN,
        T0 + 2,
        "retitle milestone",
        &[
            ("rn/mab--release/_milestone.md", None),
            ("rn/mab--release/chi--child.md", None),
            (
                "rn/mab--v1/_milestone.md",
                Some(&rune("milestone", "rn-mab", "V1", "m")),
            ),
            ("rn/mab--v1/chi--child.md", Some(&c)),
        ],
    )
    .unwrap();
    jj.finish().unwrap();
    let report = migrate(&home, Opts::default()).unwrap().verify.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let (path, text) = file_named(&home, "arc--old.md");
    assert_eq!(path, "rn/031/arc--old.md");
    assert!(
        text.contains("  status \"todo\"\n  archived #true\n}"),
        "{text}"
    );
    assert_eq!(history_len(&home, &path), 2);
    let all = files(&home);
    assert!(all.contains_key("rn/031/mab--v1/_milestone.md"));
    assert!(all.contains_key("rn/031/mab--v1/chi--child.md"));
    assert_eq!(history_len(&home, "rn/031/mab--v1/chi--child.md"), 2);
    assert!(!home.store().join("rn/031/mab--release").exists());
}

#[test]
fn migrate_duplicate_id_stale_copy() {
    let home = Home::new("stale");
    let mut jj = JjBuilder::init(&home.store()).unwrap();
    jj.commit(
        ANN,
        T0,
        "new",
        &[("rn/abc--old.md", Some(&rune("task", "rn-abc", "Old", "x")))],
    )
    .unwrap();
    // A rename that left the old file behind.
    jj.commit(
        ANN,
        T0 + 1,
        "retitle",
        &[("rn/abc--new.md", Some(&rune("task", "rn-abc", "New", "x")))],
    )
    .unwrap();
    jj.commit(
        ANN,
        T0 + 2,
        "edit",
        &[("rn/abc--new.md", Some(&rune("task", "rn-abc", "New", "y")))],
    )
    .unwrap();
    jj.finish().unwrap();
    let dry = migrate(
        &home,
        Opts {
            dry_run: true,
            ..Opts::default()
        },
    )
    .unwrap();
    assert!(
        dry.plan_text.contains("1 stale copies"),
        "{}",
        dry.plan_text
    );
    assert!(
        dry.plan_text.contains("stale copy: rn-abc"),
        "{}",
        dry.plan_text
    );
    let report = migrate(&home, Opts::default()).unwrap().verify.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert_eq!(report.dropped_copies, 1);
    let names: Vec<String> = files(&home).into_keys().collect();
    assert_eq!(names, vec!["rn/031/abc--new.md"]);
    // The move kept the history: created, moved, edited.
    assert_eq!(history_len(&home, "rn/031/abc--new.md"), 3);
}

/// rn-uf6 review H1: a newer copy with text of its own, while only the
/// older copy is edited afterwards, is not a stale copy: dropping it would
/// lose its text. It is kept as a rune of its own (a new id).
#[test]
fn migrate_newer_copy_with_its_own_text_is_kept() {
    let home = Home::new("newer-copy");
    let mut jj = JjBuilder::init(&home.store()).unwrap();
    jj.commit(
        ANN,
        T0,
        "new",
        &[("rn/abc--old.md", Some(&rune("task", "rn-abc", "Old", "x")))],
    )
    .unwrap();
    let fresh = rune("task", "rn-abc", "New", "only here");
    jj.commit(ANN, T0 + 1, "copy", &[("rn/abc--new.md", Some(&fresh))])
        .unwrap();
    jj.commit(
        ANN,
        T0 + 2,
        "edit old",
        &[("rn/abc--old.md", Some(&rune("task", "rn-abc", "Old", "y")))],
    )
    .unwrap();
    jj.finish().unwrap();
    let report = migrate(&home, Opts::default()).unwrap().verify.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert_eq!(report.dropped_copies, 0);
    let all = files(&home);
    let names: Vec<&str> = all.keys().map(String::as_str).collect();
    assert_eq!(names, vec!["rn/031/abc--old.md", "rn/031/new01--new.md"]);
    let kept = String::from_utf8(all["rn/031/new01--new.md"].clone()).unwrap();
    assert!(kept.contains("only here"), "{kept}");
}

#[test]
fn migrate_duplicate_id_distinct_runes() {
    let home = Home::new("distinct");
    let mut jj = JjBuilder::init(&home.store()).unwrap();
    jj.commit(
        ANN,
        T0,
        "one",
        &[("rn/abc--one.md", Some(&rune("task", "rn-abc", "One", "1")))],
    )
    .unwrap();
    jj.commit(
        ANN,
        T0 + 1,
        "two",
        &[(
            "rn/abc--two.md",
            Some(&rune("task", "rn-abc", "Two", "I am rn-abc, not rn-abcd")),
        )],
    )
    .unwrap();
    // Both live on.
    jj.commit(
        ANN,
        T0 + 2,
        "edit both",
        &[
            ("rn/abc--one.md", Some(&rune("task", "rn-abc", "One", "1b"))),
            (
                "rn/abc--two.md",
                Some(&rune(
                    "task",
                    "rn-abc",
                    "Two",
                    "I am rn-abc, not rn-abcd; 2b",
                )),
            ),
        ],
    )
    .unwrap();
    jj.finish().unwrap();
    let outcome = migrate(&home, Opts::default()).unwrap();
    assert!(
        outcome.plan_text.contains("distinct: rn-abc -> rn-new01"),
        "{}",
        outcome.plan_text
    );
    let report = outcome.verify.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert_eq!(report.runes, 2);
    let all = files(&home);
    assert_eq!(
        all["rn/031/abc--one.md"],
        rune("task", "rn-abc", "One", "1b")
    );
    // The later one has the new id, in its name and its text.
    assert_eq!(
        all["rn/031/new01--two.md"],
        rune("task", "rn-new01", "Two", "I am rn-new01, not rn-abcd; 2b")
    );
    assert_eq!(history_len(&home, "rn/031/new01--two.md"), 2);
}

#[test]
fn migrate_carries_uncommitted_edits() {
    let home = Home::new("carry");
    mixed_store(&home);
    let store = home.store();
    fs::write(
        store.join("rn/abc--renamed.md"),
        rune("task", "rn-abc", "Renamed", "draft"),
    )
    .unwrap();
    fs::write(
        store.join("rn/new--fresh.md"),
        rune("task", "rn-new", "Fresh", ""),
    )
    .unwrap();
    fs::remove_file(store.join("how/.kinds/schema.kdl")).unwrap();
    // The default refuses, and writes nothing.
    let err = migrate(&home, Opts::default()).err().unwrap().to_string();
    assert!(err.contains("3 uncommitted file(s)"), "{err}");
    assert!(!cutover::migrating_path(&store).exists());
    assert!(store.join(".jj").is_dir() && !home.backups().exists());

    let report = migrate(
        &home,
        Opts {
            uncommitted: Some(Uncommitted::Carry),
            ..Opts::default()
        },
    )
    .unwrap()
    .verify
    .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    // Recorded: the last commit. On disk: the edits, unrecorded.
    let engine = Engine::open(&store).unwrap();
    assert_eq!(
        engine
            .recorded_text(Path::new("rn/031/abc--renamed.md"))
            .unwrap()
            .unwrap(),
        String::from_utf8(rune("task", "rn-abc", "Renamed", "one\ntwo")).unwrap()
    );
    assert_eq!(
        fs::read(store.join("rn/031/abc--renamed.md")).unwrap(),
        rune("task", "rn-abc", "Renamed", "draft")
    );
    assert!(store.join("rn/031/new--fresh.md").is_file());
    assert!(!store.join("how/.kinds/schema.kdl").exists());
    let mut changed: Vec<String> = engine
        .changed_paths()
        .unwrap()
        .iter()
        .map(|p| p.to_string_lossy().to_string())
        .collect();
    changed.sort();
    assert_eq!(
        changed,
        vec![
            "how/.kinds",
            "how/.kinds/schema.kdl",
            "rn/031/abc--renamed.md",
            "rn/031/new--fresh.md"
        ]
    );
}

#[test]
fn migrate_leaves_uncommitted_edits_in_the_backup() {
    let home = Home::new("leave");
    mixed_store(&home);
    fs::write(home.store().join("rn/abc--renamed.md"), b"draft").unwrap();
    let outcome = migrate(
        &home,
        Opts {
            uncommitted: Some(Uncommitted::Leave),
            ..Opts::default()
        },
    )
    .unwrap();
    assert!(outcome.verify.unwrap().failures.is_empty());
    let backup = outcome.swap.unwrap().backup_store();
    assert_eq!(
        fs::read(backup.join("rn/abc--renamed.md")).unwrap(),
        b"draft"
    );
    assert_eq!(
        fs::read(home.store().join("rn/031/abc--renamed.md")).unwrap(),
        rune("task", "rn-abc", "Renamed", "one\ntwo")
    );
}

#[test]
fn migrate_lists_off_main_line_commits() {
    let home = Home::new("offline");
    let mut jj = JjBuilder::init(&home.store()).unwrap();
    jj.commit(
        ANN,
        T0,
        "one",
        &[("rn/abc--a.md", Some(&rune("task", "rn-abc", "A", "")))],
    )
    .unwrap();
    jj.commit(
        ANN,
        T0 + 1,
        "two",
        &[("rn/bcd--b.md", Some(&rune("task", "rn-bcd", "B", "")))],
    )
    .unwrap();
    let side = jj
        .side_commit(
            ANN,
            T0 + 2,
            "side",
            &[("rn/cde--c.md", Some(&rune("task", "rn-cde", "C", "")))],
        )
        .unwrap();
    jj.finish().unwrap();
    let outcome = migrate(&home, Opts::default()).unwrap();
    assert!(
        outcome
            .plan_text
            .contains("commits off the main line, left in the backup: 1"),
        "{}",
        outcome.plan_text
    );
    assert!(outcome.plan_text.contains(&side[..12]));
    // Not replayed.
    assert!(!files(&home).keys().any(|p| p.contains("cde--")));
}

/// rn-uf6 review M4: a side branch merged into the main line is listed
/// (its content arrives with the merge commit; its own commit is not
/// replayed).
#[test]
fn migrate_lists_merged_side_branch_commits() {
    let home = Home::new("merged");
    let mut jj = JjBuilder::init(&home.store()).unwrap();
    jj.commit(
        ANN,
        T0,
        "one",
        &[("rn/abc--a.md", Some(&rune("task", "rn-abc", "A", "")))],
    )
    .unwrap();
    let c = rune("task", "rn-cde", "C", "");
    jj.commit(
        ANN,
        T0 + 1,
        "two",
        &[("rn/bcd--b.md", Some(&rune("task", "rn-bcd", "B", "")))],
    )
    .unwrap();
    let side = jj
        .side_commit(CLAUDE, T0 + 2, "side", &[("rn/cde--c.md", Some(&c))])
        .unwrap();
    jj.merge(&side, ANN, T0 + 3, "merge", &[("rn/cde--c.md", Some(&c))])
        .unwrap();
    jj.finish().unwrap();
    let dry = migrate(
        &home,
        Opts {
            dry_run: true,
            ..Opts::default()
        },
    )
    .unwrap();
    assert!(
        dry.plan_text
            .contains("commits off the main line, left in the backup: 1"),
        "{}",
        dry.plan_text
    );
    assert!(
        dry.plan_text.contains(&format!("{} (change", &side[..12])),
        "{}",
        dry.plan_text
    );
    assert!(dry
        .plan_text
        .contains("merged: its content comes with the merge commit"));
    let outcome = migrate(&home, Opts::default()).unwrap();
    let report =
        fs::read_to_string(outcome.swap.unwrap().backup.join("MIGRATION-REPORT.txt")).unwrap();
    assert!(report.contains(&side[..12]), "{report}");
    assert!(files(&home).keys().any(|p| p.ends_with("cde--c.md")));
}

#[test]
fn migrate_dry_run_writes_nothing() {
    let home = Home::new("dry");
    mixed_store(&home);
    let before = tree_checksum(&home.root).unwrap();
    let outcome = migrate(
        &home,
        Opts {
            dry_run: true,
            ..Opts::default()
        },
    )
    .unwrap();
    assert!(outcome.verify.is_none() && outcome.swap.is_none());
    assert!(
        outcome.plan_text.contains("commits to replay: 7"),
        "{}",
        outcome.plan_text
    );
    assert!(
        outcome.plan_text.contains("moves: 1"),
        "{}",
        outcome.plan_text
    );
    assert!(
        outcome.plan_text.contains(".DS_Store files dropped: 1"),
        "{}",
        outcome.plan_text
    );
    assert_eq!(tree_checksum(&home.root).unwrap(), before);
}

#[test]
fn migrate_rewrites_backend_key_and_keeps_jj_store_outside_stores() {
    let home = Home::new("swap");
    mixed_store(&home);
    let outcome = migrate(&home, Opts::default()).unwrap();
    let swap = outcome.swap.unwrap();
    // migrate_backup_outside_stores_dir, migrate_keeps_jj_store
    assert!(!swap.backup.starts_with(home.root.join("stores")));
    assert!(swap.backup_store().join(".jj").is_dir());
    assert!(swap.backup_store().join(".git").is_dir());
    assert!(swap.backup.join("jj-to-pijul.tsv").is_file());
    assert!(swap.backup.join("MIGRATION-REPORT.txt").is_file());
    let config = fs::read_to_string(home.root.join("config.kdl")).unwrap();
    assert!(!config.contains("backend"), "{config}");
    assert!(fs::read_to_string(swap.backup.join(cutover::CONFIG_BEFORE))
        .unwrap()
        .contains("backend jj"));
    assert!(runes_core::engine::is_store(&home.store()));
    assert!(!home.store().join(".jj").exists());
    assert!(cutover::find_marker(&home.store()).is_none());
    // Discovery sees one store, not the backup or a leftover build.
    let entries: Vec<String> = fs::read_dir(home.root.join("stores"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .collect();
    assert_eq!(entries, vec!["proj"]);
}

#[test]
fn migrate_aborts_if_jj_head_moved() {
    let home = Home::new("moved");
    mixed_store(&home);
    let err = migrate(
        &home,
        Opts {
            move_head: true,
            ..Opts::default()
        },
    )
    .err()
    .unwrap()
    .to_string();
    assert!(
        err.contains("the store changed during the migration"),
        "{err}"
    );
    assert!(home.store().join(".jj").is_dir());
    assert!(!runes_core::engine::is_store(&home.store()));
    assert!(!cutover::migrating_path(&home.store()).exists());
    assert!(!home.backups().exists());
    assert!(fs::read_to_string(home.root.join("config.kdl"))
        .unwrap()
        .contains("backend jj"));
}

#[test]
fn migrate_failed_check_leaves_original_untouched() {
    let home = Home::new("failed");
    mixed_store(&home);
    let before = tree_checksum(&home.store()).unwrap();
    let err = migrate(
        &home,
        Opts {
            index_off_by: 1,
            ..Opts::default()
        },
    )
    .err()
    .unwrap()
    .to_string();
    assert!(err.contains("verification failed"), "{err}");
    assert_eq!(tree_checksum(&home.store()).unwrap(), before);
    assert!(!cutover::migrating_path(&home.store()).exists());
    assert!(!home.backups().exists());
}

/// In-memory blobs: the blob id is the content.
struct Mem;

impl Blobs for Mem {
    fn read(&self, _: &str, blob: &str) -> Result<Vec<u8>> {
        Ok(blob.as_bytes().to_vec())
    }
}

fn add(path: &str, text: &[u8]) -> Change {
    Change {
        path: path.into(),
        after: Some(String::from_utf8(text.to_vec()).unwrap()),
    }
}

#[test]
fn migrate_uses_bucket_fill_rule() {
    // 1,500 runes over 3 days: buckets of 1000 and 500, not one per day.
    let commits: Vec<CommitIn> = (0..1500)
        .map(|i| {
            let id = format!("rn-{i:04}");
            CommitIn {
                id: format!("c{i}"),
                change_id: format!("k{i}"),
                author_name: "Ann".into(),
                author_email: "ann@example.com".into(),
                secs: T0 + (i as i64 * 3 * DAY) / 1500,
                message: format!("new {id}"),
                changes: vec![add(
                    &format!("rn/{i:04}--r.md"),
                    &rune("task", &id, "R", ""),
                )],
            }
        })
        .collect();
    let mut alloc = plan::random_allocator;
    let plan = plan::plan(&commits, &Mem, &mut alloc).unwrap();
    // 2026-03-01 -> 031; the 1001st rune lands on day 3 (2026-03-03) -> 033.
    assert_eq!(
        plan.buckets,
        vec![
            ("rn".to_string(), "031".to_string(), 1000),
            ("rn".to_string(), "033".to_string(), 500)
        ]
    );
    assert_eq!(plan.runes(), 1500);
}

#[test]
fn plan_classifies_duplicates() {
    let commit = |i: usize, changes: Vec<Change>| CommitIn {
        id: format!("c{i}"),
        change_id: String::new(),
        author_name: String::new(),
        author_email: String::new(),
        secs: T0 + i as i64,
        message: String::new(),
        changes,
    };
    // Different kinds sharing an id: distinct, even with no later edits.
    let commits = vec![
        commit(
            0,
            vec![add("rn/abc--a.md", &rune("task", "rn-abc", "A", ""))],
        ),
        commit(
            1,
            vec![add("rn/abc--b.md", &rune("bug", "rn-abc", "B", ""))],
        ),
    ];
    let mut n = 0;
    let mut alloc = |p: &str, _: &dyn Fn(&str) -> bool| -> Result<String> {
        n += 1;
        Ok(format!("{p}-zz{n}"))
    };
    let plan = plan::plan(&commits, &Mem, &mut alloc).unwrap();
    assert_eq!(
        plan.duplicates
            .iter()
            .map(|d| d.class.clone())
            .collect::<Vec<_>>(),
        vec![DuplicateClass::Distinct {
            new_id: "rn-zz1".into()
        }]
    );
    // Same kind, only the new copy edited later: a stale copy.
    let commits = vec![
        commit(
            0,
            vec![add("rn/abc--a.md", &rune("task", "rn-abc", "A", ""))],
        ),
        commit(
            1,
            vec![add("rn/abc--b.md", &rune("task", "rn-abc", "B", ""))],
        ),
        commit(
            2,
            vec![add("rn/abc--b.md", &rune("task", "rn-abc", "B", "more"))],
        ),
    ];
    let plan = plan::plan(&commits, &Mem, &mut alloc).unwrap();
    assert_eq!(plan.duplicates[0].class, DuplicateClass::StaleCopy);
    assert_eq!(plan.stale_paths(), vec!["rn/abc--a.md".to_string()]);
    // Only the old copy edited later, the new one a byte-for-byte copy:
    // the old copy is the rune, the new one stale (its text is recorded).
    let a0 = rune("task", "rn-abc", "A", "");
    let commits = vec![
        commit(0, vec![add("rn/abc--a.md", &a0)]),
        commit(1, vec![add("rn/abc--b.md", &a0)]),
        commit(
            2,
            vec![add("rn/abc--a.md", &rune("task", "rn-abc", "A", "more"))],
        ),
    ];
    let plan = plan::plan(&commits, &Mem, &mut alloc).unwrap();
    assert_eq!(plan.duplicates[0].class, DuplicateClass::StaleCopy);
    assert_eq!(plan.stale_paths(), vec!["rn/abc--b.md".to_string()]);
    // Only the old copy edited later, the new one with text of its own:
    // dropping it would lose that text, so two runes (review H1).
    let commits = vec![
        commit(0, vec![add("rn/abc--a.md", &a0)]),
        commit(
            1,
            vec![add("rn/abc--b.md", &rune("task", "rn-abc", "B", ""))],
        ),
        commit(
            2,
            vec![add("rn/abc--a.md", &rune("task", "rn-abc", "A", "more"))],
        ),
    ];
    let plan = plan::plan(&commits, &Mem, &mut alloc).unwrap();
    assert!(matches!(
        plan.duplicates[0].class,
        DuplicateClass::Distinct { .. }
    ));
    assert!(plan.stale_paths().is_empty());
}

/// rn-uf6 review M1: a backups directory that cannot be written stops the
/// run before anything is built, leaving no build behind.
#[test]
fn migrate_checks_backups_before_building() {
    let home = Home::new("backups-file");
    mixed_store(&home);
    let before = tree_checksum(&home.store()).unwrap();
    fs::write(home.backups(), "not a directory").unwrap();
    let err = migrate(&home, Opts::default()).err().unwrap().to_string();
    assert!(err.contains("cannot write the backup"), "{err}");
    assert!(err.contains("nothing was built"), "{err}");
    assert!(!cutover::migrating_path(&home.store()).exists());
    assert_eq!(tree_checksum(&home.store()).unwrap(), before);
}

/// rn-uf6 review M2: while one run holds a store's run lock, a second
/// refuses before touching anything (it would otherwise delete the first
/// one's build as unfinished).
#[test]
fn migrate_refuses_while_another_run_holds_the_store() {
    let home = Home::new("locked");
    mixed_store(&home);
    let before = tree_checksum(&home.store()).unwrap();
    let held = cutover::lock_run(&home.store()).unwrap();
    let err = migrate(&home, Opts::default()).err().unwrap().to_string();
    assert!(err.contains("is running"), "{err}");
    assert_eq!(tree_checksum(&home.store()).unwrap(), before);
    // A dry run writes nothing and needs no lock.
    migrate(
        &home,
        Opts {
            dry_run: true,
            ..Opts::default()
        },
    )
    .unwrap();
    drop(held);
    let report = migrate(&home, Opts::default()).unwrap().verify.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
}

/// rn-uf6 review L1: the epoch year is the earliest commit's, so a commit
/// dated before the first one (out of order) still gets a bucket of its own
/// date.
#[test]
fn plan_epoch_is_the_earliest_year() {
    let at = |i: usize, secs: i64| CommitIn {
        id: format!("c{i}"),
        change_id: String::new(),
        author_name: "Ann".into(),
        author_email: "ann@example.com".into(),
        secs,
        message: String::new(),
        changes: vec![add(
            &format!("rn/a{i}--x.md"),
            &rune("task", &format!("rn-a{i}"), "X", ""),
        )],
    };
    let year = 365 * DAY;
    let commits = vec![at(0, T0), at(1, T0 - year)];
    let mut alloc = |p: &str, _: &dyn Fn(&str) -> bool| -> Result<String> { Ok(format!("{p}-n")) };
    let plan = plan::plan(&commits, &Mem, &mut alloc).unwrap();
    assert_eq!(plan.epoch_year, 2025);
    assert!(plan.refused_paths(None).is_empty());
}

/// The stores a jj-era `runes` binary (bookmark `main`, 940a62d) sees in a
/// Runes home: each directory of `stores/` that holds a `.pijul` directory
/// (its libpijul 1.0.0-beta.11 backend) or a `.jj` directory
/// (`core/src/config.rs::detect_backend` there), plus each `store` node of
/// the config with both a `backend` and a `path` (`cli/src/main.rs::
/// load_context` there). Read from that code, not run: no old binary is
/// built.
fn jj_era_stores(home: &Path) -> Vec<String> {
    let mut found = Vec::new();
    for entry in fs::read_dir(home.join("stores")).unwrap().flatten() {
        let path = entry.path();
        if path.is_dir() && (path.join(".pijul").is_dir() || path.join(".jj").is_dir()) {
            found.push(entry.file_name().to_string_lossy().into_owned());
        }
    }
    let config = fs::read_to_string(home.join("config.kdl")).unwrap_or_default();
    let doc: kdl::KdlDocument = config.parse().unwrap();
    for node in doc.nodes().iter().filter(|n| n.name().value() == "store") {
        let has = |key: &str| {
            node.entry(key).is_some()
                || node
                    .children()
                    .is_some_and(|c| c.nodes().iter().any(|n| n.name().value() == key))
        };
        if has("backend") && has("path") {
            found.push("config".to_string());
        }
    }
    found.sort();
    found
}

/// rn-uf6: a jj-era binary does not find a converted store, so it neither
/// lists nor writes into it: the store keeps no `.pijul` and no `.jj`, and
/// the config's definition loses its `backend`.
#[test]
fn a_jj_era_binary_does_not_find_the_converted_store() {
    let home = Home::new("old-binary");
    mixed_store(&home);
    assert_eq!(
        jj_era_stores(&home.root),
        vec!["config".to_string(), "proj".to_string()]
    );
    let outcome = migrate(&home, Opts::default()).unwrap();
    assert!(outcome.verify.unwrap().failures.is_empty());
    assert!(home.store().join(runes_core::engine::DOT_DIR).is_dir());
    assert!(!home.store().join(".pijul").exists());
    assert!(!home.store().join(".jj").exists());
    assert!(jj_era_stores(&home.root).is_empty());
    // The new binary does.
    assert!(runes_core::config::is_store_dir(&home.store()));
}
