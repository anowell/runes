//! Merge on save (rn-ghj): a command whose rune was recorded by someone
//! else meanwhile merges through merge protocol v1 instead of overwriting or
//! failing, and a draft in the working copy that is not the command's own
//! stays a draft. Each test runs the CLI under an isolated home.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

mod support;
use runes_core::engine::{Author, ChangeMeta, Engine};
use serde_json::Value;
use support::TestEnv;

struct S {
    env: TestEnv,
    path: PathBuf,
}

fn setup(name: &str) -> S {
    let env = TestEnv::new(name);
    let path = env.home().join(".runes").join("stores").join("test");
    let out = env
        .runes()
        .args(["store", "init", "test", "--default", "--path"])
        .arg(&path)
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    S { env, path }
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).to_string()
}

fn has_markers(text: &str) -> bool {
    runes_core::cache::has_conflict_markers(text)
}

impl S {
    fn cmd(&self) -> Command {
        self.env.runes()
    }

    fn run(&self, args: &[&str]) -> Output {
        self.cmd().args(args).output().unwrap()
    }

    fn ok(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert!(
            out.status.success(),
            "runes {} failed:\n{}",
            args.join(" "),
            stderr(&out)
        );
        String::from_utf8_lossy(&out.stdout).to_string()
    }

    fn json(&self, args: &[&str]) -> Value {
        let mut all = vec!["--json"];
        all.extend_from_slice(args);
        serde_json::from_str(&self.ok(&all)).unwrap()
    }

    /// A committed rune; returns its full id.
    fn new_rune(&self, title: &str) -> String {
        self.json(&["new", "--project", "test:proj", title, "--commit"])["id"]
            .as_str()
            .unwrap()
            .to_string()
    }

    fn file(&self, id: &str) -> PathBuf {
        PathBuf::from(self.json(&["show", id])["path"].as_str().unwrap())
    }

    fn rel(&self, id: &str) -> PathBuf {
        self.file(id)
            .strip_prefix(&self.path)
            .unwrap()
            .to_path_buf()
    }

    fn text(&self, id: &str) -> String {
        fs::read_to_string(self.file(id)).unwrap()
    }

    fn engine(&self) -> Engine {
        Engine::open(&self.path).unwrap()
    }

    fn recorded(&self, id: &str) -> String {
        self.engine().recorded_text(&self.rel(id)).unwrap().unwrap()
    }

    fn assert_clean(&self) {
        let pending = self.engine().changed_paths().unwrap();
        assert!(pending.is_empty(), "unrecorded: {pending:?}");
    }

    /// An `edit -e` whose editor reads its buffer, waits for [`Session::go`],
    /// then writes `transform(buffer)` (a shell pipeline reading stdin).
    fn session(&self, id: &str, transform: &str) -> Session {
        let dir = self.env.home().join(format!("session-{}", unique()));
        fs::create_dir_all(&dir).unwrap();
        let script = dir.join("editor.sh");
        let (started, go) = (dir.join("started"), dir.join("go"));
        fs::write(
            &script,
            format!(
                "#!/bin/sh\nbuf=$(cat \"$1\")\ntouch '{}'\nn=0\nwhile [ ! -e '{}' ] && [ $n -lt 1500 ]; do sleep 0.02; n=$((n+1)); done\nprintf '%s\\n' \"$buf\" | {transform} > \"$1.new\" && mv \"$1.new\" \"$1\"\n",
                started.display(),
                go.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
        let child = self
            .cmd()
            .env("EDITOR", &script)
            .args(["edit", id, "-e"])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        assert!(wait_for(&started, 20), "editor never ran");
        Session { child, go }
    }
}

struct Session {
    child: Child,
    go: PathBuf,
}

impl Session {
    /// Let the editor save; the command's output.
    fn save(self) -> Output {
        fs::write(&self.go, "").unwrap();
        self.child.wait_with_output().unwrap()
    }
}

fn unique() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    N.fetch_add(1, Ordering::Relaxed)
}

fn wait_for(path: &Path, secs: u64) -> bool {
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(secs) {
        if path.exists() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    false
}

/// awk: print every line; after the line equal to `after`, print `add`.
fn insert_after(after: &str, add: &str) -> String {
    format!("awk '{{print}} $0 == \"{after}\" {{print \"\"; print \"{add}\"}}'")
}

/// awk: replace the line starting with `prefix` by `line`.
fn replace_line(prefix: &str, line: &str) -> String {
    format!(
        "awk 'index($0, \"{}\") == 1 {{print \"{}\"; next}} {{print}}'",
        prefix.replace('"', "\\\""),
        line.replace('"', "\\\"")
    )
}

fn comments_in_order(text: &str, comments: &[&str]) -> bool {
    let at: Vec<Option<usize>> = comments.iter().map(|c| text.find(c)).collect();
    at.iter().all(Option::is_some) && at.windows(2).all(|w| w[0] < w[1])
}

/// Two processes edit different fields: an editor session retitles the
/// rune while another process sets its status and a label. Both land.
#[test]
fn edit_e_and_field_edits_merge() {
    let s = setup("mos-fields");
    let id = s.new_rune("Fields");
    let session = s.session(&id, &replace_line("# Fields", "# Fields renamed"));
    s.ok(&["edit", &id, "--status", "wip", "--label", "from-flags"]);
    let out = session.save();
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(stderr(&out).contains("merged"), "{}", stderr(&out));
    let text = s.text(&id);
    assert!(text.contains("# Fields renamed"), "{text}");
    assert!(text.contains("  status \"wip\"\n"), "{text}");
    assert!(text.contains("from-flags"), "{text}");
    assert!(!has_markers(&text), "{text}");
    // The settled title renamed the file.
    assert!(s
        .file(&id)
        .ends_with(format!("{}--fields-renamed.md", id.trim_start_matches("proj-")).as_str()));
    s.assert_clean();
}

/// Both change the status/assignee pair: the later writer wins the whole
/// pair; the pair never splits.
#[test]
fn status_assignee_pair_has_one_winner() {
    let s = setup("mos-pair");
    let id = s.new_rune("Pair");
    s.ok(&["edit", &id, "--assignee", "ana@example.com"]);
    // The editor closes it (keeping ana); meanwhile another process
    // reassigns it to bob. The editor saves last, so its pair wins.
    let session = s.session(&id, &replace_line("  status ", "  status \"closed\""));
    s.ok(&["edit", &id, "--assignee", "bob@example.com"]);
    let out = session.save();
    assert!(out.status.success(), "{}", stderr(&out));
    let text = s.text(&id);
    assert!(
        text.contains("  status \"closed\"\n  assignee \"ana@example.com\"\n"),
        "{text}"
    );
    assert!(!text.contains("bob@example.com"), "{text}");
    s.assert_clean();
}

/// Both add a comment: both are kept, ordered by the ladder (the editor
/// saves later, so its comment is last), with no markers.
#[test]
fn both_comments_kept_in_ladder_order() {
    let s = setup("mos-comments");
    let id = s.new_rune("Talk");
    s.ok(&["comment", &id, "-m", "first"]);
    let session = s.session(&id, &insert_after("first", "editor comment"));
    s.ok(&["comment", &id, "-m", "other comment"]);
    let out = session.save();
    assert!(out.status.success(), "{}", stderr(&out));
    let text = s.text(&id);
    assert!(!has_markers(&text), "{text}");
    assert!(
        comments_in_order(&text, &["first", "other comment", "editor comment"]),
        "{text}"
    );
    assert_eq!(text, s.recorded(&id));
}

/// Both edit the same prose: the save records the conflict (nothing lost),
/// says what to do, and lists the rune as conflicted; resolving the file
/// and committing clears it.
#[test]
fn edit_e_conflicting_prose_keeps_both_sides() {
    let s = setup("mos-prose");
    let id = s.new_rune("Prose");
    let session = s.session(&id, &insert_after("## Description", "EDITOR PROSE"));
    // An agent edits the same spot in the file and records it.
    let path = s.file(&id);
    let text = fs::read_to_string(&path).unwrap();
    fs::write(
        &path,
        text.replacen("## Description\n", "## Description\n\nAGENT PROSE\n", 1),
    )
    .unwrap();
    s.ok(&["commit", &id]);
    let out = session.save();
    let err = stderr(&out);
    assert!(out.status.success(), "{err}");
    assert!(err.contains("conflict:"), "{err}");
    assert!(err.contains(&format!("runes commit {id}")), "{err}");
    assert!(err.contains("do not guess"), "{err}");
    let text = s.text(&id);
    assert!(has_markers(&text), "{text}");
    assert!(
        text.contains("EDITOR PROSE") && text.contains("AGENT PROSE"),
        "{text}"
    );
    s.assert_clean();
    let row = &s.json(&["list", "--project", "test:proj"])["items"][0];
    assert_eq!(row["conflict"], "markers", "{row}");

    // Resolve: keep both, drop the markers, commit.
    let resolved: String = text
        .lines()
        .filter(|l| {
            !l.starts_with(">>>>>>>") && !l.starts_with("=======") && !l.starts_with("<<<<<<<")
        })
        .map(|l| format!("{l}\n"))
        .collect();
    fs::write(s.file(&id), &resolved).unwrap();
    s.ok(&["commit", &id]);
    let text = s.text(&id);
    assert!(!has_markers(&text), "{text}");
    assert!(!has_markers(&s.recorded(&id)));
    let row = &s.json(&["list", "--project", "test:proj"])["items"][0];
    assert!(row["conflict"].is_null(), "{row}");
}

/// A draft fold that cannot settle prose reports it in JSON: the command's
/// edit is recorded, the file keeps the draft with markers, and the merge
/// object tells an agent what to do.
#[test]
fn json_reports_a_folded_draft_conflict() {
    let s = setup("mos-json");
    let id = s.new_rune("Json");
    let path = s.file(&id);
    let text = fs::read_to_string(&path).unwrap();
    fs::write(&path, text.replace("# Json\n", "# Json by hand\n")).unwrap();
    let v = s.json(&["edit", &id, "--title", "Json by flag"]);
    assert_eq!(v["committed"], true, "{v}");
    let merge = &v["merge"];
    assert_eq!(merge["merged"], false, "{v}");
    assert_eq!(merge["draftKept"], true, "{v}");
    let conflicts = merge["conflicts"].as_array().unwrap();
    assert_eq!(conflicts.len(), 1, "{v}");
    assert_eq!(conflicts[0]["area"], "prose");
    let prompt = conflicts[0]["prompt"].as_str().unwrap();
    assert!(prompt.contains(&format!("runes commit {id}")), "{prompt}");
    assert!(s.recorded(&id).contains("# Json by flag\n"));
    let text = s.text(&id);
    assert!(
        text.contains("# Json by hand") && has_markers(&text),
        "{text}"
    );
}

/// A person's editor session is a draft of theirs; an agent that edits the
/// file and commits records only its own edit, and the person's save then
/// merges.
#[test]
fn agent_commit_never_takes_human_draft() {
    let s = setup("mos-agent");
    let id = s.new_rune("Shared");
    let session = s.session(&id, &insert_after("## Acceptance", "HUMAN LINE"));
    let path = s.file(&id);
    let text = fs::read_to_string(&path).unwrap();
    fs::write(
        &path,
        text.replacen("## Description\n", "## Description\n\nAGENT LINE\n", 1),
    )
    .unwrap();
    s.ok(&["commit", &id]);
    let recorded = s.recorded(&id);
    assert!(recorded.contains("AGENT LINE") && !recorded.contains("HUMAN LINE"));
    let out = session.save();
    assert!(out.status.success(), "{}", stderr(&out));
    let recorded = s.recorded(&id);
    assert!(recorded.contains("AGENT LINE") && recorded.contains("HUMAN LINE"));
    assert!(!has_markers(&recorded), "{recorded}");
    s.assert_clean();
}

/// A command never records someone else's unrecorded draft: the comment is
/// recorded alone, the draft stays a draft on top, and committing it later
/// records it.
#[test]
fn comment_keeps_unrecorded_draft() {
    let s = setup("mos-draft");
    let id = s.new_rune("Drafted");
    let path = s.file(&id);
    let text = fs::read_to_string(&path).unwrap();
    let draft = text
        .replace("  status \"todo\"", "  status \"wip\"")
        .replacen("## Description\n", "## Description\n\nDRAFT LINE\n", 1);
    fs::write(&path, &draft).unwrap();
    let v = s.json(&["comment", &id, "-m", "recorded comment"]);
    assert_eq!(v["merge"]["draftKept"], true, "{v}");
    assert_eq!(v["modified"], true, "{v}");
    let recorded = s.recorded(&id);
    assert!(recorded.contains("recorded comment"), "{recorded}");
    assert!(!recorded.contains("DRAFT LINE") && recorded.contains("status \"todo\""));
    let text = s.text(&id);
    assert!(
        text.contains("DRAFT LINE") && text.contains("status \"wip\""),
        "{text}"
    );
    assert!(
        text.contains("recorded comment") && !has_markers(&text),
        "{text}"
    );
    s.ok(&["commit", &id]);
    assert_eq!(s.recorded(&id), text);
    s.assert_clean();
}

/// An edit against a rune deleted (tombstoned) meanwhile is merged into the
/// tombstone: nothing is lost and the rune stays deleted.
#[test]
fn edit_against_a_rune_deleted_meanwhile() {
    let s = setup("mos-deleted");
    let id = s.new_rune("Doomed");
    let session = s.session(&id, &insert_after("## Description", "LATE EDIT"));
    s.ok(&["delete", &id, "--force"]);
    let out = session.save();
    assert!(out.status.success(), "{}", stderr(&out));
    let text = s.text(&id);
    assert!(text.contains("LATE EDIT"), "{text}");
    assert!(text.contains("  deleted #true\n"), "{text}");
    assert!(!has_markers(&text), "{text}");
    let listed = s.ok(&["list", "--project", "test:proj"]);
    assert!(!listed.contains(&id), "{listed}");
    s.assert_clean();
}

/// An edit against a rune moved to another project meanwhile follows it:
/// the edit lands at the new path and id, as an edit (no second move).
#[test]
fn edit_against_a_rune_moved_meanwhile() {
    let s = setup("mos-moved");
    let id = s.new_rune("Mover");
    let session = s.session(&id, &insert_after("## Description", "EDIT AFTER MOVE"));
    let moved = s.json(&["move", &id, "--project", "other"]);
    let new_id = moved["id"].as_str().unwrap().to_string();
    assert_ne!(new_id, id);
    let out = session.save();
    assert!(out.status.success(), "{}", stderr(&out));
    let text = s.text(&new_id);
    assert!(text.contains("EDIT AFTER MOVE"), "{text}");
    assert!(text.contains(&format!("task \"{new_id}\"")), "{text}");
    assert!(!has_markers(&text), "{text}");
    let tracked = s.engine().tracked_files().unwrap();
    let old_short = id.trim_start_matches("proj-");
    let holders: Vec<_> = tracked
        .iter()
        .filter(|p| p.to_string_lossy().contains(&format!("/{old_short}--")))
        .collect();
    assert_eq!(holders.len(), 1, "{holders:?}");
    s.assert_clean();
}

/// A draft whose id another rune took remains intact for explicit reconciliation.
#[test]
fn draft_id_taken_meanwhile_is_refused() {
    let s = setup("mos-taken");
    s.new_rune("Seed");
    let draft = s.json(&["new", "--project", "test:proj", "My draft", "--no-commit"]);
    let draft_id = draft["id"].as_str().unwrap().to_string();
    let draft_path = PathBuf::from(draft["path"].as_str().unwrap());
    let rel = draft_path.strip_prefix(&s.path).unwrap().to_path_buf();
    // Another replica (a copy of the store) records a rune with that id.
    let other = s.env.home().join("replica");
    copy_dir(&s.path, &other);
    let theirs_rel = rel.with_file_name(format!(
        "{}--theirs.md",
        draft_id.trim_start_matches("proj-")
    ));
    fs::remove_file(other.join(&rel)).unwrap();
    fs::write(
        other.join(&theirs_rel),
        format!("---\ntask \"{draft_id}\" {{\n  status \"todo\"\n}}\n---\n\n# Theirs\n"),
    )
    .unwrap();
    let them = Engine::open(&other).unwrap();
    {
        let lock = them.lock_write().unwrap();
        them.record(
            &lock,
            std::slice::from_ref(&theirs_rel),
            &ChangeMeta::new("theirs", Author::new("them", "them@x")),
        )
        .unwrap()
        .unwrap();
    }
    {
        let ours = s.engine();
        let lock = ours.lock_write().unwrap();
        runes_core::merge::testing::pull(&ours, &lock, &them, &mut |_| {}).unwrap();
    }
    assert!(draft_path.exists(), "the pull removed the draft");
    let before = fs::read(&draft_path).unwrap();
    let out = s.run(&["commit", "--store", "test"]);
    assert!(!out.status.success(), "{}", stderr(&out));
    assert!(stderr(&out).contains(&draft_id));
    assert_eq!(fs::read(&draft_path).unwrap(), before);
    assert!(!s.engine().is_tracked(&rel).unwrap());
    let _ = fs::remove_dir_all(&other);
}

/// The same, with the taking rune in another bucket and the index built
/// before it arrived (decision 162's gap): the check catches the index up
/// first, so the id is still seen as taken and no two runes share it.
#[test]
fn draft_id_taken_in_another_bucket_is_refused() {
    let s = setup("mos-taken-elsewhere");
    s.new_rune("Seed");
    let draft = s.json(&["new", "--project", "test:proj", "My draft", "--no-commit"]);
    let draft_id = draft["id"].as_str().unwrap().to_string();
    let draft_path = PathBuf::from(draft["path"].as_str().unwrap());
    let rel = draft_path.strip_prefix(&s.path).unwrap().to_path_buf();
    // The index is current now, and will lag behind the pull below.
    s.ok(&["list", "--project", "test:proj"]);
    let other = s.env.home().join("replica-elsewhere");
    copy_dir(&s.path, &other);
    fs::remove_file(other.join(&rel)).unwrap();
    let bucket = PathBuf::from("proj").join("011");
    assert_ne!(rel.parent().unwrap(), bucket.as_path());
    let theirs_rel = bucket.join(format!(
        "{}--theirs.md",
        draft_id.trim_start_matches("proj-")
    ));
    let them = Engine::open(&other).unwrap();
    {
        let lock = them.lock_write().unwrap();
        runes_core::layout::prepare_dir(&them, &lock, &bucket).unwrap();
        fs::write(
            other.join(&theirs_rel),
            format!("---\ntask \"{draft_id}\" {{\n  status \"todo\"\n}}\n---\n\n# Theirs\n"),
        )
        .unwrap();
        them.record(
            &lock,
            std::slice::from_ref(&theirs_rel),
            &ChangeMeta::new("theirs", Author::new("them", "them@x")),
        )
        .unwrap()
        .unwrap();
    }
    {
        let ours = s.engine();
        let lock = ours.lock_write().unwrap();
        runes_core::merge::testing::pull(&ours, &lock, &them, &mut |_| {}).unwrap();
    }
    assert!(s.path.join(&theirs_rel).exists());
    let before = fs::read(&draft_path).unwrap();
    let out = s.run(&["commit", "--store", "test"]);
    assert!(!out.status.success(), "{}", stderr(&out));
    assert!(stderr(&out).contains(theirs_rel.to_str().unwrap()));
    assert_eq!(fs::read(&draft_path).unwrap(), before);
    let tracked = s.engine().tracked_files().unwrap();
    let holders: Vec<_> = tracked
        .iter()
        .filter(|p| runes_core::layout::path_matches(p, &draft_id))
        .collect();
    assert_eq!(holders, vec![&theirs_rel], "two runes hold {draft_id}");
    let _ = fs::remove_dir_all(&other);
}

#[test]
fn a_taken_draft_id_never_silently_retargets_existing_references() {
    for shape in ["clean", "conflicted", "unparsable"] {
        let s = setup(&format!("mos-taken-references-{shape}"));
        s.new_rune("Seed");
        let other = s.env.home().join("remote");
        copy_dir(&s.path, &other);
        let draft = s.json(&["new", "--project", "test:proj", "My draft", "--no-commit"]);
        let id = draft["id"].as_str().unwrap();
        let path = PathBuf::from(draft["path"].as_str().unwrap());
        let rel = path.strip_prefix(&s.path).unwrap().to_path_buf();
        let local = s.new_rune("Points at my draft");
        s.ok(&["edit", &local, "--dep", id]);
        let local_path = s.file(&local);
        let local_before = fs::read(&local_path).unwrap();
        match shape {
            "unparsable" => fs::write(&path, "Unparsed draft content\n").unwrap(),
            "conflicted" => {
                let text = fs::read_to_string(&path).unwrap();
                fs::write(
                    &path,
                    format!("{text}\n>>>>>>> 1\nleft\n======= 1\nright\n<<<<<<< 1\n"),
                )
                .unwrap();
            }
            _ => {}
        }
        let draft_before = fs::read(&path).unwrap();

        let theirs = rel.with_file_name(format!("{}--theirs.md", id.trim_start_matches("proj-")));
        let remote_ref = rel.with_file_name("rf1--remote-reference.md");
        fs::write(
            other.join(&theirs),
            format!("---\ntask \"{id}\" {{\n  status \"todo\"\n}}\n---\n\n# Theirs\n"),
        )
        .unwrap();
        fs::write(other.join(&remote_ref), format!("---\ntask \"proj-rf1\" {{\n  status \"todo\"\n  dep \"{id}\"\n}}\n---\n\n# Points at theirs\n")).unwrap();
        let them = Engine::open(&other).unwrap();
        let lock = them.lock_write().unwrap();
        them.record(
            &lock,
            &[theirs.clone(), remote_ref.clone()],
            &ChangeMeta::new("theirs", Author::new("them", "them@x")),
        )
        .unwrap()
        .unwrap();
        drop(lock);
        s.ok(&["store", "remote", "add", "origin", other.to_str().unwrap()]);
        let pulled = s.run(&["pull", "--json"]);
        assert_eq!(pulled.status.code(), Some(3), "{}", stderr(&pulled));
        let report: Value = serde_json::from_slice(&pulled.stdout).unwrap();
        assert_eq!(
            report["duplicateIds"],
            serde_json::json!([{"id": id, "paths": [path, s.path.join(&theirs)]}]),
            "{report}"
        );
        let ours = s.engine();

        let ambiguous = s.run(&["show", id]);
        assert!(
            !ambiguous.status.success(),
            "ambiguous id resolved: {}",
            String::from_utf8_lossy(&ambiguous.stdout)
        );
        let listed = s.json(&["list", "--all"]);
        assert_eq!(
            listed["items"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|row| row["id"] == id)
                .count(),
            2,
            "{listed}"
        );
        let local_shown = s.json(&["show", &local]);
        assert!(local_shown["deps"][0]["status"].is_null(), "{local_shown}");
        let edit = s.run(&["edit", id, "--label", "ambiguous"]);
        assert!(!edit.status.success(), "ambiguous mutation succeeded");
        let added = s.run(&["edit", "proj-rf1", "--milestone", id]);
        assert!(!added.status.success(), "ambiguous reference was accepted");
        // Rebuilding the cache must retain ambiguity, including unparsable rows.
        for suffix in ["", "-wal", "-shm"] {
            let db = s
                .env
                .runes_home()
                .join(format!("cache/test.index.sqlite{suffix}"));
            if db.exists() {
                fs::remove_file(db).unwrap();
            }
        }
        assert!(!s.run(&["show", id]).status.success());
        s.json(&["list", "--all"]);
        assert!(!s.run(&["show", id]).status.success());
        let before = ours.channel_position().unwrap();
        let remote_before = fs::read(s.path.join(&remote_ref)).unwrap();
        let out = s.run(&["commit", "--store", "test"]);
        assert!(
            !out.status.success(),
            "collision reassigned: {}",
            String::from_utf8_lossy(&out.stdout)
        );
        let error = stderr(&out);
        for text in [
            id,
            rel.to_str().unwrap(),
            theirs.to_str().unwrap(),
            &local,
            "proj-rf1",
        ] {
            assert!(error.contains(text), "{text}: {error}");
        }
        assert_eq!(ours.channel_position().unwrap(), before);
        assert_eq!(fs::read(&path).unwrap(), draft_before);
        assert_eq!(fs::read(local_path).unwrap(), local_before);
        assert_eq!(fs::read(s.path.join(&remote_ref)).unwrap(), remote_before);
        if shape == "clean" {
            // Follow the guidance: allocate an ID, preserve the original,
            // and explicitly retarget only the reference that meant this draft.
            let fresh = s.json(&["new", "--project", "test:proj", "Reconciled", "--no-commit"]);
            let new_id = fresh["id"].as_str().unwrap();
            let new_path = Path::new(fresh["path"].as_str().unwrap());
            let text = String::from_utf8(draft_before.clone())
                .unwrap()
                .replacen(id, new_id, 1);
            fs::write(new_path, text).unwrap();
            s.ok(&["edit", &local, "--remove-dep", id, "--dep", new_id]);
            let backup = s.env.home().join("original-draft.md");
            fs::rename(&path, &backup).unwrap();
            s.ok(&["commit", new_id]);
            assert_eq!(fs::read(backup).unwrap(), draft_before);
            assert!(s.recorded(&local).contains(&format!("dep \"{new_id}\"")));
            assert!(s.recorded(new_id).contains("# My draft"));
            assert_eq!(fs::read(s.path.join(&remote_ref)).unwrap(), remote_before);
        }
    }
}

fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap().flatten() {
        let (src, dst) = (entry.path(), to.join(entry.file_name()));
        if src.is_dir() {
            copy_dir(&src, &dst);
        } else {
            fs::copy(&src, &dst).unwrap();
        }
    }
}

/// A crash between writing the file and recording loses nothing: the
/// command's edit is left as an unrecorded edit next to the draft, and a
/// later commit records both. A crash before the write changes nothing.
#[test]
fn crash_between_write_and_record_loses_nothing() {
    for (step, written) in [("save-after-changes", false), ("save-after-write", true)] {
        let s = setup(&format!("mos-crash-{step}"));
        let id = s.new_rune("Crashy");
        let path = s.file(&id);
        let text = fs::read_to_string(&path).unwrap();
        let draft = text.replacen("## Description\n", "## Description\n\nDRAFT\n", 1);
        fs::write(&path, &draft).unwrap();
        let before = s.recorded(&id);
        let out = s
            .cmd()
            .env("RUNES_TEST_CRASH_AT", step)
            .args(["comment", &id, "-m", "CRASHED COMMENT"])
            .output()
            .unwrap();
        assert!(!out.status.success(), "{step}: did not crash");
        assert_eq!(s.recorded(&id), before, "{step}: recorded before the crash");
        let disk = fs::read_to_string(&path).unwrap();
        assert!(disk.contains("DRAFT"), "{step}: {disk}");
        assert_eq!(disk.contains("CRASHED COMMENT"), written, "{step}: {disk}");
        // The store opens and the next commit records what is on disk.
        s.ok(&["commit", &id]);
        assert_eq!(s.recorded(&id), disk, "{step}");
        s.assert_clean();
    }
}

/// N processes on one rune at once: comments, label and dep additions,
/// status/assignee edits, and editor sessions that add a label and a
/// comment. No comment, label or dep is lost, none is duplicated, the pair
/// is one writer's whole pair, and the rune ends clean.
#[test]
fn concurrent_mixed_writers_lose_nothing() {
    let s = setup("mos-stress");
    let id = s.new_rune("Stress");
    s.ok(&["comment", &id, "-m", "c-base"]);
    let deps: Vec<String> = (0..3).map(|i| s.new_rune(&format!("Dep {i}"))).collect();
    let pairs = [
        ("wip", "p0@x.org"),
        ("closed", "p1@x.org"),
        ("todo", "p2@x.org"),
    ];
    let mut sessions = Vec::new();
    for e in 0..3 {
        let add = format!("e-comment-{e}");
        let label = format!(
            "awk '$0 == \"}}\" && !done {{print \"  labels \\\"e{e}\\\"\"; done=1}} {{print}}'"
        );
        let transform = format!("{} | {label}", insert_after("c-base", &add));
        sessions.push(s.session(&id, &transform));
    }
    let mut children: Vec<Child> = Vec::new();
    let spawn = |args: Vec<String>| -> Child {
        s.cmd()
            .args(&args)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    for i in 0..4 {
        children.push(spawn(vec![
            "comment".into(),
            id.clone(),
            "-m".into(),
            format!("p-comment-{i}"),
        ]));
        children.push(spawn(vec![
            "edit".into(),
            id.clone(),
            "--label".into(),
            format!("p{i}"),
        ]));
    }
    for d in &deps {
        children.push(spawn(vec![
            "edit".into(),
            id.clone(),
            "--dep".into(),
            d.clone(),
        ]));
    }
    for (st, who) in pairs {
        children.push(spawn(vec![
            "edit".into(),
            id.clone(),
            "--status".into(),
            st.into(),
            "--assignee".into(),
            who.into(),
        ]));
    }
    for child in children {
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "{}", stderr(&out));
    }
    for session in sessions {
        let out = session.save();
        assert!(out.status.success(), "{}", stderr(&out));
    }
    let text = s.text(&id);
    assert!(!has_markers(&text), "{text}");
    assert_eq!(text, s.recorded(&id));
    for c in (0..4)
        .map(|i| format!("p-comment-{i}"))
        .chain((0..3).map(|e| format!("e-comment-{e}")))
        .chain(["c-base".to_string()])
    {
        assert_eq!(text.matches(&format!("{c}\n")).count(), 1, "{c}: {text}");
    }
    let shown = s.json(&["show", &id]);
    let labels: Vec<&str> = shown["labels"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l.as_str().unwrap())
        .collect();
    for l in ["p0", "p1", "p2", "p3", "e0", "e1", "e2"] {
        assert_eq!(
            labels.iter().filter(|x| **x == l).count(),
            1,
            "{l}: {labels:?}"
        );
    }
    let got_deps: Vec<&str> = shown["deps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["id"].as_str().unwrap())
        .collect();
    for d in &deps {
        assert_eq!(
            got_deps.iter().filter(|x| **x == d.as_str()).count(),
            1,
            "{got_deps:?}"
        );
    }
    let state = shown["status"]["state"].as_str().unwrap();
    let assignee = shown["assignee"].as_str().unwrap_or("");
    assert!(
        pairs
            .iter()
            .any(|(st, who)| *st == state && *who == assignee),
        "split pair: {state} / {assignee}"
    );
    s.assert_clean();
}

/// Write a draft into the rune's file: a status change and a body line.
fn write_draft(s: &S, id: &str) -> String {
    let path = s.file(id);
    let text = fs::read_to_string(&path).unwrap();
    let draft = text
        .replacen("  status \"todo\"\n", "  status \"wip\"\n", 1)
        .replacen("## Description\n", "## Description\n\nDRAFT LINE\n", 1);
    assert!(draft.contains("  status \"wip\"\n"), "{draft}");
    fs::write(&path, &draft).unwrap();
    draft
}

/// The command's own edit is recorded, the draft is not, and the draft is
/// still on disk on top of the recorded text; committing it later records it.
fn assert_draft_kept(s: &S, id: &str, recorded_has: &str) {
    let recorded = s.recorded(id);
    assert!(!recorded.contains("DRAFT LINE"), "{recorded}");
    assert!(recorded.contains(recorded_has), "{recorded}");
    let text = s.text(id);
    assert!(
        text.contains("DRAFT LINE")
            && text.contains("  status \"wip\"\n")
            && text.contains(recorded_has),
        "{text}"
    );
    assert!(!has_markers(&text), "{text}");
    s.ok(&["commit", id]);
    assert_eq!(s.recorded(id), text);
    s.assert_clean();
}

#[test]
fn archive_keeps_unrecorded_draft() {
    let s = setup("mos-archive");
    let id = s.new_rune("Archived");
    write_draft(&s, &id);
    let v = s.json(&["archive", &id]);
    assert_eq!(v["merge"]["draftKept"], true, "{v}");
    assert_draft_kept(&s, &id, "archived #true");
}

#[test]
fn delete_keeps_unrecorded_draft() {
    let s = setup("mos-delete");
    let id = s.new_rune("Deleted");
    write_draft(&s, &id);
    s.ok(&["delete", &id, "--force"]);
    assert_draft_kept(&s, &id, "deleted #true");
}

#[test]
fn incoming_delete_or_cross_store_move_keeps_a_draft_on_its_tombstone() {
    for moving in [false, true] {
        let s = setup(&format!("mos-incoming-tombstone-{moving}"));
        let id = s.new_rune("Draft survives remotely deleted rune");
        let rel = s.rel(&id);
        let original_key = s.engine().file_key(&rel).unwrap();
        let env = TestEnv::new(&format!("mos-tombstone-remote-{moving}"));
        let remote = S {
            path: env.home().join("store"),
            env,
        };
        remote.ok(&[
            "store",
            "clone",
            s.path.to_str().unwrap(),
            "--name",
            "test",
            "--path",
            remote.path.to_str().unwrap(),
            "--default",
        ]);
        write_draft(&s, &id);
        let destination = remote.env.home().join("destination");
        if moving {
            remote.ok(&[
                "store",
                "init",
                "destination",
                "--path",
                destination.to_str().unwrap(),
            ]);
            remote.ok(&["move", &id, "--project", "destination:proj"]);
        } else {
            remote.ok(&["delete", &id, "--force"]);
        }
        s.ok(&[
            "store",
            "remote",
            "add",
            "origin",
            remote.path.to_str().unwrap(),
        ]);
        s.ok(&["pull"]);
        assert_eq!(s.engine().file_key(&rel).unwrap(), original_key);
        assert!(s.recorded(&id).contains("deleted #true"));
        assert!(!s.recorded(&id).contains("DRAFT LINE"));
        assert_draft_kept(&s, &id, "deleted #true");
        assert_eq!(s.engine().file_key(&rel).unwrap(), original_key);
        let visible = s.json(&["list", "--all"]);
        assert!(
            !visible["items"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| row["id"] == id),
            "{visible}"
        );
        if moving {
            let target = Engine::open(&destination).unwrap();
            let path = runes_core::layout::resolve_one(&destination, &id).unwrap();
            let text = target.recorded_text(&path).unwrap().unwrap();
            assert!(
                !text.contains("deleted #true") && !text.contains("DRAFT LINE"),
                "{text}"
            );
        }
    }
}

#[test]
fn restore_keeps_unrecorded_draft() {
    let s = setup("mos-restore");
    let id = s.new_rune("Restored");
    let rev = s.json(&["log", &id])["items"][0]["revision"]
        .as_str()
        .unwrap()
        .to_string();
    s.ok(&["edit", &id, "--label", "later"]);
    write_draft(&s, &id);
    let v = s.json(&["restore", &id, "--revision", &rev]);
    assert_eq!(v["merge"]["draftKept"], true, "{v}");
    assert!(!s.recorded(&id).contains("later"), "{}", s.recorded(&id));
    assert_draft_kept(&s, &id, "# Restored");
}

#[test]
fn move_carries_unrecorded_draft() {
    let s = setup("mos-move");
    let id = s.new_rune("Moving");
    // A body-only draft: a field draft next to the root line is
    // `move_with_a_field_draft_conflicts_in_the_draft_only`.
    let path = s.file(&id);
    let text = fs::read_to_string(&path).unwrap();
    fs::write(
        &path,
        text.replacen("## Description\n", "## Description\n\nDRAFT LINE\n", 1),
    )
    .unwrap();
    let old_path = s.file(&id);
    let v = s.json(&["move", &id, "--project", "other"]);
    let new_id = v["id"].as_str().unwrap().to_string();
    assert_ne!(new_id, id);
    assert_eq!(v["merge"]["draftKept"], true, "{v}");
    assert!(!old_path.exists());
    let recorded = s.recorded(&new_id);
    assert!(
        recorded.contains(&format!("task \"{new_id}\"")),
        "{recorded}"
    );
    let text = s.text(&new_id);
    assert!(text.contains(&format!("task \"{new_id}\"")), "{text}");
    let recorded = s.recorded(&new_id);
    assert!(!recorded.contains("DRAFT LINE"), "{recorded}");
    assert!(text.contains("DRAFT LINE") && !has_markers(&text), "{text}");
    s.ok(&["commit", &new_id]);
    assert_eq!(s.recorded(&new_id), text);
    s.assert_clean();
}

/// A move rewrites the root line (`task "<id>" {`), and a draft that
/// replaces the field line right after it is an order conflict with it in
/// Pijul. The field resolver settles the root line with the fields (review
/// M4: one id on every side, kind by last writer wins), so the fold leaves
/// the draft clean: the moved id, the draft's status and its body line.
/// The move is recorded clean, without the draft.
#[test]
fn move_with_a_field_draft_merges_in_the_draft() {
    let s = setup("mos-move-field");
    let id = s.new_rune("Moving");
    write_draft(&s, &id);
    let v = s.json(&["move", &id, "--project", "other"]);
    let new_id = v["id"].as_str().unwrap().to_string();
    assert_eq!(v["merge"]["draftKept"], true, "{v}");
    let recorded = s.recorded(&new_id);
    assert!(!has_markers(&recorded) && !recorded.contains("DRAFT LINE"));
    let text = s.text(&new_id);
    assert!(!has_markers(&text), "{text}");
    assert!(
        text.contains(&format!("task \"{new_id}\" {{\n  status \"wip\""))
            && text.contains("DRAFT LINE"),
        "{text}"
    );
}

/// `runes edit a b c --label x` records one change per rune, all in one
/// transaction: a crash before its commit records none of them. A rune
/// holding a draft that is not the command's keeps it as a draft.
#[test]
fn bulk_edit_one_transaction() {
    let s = setup("mos-bulk");
    let ids: Vec<String> = (0..12).map(|i| s.new_rune(&format!("Bulk {i}"))).collect();
    write_draft(&s, &ids[3]);
    let before = s.engine().log(1000, false).unwrap().len();
    let mut args = vec!["edit"];
    args.extend(ids.iter().map(String::as_str));
    args.extend(["--label", "bulk"]);
    let out = s
        .cmd()
        .env("RUNES_TEST_CRASH_AT", "before-commit")
        .args(&args)
        .output()
        .unwrap();
    assert!(!out.status.success(), "did not crash");
    for (i, id) in ids.iter().enumerate() {
        if i != 3 {
            assert!(!s.recorded(id).contains("\"bulk\""), "{id} recorded");
        }
    }
    // Only the draft holder's own save (its own transaction) went in.
    assert!(s.engine().log(1000, false).unwrap().len() <= before + 1);
    s.ok(&args);
    for id in &ids {
        assert!(s.recorded(id).contains("\"bulk\""), "{}", s.recorded(id));
    }
    // One change per rune, each touching that rune (and maybe the mailmap).
    let log = s.engine().log(1000, true).unwrap();
    let mut touched: Vec<String> = Vec::new();
    for info in &log[..log.len() - before] {
        let runes: Vec<&String> = info.paths.iter().filter(|p| p.ends_with(".md")).collect();
        assert!(runes.len() <= 1, "{:?}", info.paths);
        touched.extend(runes.into_iter().cloned());
    }
    touched.sort();
    touched.dedup();
    assert_eq!(touched.len(), ids.len(), "{touched:?}");
    let text = s.text(&ids[3]);
    assert!(
        text.contains("DRAFT LINE") && text.contains("\"bulk\""),
        "{text}"
    );
    assert!(!s.recorded(&ids[3]).contains("DRAFT LINE"));
    assert_eq!(s.engine().changed_paths().unwrap(), vec![s.rel(&ids[3])]);
}

#[test]
fn bulk_edit_checks_later_stores_before_writing_any_store() {
    let s = setup("mos-bulk-stores");
    let first = s.new_rune("First store");
    let other_root = s.env.home().join("zz-other");
    s.ok(&[
        "store",
        "init",
        "other",
        "--path",
        other_root.to_str().unwrap(),
    ]);
    let other = s.json(&["new", "--project", "other:proj", "Other store", "--commit"]);
    let other_id = other["id"].as_str().unwrap();
    let other_path = PathBuf::from(other["path"].as_str().unwrap());
    let duplicate = other_path.with_file_name(format!(
        "{}--duplicate.md",
        other_id.trim_start_matches("proj-")
    ));
    fs::copy(&other_path, &duplicate).unwrap();
    let engine = Engine::open(&other_root).unwrap();
    {
        let lock = engine.lock_write().unwrap();
        engine
            .record(
                &lock,
                &[duplicate.strip_prefix(&other_root).unwrap().to_path_buf()],
                &ChangeMeta::new("duplicate", Author::new("Other", "other@x")),
            )
            .unwrap();
    }
    let paths = [s.file(&first), other_path, duplicate];
    let bytes: Vec<_> = paths.iter().map(|p| fs::read(p).unwrap()).collect();
    let position = s.engine().channel_position().unwrap();
    let other_position = engine.channel_position().unwrap();
    let ambiguous = format!("other:{other_id}");
    for rejected in ["other:", "other:proj-missing", ambiguous.as_str()] {
        let out = s.run(&["edit", &first, rejected, "--label", "must-not-land"]);
        assert!(!out.status.success(), "{rejected} was accepted");
        for (path, before) in paths.iter().zip(&bytes) {
            assert_eq!(fs::read(path).unwrap(), *before, "{rejected}: {path:?}");
        }
        assert_eq!(s.engine().channel_position().unwrap(), position);
        assert_eq!(engine.channel_position().unwrap(), other_position);
    }
}

#[test]
fn bulk_edit_keeps_a_draft_with_unchanged_size_and_mtime() {
    let s = setup("mos-bulk-preserved-stat");
    let drafted = s.new_rune("Base A");
    let other = s.new_rune("Other");
    let path = s.file(&drafted);
    let before = fs::metadata(&path).unwrap();
    let text = fs::read_to_string(&path)
        .unwrap()
        .replace("Base A", "Base B");
    fs::write(&path, text).unwrap();
    fs::File::open(&path)
        .unwrap()
        .set_times(fs::FileTimes::new().set_modified(before.modified().unwrap()))
        .unwrap();

    s.ok(&["edit", &drafted, &other, "--label", "bulk"]);

    let recorded = s.recorded(&drafted);
    assert!(
        recorded.contains("# Base A") && recorded.contains("\"bulk\""),
        "{recorded}"
    );
    let draft = s.text(&drafted);
    assert!(
        draft.contains("# Base B") && draft.contains("\"bulk\""),
        "{draft}"
    );
}

/// Make a field merge in the rune's history: an editor session closes it
/// while another process reassigns it, so a field resolution is recorded.
fn field_merge(s: &S, id: &str) {
    let session = s.session(id, &replace_line("  status ", "  status \"closed\""));
    s.ok(&["edit", id, "--assignee", "bob@example.com"]);
    let out = session.save();
    assert!(out.status.success(), "{}", stderr(&out));
    let log = s.json(&["log", id]);
    let resolved = log["items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|c| c.to_string().contains("resolve fields"));
    assert!(resolved, "no field resolution recorded: {log}");
    s.assert_clean();
}

/// The draft kinds review C1 names: (what to replace, its replacement, the
/// text the working copy must keep).
fn c1_drafts(text: &str) -> Vec<(&'static str, String)> {
    let status = text
        .lines()
        .find(|l| l.starts_with("  status "))
        .unwrap()
        .to_string();
    let title = text
        .lines()
        .find(|l| l.starts_with("# "))
        .unwrap()
        .to_string();
    vec![
        (
            "status",
            text.replacen(&status, "  status \"wip:review\"", 1),
        ),
        (
            "labels",
            text.replacen(&status, &format!("{status}\n  labels \"drafted\""), 1),
        ),
        (
            "custom",
            text.replacen(&status, &format!("{status}\n  priority \"high\""), 1),
        ),
        ("title", text.replacen(&title, "# Drafted title", 1)),
    ]
}

fn c1_kept(kind: &str) -> &'static str {
    match kind {
        "status" => "  status \"wip:review\"\n",
        "labels" => "\"drafted\"",
        "custom" => "  priority \"high\"\n",
        _ => "# Drafted title\n",
    }
}

/// Review C1: a draft's frontmatter (or title) edit survives a fold by
/// `comment` and by `edit` with flags from another process, on runes with
/// and without a field merge in their history.
#[test]
fn draft_field_edits_survive_folds() {
    let s = setup("mos-c1");
    for prior in [false, true] {
        let probe = s.new_rune("Probe");
        let n = c1_drafts(&s.text(&probe)).len();
        for k in 0..n {
            let id = s.new_rune(&format!("C1 {prior} {k}"));
            if prior {
                field_merge(&s, &id);
            }
            let (kind, draft) = c1_drafts(&s.text(&id)).swap_remove(k);
            fs::write(s.file(&id), &draft).unwrap();
            let v = s.json(&["comment", &id, "-m", "folded by comment"]);
            assert_eq!(v["merge"]["draftKept"], true, "{kind} {prior}: {v}");
            let text = s.text(&id);
            assert!(
                text.contains(c1_kept(kind)) && text.contains("folded by comment"),
                "{kind} (prior merge: {prior}) lost by comment:\n{text}"
            );
            assert!(!has_markers(&text), "{text}");
            let v = s.json(&["edit", &id, "--label", "by-flags"]);
            assert_eq!(v["merge"]["draftKept"], true, "{kind} {prior}: {v}");
            let text = s.text(&id);
            assert!(
                text.contains(c1_kept(kind)) && text.contains("by-flags"),
                "{kind} (prior merge: {prior}) lost by edit:\n{text}"
            );
            assert!(!has_markers(&text), "{text}");
            assert!(!s.recorded(&id).contains(c1_kept(kind)));
            s.ok(&["commit", &id]);
            assert_eq!(s.recorded(&id), text);
        }
    }
    s.assert_clean();
}

/// Review C1, scenario A: the draft and the command set the same field.
/// The command's value is recorded; the draft (later by the ladder) keeps
/// its value in the working copy.
#[test]
fn draft_status_overlapping_the_commands_status_stays_in_the_draft() {
    let s = setup("mos-c1a");
    for prior in [false, true] {
        let id = s.new_rune(&format!("Overlap {prior}"));
        if prior {
            field_merge(&s, &id);
        }
        let text = s.text(&id);
        let status = text.lines().find(|l| l.starts_with("  status ")).unwrap();
        let draft = text.replacen(status, "  status \"wip\"\n  labels \"drafted\"", 1);
        fs::write(s.file(&id), &draft).unwrap();
        let v = s.json(&["edit", &id, "--status", "closed"]);
        assert_eq!(v["merge"]["draftKept"], true, "{v}");
        let recorded = s.recorded(&id);
        assert!(recorded.contains("  status \"closed\"\n"), "{recorded}");
        let text = s.text(&id);
        assert!(
            text.contains("  status \"wip\"\n") && text.contains("\"drafted\""),
            "prior merge {prior}:\n{text}"
        );
        assert!(!has_markers(&text), "{text}");
        s.ok(&["commit", &id]);
    }
    s.assert_clean();
}

/// Run `args` paused at `step` (`RUNES_TEST_PAUSE_AT`); `during` runs while
/// it waits; the command's output.
fn paused(s: &S, step: &str, args: &[&str], during: impl FnOnce()) -> Output {
    let dir = s.env.home().join(format!("pause-{}", unique()));
    fs::create_dir_all(&dir).unwrap();
    let child = s
        .cmd()
        .env("RUNES_TEST_PAUSE_AT", step)
        .env("RUNES_TEST_PAUSE_DIR", &dir)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    assert!(wait_for(&dir.join("paused"), 20), "never paused at {step}");
    during();
    fs::write(dir.join("go"), "").unwrap();
    child.wait_with_output().unwrap()
}

/// Review H2: a person saves the file from their editor (no lock) while a
/// command is saving it. With a draft already there (merge on save), the
/// new draft is folded, never overwritten, and never recorded by the
/// command. On the plain path (no draft before; the command wrote the file
/// and records it next) the command refuses to record the other writer's
/// text as its own.
#[test]
fn save_does_not_overwrite_a_draft_written_during_the_save() {
    let s = setup("mos-h2");
    for had_draft in [false, true] {
        let id = s.new_rune(&format!("Raced {had_draft}"));
        let path = s.file(&id);
        if had_draft {
            write_draft(&s, &id);
        }
        let step = if had_draft {
            "save-before-write"
        } else {
            "commit-before-record"
        };
        let out = paused(
            &s,
            step,
            &["comment", &id, "-m", "the command's comment"],
            || {
                let text = fs::read_to_string(&path).unwrap();
                let d2 = text.replacen("## Acceptance\n", "SECOND DRAFT\n\n## Acceptance\n", 1);
                fs::write(&path, d2).unwrap();
            },
        );
        let text = s.text(&id);
        let recorded = s.recorded(&id);
        assert!(
            text.contains("SECOND DRAFT"),
            "had draft {had_draft}:\n{text}"
        );
        assert!(!recorded.contains("SECOND DRAFT"), "{recorded}");
        assert!(!has_markers(&text), "{text}");
        if had_draft {
            assert!(out.status.success(), "{}", stderr(&out));
            assert!(text.contains("the command's comment"), "{text}");
            assert!(text.contains("DRAFT LINE") && text.contains("status \"wip\""));
            assert!(recorded.contains("the command's comment"), "{recorded}");
        } else {
            assert!(!out.status.success(), "recorded over a raced write");
            assert!(stderr(&out).contains("changed on disk"), "{}", stderr(&out));
            assert!(!recorded.contains("the command's comment"), "{recorded}");
        }
        s.ok(&["commit", &id]);
    }
    s.assert_clean();
}

fn bulk_refresh_keeps_foreign_draft(step: &str) {
    let s = setup(&format!("mos-refresh-{step}"));
    let drafted = s.new_rune("Foreign draft");
    let other = s.new_rune("Other bulk rune");
    let path = s.file(&drafted);
    let out = paused(
        &s,
        step,
        &["edit", &drafted, &other, "--label", "batch"],
        || {
            let text = fs::read_to_string(&path).unwrap();
            fs::write(&path, format!("{text}\nFOREIGN DRAFT\n")).unwrap();
        },
    );
    assert_eq!(
        out.status.success(),
        step == "commit-before-refresh",
        "{}",
        stderr(&out)
    );
    assert!(s.recorded(&other).contains("\"batch\""));
    assert!(!s.recorded(&drafted).contains("FOREIGN DRAFT"));

    let next = s.json(&["edit", &drafted, &other, "--label", "next"]);
    let recorded = s.recorded(&drafted);
    assert!(!recorded.contains("FOREIGN DRAFT"), "{step}: {recorded}");
    assert!(recorded.contains("\"next\""), "{recorded}");
    assert!(s.text(&drafted).contains("FOREIGN DRAFT"));
    assert!(
        next["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["id"] == drafted && row["modified"] == true),
        "{next}"
    );
}

#[test]
fn bulk_refresh_keeps_skipped_draft_unrecorded() {
    bulk_refresh_keeps_foreign_draft("commit-before-record");
}

#[test]
fn bulk_refresh_keeps_postcommit_draft_unrecorded() {
    bulk_refresh_keeps_foreign_draft("commit-before-refresh");
}

/// Black-box C1 matrix (local): a person hand-edits labels, a dep or the
/// milestone (unrecorded) together with a body line; then a command on the
/// same rune edits a field. Every hand-edited line is still in the file,
/// and `draftKept` is reported.
#[test]
fn hand_edited_fields_survive_local_field_edits() {
    let s = setup("mos-c1-matrix");
    let other = s.new_rune("Dep target");
    let ops: Vec<Vec<String>> = vec![
        vec!["--status".into(), "wip".into()],
        vec!["--assignee".into(), "cy@example.com".into()],
        vec!["--label".into(), "agentlabel".into()],
        vec!["--dep".into(), other.clone()],
        vec!["--title".into(), "Retitled".into()],
    ];
    for field in ["labels", "dep", "milestone"] {
        for op in &ops {
            let id = s.json(&[
                "new",
                "--project",
                "test:proj",
                "Matrix",
                "--commit",
                "--label",
                "base",
            ])["id"]
                .as_str()
                .unwrap()
                .to_string();
            let path = s.file(&id);
            let text = fs::read_to_string(&path).unwrap();
            let hand = match field {
                "labels" => ("  labels \"base\"\n", "  labels \"base\" \"draftlabel\"\n"),
                "dep" => (
                    "  labels \"base\"\n",
                    "  labels \"base\"\n  dep \"proj-hand1\"\n",
                ),
                _ => (
                    "  labels \"base\"\n",
                    "  labels \"base\"\n  milestone \"m-hand\"\n",
                ),
            };
            assert!(text.contains(hand.0), "{text}");
            let draft = text.replacen(hand.0, hand.1, 1).replacen(
                "## Description\n",
                "## Description\n\nDRAFT BODY\n",
                1,
            );
            fs::write(&path, &draft).unwrap();
            let mut args = vec!["edit", id.as_str()];
            args.extend(op.iter().map(String::as_str));
            let v = s.json(&args);
            assert_eq!(v["merge"]["draftKept"], true, "{field} {op:?}: {v}");
            let after = s.text(&id);
            let kept = match field {
                "labels" => "\"draftlabel\"",
                "dep" => "  dep \"proj-hand1\"\n",
                _ => "  milestone \"m-hand\"\n",
            };
            for l in [kept, "DRAFT BODY", "\"base\""] {
                assert!(
                    after.contains(l),
                    "{field} × {op:?}: hand-edited {l:?} lost:\n{after}"
                );
            }
            assert!(!has_markers(&after), "{field} × {op:?}:\n{after}");
            s.ok(&["commit", &id]);
        }
    }
    s.assert_clean();
}
