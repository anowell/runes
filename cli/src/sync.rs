//! `runes pull`, `push`, `sync`, `store clone|publish|remote` and the hidden
//! `serve --stdio` (rn-esd). Exit codes for pull, push and sync: 0 done and
//! clean; 3 done, with conflicts left (here, or reported by the remote),
//! unless the remote is its store's authority (it says so at `hello`) and
//! the exchange did not complete both ways (a pull alone, or a push that
//! failed): then 0, the conflicts listed as `pending` (awaiting hub). A
//! sync that pushed to an authority pulls again to bring its resolutions
//! back; what stands after that is a conflict (exit 3);
//! 1 failure (the report says what did succeed), or, when the cause can be
//! told: 4 the remote cannot be reached (ssh failed or got no answer, or
//! no store at its path; error code `unreachable`, or `host-key` when ssh
//! refused the host key, `auth` when the far side refused the credentials),
//! 5 the far side has no
//! `runes`, 6 the peer speaks another protocol version or holds another
//! store, 7 the peer closed the connection, 8 the store has no remote.
//! 2 is a usage error, as for every command (docs/schema.md, JSON output).
//! With `--json` the report is one object on every outcome; a failure adds
//! `error: {code, message}` beside what did succeed, `code` naming the
//! cause.

use crate::output;
use crate::remote::{self, Location};
use crate::saving;
use crate::user_config;
use crate::{engine_for, load_context, resolve_commit_author, resolve_store_with_context};
use runes_core::authorship::escape;
use runes_core::authorship::keys::PersonKeys;
use runes_core::authorship::sshsig::SecretKey;
use runes_core::config::Store;
use runes_core::exchange::{self, PullReport, PushReport};
use runes_core::layout;
use runes_core::merge::Conflict;
use runes_core::paths::runes_home;
use runes_core::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

pub const EXIT_CONFLICTS: i32 = 3;
pub const EXIT_UNREACHABLE: i32 = 4;
pub const EXIT_NO_REMOTE_RUNES: i32 = 5;
pub const EXIT_PROTOCOL: i32 = 6;
pub const EXIT_CLOSED: i32 = 7;
pub const EXIT_NO_REMOTE: i32 = 8;

/// The text every "no remote" failure starts with.
const NO_REMOTE: &str = "has no remote;";

/// What kind of failure an error message reports (the JSON error `code`),
/// and its exit code.
pub fn error_kind(msg: &str) -> (&'static str, i32) {
    let has = |s: &str| msg.contains(s);
    if has(NO_REMOTE) {
        ("no-remote", EXIT_NO_REMOTE)
    } else if has("ssh host key is not trusted here") {
        ("host-key", EXIT_UNREACHABLE)
    } else if has("refused this machine's ssh credentials") {
        ("auth", EXIT_UNREACHABLE)
    } else if has("cannot reach the remote")
        || has("no runes store at")
        || runes_core::exchange::refusal_code(msg) == Some(runes_core::exchange::NO_STORE)
    {
        ("unreachable", EXIT_UNREACHABLE)
    } else if has("the far side has no runes") {
        ("no-remote-runes", EXIT_NO_REMOTE_RUNES)
    } else if has("protocol version") || has("different stores") || has("garbage from the peer") {
        ("protocol", EXIT_PROTOCOL)
    } else if has("closed the connection") || has("closed the stream") {
        ("closed", EXIT_CLOSED)
    } else {
        ("error", 1)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Pull,
    Push,
    Both,
}

/// What one pull, push or sync did, as `--json` prints it.
#[derive(Debug, Default)]
struct Report {
    store: String,
    remote: String,
    pulled: usize,
    pushed: usize,
    signed: usize,
    /// Rune ids (else paths) left in conflict, here or on the remote.
    conflicts: Vec<String>,
    duplicate_ids: BTreeMap<String, BTreeSet<PathBuf>>,
    /// Runes whose uncommitted edit a pull kept unmerged.
    drafts: Vec<String>,
    /// Signature problems in what was received.
    signatures: Vec<String>,
    dangling: Vec<(String, String)>,
    missing_references: Vec<runes_core::merge::MissingReference>,
    cycles: Vec<(String, String)>,
    /// Pulled changes not applied, with why (an amended change, and what
    /// depends on one).
    refused: Vec<String>,
    /// Damaged change files fetched again.
    repaired: usize,
    /// Whether a pull applied changes here (then merge ran on them).
    merged: bool,
    /// Resolutions Runes built for what was pulled (protocol v1).
    resolutions: usize,
    /// Conflicts merge left in what was pulled, with their prompts.
    merge_conflicts: Vec<Conflict>,
    /// The remote said it is its store's authority.
    authority: bool,
    remote_conflicts: Vec<Conflict>,
    remote_paths: Vec<PathBuf>,
    /// What stands in conflict here waits for the authority (reported as
    /// `pending`): the remote is the authority and this exchange did not
    /// complete both ways. After a whole sync the authority holds every
    /// change here and settled what it could, so what still stands is a
    /// conflict (one it escalated, or one only this replica draws).
    awaiting: bool,
    errors: Vec<String>,
}

impl Report {
    /// The `--json` object, without `schema` (docs/schema.md, JSON
    /// output): a failure adds `error` beside what did succeed.
    fn json(&self) -> serde_json::Value {
        let mut out = serde_json::json!({
            "store": if self.store.is_empty() { None } else { Some(&self.store) },
            "remote": if self.remote.is_empty() { None } else { Some(&self.remote) },
            "pulled": self.pulled,
            "pushed": self.pushed,
            "signed": self.signed,
            "conflicts": if self.awaiting { &[][..] } else { &self.conflicts[..] },
            "pending": if self.awaiting { &self.conflicts[..] } else { &[][..] },
            "authority": self.authority,
            "draftsKept": self.drafts,
            "duplicateIds": self.duplicate_ids.iter().map(|(id, paths)| serde_json::json!({"id":id,"paths":paths})).collect::<Vec<_>>(),
            "signatureProblems": self.signatures,
            "dependencyCycles": self.cycles.iter().map(|(id, target)| serde_json::json!({"id": id, "target": target})).collect::<Vec<_>>(),
            "missingReferences": self.missing_references.iter().map(|r| serde_json::json!({"id":r.id,"kind":r.kind,"target":r.target})).collect::<Vec<_>>(),
            "dangling": self.dangling.iter().map(|(id, target)| serde_json::json!({"id": id, "target": target})).collect::<Vec<_>>(),
            "refused": self.refused,
            "repaired": self.repaired,
            "merge": self.merge_json(),
        });
        if let Some(first) = self.errors.first() {
            out["error"] = serde_json::json!({
                "code": error_kind(first).0,
                "message": self.errors.join("; "),
            });
        }
        out
    }

    /// Local merge results or the authority's standing conflict details.
    fn merge_json(&self) -> serde_json::Value {
        if !self.merged && self.remote_conflicts.is_empty() {
            return serde_json::Value::Null;
        }
        serde_json::json!({
            "merged": self.merged,
            "draftKept": !self.drafts.is_empty(),
            "resolutions": self.resolutions,
            "conflicts": saving::conflicts_json(&self.merge_conflicts.iter().chain(&self.remote_conflicts).cloned().collect::<Vec<_>>()),
        })
    }

    fn print(&self, direction: Direction) {
        if self.remote.is_empty() {
            for err in &self.errors {
                eprintln!("error: {err}");
            }
            return;
        }
        if matches!(direction, Direction::Pull | Direction::Both) {
            println!("Pulled {} change(s) from {}", self.pulled, self.remote);
        }
        if matches!(direction, Direction::Push | Direction::Both) && self.errors.is_empty() {
            println!(
                "Pushed {} change(s) to {} ({} signed)",
                self.pushed, self.remote, self.signed
            );
        }
        for id in &self.conflicts {
            if self.awaiting {
                println!("awaiting hub: {id} (the remote settles it once pushed; the rune stays editable)");
            } else {
                println!("conflict: {id}");
            }
        }
        for (id, paths) in &self.duplicate_ids {
            eprintln!(
                "ambiguous rune {}: more than one file has this ID",
                escape(id)
            );
            for path in paths {
                eprintln!("  {}", escape(&path.display().to_string()));
            }
        }
        for id in &self.drafts {
            println!(
                "kept your uncommitted edit of {id}, now on top of the pulled changes; \
                 it stays uncommitted (`runes commit {id}` records it)"
            );
        }
        for conflict in self.merge_conflicts.iter().chain(&self.remote_conflicts) {
            eprintln!(
                "conflict: {}",
                runes_core::authorship::escape_lines(conflict.prompt.trim_end())
            );
        }
        for problem in &self.signatures {
            println!("signature: {problem}");
        }
        for (id, target) in &self.cycles {
            println!("dependency cycle: {} -> {}", escape(id), escape(target));
        }
        for missing in &self.missing_references {
            eprintln!(
                "{}: {} target {} is missing or deleted",
                escape(&missing.id),
                escape(&missing.kind),
                escape(&missing.target)
            );
        }
        for (id, target) in &self.dangling {
            println!(
                "dependency: {} refers to missing or deleted {} on the authority",
                escape(id),
                escape(target)
            );
        }
        for why in &self.refused {
            println!("not applied: {why}");
        }
        for err in &self.errors {
            eprintln!("error: {err}");
        }
        if self.repaired > 0 {
            println!("Repaired {} damaged change file(s)", self.repaired);
        }
    }

    fn exit_code(&self) -> i32 {
        if let Some(e) = self.errors.first() {
            error_kind(e).1
        } else if !self.duplicate_ids.is_empty()
            || !self.cycles.is_empty()
            || !self.dangling.is_empty()
            || !self.missing_references.is_empty()
            || (!self.conflicts.is_empty() && !self.awaiting)
        {
            EXIT_CONFLICTS
        } else {
            0
        }
    }
}

/// A rune id for a store-relative path, from its name alone, else the
/// path, escaped. Paths a remote reports are only shown: never opened.
fn rune_label(rel: &Path) -> String {
    escape(&layout::path_id(rel).unwrap_or_else(|| rel.to_string_lossy().into_owned()))
}

fn labels(paths: &[PathBuf]) -> Vec<String> {
    let mut out: Vec<String> = paths.iter().map(|p| rune_label(p)).collect();
    out.sort();
    out.dedup();
    out
}

/// The remotes of `store` in its definition, in order.
fn remotes_of(store: &Store) -> Result<Vec<(String, String)>> {
    let (_, user_cfg, _) = load_context()?;
    Ok(user_cfg
        .stores
        .iter()
        .find(|d| d.name == store.name)
        .map(|d| d.remotes.clone())
        .unwrap_or_default())
}

/// `name`, or `origin`, or the only remote.
fn pick_remote(store: &Store, name: Option<&str>) -> Result<Option<(String, String)>> {
    let remotes = remotes_of(store)?;
    Ok(match name {
        Some(name) => Some(
            remotes
                .into_iter()
                .find(|(n, _)| n == name)
                .ok_or_else(|| {
                    Error::new(format!(
                        "store '{}' has no remote '{name}' (`runes store remote list` shows its remotes)",
                        store.name
                    ))
                })?,
        ),
        None => remotes
            .iter()
            .find(|(n, _)| n == "origin")
            .or(remotes.first())
            .cloned(),
    })
}

/// The key push signs with: the current person's on this machine, if any.
fn signing_key() -> Result<Option<SecretKey>> {
    let (_, user_cfg, _) = load_context()?;
    let Ok(author) = resolve_commit_author(&user_cfg, None) else {
        return Ok(None);
    };
    let keys = PersonKeys::new(&runes_home()?);
    let person = author.person();
    match keys.public(&person)? {
        Some(_) => Ok(Some(keys.secret(&person)?)),
        None => Ok(None),
    }
}

fn do_pull(store: &Store, url: &str, remote: &str, report: &mut Report) -> Result<()> {
    let mut peer = remote::connect(&Location::parse(url)?, false)?;
    let engine = engine_for(store)?;
    // The index needs no refresh here: it catches up from its channel
    // checkpoint on its next read.
    let source = runes_core::index::recorded_hash_source(store).ok();
    let PullReport {
        fetched,
        repaired,
        outcome,
    } = exchange::pull_with_recorded_hashes(&engine, peer.as_mut(), remote, source.as_deref())?;
    report.authority |= peer.authority();
    report.pulled += fetched;
    report.repaired += repaired;
    // The index read the damaged files as they were (no authors, no time);
    // a repair is rare, so the index is rebuilt rather than patched.
    if repaired > 0 {
        if let Err(e) = runes_core::cache::rebuild_cache(store) {
            eprintln!("note: the index was not rebuilt after the repair ({e}); `runes store doctor {}` rebuilds it", store.name);
        }
    }
    report.conflicts.extend(labels(&outcome.conflicts));
    report.drafts.extend(labels(&outcome.applied.drafts_kept));
    let merge = &outcome.applied.merge;
    for (id, paths) in &merge.report.duplicate_ids {
        report
            .duplicate_ids
            .entry(id.clone())
            .or_default()
            .extend(paths.iter().map(|path| store.path.join(path)));
    }
    if !outcome.applied.applied.is_empty() {
        report.merged = true;
    }
    report.resolutions += merge.report.resolutions.len();
    report.refused.extend(
        merge
            .refused
            .iter()
            .map(|(h, why)| format!("{h}: {}", escape(why))),
    );
    report
        .merge_conflicts
        .extend(merge.report.conflicts.iter().cloned());
    report.signatures.extend(
        outcome
            .signatures
            .iter()
            .map(|(h, why)| format!("{h}: {}", escape(why))),
    );
    Ok(())
}

fn do_push(store: &Store, url: &str, remote: &str, init: bool, report: &mut Report) -> Result<()> {
    let mut peer = remote::connect(&Location::parse(url)?, init)?;
    let engine = engine_for(store)?;
    let key = signing_key()?;
    let PushReport {
        sent,
        signed,
        report: put,
    } = exchange::push(&engine, peer.as_mut(), remote, key.as_ref())?;
    report.authority |= peer.authority();
    report.pushed += sent.len();
    report.signed += signed.len();
    report.remote_paths = put.conflicts;
    report.conflicts.extend(labels(&report.remote_paths));
    report.remote_conflicts = put.conflict_details.unwrap_or_default();
    report.missing_references.extend(put.missing_references);
    report.missing_references.sort();
    report.missing_references.dedup();
    report.dangling.extend(put.dangling);
    report.dangling.sort();
    report.dangling.dedup();
    report.cycles.extend(put.cycles);
    report.cycles.sort();
    report.cycles.dedup();
    Ok(())
}

/// `runes pull` / `push` / `sync`: returns the exit code. Every outcome
/// prints a report under `--json`, an early failure (an unknown store or
/// remote) included.
pub fn run(direction: Direction, store: Option<&str>, remote: Option<&str>) -> Result<i32> {
    let mut report = Report::default();
    if let Err(e) = exchange_with(direction, store, remote, &mut report) {
        report.errors.push(e.to_string());
    }
    if output::json() {
        output::object(report.json());
        for err in &report.errors {
            eprintln!("error: {err}");
        }
    } else {
        report.print(direction);
    }
    Ok(report.exit_code())
}

/// The exchange itself.
fn exchange_with(
    direction: Direction,
    store: Option<&str>,
    remote: Option<&str>,
    report: &mut Report,
) -> Result<()> {
    let (cfg, user_cfg, cwd) = load_context()?;
    let store = resolve_store_with_context(&cfg, &user_cfg, &cwd, store)?;
    report.store = store.name.clone();
    let Some((name, url)) = pick_remote(&store, remote)? else {
        return Err(Error::new(format!(
            "store '{}' {NO_REMOTE} add one with `runes store remote add origin <url>`",
            store.name
        )));
    };
    report.remote = name.clone();
    if matches!(direction, Direction::Pull | Direction::Both) {
        if let Err(e) = do_pull(&store, &url, &name, report) {
            report.errors.push(format!("pull: {e}"));
        }
    }
    if matches!(direction, Direction::Push | Direction::Both) && report.errors.is_empty() {
        let before = report.pushed;
        if let Err(e) = do_push(&store, &url, &name, false, report) {
            report.errors.push(format!("push: {e}"));
        }
        // An authority settled what was pushed: its resolutions come back
        // in the same sync.
        if direction == Direction::Both
            && report.authority
            && report.pushed > before
            && report.errors.is_empty()
        {
            // What the hub left stands here too once pulled: the list is
            // read again below.
            report.conflicts.clear();
            if let Err(e) = do_pull(&store, &url, &name, report) {
                report.errors.push(format!("pull: {e}"));
            }
        }
    }
    // Conflicts that stand here, whichever exchange made them.
    if let Ok(standing) = engine_for(&store).and_then(|e| e.standing_conflicts()) {
        report.conflicts.extend(labels(&standing));
        // Under an authority, a prompt to resolve by hand is shown only for
        // what still stands (it settled the rest).
        report.awaiting = report.authority
            && report.remote_paths.is_empty()
            && !(direction == Direction::Both && report.errors.is_empty());
        if report.authority {
            report
                .merge_conflicts
                .retain(|c| standing.contains(&c.path));
        }
    }
    // A local rename or apply-order drawing can omit a conflict the authority confirmed.
    report.conflicts.extend(labels(&report.remote_paths));
    report
        .remote_conflicts
        .retain(|c| !report.merge_conflicts.contains(c));
    report.conflicts.sort();
    report.conflicts.dedup();
    Ok(())
}

/// Store names and URLs are names in config: plain characters only
/// (`runes_core::config::check_store_name`).
fn check_name(what: &str, name: &str) -> Result<()> {
    runes_core::config::check_store_name(what, name)
}

pub fn remote_add(store: Option<&str>, name: &str, url: &str) -> Result<()> {
    check_name("remote name", name)?;
    Location::parse(url)?;
    let (cfg, user_cfg, cwd) = load_context()?;
    let store = resolve_store_with_context(&cfg, &user_cfg, &cwd, store)?;
    user_config::store_remote_set(&user_config::global_config_path()?, &store.name, name, url)?;
    if output::json() {
        output::object(serde_json::json!({"store": store.name, "name": name, "url": url}));
    } else {
        println!("Store '{}': remote '{name}' is {url}", store.name);
    }
    Ok(())
}

pub fn remote_remove(store: Option<&str>, name: &str) -> Result<()> {
    let (cfg, user_cfg, cwd) = load_context()?;
    let store = resolve_store_with_context(&cfg, &user_cfg, &cwd, store)?;
    if !user_config::store_remote_remove(&user_config::global_config_path()?, &store.name, name)? {
        return Err(Error::new(format!(
            "store '{}' has no remote '{name}'",
            store.name
        )));
    }
    if output::json() {
        output::object(serde_json::json!({"store": store.name, "name": name, "removed": true}));
    } else {
        println!("Store '{}': removed remote '{name}'", store.name);
    }
    Ok(())
}

pub fn remote_list(store: Option<&str>) -> Result<()> {
    let (cfg, user_cfg, cwd) = load_context()?;
    let store = resolve_store_with_context(&cfg, &user_cfg, &cwd, store)?;
    let remotes = remotes_of(&store)?;
    if output::json() {
        output::all_items(
            remotes
                .iter()
                .map(|(name, url)| serde_json::json!({"store": store.name, "name": name, "url": url}))
                .collect(),
        );
        return Ok(());
    }
    for (name, url) in remotes {
        println!("{name}\t{url}");
    }
    Ok(())
}

/// `runes store clone <url>`. A store whose definition already has this
/// remote is pulled instead of cloned again.
pub fn clone(url: &str, name: Option<&str>, path: Option<&Path>, default: bool) -> Result<()> {
    let location = Location::parse(url)?;
    let (known, user_cfg, _) = load_context()?;
    for def in &user_cfg.stores {
        if def.remotes.iter().any(|(_, u)| u == url) {
            let store = known
                .iter()
                .find(|s| s.name == def.name)
                .cloned()
                .ok_or_else(|| Error::new(format!("store '{}' has no path", def.name)))?;
            let (remote, _) = def.remotes.iter().find(|(_, u)| u == url).unwrap();
            let note = format!(
                "Store '{}' already has {url} as remote '{remote}': pulling instead",
                store.name
            );
            let mut report = Report {
                store: store.name.clone(),
                remote: remote.clone(),
                ..Report::default()
            };
            do_pull(&store, url, remote, &mut report)?;
            if output::json() {
                eprintln!("{note}");
                let mut fields = report.json();
                fields["name"] = serde_json::json!(store.name);
                fields["path"] = serde_json::json!(store.path.display().to_string());
                fields["url"] = serde_json::json!(url);
                fields["cloned"] = serde_json::json!(false);
                output::object(fields);
            } else {
                println!("{note}");
                report.print(Direction::Pull);
            }
            return Ok(());
        }
    }
    let name = match name {
        Some(n) => n.to_string(),
        None => default_name(url),
    };
    check_name("store name", &name)?;
    if known.iter().any(|s| s.name == name) {
        return Err(Error::new(format!(
            "a store named '{name}' exists; choose another with --name"
        )));
    }
    let path = match path {
        Some(p) => p.to_path_buf(),
        None => crate::default_store_path(&name)?,
    };
    if path.exists() && path.read_dir()?.next().is_some() {
        return Err(Error::new(format!("{} is not empty", path.display())));
    }
    crate::enforce_store_guard(&path);
    let mut peer = remote::connect(&location, false)?;
    // The index of the new store is built on its first read.
    let report = exchange::clone(&path, peer.as_mut(), "origin")?;
    let global = user_config::global_config_path()?;
    user_config::config_set(
        &global,
        &format!("store.{name}.path"),
        &path.display().to_string(),
    )?;
    user_config::store_remote_set(&global, &name, "origin", url)?;
    let has_default = user_config::config_get(&global, "defaults.store")?.is_some();
    let is_default = default || !has_default;
    if is_default {
        user_config::config_set(&global, "defaults.store", &name)?;
    }
    if output::json() {
        output::object(serde_json::json!({
            "name": name,
            "path": path.display().to_string(),
            "url": url,
            "remote": "origin",
            "fetched": report.fetched,
            "default": is_default,
            "cloned": true,
        }));
    } else {
        println!(
            "Cloned {url} into store '{name}' at {} ({} changes)",
            path.display(),
            report.fetched
        );
    }
    Ok(())
}

/// The last part of a URL, without a `.runes` suffix.
fn default_name(url: &str) -> String {
    let last = url
        .trim_end_matches('/')
        .rsplit(['/', ':'])
        .next()
        .unwrap_or("store");
    last.trim_end_matches(".runes").to_string()
}

/// `runes store publish <remote>`: create the store at the remote's
/// location (it must not hold another store), then push everything.
pub fn publish(store: Option<&str>, remote_name: &str) -> Result<()> {
    let (cfg, user_cfg, cwd) = load_context()?;
    let store = resolve_store_with_context(&cfg, &user_cfg, &cwd, store)?;
    let (name, url) = pick_remote(&store, Some(remote_name))?.expect("named");
    // The far side creates the store as `<its home>/stores/<name>` and
    // refuses any other name; refuse it here, before ssh carries it.
    if let Location::Ssh { path, .. } = Location::parse(&url)? {
        check_name(
            "store name",
            path.trim_end_matches('/').rsplit('/').next().unwrap_or(""),
        )?;
    }
    let mut report = Report {
        store: store.name.clone(),
        remote: name.clone(),
        ..Report::default()
    };
    do_push(&store, &url, &name, true, &mut report)?;
    if output::json() {
        output::object(serde_json::json!({
            "store": store.name,
            "remote": name,
            "url": url,
            "pushed": report.pushed,
            "signed": report.signed,
        }));
    } else {
        println!(
            "Published store '{}' to {url} ({} changes, {} signed)",
            store.name, report.pushed, report.signed
        );
    }
    Ok(())
}

/// `runes serve --stdio [--init] <path>`.
pub fn serve(path: &Path, init: bool, read_only: bool) -> Result<()> {
    crate::enforce_store_guard(path);
    // Only this home's stores: the global config, never a local one the
    // working directory happens to sit in.
    let known = crate::known_stores(&user_config::UserConfig::load_global()?)?;
    check_served(path, init, &known)?;
    let source = known
        .iter()
        .find(|store| remote::same_path(&store.path, path))
        .and_then(|store| runes_core::index::recorded_hash_source(store).ok());
    remote::serve_stdio(path, init, read_only, source)
}

/// What `serve` may serve (rn-esd review finding 15): the path comes from
/// the client's command line, so only a store this Runes home knows (one
/// in `stores/` or one defined in the global config) is served, and `--init` only
/// creates a new store as `<runes home>/stores/<name>`, with a valid name
/// and an empty or missing directory.
fn check_served(path: &Path, init: bool, known: &[Store]) -> Result<()> {
    if known.iter().any(|s| remote::same_path(&s.path, path)) {
        return Ok(());
    }
    let refuse = || {
        Error::new(format!(
            "{} is not a store this Runes home serves",
            escape(&path.display().to_string())
        ))
    };
    if !init {
        return Err(refuse());
    }
    let stores = runes_home()?.join("stores");
    std::fs::create_dir_all(&stores)?;
    let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
        return Err(refuse());
    };
    let under_stores = match (parent.canonicalize(), stores.canonicalize()) {
        (Ok(p), Ok(s)) => p == s,
        _ => false,
    };
    let empty = !path.exists() || path.read_dir()?.next().is_none();
    if !under_stores || !empty {
        return Err(refuse());
    }
    check_name("store name", &name.to_string_lossy())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Paths a remote reports are labelled by name alone: never opened
    /// (`/dev/zero` would never end), and escaped.
    #[test]
    fn remote_paths_are_only_labels() {
        let got = labels(&[
            PathBuf::from("/dev/zero"),
            PathBuf::from("proj/0bd/abcde--x.md"),
            PathBuf::from("evil\u{1b}[2J"),
        ]);
        assert_eq!(got, ["/dev/zero", "evil\\u{1b}[2J", "proj-abcde"]);
    }

    #[test]
    fn error_kinds() {
        assert_eq!(error_kind("push: cannot reach the remote: ssh failed").1, 4);
        assert_eq!(error_kind("pull: the far side has no runes: x").1, 5);
        assert_eq!(
            error_kind("remote: exchange: protocol version mismatch").1,
            6
        );
        assert_eq!(error_kind("exchange: the peer closed the connection").1, 7);
        assert_eq!(error_kind("anything else"), ("error", 1));
        assert_eq!(
            error_kind("pull: the remote's ssh host key is not trusted here, so"),
            ("host-key", 4)
        );
        assert_eq!(
            error_kind("push: the remote refused this machine's ssh credentials (ssh"),
            ("auth", 4)
        );
        assert_eq!(
            error_kind("store 's' has no remote; add one").1,
            EXIT_NO_REMOTE
        );
    }
}
