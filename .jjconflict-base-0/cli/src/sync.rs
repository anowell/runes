//! `runes pull`, `push`, `sync`, `store clone|publish|remote` and the hidden
//! `serve --stdio` (rn-esd). Exit codes for pull, push and sync: 0 done and
//! clean; 2 no remote configured; 3 done, with conflicts left; 1 failure
//! (the report says what did succeed).

use crate::remote::{self, CliHook, Location};
use crate::user_config;
use crate::{engine_for, load_context, resolve_commit_author, resolve_store_with_context};
use runes_core::authorship::keys::PersonKeys;
use runes_core::authorship::sshsig::SecretKey;
use runes_core::cache;
use runes_core::config::Store;
use runes_core::exchange::{self, PullReport, PushReport};
use runes_core::model::parse_doc;
use runes_core::paths::runes_home;
use runes_core::{Error, Result};
use std::path::{Path, PathBuf};

pub const EXIT_NO_REMOTE: i32 = 2;
pub const EXIT_CONFLICTS: i32 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Pull,
    Push,
    Both,
}

/// What one pull, push or sync did, as `--json` prints it.
#[derive(Debug, Default)]
struct Report {
    remote: String,
    pulled: usize,
    pushed: usize,
    signed: usize,
    /// Rune ids (else paths) left in conflict, here or on the remote.
    conflicts: Vec<String>,
    /// Runes whose uncommitted edit a pull kept unmerged.
    drafts: Vec<String>,
    /// Signature problems in what was received.
    signatures: Vec<String>,
    errors: Vec<String>,
}

impl Report {
    fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "schema": 1,
            "remote": self.remote,
            "pulled": self.pulled,
            "pushed": self.pushed,
            "signed": self.signed,
            "conflicts": self.conflicts,
            "drafts_kept": self.drafts,
            "signature_problems": self.signatures,
            "errors": self.errors,
        })
    }

    fn print(&self, direction: Direction) {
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
            println!("conflict: {id}");
        }
        for id in &self.drafts {
            println!(
                "kept your uncommitted edit of {id}: the pulled changes to it are not in it; \
                 committing it is refused until they are (see `runes commit --help`, --over-pulled)"
            );
        }
        for problem in &self.signatures {
            println!("signature: {problem}");
        }
        for err in &self.errors {
            eprintln!("error: {err}");
        }
    }

    fn exit_code(&self) -> i32 {
        if !self.errors.is_empty() {
            1
        } else if !self.conflicts.is_empty() {
            EXIT_CONFLICTS
        } else {
            0
        }
    }
}

/// A rune id for a store-relative path, else the path.
fn rune_label(store: &Store, rel: &Path) -> String {
    parse_doc(&store.path.join(rel))
        .map(|d| d.id)
        .unwrap_or_else(|_| rel.display().to_string())
}

fn labels(store: &Store, paths: &[PathBuf]) -> Vec<String> {
    let mut out: Vec<String> = paths.iter().map(|p| rune_label(store, p)).collect();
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
                    Error::new(format!("store '{}' has no remote '{name}'", store.name))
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
    let (known, _, _) = load_context()?;
    let mut peer = remote::connect(&Location::parse(url)?, false, &known)?;
    let engine = engine_for(store)?;
    let hook = CliHook {
        store: Some(store.clone()),
    };
    let PullReport { fetched, outcome } = exchange::pull(&engine, peer.as_mut(), remote, &hook)?;
    report.pulled += fetched;
    report.conflicts.extend(labels(store, &outcome.conflicts));
    report
        .drafts
        .extend(labels(store, &outcome.applied.drafts_kept));
    report.signatures.extend(
        outcome
            .signatures
            .iter()
            .map(|(h, why)| format!("{h}: {why}")),
    );
    Ok(())
}

fn do_push(store: &Store, url: &str, remote: &str, init: bool, report: &mut Report) -> Result<()> {
    let (known, _, _) = load_context()?;
    let mut peer = remote::connect(&Location::parse(url)?, init, &known)?;
    let engine = engine_for(store)?;
    let key = signing_key()?;
    let PushReport {
        sent,
        signed,
        report: put,
    } = exchange::push(&engine, peer.as_mut(), remote, key.as_ref())?;
    report.pushed += sent.len();
    report.signed += signed.len();
    report.conflicts.extend(labels(store, &put.conflicts));
    Ok(())
}

/// `runes pull` / `push` / `sync`: returns the exit code.
pub fn run(
    direction: Direction,
    store: Option<&str>,
    remote: Option<&str>,
    json: bool,
) -> Result<i32> {
    let (cfg, user_cfg, cwd) = load_context()?;
    let store = resolve_store_with_context(&cfg, &user_cfg, &cwd, store)?;
    let Some((name, url)) = pick_remote(&store, remote)? else {
        let msg = format!(
            "store '{}' has no remote; add one with `runes store remote add origin <url>`",
            store.name
        );
        if json {
            let mut r = Report::default();
            r.errors.push(msg);
            println!("{}", r.json());
        } else {
            eprintln!("{msg}");
        }
        return Ok(EXIT_NO_REMOTE);
    };
    let mut report = Report {
        remote: name.clone(),
        ..Report::default()
    };
    if matches!(direction, Direction::Pull | Direction::Both) {
        if let Err(e) = do_pull(&store, &url, &name, &mut report) {
            report.errors.push(format!("pull: {e}"));
        }
    }
    if matches!(direction, Direction::Push | Direction::Both) && report.errors.is_empty() {
        if let Err(e) = do_push(&store, &url, &name, false, &mut report) {
            report.errors.push(format!("push: {e}"));
        }
    }
    report.conflicts.sort();
    report.conflicts.dedup();
    if json {
        println!("{}", serde_json::to_string_pretty(&report.json()).unwrap());
    } else {
        report.print(direction);
    }
    Ok(report.exit_code())
}

/// Store names and URLs are names in config: plain characters only.
fn check_name(what: &str, name: &str) -> Result<()> {
    let ok = !name.is_empty()
        && name.len() <= 64
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b));
    if ok {
        Ok(())
    } else {
        Err(Error::new(format!(
            "{what} '{name}' must be 1 to 64 characters from [A-Za-z0-9._-]"
        )))
    }
}

pub fn remote_add(store: Option<&str>, name: &str, url: &str) -> Result<()> {
    check_name("remote name", name)?;
    Location::parse(url)?;
    let (cfg, user_cfg, cwd) = load_context()?;
    let store = resolve_store_with_context(&cfg, &user_cfg, &cwd, store)?;
    user_config::store_remote_set(&user_config::global_config_path()?, &store.name, name, url)?;
    println!("Store '{}': remote '{name}' is {url}", store.name);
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
    println!("Store '{}': removed remote '{name}'", store.name);
    Ok(())
}

pub fn remote_list(store: Option<&str>) -> Result<()> {
    let (cfg, user_cfg, cwd) = load_context()?;
    let store = resolve_store_with_context(&cfg, &user_cfg, &cwd, store)?;
    for (name, url) in remotes_of(&store)? {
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
            println!(
                "Store '{}' already has {url} as remote '{remote}': pulling instead",
                store.name
            );
            let mut report = Report {
                remote: remote.clone(),
                ..Report::default()
            };
            do_pull(&store, url, remote, &mut report)?;
            report.print(Direction::Pull);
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
    let mut peer = remote::connect(&location, false, &known)?;
    let store = Store {
        name: name.clone(),
        path: path.clone(),
    };
    let report = exchange::clone(&path, peer.as_mut(), "origin", &CliHook { store: None })?;
    let global = user_config::global_config_path()?;
    user_config::config_set(
        &global,
        &format!("store.{name}.path"),
        &path.display().to_string(),
    )?;
    user_config::store_remote_set(&global, &name, "origin", url)?;
    let has_default = user_config::config_get(&global, "defaults.store")?.is_some();
    if default || !has_default {
        user_config::config_set(&global, "defaults.store", &name)?;
    }
    cache::rebuild_cache(&store)?;
    println!(
        "Cloned {url} into store '{name}' at {} ({} changes)",
        path.display(),
        report.fetched
    );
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
    let mut report = Report {
        remote: name.clone(),
        ..Report::default()
    };
    do_push(&store, &url, &name, true, &mut report)?;
    println!(
        "Published store '{}' to {url} ({} changes, {} signed)",
        store.name, report.pushed, report.signed
    );
    Ok(())
}

/// `runes serve --stdio [--init] <path>`.
pub fn serve(path: &Path, init: bool) -> Result<()> {
    crate::enforce_store_guard(path);
    let (known, _, _) = load_context()?;
    remote::serve_stdio(path, init, &known)
}
