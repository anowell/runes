//! Who the CLI records as a change's authors, and how it shows them
//! (rn-a2j, rn-zoy). The model is in `runes_core::authorship`.

use runes_core::authorship::keys::{load_claims, machine_name, KeyClaim, PersonKeys, CLAIMS_DIR};
use runes_core::authorship::{self, session, sshsig::PublicKey};
use runes_core::config::Store;
use runes_core::engine::{self, ChangeInfo, ChangeMeta, Engine, WriteLock};
use runes_core::identity::{Identity, UserDisplay};
use runes_core::paths::runes_home;
use runes_core::Result;
use std::cell::OnceCell;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

/// Timestamp of the changes that create `.runes/keys`: 2026-01-01T00:00:00Z,
/// fixed so every replica makes the same change.
const CLAIMS_DIR_TIMESTAMP: i64 = 1_767_225_600;

/// Paths to record as one change, and what the change says.
type Group = (Vec<PathBuf>, ChangeMeta);

/// The person a command acts as, and the agent acting for them, if any.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitAuthor {
    pub name: String,
    pub email: String,
    pub agent: Option<String>,
}

impl CommitAuthor {
    pub fn person(&self) -> Identity {
        Identity::from_parts(&self.name, &self.email)
    }
}

/// The author entries of a change by `author`: the person (with their key on
/// this machine, created on first use; only its public half is read), then
/// the agent entry when an agent acts. Before the person's first change from
/// this machine in `store`, the store's claim for the key is recorded as a
/// change of its own, by the same authors; it is returned as an extra group
/// to record first.
pub fn change_authors(
    store: &Store,
    engine: &Engine,
    lock: &WriteLock,
    author: &CommitAuthor,
) -> Result<(Vec<engine::Author>, Option<Group>)> {
    let home = runes_home()?;
    let person = author.person();
    let key = PersonKeys::new(&home).ensure(&person)?;
    let mut authors = vec![authorship::person_entry(&person, &key)];
    if let Some(agent) = &author.agent {
        let session = session::session_id(&home, &|k| std::env::var(k).ok())?;
        authors.push(authorship::agent_entry(agent, &session, &person));
    }
    let claim = claim_group(store, engine, lock, &person, &key, &authors)?;
    Ok((authors, claim))
}

fn claim_group(
    store: &Store,
    engine: &Engine,
    lock: &WriteLock,
    person: &Identity,
    key: &PublicKey,
    authors: &[engine::Author],
) -> Result<Option<Group>> {
    let rel = KeyClaim::path(key);
    let full = store.path.join(&rel);
    if full.exists() && engine.is_tracked(&rel)? {
        return Ok(None);
    }
    // `.runes` and `.runes/keys` come from fixed-content changes, identical
    // on every replica, so two machines adding their first claim at once do
    // not both add the directories (a name conflict).
    let mut dir = PathBuf::new();
    for part in Path::new(CLAIMS_DIR).components() {
        dir.push(part);
        engine.ensure_dir(
            lock,
            &dir,
            &format!("runes: directory {}", dir.display()),
            CLAIMS_DIR_TIMESTAMP,
        )?;
    }
    if !full.exists() {
        let claim = KeyClaim {
            person: person.canonical(),
            machine: machine_name(),
        };
        fs::write(&full, claim.render(key))?;
    }
    let meta = ChangeMeta {
        message: format!("Key of {} on {}", person.canonical(), machine_name()),
        authors: authors.to_vec(),
        batch: None,
    };
    Ok(Some((vec![rel], meta)))
}

/// The store's key claims, read once and only if a change needs them.
pub struct Claims {
    root: PathBuf,
    map: OnceCell<BTreeMap<String, KeyClaim>>,
}

impl Claims {
    pub fn new(root: &Path) -> Self {
        Self {
            root: root.to_path_buf(),
            map: OnceCell::new(),
        }
    }

    pub fn person(&self, key: &str) -> Option<String> {
        self.map
            .get_or_init(|| load_claims(&self.root))
            .get(key)
            .map(|c| c.person.clone())
    }

    /// Who `info` is attributed to: (name, email, agent).
    pub fn attribute(&self, info: &ChangeInfo) -> authorship::Attribution {
        authorship::attribute(&info.authors, &|key| self.person(key))
    }
}

/// `Name via agent`, or just the name.
pub fn render(display: &UserDisplay, name: &str, email: &str, agent: Option<&str>) -> String {
    let person = display.render_parts(name, email);
    match agent {
        Some(agent) if person.is_empty() => agent.to_string(),
        Some(agent) => format!("{person} via {agent}"),
        None => person,
    }
}
