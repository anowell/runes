//! Who the CLI records as a change's authors, and how it shows them
//! (rn-a2j, rn-zoy). The model is in `runes_core::authorship`.

use runes_core::authorship::keys::{load_claims, machine_label, KeyClaim, PersonKeys, CLAIMS_DIR};
use runes_core::authorship::{self, session, sshsig::PublicKey};
use runes_core::config::Store;
use runes_core::engine::{
    self, ChangeHash, ChangeMeta, Engine, Invalid, KnownKeys, Verdict, WriteLock,
};
use runes_core::identity::{Identity, UserDisplay};
use runes_core::paths::runes_home;
use runes_core::Result;
use std::cell::OnceCell;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use runes_core::engine::store_paths::CLAIMS_DIR_TIMESTAMP;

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
    authorship::check_field("the author's name", &author.name)?;
    authorship::check_field("the author's email", &author.email)?;
    if let Some(agent) = &author.agent {
        authorship::check_field("the agent name", agent)?;
    }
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
    let rel = KeyClaim::path(key, &person.canonical());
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
            machine: machine_label(&runes_home()?)?,
        };
        fs::write(&full, claim.render(key))?;
    }
    let meta = ChangeMeta {
        message: format!("Key of {}", person.canonical()),
        authors: authors.to_vec(),
        batch: None,
        timestamp: None,
    };
    Ok(Some((vec![rel], meta)))
}

/// What a change's signature shows, as `log` and `show` report it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verification {
    Unsigned,
    /// Signed by the first author's key, which the store's claims give to
    /// `person`.
    Signed {
        person: String,
    },
    Invalid(String),
    /// Runes' own fixed-content change.
    Bookkeeping,
    /// The change file is missing or does not match its hash: the change is
    /// not trusted until a pull fetches it again (e2e finding H4).
    Unreadable(String),
}

impl Verification {
    /// What follows the author in text output: nothing for an unsigned
    /// change, so only a signed one reads as verified.
    pub fn marker(&self) -> &'static str {
        match self {
            Self::Signed { .. } => " (signed)",
            Self::Invalid(_) => " (invalid signature)",
            Self::Unreadable(_) => " (change file unreadable)",
            Self::Unsigned | Self::Bookkeeping => "",
        }
    }

    pub fn json(&self) -> serde_json::Value {
        match self {
            Self::Unsigned => serde_json::json!({"state": "unsigned"}),
            Self::Bookkeeping => serde_json::json!({"state": "bookkeeping"}),
            Self::Signed { person } => serde_json::json!({"state": "signed", "person": person}),
            Self::Invalid(why) => serde_json::json!({"state": "invalid", "reason": why}),
            Self::Unreadable(why) => serde_json::json!({"state": "unreadable", "reason": why}),
        }
    }
}

/// A change's signature state, checked the first time it is asked for:
/// `show` attributes many changes and shows the state of a few.
#[derive(Clone)]
pub struct LazyVerification {
    check: Option<(Rc<Claims>, Option<ChangeHash>)>,
    cell: OnceCell<Verification>,
}

impl LazyVerification {
    /// The state of change `hash` (`None`: not a change hash) against
    /// `claims`.
    pub fn new(claims: &Rc<Claims>, hash: Option<ChangeHash>) -> Self {
        Self {
            check: Some((claims.clone(), hash)),
            cell: OnceCell::new(),
        }
    }

    #[cfg(test)]
    pub fn known(state: Verification) -> Self {
        Self {
            check: None,
            cell: OnceCell::from(state),
        }
    }

    pub fn get(&self) -> &Verification {
        self.cell.get_or_init(|| match &self.check {
            Some((claims, Some(hash))) => claims.verify(*hash),
            _ => Verification::Invalid("not a change hash".to_string()),
        })
    }
}

impl std::fmt::Debug for LazyVerification {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("LazyVerification")
            .field(&self.cell.get())
            .finish()
    }
}

/// The store's key claims, read once and only if a change needs them, and
/// the signature check that trusts them.
pub struct Claims {
    root: PathBuf,
    map: OnceCell<BTreeMap<String, KeyClaim>>,
    known: OnceCell<KnownKeys>,
}

impl Claims {
    pub fn new(root: &Path) -> Self {
        Self {
            root: root.to_path_buf(),
            map: OnceCell::new(),
            known: OnceCell::new(),
        }
    }

    /// Claims backed by their key; this machine's own keys count as backed
    /// before they are signed at push.
    fn map(&self) -> &BTreeMap<String, KeyClaim> {
        self.map.get_or_init(|| {
            let own = runes_home()
                .map(|h| PersonKeys::new(&h).own_public_keys())
                .unwrap_or_default();
            engine::shared(&self.root)
                .map(|e| load_claims(&e, &own))
                .unwrap_or_default()
        })
    }

    pub fn person(&self, key: &str) -> Option<String> {
        self.map().get(key).map(|c| c.person.clone())
    }

    /// Who a change with these author entries is attributed to.
    pub fn attribute(&self, authors: &[engine::Author]) -> authorship::Attribution {
        authorship::attribute(authors, &|key| self.person(key))
    }

    /// The signature state of change `hash`, against the keys the store's
    /// claims name.
    pub fn verify(&self, hash: ChangeHash) -> Verification {
        let known = self.known.get_or_init(|| {
            self.map()
                .iter()
                .map(|(k, c)| (k.clone(), c.person.clone()))
                .collect()
        });
        let Ok(engine) = engine::shared(&self.root) else {
            return Verification::Invalid("the store cannot be opened".into());
        };
        let mut verdict = engine.verify(hash, known);
        // The file itself is in doubt: mend a damaged signature section, or
        // note a damaged change for the next pull (e2e finding H4).
        let in_doubt = match &verdict {
            Err(_) | Ok(Verdict::Invalid(Invalid::Tampered)) => true,
            Ok(Verdict::Invalid(Invalid::Malformed(why))) => why.starts_with("change file"),
            _ => false,
        };
        if in_doubt {
            match engine.heal_change(hash) {
                engine::ChangeHealth::Damaged(why) => {
                    return Verification::Unreadable(format!(
                        "{why}; `runes pull` fetches it again from a replica that has it"
                    ))
                }
                engine::ChangeHealth::SignatureReplaced => verdict = engine.verify(hash, known),
                engine::ChangeHealth::Sound => {}
            }
        }
        match verdict {
            Ok(Verdict::Unsigned) => Verification::Unsigned,
            Ok(Verdict::Bookkeeping) => Verification::Bookkeeping,
            Ok(Verdict::Signed { person, .. }) => Verification::Signed { person },
            Ok(Verdict::Invalid(why)) => Verification::Invalid(why.to_string()),
            Err(e) => Verification::Invalid(format!("unreadable: {e}")),
        }
    }
}

/// `Name via agent`, or just the name.
/// Author text may come from a peer, so control characters are escaped.
pub fn render(display: &UserDisplay, name: &str, email: &str, agent: Option<&str>) -> String {
    let person = authorship::escape(&display.render_parts(name, email));
    let agent = agent.map(authorship::escape);
    let agent = agent.as_deref();
    match agent {
        Some(agent) if person.is_empty() => agent.to_string(),
        Some(agent) => format!("{person} via {agent}"),
        None => person,
    }
}
