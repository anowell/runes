//! Who made a change (rn-a2j, rn-zoy).
//!
//! - A person's change has one author entry: `{key, email, name}`. `key` is
//!   the person's ed25519 public key on this machine, as Pijul writes it
//!   (base64 of the SSH wire form); email and name are there too so local
//!   tools need no lookup.
//! - An agent's change has two: the person first, then
//!   `{name = <agent>, role = "agent", session = <id>, on-behalf-of =
//!   <person's email>}`. The agent entry is a claim, not a proof.
//! - Runes' own bookkeeping changes have exactly `{name = "runes"}`
//!   ([`crate::engine::Author::runes`]) and are never signed.
//!
//! Recording needs no secret key: only the public half is read. Signing is
//! a separate step ([`crate::engine::Engine::sign_unsigned`], at push).
//! Author entries are inside the change hash, so an email recorded in one
//! can never be removed from history.

pub mod keys;
pub mod session;
pub mod sshsig;
pub mod trust;

use crate::engine::Author;
use crate::identity::Identity;
use sshsig::PublicKey;

pub const ROLE: &str = "role";
pub const ROLE_AGENT: &str = "agent";
pub const SESSION: &str = "session";
pub const ON_BEHALF_OF: &str = "on-behalf-of";

/// A person's author entry.
pub fn person_entry(person: &Identity, key: &PublicKey) -> Author {
    Author {
        name: person.real_name().unwrap_or_default().to_string(),
        email: person.email.clone().unwrap_or_default(),
        key: key.to_base64(),
        ..Author::default()
    }
}

/// An agent's author entry, acting for `person`.
pub fn agent_entry(agent: &str, session: &str, person: &Identity) -> Author {
    let mut entry = Author::new(agent, "");
    entry.extra.insert(ROLE.into(), ROLE_AGENT.into());
    entry.extra.insert(SESSION.into(), session.into());
    entry.extra.insert(ON_BEHALF_OF.into(), person.canonical());
    entry
}

/// The longest name, email, agent or session an author entry may carry.
pub const FIELD_MAX: usize = 256;

/// Refuse text that would go into an author entry (inside the change hash,
/// forever) with a control character or more than [`FIELD_MAX`] bytes.
pub fn check_field(what: &str, value: &str) -> crate::Result<()> {
    if let Some(c) = value.chars().find(|c| c.is_control()) {
        return Err(crate::Error::new(format!(
            "{what} contains a control character ({}): {}",
            c.escape_unicode(),
            escape(value)
        )));
    }
    if value.len() > FIELD_MAX {
        return Err(crate::Error::new(format!(
            "{what} is longer than {FIELD_MAX} bytes"
        )));
    }
    Ok(())
}

/// `text` safe to print on a terminal: control characters (C0, DEL, C1)
/// written as `\u{..}` escapes, so text from a peer cannot move the cursor,
/// recolour the screen or start a forged line.
pub fn escape(text: &str) -> String {
    if !text.chars().any(char::is_control) {
        return text.to_string();
    }
    text.chars()
        .map(|c| {
            if c.is_control() {
                c.escape_unicode().to_string()
            } else {
                c.to_string()
            }
        })
        .collect()
}

/// [`escape`], keeping line breaks: for multi-line text such as a change
/// message, whose lines are shown as lines.
pub fn escape_lines(text: &str) -> String {
    text.split('\n').map(escape).collect::<Vec<_>>().join("\n")
}

fn is_agent(author: &Author) -> bool {
    author.extra.get(ROLE).map(String::as_str) == Some(ROLE_AGENT)
}

/// Who a change is attributed to: the person, and the agent that acted for
/// them, if any.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Attribution {
    pub name: String,
    pub email: String,
    pub agent: Option<String>,
}

/// Attribute a change from its author entries. The person is the first
/// entry, the one a signature must be by; if that entry is an agent's, no
/// person is shown. When the entry carries a key that `person_of_key` (the
/// store's key claims) maps to a person, that person is shown: the entry's
/// own email and name are free text and are shown only when they agree.
pub fn attribute(
    authors: &[Author],
    person_of_key: &dyn Fn(&str) -> Option<String>,
) -> Attribution {
    let agent = authors.iter().find(|a| is_agent(a)).map(|a| a.name.clone());
    let Some(person) = authors.first().filter(|a| !is_agent(a)) else {
        return Attribution {
            agent,
            ..Attribution::default()
        };
    };
    let mut out = Attribution {
        name: person.name.clone(),
        email: person.email.clone(),
        agent,
    };
    if person.key.is_empty() {
        return out;
    }
    if let Some(owner) = person_of_key(&person.key) {
        let agrees = out.email.trim().eq_ignore_ascii_case(owner.trim());
        if !agrees || out.name.is_empty() || out.name == person.key {
            out.name = owner.clone();
        }
        out.email = owner;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use sshsig::SecretKey;

    fn key() -> PublicKey {
        SecretKey::from_seed(&[9; 32]).public()
    }

    #[test]
    fn person_and_agent_entries_have_fixed_fields() {
        let ana = Identity::from_parts("Ana Ruiz", "ana@example.com");
        let person = person_entry(&ana, &key());
        assert_eq!(
            (person.name.as_str(), person.email.as_str()),
            ("Ana Ruiz", "ana@example.com")
        );
        assert_eq!(person.key, key().to_base64());
        assert!(person.extra.is_empty());
        let agent = agent_entry("claude", "s1", &ana);
        assert_eq!(agent.name, "claude");
        assert_eq!(agent.email, "");
        assert_eq!(
            agent.extra.iter().collect::<Vec<_>>(),
            vec![
                (&ON_BEHALF_OF.to_string(), &"ana@example.com".to_string()),
                (&ROLE.to_string(), &ROLE_AGENT.to_string()),
                (&SESSION.to_string(), &"s1".to_string()),
            ]
        );
    }

    #[test]
    fn attribution_names_person_and_agent() {
        let ana = Identity::from_parts("Ana Ruiz", "ana@example.com");
        let authors = vec![person_entry(&ana, &key()), agent_entry("claude", "s", &ana)];
        let got = attribute(&authors, &|_| None);
        assert_eq!(got.name, "Ana Ruiz");
        assert_eq!(got.email, "ana@example.com");
        assert_eq!(got.agent.as_deref(), Some("claude"));
    }

    /// Review rn-zoy finding 2: the person shown is the first entry, and
    /// a known key names its owner whatever the entry's text says.
    #[test]
    fn attribution_follows_the_first_entry_and_its_key() {
        let mallory = SecretKey::from_seed(&[3; 32]).public();
        let owner = |k: &str| (k == mallory.to_base64()).then(|| "mallory@example.com".to_string());
        // A: Mallory's key with the victim's name and email.
        let a = Author {
            key: mallory.to_base64(),
            ..Author::new("Victim", "victim@example.com")
        };
        let got = attribute(&[a], &owner);
        assert_eq!(
            (got.name.as_str(), got.email.as_str()),
            ("mallory@example.com", "mallory@example.com")
        );
        // B: an agent entry first, then the victim: no person is shown.
        let victim = Identity::from_parts("Victim", "victim@example.com");
        let authors = vec![
            agent_entry("claude", "s", &victim),
            person_entry(&victim, &key()),
        ];
        let got = attribute(&authors, &owner);
        assert_eq!((got.name.as_str(), got.email.as_str()), ("", ""));
        assert_eq!(got.agent.as_deref(), Some("claude"));
        // The key's owner and the entry agree: the entry's name is kept.
        let ana = Author {
            key: mallory.to_base64(),
            ..Author::new("Mal", "Mallory@Example.com")
        };
        assert_eq!(attribute(&[ana], &owner).name, "Mal");
    }

    #[test]
    fn key_only_entry_maps_through_claims() {
        // As Pijul writes a person: the key alone, name falling back to it.
        let entry = Author {
            name: key().to_base64(),
            key: key().to_base64(),
            ..Author::default()
        };
        let claims = |k: &str| (k == key().to_base64()).then(|| "ana@example.com".to_string());
        let got = attribute(std::slice::from_ref(&entry), &claims);
        assert_eq!(
            (got.name.as_str(), got.email.as_str()),
            ("ana@example.com", "ana@example.com")
        );
        assert_eq!(got.agent, None);
        // No claim: shown as the key.
        assert_eq!(attribute(&[entry], &|_| None).name, key().to_base64());
    }
}
