//! Whose keys a reader trusts, and what a change's signature shows against
//! them (rn-a2j, rn-zoy, rn-esd). The CLI trusts a store's backed key
//! claims ([`super::keys::load_claims`]); a host that authenticates people
//! itself (a hub) adds its own registry of users' keys, kept wherever it
//! likes: nothing here reads a file outside the store.

use super::keys::load_claims;
use super::Attribution;
use crate::engine::{Author, ChangeHash, ChangeHealth, Engine, KnownKeys};
use crate::view::Verification;
use std::collections::{BTreeMap, BTreeSet};

/// One registered user: their email (the person their keys sign as) and
/// their Runes signing keys, in base64 (as author entries carry them).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Registered {
    pub email: String,
    pub keys: BTreeSet<String>,
}

/// A host's own record of which keys belong to whom, by user name: user →
/// email and keys. Built in memory by the host (from its database, its
/// config, a request); Runes never stores it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyRegistry {
    users: BTreeMap<String, Registered>,
}

impl KeyRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register `user` with `email` and `keys` (base64), adding to any keys
    /// registered for them before; the email replaces the earlier one.
    pub fn register<K: Into<String>>(
        &mut self,
        user: impl Into<String>,
        email: impl Into<String>,
        keys: impl IntoIterator<Item = K>,
    ) -> &mut Self {
        let entry = self.users.entry(user.into()).or_default();
        entry.email = email.into();
        entry.keys.extend(keys.into_iter().map(Into::into));
        self
    }

    pub fn user(&self, user: &str) -> Option<&Registered> {
        self.users.get(user)
    }

    pub fn users(&self) -> impl Iterator<Item = (&str, &Registered)> {
        self.users.iter().map(|(u, r)| (u.as_str(), r))
    }

    /// `user`'s keys → their email: the keys a push by `user` may be signed
    /// with. Empty for a user who is not registered.
    pub fn keys_of(&self, user: &str) -> KnownKeys {
        self.users
            .get(user)
            .map(|r| {
                r.keys
                    .iter()
                    .map(|k| (k.clone(), r.email.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Every registered key → its user's email. A key registered to users
    /// with different emails maps to nobody (as a key claimed for two
    /// people does).
    pub fn known(&self) -> KnownKeys {
        let mut found: BTreeMap<&str, Option<&str>> = BTreeMap::new();
        for r in self.users.values() {
            for k in &r.keys {
                found
                    .entry(k)
                    .and_modify(|seen| {
                        if seen.is_some_and(|e| !e.eq_ignore_ascii_case(&r.email)) {
                            *seen = None;
                        }
                    })
                    .or_insert(Some(&r.email));
            }
        }
        found
            .into_iter()
            .filter_map(|(k, e)| e.map(|e| (k.to_string(), e.to_string())))
            .collect()
    }
}

/// The keys a reader trusts (key → person) and the judgements made with
/// them: who a change is attributed to, and what its signature shows.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Trust {
    known: KnownKeys,
}

impl Trust {
    /// The store's backed key claims ([`load_claims`]; `own` are keys whose
    /// secret half is on this machine, empty on a server), overlaid with
    /// `registry` ([`KeyRegistry::known`]): where both name a key, the
    /// registry wins, since its host authenticated the key's owner.
    pub fn new(engine: &Engine, own: &BTreeSet<String>, registry: &KeyRegistry) -> Self {
        let mut known: KnownKeys = load_claims(engine, own)
            .into_iter()
            .map(|(k, c)| (k, c.person))
            .collect();
        known.extend(registry.known());
        Self { known }
    }

    /// Trust exactly `known` (key → person), and no store claim.
    pub fn of_keys(known: KnownKeys) -> Self {
        Self { known }
    }

    pub fn known(&self) -> &KnownKeys {
        &self.known
    }

    /// The person `key` (base64) belongs to, if trusted.
    pub fn person(&self, key: &str) -> Option<String> {
        self.known.get(key).cloned()
    }

    /// Who a change with these author entries is attributed to.
    pub fn attribute(&self, authors: &[Author]) -> Attribution {
        super::attribute(authors, &|key| self.person(key))
    }

    /// The signature state of change `hash`, writing nothing: a change
    /// file that does not match its hash is `Unreadable`
    /// ([`Verification::check`]). For a server's reads.
    pub fn verify(&self, engine: &Engine, hash: ChangeHash) -> Verification {
        Verification::check(engine, hash, &self.known)
    }

    /// The signature state of change `hash` as `runes log` and `show`
    /// report it: when the verdict puts the change file in doubt, the file
    /// is checked and mended first ([`Engine::heal_change`]: a damaged
    /// signature section is replaced, a damaged file noted for the next
    /// pull). This may write to the store.
    pub fn verify_mending(&self, engine: &Engine, hash: ChangeHash) -> Verification {
        let mut verdict = engine.verify(hash, &self.known);
        if Verification::in_doubt(&verdict) {
            match engine.heal_change(hash) {
                ChangeHealth::Damaged(why) => {
                    return Verification::Unreadable(format!(
                        "{why}; `runes pull` fetches it again from a replica that has it"
                    ))
                }
                ChangeHealth::SignatureReplaced => verdict = engine.verify(hash, &self.known),
                ChangeHealth::Sound => {}
            }
        }
        Verification::of(verdict)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_maps_keys_to_emails() {
        let mut r = KeyRegistry::new();
        r.register("ana", "ana@example.com", ["K1", "K2"])
            .register("bo", "bo@example.com", ["K3"])
            .register("ana", "ana@example.com", ["K4"]);
        assert_eq!(r.keys_of("ana").len(), 3);
        assert_eq!(r.keys_of("ana")["K4"], "ana@example.com");
        assert!(r.keys_of("nobody").is_empty());
        assert_eq!(r.known().len(), 4);
        // One key registered to two people is nobody's.
        r.register("mal", "mal@example.com", ["K3"]);
        let known = r.known();
        assert!(!known.contains_key("K3"));
        assert_eq!(known["K1"], "ana@example.com");
        assert_eq!(r.user("bo").unwrap().email, "bo@example.com");
    }
}
