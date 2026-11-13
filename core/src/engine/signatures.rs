//! Author signatures on changes (rn-a2j, rn-zoy).
//!
//! A signature is an SSHSIG over the change hash (`Hash::to_bytes`: the
//! algorithm byte and the 32 hash bytes), namespace `pijul`, stored as
//! `signature` in the change's unhashed JSON, as Pijul stores it. It is
//! outside the hash, so it can be added after recording: [`Engine::sign_unsigned`]
//! does that at push (rn-esd). [`verify_change_file`] is what a receiver
//! (or the hub) runs on a change it was sent.

use super::change_file::{self, ChangeFileError};
use super::{Author, ChangeHash, Engine, WriteLock};
use crate::authorship::sshsig::{self, SecretKey, SigError, NAMESPACE};
use crate::{Error, Result};
use pc::change::{Change, Hunk};
use pc::changestore::ChangeStore;
use pijul_core as pc;
use std::collections::BTreeMap;
use std::path::Path;

macro_rules! e {
    ($what:expr, $x:expr) => {
        $x.map_err(|err| Error::new(format!("{}: {}", $what, err)))
    };
}

/// Keys a verifier trusts: the key as author entries carry it (base64) →
/// the person it belongs to.
pub type KnownKeys = BTreeMap<String, String>;

/// What a change's signature shows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// No signature.
    Unsigned,
    /// One of Runes' own bookkeeping changes, exactly as Runes builds it:
    /// fixed content, never signed.
    Bookkeeping,
    /// Signed by `key`, the first author's key, which belongs to `person`.
    Signed {
        key: String,
        person: String,
    },
    Invalid(Invalid),
}

/// Why a signature is refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Invalid {
    /// The change's bytes do not hash to its name.
    Tampered,
    /// The signature cannot be parsed.
    Malformed(String),
    /// Made for another purpose than signing a change.
    WrongNamespace(String),
    /// Does not match the change hash (made for another change, or forged).
    BadSignature,
    /// Valid, but by a key that is not the first author's.
    SignerNotAuthor { signer: String },
    /// Valid and by the first author, whose key the verifier does not know.
    UnknownKey { signer: String },
    /// Authored `runes`, but not a change Runes builds.
    NotBookkeeping,
    /// The first author entry is an agent's, not a person's.
    FirstAuthorNotPerson,
    /// Valid and by the first author's key, but the entry's email is not
    /// the person the key belongs to.
    PersonMismatch {
        signer: String,
        claimed: String,
        person: String,
    },
}

impl std::fmt::Display for Invalid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Tampered => f.write_str("the change does not match its hash"),
            Self::Malformed(why) => write!(f, "malformed signature: {why}"),
            Self::WrongNamespace(ns) => write!(f, "signature namespace is '{ns}', not 'pijul'"),
            Self::BadSignature => f.write_str("the signature is not over this change"),
            Self::SignerNotAuthor { signer } => {
                write!(f, "signed by {signer}, which is not the first author's key")
            }
            Self::UnknownKey { signer } => write!(f, "signed by unknown key {signer}"),
            Self::NotBookkeeping => f.write_str("authored by runes, but not a change Runes builds"),
            Self::FirstAuthorNotPerson => f.write_str("the first author is not a person"),
            Self::PersonMismatch {
                claimed, person, ..
            } => write!(f, "names {claimed:?}, but the signing key is {person}'s"),
        }
    }
}

fn signature_of(change: &Change) -> Option<std::result::Result<&str, ()>> {
    let value = change.unhashed.as_ref()?.get("signature")?;
    Some(value.as_str().ok_or(()))
}

/// Judge `change`, whose hash is `hash` (already checked).
fn verdict(change: &Change, hash: &pc::Hash, known: &KnownKeys, epoch_year: i16) -> Verdict {
    let runes = Author::runes().to_pijul();
    if change.hashed.header.authors.contains(&runes) {
        return if super::is_genuine_bookkeeping(change, hash, epoch_year) {
            Verdict::Bookkeeping
        } else {
            Verdict::Invalid(Invalid::NotBookkeeping)
        };
    }
    let armored = match signature_of(change) {
        None => return Verdict::Unsigned,
        Some(Err(())) => {
            return Verdict::Invalid(Invalid::Malformed("signature is not text".into()))
        }
        Some(Ok(armored)) => armored,
    };
    let signer = match sshsig::verify(armored, NAMESPACE, &hash.to_bytes()) {
        Ok(key) => key.to_base64(),
        Err(SigError::Malformed(why)) => return Verdict::Invalid(Invalid::Malformed(why)),
        Err(SigError::WrongNamespace(ns)) => return Verdict::Invalid(Invalid::WrongNamespace(ns)),
        Err(SigError::BadSignature) => return Verdict::Invalid(Invalid::BadSignature),
    };
    let Some(first) = change.hashed.header.authors.first() else {
        return Verdict::Invalid(Invalid::SignerNotAuthor { signer });
    };
    if !is_person(first) {
        return Verdict::Invalid(Invalid::FirstAuthorNotPerson);
    }
    if first.0.get("key") != Some(&signer) {
        return Verdict::Invalid(Invalid::SignerNotAuthor { signer });
    }
    let Some(person) = known.get(&signer) else {
        return Verdict::Invalid(Invalid::UnknownKey { signer });
    };
    // What a reader is shown (the entry's email) must be who signed.
    if let Some(claimed) = first.0.get("email").filter(|e| !e.is_empty()) {
        if !same_email(claimed, person) {
            return Verdict::Invalid(Invalid::PersonMismatch {
                signer,
                claimed: claimed.clone(),
                person: person.clone(),
            });
        }
    }
    Verdict::Signed {
        key: signer,
        person: person.clone(),
    }
}

/// Whether `change` carries a valid signature by its first author's key
/// (a person entry naming that key). Whether the key is known is not asked:
/// this decides which copy of a change a store keeps (rn-esd review finding
/// 3), not whom to believe.
pub(crate) fn first_author_signed(change: &Change, hash: &pc::Hash) -> bool {
    let Some(Ok(armored)) = signature_of(change) else {
        return false;
    };
    let Ok(signer) = sshsig::verify(armored, NAMESPACE, &hash.to_bytes()) else {
        return false;
    };
    change
        .hashed
        .header
        .authors
        .first()
        .is_some_and(|a| is_person(a) && a.0.get("key") == Some(&signer.to_base64()))
}

/// Whether an author entry is a person's (not an agent's).
fn is_person(author: &pc::change::Author) -> bool {
    !author.0.contains_key(crate::authorship::ROLE)
}

/// Emails compare without case or surrounding space.
pub(crate) fn same_email(a: &str, b: &str) -> bool {
    a.trim().eq_ignore_ascii_case(b.trim())
}

/// Verify the change file at `path`, which should hold the change `hash`.
/// The file is read once and parsed by [`change_file::parse`], which checks
/// its header before decoding it and hashes it again, so a change altered
/// after signing is [`Invalid::Tampered`] and a file that is not a change at
/// all is [`Invalid::Malformed`], whatever its signature says. A change
/// authored `runes` is judged as bookkeeping of a store of epoch
/// `epoch_year`.
pub fn verify_change_file(
    path: &Path,
    hash: ChangeHash,
    known: &KnownKeys,
    epoch_year: i16,
) -> Result<Verdict> {
    Ok(verdict_of_parse(
        change_file::read(path, &hash.0)?,
        hash,
        known,
        epoch_year,
    ))
}

/// [`verify_change_file`] of a change file's bytes, before it has a path
/// anywhere: what a server runs on a change it was sent, with the keys it
/// trusts. The bytes are parsed by Runes' checked reader (header bounds,
/// both hashes), so bytes that are not the change `hash` are
/// [`Invalid::Tampered`] or [`Invalid::Malformed`].
///
/// Judged from the bytes alone: a merge resolution (authored `runes`, built
/// from the changes it names) is [`Invalid::NotBookkeeping`] here, since
/// telling a genuine one needs its inputs; [`Engine::verify`] judges it in
/// a store, and an exchange server's receive policy
/// ([`crate::exchange::ReceivePolicy`]) gets it judged against the store
/// and the rest of its batch.
pub fn verify_change_bytes(
    bytes: &[u8],
    hash: ChangeHash,
    known: &KnownKeys,
    epoch_year: i16,
) -> Verdict {
    verdict_of_parse(change_file::parse(bytes, &hash.0), hash, known, epoch_year)
}

fn verdict_of_parse(
    parsed: std::result::Result<Change, ChangeFileError>,
    hash: ChangeHash,
    known: &KnownKeys,
    epoch_year: i16,
) -> Verdict {
    match parsed {
        Ok(change) => verdict(&change, &hash.0, known, epoch_year),
        Err(ChangeFileError::Tampered) => Verdict::Invalid(Invalid::Tampered),
        Err(ChangeFileError::Malformed(why)) => {
            Verdict::Invalid(Invalid::Malformed(format!("change file: {why}")))
        }
    }
}

/// What a change's signature itself shows, before asking whose key it is:
/// none, valid over this change by `key` (base64, as author entries carry
/// keys), or not valid.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SignatureState {
    Unsigned,
    Valid { key: String },
    Invalid(Invalid),
}

/// The signature state of `change` (whose hash is `hash`, checked).
pub(crate) fn signature_state(change: &Change, hash: &pc::Hash) -> SignatureState {
    let armored = match signature_of(change) {
        None => return SignatureState::Unsigned,
        Some(Err(())) => {
            return SignatureState::Invalid(Invalid::Malformed("signature is not text".into()))
        }
        Some(Ok(armored)) => armored,
    };
    match sshsig::verify(armored, NAMESPACE, &hash.to_bytes()) {
        Ok(key) => SignatureState::Valid {
            key: key.to_base64(),
        },
        Err(SigError::Malformed(why)) => SignatureState::Invalid(Invalid::Malformed(why)),
        Err(SigError::WrongNamespace(ns)) => SignatureState::Invalid(Invalid::WrongNamespace(ns)),
        Err(SigError::BadSignature) => SignatureState::Invalid(Invalid::BadSignature),
    }
}

/// The verdict on a parsed change, judged from the change alone (see
/// [`verify_change_bytes`]).
pub(crate) fn verdict_on(
    change: &Change,
    hash: ChangeHash,
    known: &KnownKeys,
    epoch_year: i16,
) -> Verdict {
    verdict(change, &hash.0, known, epoch_year)
}

/// The author entries of the change file at `path`, which must hold the
/// change `hash`.
pub fn change_file_authors(path: &Path, hash: ChangeHash) -> Result<Vec<Author>> {
    let change = change_file::read(path, &hash.0)??;
    Ok(change
        .hashed
        .header
        .authors
        .iter()
        .map(Author::from_pijul)
        .collect())
}

impl ChangeHash {
    /// The bytes a signature covers: the hash algorithm byte, then the hash.
    pub fn to_bytes(&self) -> Vec<u8> {
        self.0.to_bytes().to_vec()
    }
}

impl Engine {
    /// The armored signature stored with change `hash`, if any.
    pub fn signature(&self, hash: ChangeHash) -> Result<Option<String>> {
        let change = e!("read change", self.changes.get_change(&hash.0))?;
        // A signature field that is not text is shown as its JSON, so it
        // reads as present (and invalid), as `verify` judges it.
        Ok(change
            .unhashed
            .as_ref()
            .and_then(|u| u.get("signature"))
            .map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_string)))
    }

    /// Store `signature` with change `hash` (or remove it), keeping the
    /// hashed bytes as they are.
    pub fn set_signature(
        &self,
        _lock: &WriteLock,
        hash: ChangeHash,
        signature: Option<&str>,
    ) -> Result<()> {
        let change = e!("read change", self.changes.get_change(&hash.0))?;
        let mut unhashed = match change.unhashed {
            Some(serde_json::Value::Object(map)) => map,
            _ => serde_json::Map::new(),
        };
        match signature {
            Some(sig) => {
                unhashed.insert("signature".into(), sig.into());
            }
            None => {
                unhashed.remove("signature");
            }
        }
        let unhashed = (!unhashed.is_empty()).then_some(serde_json::Value::Object(unhashed));
        e!(
            "store signature",
            self.changes.set_unhashed(&hash.0, unhashed.as_ref())
        )
    }

    /// Verify change `hash` of this store.
    /// [`Engine::verify`] of `change`, the parsed file of `hash` (checked
    /// against its hash when it was read).
    pub(crate) fn verdict_of(
        &self,
        hash: ChangeHash,
        change: &Change,
        known: &KnownKeys,
    ) -> Result<Verdict> {
        let verdict = verdict(change, &hash.0, known, self.store_id()?.epoch_year);
        Ok(self.genuine_resolution(hash, verdict))
    }

    pub fn verify(&self, hash: ChangeHash, known: &KnownKeys) -> Result<Verdict> {
        let epoch_year = self.store_id()?.epoch_year;
        let verdict = verify_change_file(&self.change_file(hash), hash, known, epoch_year)?;
        Ok(self.genuine_resolution(hash, verdict))
    }

    /// A merge resolution is genuine when it rebuilds, from the changes it
    /// names, to its own hash (rn-zzo); judging that needs the store, so a
    /// verdict made from the file alone says `NotBookkeeping` until here.
    fn genuine_resolution(&self, hash: ChangeHash, verdict: Verdict) -> Verdict {
        if verdict == Verdict::Invalid(Invalid::NotBookkeeping)
            && crate::merge::is_genuine_resolution(self, hash)
        {
            return Verdict::Bookkeeping;
        }
        verdict
    }

    /// Sign each of `hashes` that was recorded in this store (a change that
    /// arrived from a peer is never signed, whatever key it names), whose
    /// first author's key is `key`'s, and that does not already carry a
    /// valid signature by `key`. A signature that
    /// is missing, unreadable, or by another key is replaced, so a peer that
    /// relays my change with a planted signature cannot keep it unsigned.
    /// Changes by someone else and Runes' bookkeeping changes (no key; they
    /// stay unsigned so every replica has the same bytes) are left alone.
    /// Returns the changes signed.
    pub fn sign_unsigned(
        &self,
        lock: &WriteLock,
        hashes: &[ChangeHash],
        key: &SecretKey,
    ) -> Result<Vec<ChangeHash>> {
        let mine = key.public();
        let mine_b64 = mine.to_base64();
        let mut signed = Vec::new();
        let here = self.recorded_here()?;
        for &hash in hashes {
            if !here.contains(&hash) {
                continue;
            }
            let change = e!("read change", self.changes.get_change(&hash.0))?;
            if matches!(change.hashed.changes.as_slice(), [Hunk::AddRoot { .. }]) {
                continue;
            }
            let first = change.hashed.header.authors.first();
            if !first.is_some_and(|a| is_person(a) && a.0.get("key") == Some(&mine_b64)) {
                continue;
            }
            if let Some(Ok(armored)) = signature_of(&change) {
                if sshsig::verify(armored, NAMESPACE, &hash.0.to_bytes()) == Ok(mine) {
                    continue;
                }
            }
            let signature = sshsig::sign(key, NAMESPACE, &hash.0.to_bytes());
            self.set_signature(lock, hash, Some(&signature))?;
            signed.push(hash);
        }
        Ok(signed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::ChangeMeta;
    use std::fs;
    use std::path::PathBuf;

    struct Store {
        root: PathBuf,
        engine: Engine,
    }

    impl Drop for Store {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    fn store(name: &str) -> Store {
        let root = std::env::temp_dir().join(format!(
            "runes-sig-{name}-{}-{:?}",
            std::process::id(),
            std::time::SystemTime::now()
        ));
        fs::create_dir_all(&root).unwrap();
        let engine = Engine::init(&root).unwrap();
        Store { root, engine }
    }

    fn person(key: &SecretKey) -> Author {
        Author {
            key: key.public().to_base64(),
            ..Author::new("Ana Ruiz", "ana@example.com")
        }
    }

    fn record(s: &Store, file: &str, author: Author) -> ChangeHash {
        fs::write(s.root.join(file), format!("{file}\n")).unwrap();
        let lock = s.engine.lock_write().unwrap();
        s.engine
            .record(&lock, &[PathBuf::from(file)], &ChangeMeta::new("m", author))
            .unwrap()
            .unwrap()
    }

    fn known(key: &SecretKey) -> KnownKeys {
        [(key.public().to_base64(), "ana@example.com".to_string())].into()
    }

    #[test]
    fn signed_change_verifies() {
        let s = store("ok");
        let key = SecretKey::from_seed(&[1; 32]);
        let h = record(&s, "a.md", person(&key));
        assert_eq!(s.engine.verify(h, &known(&key)).unwrap(), Verdict::Unsigned);
        let lock = s.engine.lock_write().unwrap();
        assert_eq!(s.engine.sign_unsigned(&lock, &[h], &key).unwrap(), vec![h]);
        // Already signed: left alone.
        assert!(s
            .engine
            .sign_unsigned(&lock, &[h], &key)
            .unwrap()
            .is_empty());
        assert_eq!(
            s.engine.verify(h, &known(&key)).unwrap(),
            Verdict::Signed {
                key: key.public().to_base64(),
                person: "ana@example.com".into()
            }
        );
    }

    #[test]
    fn sign_unsigned_skips_others_and_bookkeeping() {
        let s = store("skip");
        let key = SecretKey::from_seed(&[1; 32]);
        let other = SecretKey::from_seed(&[2; 32]);
        let theirs = record(&s, "a.md", person(&other));
        let runes = record(&s, "b.md", Author::runes());
        let lock = s.engine.lock_write().unwrap();
        assert!(s
            .engine
            .sign_unsigned(&lock, &[theirs, runes], &key)
            .unwrap()
            .is_empty());
        assert_eq!(s.engine.signature(runes).unwrap(), None);
    }

    #[test]
    fn verify_rejects_stripped_signature_as_unsigned() {
        let s = store("strip");
        let key = SecretKey::from_seed(&[1; 32]);
        let h = record(&s, "a.md", person(&key));
        let lock = s.engine.lock_write().unwrap();
        s.engine.sign_unsigned(&lock, &[h], &key).unwrap();
        s.engine.set_signature(&lock, h, None).unwrap();
        assert_eq!(s.engine.verify(h, &known(&key)).unwrap(), Verdict::Unsigned);
    }

    #[test]
    fn verify_rejects_signature_copied_from_another_change() {
        let s = store("copy");
        let key = SecretKey::from_seed(&[1; 32]);
        let a = record(&s, "a.md", person(&key));
        let b = record(&s, "b.md", person(&key));
        let lock = s.engine.lock_write().unwrap();
        s.engine.sign_unsigned(&lock, &[a], &key).unwrap();
        let sig = s.engine.signature(a).unwrap().unwrap();
        s.engine.set_signature(&lock, b, Some(&sig)).unwrap();
        assert_eq!(
            s.engine.verify(b, &known(&key)).unwrap(),
            Verdict::Invalid(Invalid::BadSignature)
        );
    }

    #[test]
    fn verify_rejects_tampered_hash() {
        let s = store("tamper");
        let key = SecretKey::from_seed(&[1; 32]);
        let h = record(&s, "a.md", person(&key));
        let lock = s.engine.lock_write().unwrap();
        s.engine.sign_unsigned(&lock, &[h], &key).unwrap();
        // Rewrite the change's hashed part (its message) under the old name,
        // signature kept.
        let mut change = s.engine.changes.get_change(&h.0).unwrap();
        change.hashed.header.message = "not what was signed".into();
        let mut bytes = Vec::new();
        change
            .serialize(&mut bytes, |_, _| Ok::<_, pc::change::ChangeError>(()))
            .unwrap();
        fs::write(s.engine.change_file(h), &bytes).unwrap();
        assert_eq!(
            s.engine.verify(h, &known(&key)).unwrap(),
            Verdict::Invalid(Invalid::Tampered)
        );
        // Under its own new hash, the old signature does not cover it.
        let new_hash = ChangeHash(change.hash().unwrap());
        let path = s.root.join("moved.change");
        fs::write(&path, &bytes).unwrap();
        assert_eq!(
            verify_change_file(&path, new_hash, &known(&key), 2026).unwrap(),
            Verdict::Invalid(Invalid::BadSignature)
        );
    }

    #[test]
    fn verify_rejects_signer_not_first_author() {
        let s = store("notauthor");
        let ana = SecretKey::from_seed(&[1; 32]);
        let mallory = SecretKey::from_seed(&[3; 32]);
        let h = record(&s, "a.md", person(&ana));
        let lock = s.engine.lock_write().unwrap();
        let sig = sshsig::sign(&mallory, NAMESPACE, &h.0.to_bytes());
        s.engine.set_signature(&lock, h, Some(&sig)).unwrap();
        let mut both = known(&ana);
        both.insert(mallory.public().to_base64(), "mallory@example.com".into());
        assert_eq!(
            s.engine.verify(h, &both).unwrap(),
            Verdict::Invalid(Invalid::SignerNotAuthor {
                signer: mallory.public().to_base64()
            })
        );
    }

    #[test]
    fn verify_rejects_wrong_namespace() {
        let s = store("ns");
        let key = SecretKey::from_seed(&[1; 32]);
        let h = record(&s, "a.md", person(&key));
        let lock = s.engine.lock_write().unwrap();
        let sig = sshsig::sign(&key, "git", &h.0.to_bytes());
        s.engine.set_signature(&lock, h, Some(&sig)).unwrap();
        assert_eq!(
            s.engine.verify(h, &known(&key)).unwrap(),
            Verdict::Invalid(Invalid::WrongNamespace("git".into()))
        );
    }

    #[test]
    fn verify_rejects_unknown_key() {
        let s = store("unknown");
        let key = SecretKey::from_seed(&[1; 32]);
        let h = record(&s, "a.md", person(&key));
        let lock = s.engine.lock_write().unwrap();
        s.engine.sign_unsigned(&lock, &[h], &key).unwrap();
        assert_eq!(
            s.engine.verify(h, &KnownKeys::new()).unwrap(),
            Verdict::Invalid(Invalid::UnknownKey {
                signer: key.public().to_base64()
            })
        );
    }

    /// A peer that relays my change with a garbage signature must not stop
    /// me from signing it (review rn-zoy finding 8).
    #[test]
    fn sign_unsigned_replaces_a_planted_invalid_signature() {
        let s = store("planted");
        let key = SecretKey::from_seed(&[1; 32]);
        let mallory = SecretKey::from_seed(&[3; 32]);
        let h = record(&s, "a.md", person(&key));
        let lock = s.engine.lock_write().unwrap();
        let garbage = "-----BEGIN SSH SIGNATURE-----\nAAAA\n-----END SSH SIGNATURE-----\n";
        s.engine.set_signature(&lock, h, Some(garbage)).unwrap();
        assert_eq!(s.engine.sign_unsigned(&lock, &[h], &key).unwrap(), vec![h]);
        assert!(matches!(
            s.engine.verify(h, &known(&key)).unwrap(),
            Verdict::Signed { .. }
        ));
        // A valid signature by another key is replaced too.
        let theirs = sshsig::sign(&mallory, NAMESPACE, &h.0.to_bytes());
        s.engine.set_signature(&lock, h, Some(&theirs)).unwrap();
        assert_eq!(s.engine.sign_unsigned(&lock, &[h], &key).unwrap(), vec![h]);
        // Mine, valid: left alone.
        assert!(s
            .engine
            .sign_unsigned(&lock, &[h], &key)
            .unwrap()
            .is_empty());
        // A signature field that is not text reads as invalid, not absent.
        assert!(s.engine.signature(h).unwrap().is_some());
    }

    fn record_by(s: &Store, file: &str, authors: Vec<Author>) -> ChangeHash {
        fs::write(s.root.join(file), format!("{file}\n")).unwrap();
        let lock = s.engine.lock_write().unwrap();
        let meta = ChangeMeta {
            authors,
            ..ChangeMeta::new("m", Author::default())
        };
        s.engine
            .record(&lock, &[PathBuf::from(file)], &meta)
            .unwrap()
            .unwrap()
    }

    /// Review rn-zoy finding 2: a change signed by Mallory but naming the
    /// victim must not verify as anyone's.
    #[test]
    fn verify_rejects_a_person_entry_naming_someone_else() {
        let s = store("spoof-a");
        let victim = SecretKey::from_seed(&[1; 32]);
        let mallory = SecretKey::from_seed(&[3; 32]);
        let mut both = known(&victim);
        both.insert(mallory.public().to_base64(), "mallory@example.com".into());
        // A: Mallory's key, the victim's email and name.
        let a = record_by(
            &s,
            "a.md",
            vec![Author {
                key: mallory.public().to_base64(),
                ..Author::new("Victim", "Ana@Example.com ")
            }],
        );
        // B: an agent entry with Mallory's key first, then the victim.
        let mut agent = crate::authorship::agent_entry(
            "claude",
            "s",
            &crate::identity::Identity::parse("ana@example.com"),
        );
        agent.key = mallory.public().to_base64();
        let b = record_by(&s, "b.md", vec![agent, person(&victim)]);
        let lock = s.engine.lock_write().unwrap();
        for h in [a, b] {
            let sig = sshsig::sign(&mallory, NAMESPACE, &h.0.to_bytes());
            s.engine.set_signature(&lock, h, Some(&sig)).unwrap();
        }
        assert_eq!(
            s.engine.verify(a, &both).unwrap(),
            Verdict::Invalid(Invalid::PersonMismatch {
                signer: mallory.public().to_base64(),
                claimed: "Ana@Example.com ".into(),
                person: "mallory@example.com".into(),
            })
        );
        assert_eq!(
            s.engine.verify(b, &both).unwrap(),
            Verdict::Invalid(Invalid::FirstAuthorNotPerson)
        );
        // The same email in another case still matches.
        let c = record_by(
            &s,
            "c.md",
            vec![Author {
                key: victim.public().to_base64(),
                ..Author::new("Ana", "ANA@example.com")
            }],
        );
        s.engine.sign_unsigned(&lock, &[c], &victim).unwrap();
        assert!(matches!(
            s.engine.verify(c, &both).unwrap(),
            Verdict::Signed { .. }
        ));
        // sign_unsigned never signs a change whose first entry is an agent.
        let mut mine = crate::authorship::agent_entry(
            "claude",
            "s",
            &crate::identity::Identity::parse("ana@example.com"),
        );
        mine.key = victim.public().to_base64();
        let d = record_by(&s, "d.md", vec![mine]);
        assert!(s
            .engine
            .sign_unsigned(&lock, &[d], &victim)
            .unwrap()
            .is_empty());
    }

    /// A change that names my key but was not recorded here (a peer made
    /// it) is never signed by me.
    #[test]
    fn sign_unsigned_skips_changes_from_elsewhere() {
        let s = store("elsewhere");
        let peer = store("elsewhere-peer");
        let key = SecretKey::from_seed(&[1; 32]);
        let forged = record(&peer, "a.md", person(&key));
        let lock = s.engine.lock_write().unwrap();
        s.engine.apply_from(&lock, &peer.engine).unwrap();
        assert!(s
            .engine
            .sign_unsigned(&lock, &[forged], &key)
            .unwrap()
            .is_empty());
        assert_eq!(s.engine.signature(forged).unwrap(), None);
    }

    #[test]
    fn verify_rejects_garbage_signature() {
        let s = store("garbage");
        let key = SecretKey::from_seed(&[1; 32]);
        let h = record(&s, "a.md", person(&key));
        let lock = s.engine.lock_write().unwrap();
        let garbage = "-----BEGIN SSH SIGNATURE-----\nAAAA\n-----END SSH SIGNATURE-----\n";
        s.engine.set_signature(&lock, h, Some(garbage)).unwrap();
        assert!(matches!(
            s.engine.verify(h, &known(&key)).unwrap(),
            Verdict::Invalid(Invalid::Malformed(_))
        ));
    }
}
