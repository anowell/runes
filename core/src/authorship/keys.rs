//! A person's signing keys: one ed25519 key per person per machine, and the
//! store files that say which person a key belongs to.
//!
//! - The secret key lives at `$RUNES_HOME/keys/<person>-<tag>`
//!   ([`PersonKeys::file_stem`]) as an unencrypted OpenSSH private key
//!   (mode 0600, directory 0700), so `ssh` and `ssh-agent` can use it too.
//!   Its public half sits beside it in `<person>-<tag>.pub`, and recording
//!   reads only that: it never opens the secret key file.
//! - Each store holds one file per key, `.runes/keys/<key, base32>-<tag>.kdl`,
//!   naming the person and the machine. A person with several machines has
//!   several files; two machines adding theirs at once touch different
//!   files, so their changes never conflict. The machine is a random label
//!   ([`machine_label`]), never the host name. The file is a claim, not a
//!   proof: anyone who can record can write one.

use super::sshsig::{self, put_string, PublicKey, Reader, SecretKey, KEY_TYPE};
use crate::identity::Identity;
use crate::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const KEY_BEGIN: &str = "-----BEGIN OPENSSH PRIVATE KEY-----";
const KEY_END: &str = "-----END OPENSSH PRIVATE KEY-----";
const KEY_MAGIC: &[u8] = b"openssh-key-v1\0";
/// ssh-keygen wraps private keys at 70 columns.
const KEY_WIDTH: usize = 70;

/// The contents of an OpenSSH private key file.
#[derive(Clone, Debug)]
pub struct PrivateKeyFile {
    pub key: SecretKey,
    pub comment: String,
    /// The random check value OpenSSH repeats twice in the private section.
    pub checkint: u32,
}

impl PrivateKeyFile {
    /// The armored file, in OpenSSH's format with no cipher.
    pub fn encode(&self) -> String {
        let public = self.key.public();
        let mut private = Vec::new();
        private.extend_from_slice(&self.checkint.to_be_bytes());
        private.extend_from_slice(&self.checkint.to_be_bytes());
        put_string(&mut private, KEY_TYPE.as_bytes());
        put_string(&mut private, public.as_bytes());
        let mut pair = self.key.seed().to_vec();
        pair.extend_from_slice(public.as_bytes());
        put_string(&mut private, &pair);
        put_string(&mut private, self.comment.as_bytes());
        let mut pad = 1u8;
        while private.len() % 8 != 0 {
            private.push(pad);
            pad += 1;
        }
        let mut blob = KEY_MAGIC.to_vec();
        put_string(&mut blob, b"none");
        put_string(&mut blob, b"none");
        put_string(&mut blob, b"");
        blob.extend_from_slice(&1u32.to_be_bytes());
        put_string(&mut blob, &public.wire());
        put_string(&mut blob, &private);
        sshsig::armor(KEY_BEGIN, KEY_END, &blob, KEY_WIDTH)
    }

    /// Read an unencrypted ed25519 OpenSSH private key.
    pub fn decode(text: &str) -> Result<Self> {
        let bad = |why: &str| Error::new(format!("not a usable OpenSSH ed25519 key: {why}"));
        let blob = sshsig::dearmor(text, KEY_BEGIN, KEY_END).ok_or_else(|| bad("armor"))?;
        let mut r = Reader::new(&blob);
        if r.take(KEY_MAGIC.len()) != Ok(KEY_MAGIC) {
            return Err(bad("magic"));
        }
        let cipher = r.string().map_err(|_| bad("cipher"))?;
        let kdf = r.string().map_err(|_| bad("kdf"))?;
        let _kdf_options = r.string().map_err(|_| bad("kdf options"))?;
        if cipher != b"none" || kdf != b"none" {
            return Err(bad("the key is encrypted"));
        }
        if r.u32() != Ok(1) {
            return Err(bad("expected one key"));
        }
        let public = r.string().map_err(|_| bad("public key"))?;
        let mut p = Reader::new(r.string().map_err(|_| bad("private section"))?);
        let (c1, c2) = (p.u32(), p.u32());
        if c1.is_err() || c1 != c2 {
            return Err(bad("check values differ"));
        }
        if p.string() != Ok(KEY_TYPE.as_bytes()) {
            return Err(bad("not ed25519"));
        }
        let _public = p.string().map_err(|_| bad("public half"))?;
        let pair = p.string().map_err(|_| bad("secret half"))?;
        let comment = p.string().map_err(|_| bad("comment"))?;
        let seed: [u8; 32] = pair
            .get(..32)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| bad("secret length"))?;
        let key = SecretKey::from_seed(&seed);
        if key.public().wire() != public || pair.get(32..) != Some(&key.public().as_bytes()[..]) {
            return Err(bad("public and secret halves differ"));
        }
        Ok(Self {
            key,
            comment: String::from_utf8_lossy(comment).to_string(),
            checkint: c1.unwrap_or_default(),
        })
    }
}

/// The keys of the people using this machine, under `$RUNES_HOME/keys`.
#[derive(Clone, Debug)]
pub struct PersonKeys {
    dir: PathBuf,
}

/// How long a process waits for a concurrent creator's `.pub` to appear
/// before rebuilding it from the secret key.
const CREATE_WAIT: Duration = Duration::from_secs(2);

impl PersonKeys {
    pub fn new(runes_home: &Path) -> Self {
        Self {
            dir: runes_home.join("keys"),
        }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The file name for `person`: their email (or name), lowercased, with
    /// anything outside `[a-z0-9@._+-]` replaced by `_`.
    pub fn slug(person: &Identity) -> String {
        let raw = person.canonical().to_lowercase();
        let slug: String = raw
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || "@._+-".contains(c) {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        match slug.trim_start_matches('.') {
            "" => "_".to_string(),
            s => s.to_string(),
        }
    }

    /// `<slug>-<tag>`: the slug (at most 64 bytes) for people reading the
    /// directory, the person's tag (as in claim file names) so that two
    /// people whose slugs collide (the `_` mapping is lossy) never share a
    /// file, and so that no secret key's name ends in `.pub` (a person
    /// called `ana@example.com.pub` once owned Ana's public key path;
    /// rn-zoy review finding 10).
    pub fn file_stem(person: &Identity) -> String {
        let mut slug = Self::slug(person);
        slug.truncate(64);
        format!("{slug}-{}", person_tag(&person.canonical()))
    }

    pub fn secret_path(&self, person: &Identity) -> PathBuf {
        self.dir.join(Self::file_stem(person))
    }

    pub fn public_path(&self, person: &Identity) -> PathBuf {
        self.dir.join(format!("{}.pub", Self::file_stem(person)))
    }

    /// Adopt a key made before [`PersonKeys::file_stem`] (`<slug>` and
    /// `<slug>.pub`): linked to the new names when its `.pub` names this
    /// person exactly and its secret is a regular file. Nothing is removed.
    fn adopt_legacy(&self, person: &Identity) -> Result<()> {
        let slug = Self::slug(person);
        let (old_secret, old_public) = (self.dir.join(&slug), self.dir.join(format!("{slug}.pub")));
        let Ok(line) = fs::read_to_string(&old_public) else {
            return Ok(());
        };
        let names_person =
            line.trim_end().rsplit_once(' ').map(|(_, c)| c) == Some(person.canonical().as_str());
        let regular = fs::symlink_metadata(&old_secret).is_ok_and(|m| m.file_type().is_file());
        if !names_person || !regular || PublicKey::from_openssh(&line).is_none() {
            return Ok(());
        }
        for (from, to) in [
            (old_secret, self.secret_path(person)),
            (old_public, self.public_path(person)),
        ] {
            match fs::hard_link(&from, &to) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    /// The public halves of every key on this machine, base64 as author
    /// entries carry them.
    pub fn own_public_keys(&self) -> BTreeSet<String> {
        let Ok(entries) = fs::read_dir(&self.dir) else {
            return BTreeSet::new();
        };
        entries
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().ends_with(".pub"))
            .filter_map(|e| fs::read_to_string(e.path()).ok())
            .filter_map(|line| PublicKey::from_openssh(&line))
            .map(|k| k.to_base64())
            .collect()
    }

    /// The person's public key, if this machine has one. Reads the `.pub`
    /// file only.
    pub fn public(&self, person: &Identity) -> Result<Option<PublicKey>> {
        if !self.public_path(person).exists() {
            self.adopt_legacy(person)?;
        }
        match fs::read_to_string(self.public_path(person)) {
            Ok(line) => PublicKey::from_openssh(&line).map(Some).ok_or_else(|| {
                Error::new(format!(
                    "{} is not an ed25519 public key",
                    self.public_path(person).display()
                ))
            }),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// The person's public key, creating the key pair on first use. Never
    /// reads the secret key unless a creator died between writing it and
    /// its `.pub`. Safe against concurrent callers in any number of
    /// processes: the secret key is published with a hard link, which only
    /// one of them can make.
    pub fn ensure(&self, person: &Identity) -> Result<PublicKey> {
        if let Some(key) = self.public(person)? {
            return Ok(key);
        }
        test_barrier();
        create_private_dir(&self.dir)?;
        let secret_path = self.secret_path(person);
        let public_path = self.public_path(person);
        let key = SecretKey::generate()?;
        let checkint = u32::from_be_bytes(sshsig::random()?);
        let file = PrivateKeyFile {
            key: key.clone(),
            comment: person.canonical(),
            checkint,
        };
        let tmp = unique_tmp(&secret_path);
        write_private(&tmp, file.encode().as_bytes())?;
        let won = fs::hard_link(&tmp, &secret_path);
        let _ = fs::remove_file(&tmp);
        match won {
            Ok(()) => {
                let line = format!("{}\n", key.public().to_openssh(&person.canonical()));
                write_atomic(&public_path, line.as_bytes())?;
                Ok(key.public())
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                // Another process created the key first: use theirs.
                let start = Instant::now();
                while start.elapsed() < CREATE_WAIT {
                    if let Some(key) = self.public(person)? {
                        return Ok(key);
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                let key = self.secret(person)?.public();
                let line = format!("{}\n", key.to_openssh(&person.canonical()));
                write_atomic(&public_path, line.as_bytes())?;
                Ok(key)
            }
            Err(e) => Err(e.into()),
        }
    }

    /// The person's secret key, for signing. Refused when the file can be
    /// read by anyone else, as `ssh` refuses it, and when it is not a
    /// regular file owned by this user: a symbolic link is never followed
    /// (rn-zoy review finding 11). The bytes read are zeroed after use.
    pub fn secret(&self, person: &Identity) -> Result<SecretKey> {
        let path = self.secret_path(person);
        let mut bytes = read_private(&path)?;
        let file = std::str::from_utf8(&bytes)
            .map_err(|_| Error::new(format!("{} is not a key file", path.display())))
            .and_then(PrivateKeyFile::decode);
        bytes.iter_mut().for_each(|b| *b = 0);
        std::hint::black_box(&bytes);
        let file = file?;
        if let Some(public) = self.public(person)? {
            if public != file.key.public() {
                return Err(Error::new(format!(
                    "{} does not match {}",
                    path.display(),
                    self.public_path(person).display()
                )));
            }
        }
        Ok(file.key)
    }
}

/// Read a secret key file without following a symbolic link, refusing one
/// that is not a regular file, not owned by this user, or readable by
/// anyone else.
#[cfg(unix)]
fn read_private(path: &Path) -> Result<Vec<u8>> {
    use std::io::Read;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
    let file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
        .map_err(|e| {
            if e.raw_os_error() == Some(libc::ELOOP) {
                Error::new(format!("{} is a symbolic link; refused", path.display()))
            } else {
                e.into()
            }
        })?;
    let meta = file.metadata()?;
    // SAFETY: geteuid has no preconditions and cannot fail.
    let me = unsafe { libc::geteuid() };
    if !meta.file_type().is_file() || meta.uid() != me {
        return Err(Error::new(format!(
            "{} is not a regular file owned by you; refused",
            path.display()
        )));
    }
    let mode = meta.permissions().mode();
    if mode & 0o077 != 0 {
        return Err(Error::new(format!(
            "{} is readable by others (mode {:o}); run `chmod 600` on it",
            path.display(),
            mode & 0o777
        )));
    }
    let mut bytes = Vec::with_capacity(meta.len().min(64 * 1024) as usize);
    file.take(64 * 1024).read_to_end(&mut bytes)?;
    Ok(bytes)
}

#[cfg(not(unix))]
fn read_private(path: &Path) -> Result<Vec<u8>> {
    Ok(fs::read(path)?)
}

/// Test hook: with `RUNES_TEST_KEY_BARRIER=<dir>`, a process that found no
/// key waits here until two processes have, so a test can make two
/// creators overlap for certain (at most 10 s).
fn test_barrier() {
    let Some(dir) = std::env::var_os("RUNES_TEST_KEY_BARRIER") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let _ = fs::write(dir.join(std::process::id().to_string()), "");
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(10) {
        if fs::read_dir(&dir).map(|d| d.count()).unwrap_or(0) >= 2 {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn unique_tmp(path: &Path) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    path.with_file_name(format!(
        ".{name}.tmp-{}-{nanos:x}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ))
}

#[cfg(unix)]
fn create_private_dir(dir: &Path) -> Result<()> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    if !dir.is_dir() {
        match fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
        {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e.into()),
        }
    }
    let mode = fs::metadata(dir)?.permissions().mode();
    if mode & 0o077 != 0 {
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn create_private_dir(dir: &Path) -> Result<()> {
    fs::create_dir_all(dir)?;
    Ok(())
}

fn write_private(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = unique_tmp(path);
    fs::write(&tmp, bytes)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

/// Where a store keeps its key claims, relative to the store root.
pub const CLAIMS_DIR: &str = ".runes/keys";

/// A store's statement that a key belongs to a person on a machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyClaim {
    pub person: String,
    pub machine: String,
}

/// The longest person or machine text a claim may carry.
const CLAIM_FIELD_MAX: usize = 256;

impl KeyClaim {
    /// The claim file for `key` and `person`, relative to the store root:
    /// `<key, base32>-<person tag>.kdl`. Claims by different people for one
    /// key are different files, so a claim someone else recorded for my key
    /// never stops mine from being recorded.
    pub fn path(key: &PublicKey, person: &str) -> PathBuf {
        Path::new(CLAIMS_DIR).join(format!("{}-{}.kdl", key.to_base32(), person_tag(person)))
    }

    pub fn render(&self, key: &PublicKey) -> String {
        format!(
            "key \"{}\" {{\n    person {}\n    machine {}\n}}\n",
            key.to_base64(),
            kdl_string(&self.person),
            kdl_string(&self.machine)
        )
    }

    /// Parse a claim file as KDL: one `key "<base64>"` node whose children
    /// are exactly one `person "<text>"` and at most one `machine "<text>"`.
    /// Anything else (duplicates, other nodes, control characters, overlong
    /// text) is refused.
    pub fn parse(text: &str) -> Option<(PublicKey, Self)> {
        let doc: kdl::KdlDocument = text.parse().ok()?;
        let [node] = doc.nodes() else { return None };
        let only_string = |n: &kdl::KdlNode| -> Option<String> {
            let [entry] = n.entries() else { return None };
            if entry.name().is_some() {
                return None;
            }
            let value = entry.value().as_string()?.to_string();
            (value.len() <= CLAIM_FIELD_MAX && !value.chars().any(char::is_control))
                .then_some(value)
        };
        if node.name().value() != "key" {
            return None;
        }
        let key = PublicKey::from_base64(&only_string(node)?)?;
        let (mut person, mut machine) = (None, None);
        for child in node.children()?.nodes() {
            let slot = match child.name().value() {
                "person" => &mut person,
                "machine" => &mut machine,
                _ => return None,
            };
            if slot.is_some() || child.children().is_some() {
                return None;
            }
            *slot = Some(only_string(child)?);
        }
        Some((
            key,
            Self {
                person: person.filter(|p| !p.is_empty())?,
                machine: machine.unwrap_or_default(),
            },
        ))
    }
}

/// A short, stable tag for a person in claim file names.
fn person_tag(person: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(person.trim().to_lowercase().as_bytes());
    data_encoding::BASE32_NOPAD
        .encode(&digest[..10])
        .to_lowercase()
}

/// The key claims of the store `engine` opens that are backed by the key
/// they name (rn-zoy review finding 5), by the key's base64 form (as author
/// entries carry it). A claim counts only when:
///
/// - its file is named for its key and person, and is tracked;
/// - its text is read as recorded by the change that added the file (later
///   edits are ignored);
/// - that change's first author entry is a person entry with the claimed
///   key (and, when it names an email, the claimed person);
/// - that change is signed by the claimed key, or it was recorded in this
///   store and the key is one of `own` (keys whose secret half is on this
///   machine: their claims are signed at push).
///
/// A key with backed claims naming different people maps to nobody.
/// Proof of possession does not prove the email: a key's owner can claim any
/// address. Only a server that authenticates the pusher can (Not shown).
/// Unreadable or refused files are skipped, as identity display is never
/// worth failing a command over.
pub fn load_claims(
    engine: &crate::engine::Engine,
    own: &BTreeSet<String>,
) -> BTreeMap<String, KeyClaim> {
    let mut found: BTreeMap<String, Option<KeyClaim>> = BTreeMap::new();
    let Ok(entries) = fs::read_dir(engine.root().join(CLAIMS_DIR)) else {
        return BTreeMap::new();
    };
    let mut names: Vec<String> = entries
        .flatten()
        .map(|e| e.file_name().to_string_lossy().to_string())
        .collect();
    names.sort();
    for name in names {
        let Some((key, claim)) = backed_claim(engine, &name, own) else {
            continue;
        };
        found
            .entry(key)
            .and_modify(|seen| {
                if seen.as_ref().is_some_and(|c| c.person != claim.person) {
                    *seen = None;
                }
            })
            .or_insert(Some(claim));
    }
    found
        .into_iter()
        .filter_map(|(k, c)| c.map(|c| (k, c)))
        .collect()
}

fn backed_claim(
    engine: &crate::engine::Engine,
    name: &str,
    own: &BTreeSet<String>,
) -> Option<(String, KeyClaim)> {
    use crate::engine::Verdict;
    let rel = Path::new(CLAIMS_DIR).join(name);
    let (added, text) = first_version(engine, &rel)?;
    let (key, claim) = KeyClaim::parse(&text)?;
    if KeyClaim::path(&key, &claim.person) != rel {
        return None;
    }
    let b64 = key.to_base64();
    let first = added.authors.first()?;
    if first.key != b64 || first.extra.contains_key(super::ROLE) {
        return None;
    }
    if !first.email.is_empty() && !first.email.trim().eq_ignore_ascii_case(claim.person.trim()) {
        return None;
    }
    let here = || {
        engine
            .recorded_here()
            .is_ok_and(|h| h.contains(&added.hash))
    };
    let backed = (own.contains(&b64) && here()) || {
        let known = [(b64.clone(), claim.person.clone())].into();
        matches!(
            engine.verify(added.hash, &known),
            Ok(Verdict::Signed { .. })
        )
    };
    backed.then_some((b64, claim))
}

/// The change that added the file at `rel` (the one that made its inode),
/// and the text that change gave it. Read without walking the file's
/// history (reads never do, rn-xzr) when every recorded line is still
/// credited to that change: a later change could only have removed lines,
/// so what parses is what it wrote, and the claim's path must match it
/// anyway. Any other edit means a history read.
fn first_version(
    engine: &crate::engine::Engine,
    rel: &Path,
) -> Option<(crate::engine::ChangeInfo, String)> {
    let key = engine.file_key(rel).ok()??;
    let hash = crate::engine::ChangeHash::parse(key.split_once('.')?.0)?;
    let added = engine.change_info(hash).ok()?;
    let recorded = engine.annotate(rel, None).ok()??;
    let untouched = recorded.credits.iter().all(|c| c.change == hash);
    let text = if untouched {
        recorded.text
    } else {
        engine.file_at(rel, hash, true).ok()??
    };
    Some((added, text))
}

/// This machine's label for key claims: a random name made once and kept in
/// `$RUNES_HOME/machine` (edit the file to choose another). Never the host
/// name, which often carries the user's name and would enter shared,
/// permanent history (rn-zoy review finding 12).
pub fn machine_label(runes_home: &Path) -> Result<String> {
    let path = runes_home.join("machine");
    if let Ok(text) = fs::read_to_string(&path) {
        let label = text.trim();
        if !label.is_empty() {
            super::check_field("the machine label", label)?;
            return Ok(label.to_string());
        }
    }
    fs::create_dir_all(runes_home)?;
    let bytes: [u8; 5] = sshsig::random()?;
    let label = format!(
        "machine-{}",
        data_encoding::BASE32_NOPAD.encode(&bytes).to_lowercase()
    );
    let tmp = unique_tmp(&path);
    fs::write(&tmp, format!("{label}\n"))?;
    let linked = fs::hard_link(&tmp, &path);
    let _ = fs::remove_file(&tmp);
    match linked {
        Ok(()) => Ok(label),
        // Another process made it first: use theirs.
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            Ok(fs::read_to_string(&path)?.trim().to_string())
        }
        Err(e) => Err(e.into()),
    }
}

fn kdl_string(value: &str) -> String {
    let mut out = String::from("\"");
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "runes-keys-{name}-{}-{:?}",
            std::process::id(),
            std::time::SystemTime::now()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn ana() -> Identity {
        Identity::from_parts("Ana Ruiz", "Ana@Example.com")
    }

    #[test]
    fn private_key_file_roundtrips() {
        let file = PrivateKeyFile {
            key: SecretKey::from_seed(&[7; 32]),
            comment: "ana@example.com".into(),
            checkint: 0x1234_5678,
        };
        let text = file.encode();
        let back = PrivateKeyFile::decode(&text).unwrap();
        assert_eq!(back.key.public(), file.key.public());
        assert_eq!(back.comment, file.comment);
        assert_eq!(back.encode(), text);
    }

    #[test]
    fn key_created_once_per_person_per_machine() {
        let home = temp_dir("once");
        let keys = PersonKeys::new(&home);
        let first = keys.ensure(&ana()).unwrap();
        let again = keys.ensure(&ana()).unwrap();
        assert_eq!(first, again);
        assert_eq!(keys.secret(&ana()).unwrap().public(), first);
        let stem = keys
            .secret_path(&ana())
            .file_name()
            .unwrap()
            .to_string_lossy()
            .to_string();
        assert!(
            stem.starts_with("ana@example.com-") && stem.len() == 32,
            "{stem}"
        );
        let other = keys.ensure(&Identity::parse("bo@example.com")).unwrap();
        assert_ne!(other, first);
        let _ = fs::remove_dir_all(home);
    }

    #[cfg(unix)]
    #[test]
    fn key_file_permissions_are_private() {
        use std::os::unix::fs::PermissionsExt;
        let home = temp_dir("perms");
        let keys = PersonKeys::new(&home);
        keys.ensure(&ana()).unwrap();
        let mode = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&keys.secret_path(&ana())), 0o600);
        assert_eq!(mode(keys.dir()), 0o700);
        // A secret key others can read is refused for signing.
        fs::set_permissions(keys.secret_path(&ana()), fs::Permissions::from_mode(0o644)).unwrap();
        let err = keys.secret(&ana()).unwrap_err().to_string();
        assert!(err.contains("readable by others"), "{err}");
        let _ = fs::remove_dir_all(home);
    }

    #[cfg(unix)]
    #[test]
    fn public_key_needs_no_readable_secret() {
        use std::os::unix::fs::PermissionsExt;
        let home = temp_dir("noread");
        let keys = PersonKeys::new(&home);
        let key = keys.ensure(&ana()).unwrap();
        fs::set_permissions(keys.secret_path(&ana()), fs::Permissions::from_mode(0o000)).unwrap();
        assert_eq!(keys.ensure(&ana()).unwrap(), key);
        let _ = fs::remove_dir_all(home);
    }

    #[test]
    fn concurrent_creators_agree_on_one_key() {
        let home = temp_dir("race");
        let keys = PersonKeys::new(&home);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let keys = keys.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    keys.ensure(&ana()).unwrap()
                })
            })
            .collect();
        let got: Vec<PublicKey> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        assert!(got.iter().all(|k| *k == got[0]), "{got:?}");
        assert_eq!(keys.secret(&ana()).unwrap().public(), got[0]);
        let names: Vec<_> = fs::read_dir(keys.dir())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(names.len(), 2, "no temporary files left: {names:?}");
        let _ = fs::remove_dir_all(home);
    }

    #[test]
    fn claim_files_parse_as_kdl_strictly() {
        let a = SecretKey::from_seed(&[1; 32]).public();
        let claim = KeyClaim {
            person: "ana@example.com".into(),
            machine: "lap\"top".into(),
        };
        assert_eq!(KeyClaim::parse(&claim.render(&a)), Some((a, claim)));
        let b64 = a.to_base64();
        // One-line KDL is KDL.
        assert!(KeyClaim::parse(&format!("key \"{b64}\" {{ person \"a@x\" }}")).is_some());
        for bad in [
            format!("key \"{b64}\" {{\n person \"a@x\"\n person \"b@x\"\n}}"),
            format!("key \"{b64}\" {{\n person \"a\\u{{1b}}[2J@x\"\n}}"),
            format!("key \"{b64}\" {{\n person \"a\\nb@x\"\n}}"),
            format!("key \"{b64}\" {{\n person \"a@x\"\n other 1\n}}"),
            format!("key \"{b64}\" {{\n person \"\"\n}}"),
            format!("key \"{b64}\" {{\n person \"{}\"\n}}", "x".repeat(300)),
            format!("key \"{b64}\" {{\n person \"a@x\"\n}}\nkey \"{b64}\""),
            "key \"AAAA\" { person \"a@x\" }".to_string(),
            "not kdl {".to_string(),
        ] {
            assert_eq!(KeyClaim::parse(&bad), None, "{bad}");
        }
    }

    #[test]
    fn machine_label_is_random_and_kept() {
        let home = temp_dir("machine");
        let label = machine_label(&home).unwrap();
        assert!(
            label.starts_with("machine-") && label.len() == 16,
            "{label}"
        );
        assert_eq!(machine_label(&home).unwrap(), label);
        let other = temp_dir("machine2");
        assert_ne!(machine_label(&other).unwrap(), label);
        let _ = fs::remove_dir_all(home);
        let _ = fs::remove_dir_all(other);
    }

    #[test]
    fn claim_paths_name_key_and_person() {
        let a = SecretKey::from_seed(&[1; 32]).public();
        let ana = KeyClaim::path(&a, "ana@example.com");
        assert_eq!(ana, KeyClaim::path(&a, " Ana@Example.com"));
        assert_ne!(ana, KeyClaim::path(&a, "mallory@example.com"));
        assert!(ana.starts_with(CLAIMS_DIR));
    }

    /// rn-zoy review finding 10: people whose slugs collide, or whose slug
    /// ends in `.pub`, never share or take each other's key files.
    #[test]
    fn colliding_slugs_never_share_key_files() {
        let home = temp_dir("slugs");
        let keys = PersonKeys::new(&home);
        let people = [
            ana(),
            Identity::parse("ana@example.com.pub"),
            Identity::parse("a b@example.com"),
            Identity::parse("a_b@example.com"),
        ];
        let got: Vec<PublicKey> = people.iter().map(|p| keys.ensure(p).unwrap()).collect();
        for (i, p) in people.iter().enumerate() {
            assert_eq!(keys.public(p).unwrap(), Some(got[i]));
            assert_eq!(keys.secret(p).unwrap().public(), got[i]);
            assert!(!keys.secret_path(p).to_string_lossy().ends_with(".pub"));
            for q in &people[..i] {
                assert_ne!(got[i], keys.public(q).unwrap().unwrap());
            }
        }
        let _ = fs::remove_dir_all(home);
    }

    /// rn-zoy review finding 11: a secret key that is a symbolic link is
    /// refused, wherever it points.
    #[cfg(unix)]
    #[test]
    fn a_symlinked_secret_key_is_refused() {
        let home = temp_dir("symlink");
        let keys = PersonKeys::new(&home);
        keys.ensure(&ana()).unwrap();
        let real = home.join("elsewhere");
        fs::rename(keys.secret_path(&ana()), &real).unwrap();
        std::os::unix::fs::symlink(&real, keys.secret_path(&ana())).unwrap();
        let err = keys.secret(&ana()).unwrap_err().to_string();
        assert!(err.contains("symbolic link"), "{err}");
        let _ = fs::remove_dir_all(home);
    }

    /// A key made under the old names (`<slug>`, `<slug>.pub`) is adopted,
    /// not replaced; one whose `.pub` names someone else is not.
    #[test]
    fn legacy_key_files_are_adopted() {
        let home = temp_dir("legacy");
        let keys = PersonKeys::new(&home);
        let key = keys.ensure(&ana()).unwrap();
        let slug = PersonKeys::slug(&ana());
        fs::rename(keys.secret_path(&ana()), keys.dir().join(&slug)).unwrap();
        fs::rename(
            keys.public_path(&ana()),
            keys.dir().join(format!("{slug}.pub")),
        )
        .unwrap();
        assert_eq!(keys.ensure(&ana()).unwrap(), key);
        assert_eq!(keys.secret(&ana()).unwrap().public(), key);
        // `bo`'s old `.pub` sitting at a name `bo` would adopt, but naming Ana.
        let bo = Identity::parse("ana@example.com");
        let other = temp_dir("legacy-other");
        let theirs = PersonKeys::new(&other);
        fs::create_dir_all(theirs.dir()).unwrap();
        fs::copy(
            keys.public_path(&ana()),
            theirs.dir().join(format!("{}.pub", PersonKeys::slug(&bo))),
        )
        .unwrap();
        fs::copy(
            keys.secret_path(&ana()),
            theirs.dir().join(PersonKeys::slug(&bo)),
        )
        .unwrap();
        assert_eq!(theirs.public(&bo).unwrap(), None);
        let _ = fs::remove_dir_all(home);
        let _ = fs::remove_dir_all(other);
    }
}
