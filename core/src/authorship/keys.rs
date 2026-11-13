//! A person's signing keys: one ed25519 key per person per machine, and the
//! store files that say which person a key belongs to.
//!
//! - The secret key lives at `$RUNES_HOME/keys/<person>` as an unencrypted
//!   OpenSSH private key (mode 0600, directory 0700), so `ssh` and
//!   `ssh-agent` can use it too. Its public half sits beside it in
//!   `<person>.pub`, and recording reads only that: it never opens the secret
//!   key file.
//! - Each store holds one file per key, `.runes/keys/<key, base32>.kdl`,
//!   naming the person and the machine. A person with several machines has
//!   several files; two machines adding theirs at once touch different
//!   files, so their changes never conflict. The file is a claim, not a
//!   proof: anyone who can record can write one.

use super::sshsig::{self, put_string, PublicKey, Reader, SecretKey, KEY_TYPE};
use crate::identity::Identity;
use crate::{Error, Result};
use std::collections::BTreeMap;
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

    pub fn secret_path(&self, person: &Identity) -> PathBuf {
        self.dir.join(Self::slug(person))
    }

    pub fn public_path(&self, person: &Identity) -> PathBuf {
        self.dir.join(format!("{}.pub", Self::slug(person)))
    }

    /// The person's public key, if this machine has one. Reads the `.pub`
    /// file only.
    pub fn public(&self, person: &Identity) -> Result<Option<PublicKey>> {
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
    /// read by anyone else, as `ssh` refuses it.
    pub fn secret(&self, person: &Identity) -> Result<SecretKey> {
        let path = self.secret_path(person);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&path)?.permissions().mode();
            if mode & 0o077 != 0 {
                return Err(Error::new(format!(
                    "{} is readable by others (mode {:o}); run `chmod 600` on it",
                    path.display(),
                    mode & 0o777
                )));
            }
        }
        let file = PrivateKeyFile::decode(&fs::read_to_string(&path)?)?;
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

impl KeyClaim {
    /// The claim file for `key`, relative to the store root.
    pub fn path(key: &PublicKey) -> PathBuf {
        Path::new(CLAIMS_DIR).join(format!("{}.kdl", key.to_base32()))
    }

    pub fn render(&self, key: &PublicKey) -> String {
        format!(
            "key \"{}\" {{\n    person {}\n    machine {}\n}}\n",
            key.to_base64(),
            kdl_string(&self.person),
            kdl_string(&self.machine)
        )
    }

    /// Parse a claim file. Returns the key it names and the claim.
    pub fn parse(text: &str) -> Option<(PublicKey, Self)> {
        let mut lines = text.lines().map(str::trim);
        let head = lines.next()?;
        let key = head.strip_prefix("key ")?.trim_end_matches('{').trim();
        let key = PublicKey::from_base64(&parse_kdl_string(key)?)?;
        let mut person = None;
        let mut machine = None;
        for line in lines {
            if let Some(v) = line.strip_prefix("person ") {
                person = parse_kdl_string(v.trim());
            } else if let Some(v) = line.strip_prefix("machine ") {
                machine = parse_kdl_string(v.trim());
            }
        }
        Some((
            key,
            Self {
                person: person?,
                machine: machine.unwrap_or_default(),
            },
        ))
    }
}

/// Every key claim in the store at `root`, by the key's base64 form (as
/// author entries carry it). Unreadable or malformed files are skipped, as
/// identity display is never worth failing a command over.
pub fn load_claims(root: &Path) -> BTreeMap<String, KeyClaim> {
    let mut out = BTreeMap::new();
    let Ok(entries) = fs::read_dir(root.join(CLAIMS_DIR)) else {
        return out;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().is_none_or(|e| e != "kdl") {
            continue;
        }
        let Some((key, claim)) = fs::read_to_string(&path)
            .ok()
            .and_then(|t| KeyClaim::parse(&t))
        else {
            continue;
        };
        // A file must sit under its own key's name, so one claim cannot
        // shadow another.
        if path.file_stem().map(|s| s.to_string_lossy().to_string()) == Some(key.to_base32()) {
            out.insert(key.to_base64(), claim);
        }
    }
    out
}

/// This machine's name, for key claims: the host name without `.local`.
pub fn machine_name() -> String {
    #[cfg(unix)]
    {
        let mut buf = [0u8; 256];
        // SAFETY: gethostname writes at most `len` bytes into `buf`.
        let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
        if rc == 0 {
            let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
            let name = String::from_utf8_lossy(&buf[..end]).to_string();
            let name = name.trim_end_matches(".local").to_string();
            if !name.is_empty() {
                return name;
            }
        }
    }
    "unknown".to_string()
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

fn parse_kdl_string(text: &str) -> Option<String> {
    let inner = text.strip_prefix('"')?.strip_suffix('"')?;
    let mut out = String::new();
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next()? {
                'n' => out.push('\n'),
                other => out.push(other),
            }
        } else {
            out.push(c);
        }
    }
    Some(out)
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
        assert_eq!(
            keys.secret_path(&ana()).file_name().unwrap(),
            "ana@example.com"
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
    fn claims_roundtrip_and_ignore_misnamed_files() {
        let root = temp_dir("claims");
        let a = SecretKey::from_seed(&[1; 32]).public();
        let b = SecretKey::from_seed(&[2; 32]).public();
        let claim = KeyClaim {
            person: "ana@example.com".into(),
            machine: "lap\"top".into(),
        };
        fs::create_dir_all(root.join(CLAIMS_DIR)).unwrap();
        fs::write(root.join(KeyClaim::path(&a)), claim.render(&a)).unwrap();
        // b's claim saved under a's name would shadow a: ignored.
        fs::write(root.join(CLAIMS_DIR).join("WRONG.kdl"), claim.render(&b)).unwrap();
        let claims = load_claims(&root);
        assert_eq!(claims.len(), 1);
        assert_eq!(claims.get(&a.to_base64()), Some(&claim));
        let _ = fs::remove_dir_all(root);
    }
}
