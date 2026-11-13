//! Ed25519 keys and OpenSSH signatures (SSHSIG), written from OpenSSH's
//! `PROTOCOL.sshsig` and `PROTOCOL.key`, in the form Pijul stores them: an
//! armored SSHSIG over the change hash bytes, namespace `pijul`, hash
//! `sha256`. `core/tests/data/pijul-sig-vectors/` holds a change Pijul
//! signed; the tests check this code against it byte for byte.

use crate::{Error, Result};
use data_encoding::{BASE32_NOPAD, BASE64};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use sha2::{Digest, Sha256};

/// The namespace Pijul signs change hashes in.
pub const NAMESPACE: &str = "pijul";
/// The hash Pijul's signatures use.
pub const HASH_ALGORITHM: &str = "sha256";
const MAGIC: &[u8] = b"SSHSIG";
const VERSION: u32 = 1;
pub(crate) const KEY_TYPE: &str = "ssh-ed25519";
const SIG_BEGIN: &str = "-----BEGIN SSH SIGNATURE-----";
const SIG_END: &str = "-----END SSH SIGNATURE-----";
/// Line width of an armored signature as Pijul writes it (ssh-keygen uses
/// 70; both are accepted when reading).
const SIG_WIDTH: usize = 76;

/// An ed25519 public key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PublicKey([u8; 32]);

impl PublicKey {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// The SSH wire form: `string "ssh-ed25519", string key`.
    pub fn wire(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(51);
        put_string(&mut out, KEY_TYPE.as_bytes());
        put_string(&mut out, &self.0);
        out
    }

    fn from_wire(wire: &[u8]) -> Option<Self> {
        let mut r = Reader::new(wire);
        if r.string().ok()? != KEY_TYPE.as_bytes() {
            return None;
        }
        let key: [u8; 32] = r.string().ok()?.try_into().ok()?;
        r.is_empty().then_some(Self(key))
    }

    /// Base64 of the wire form: what Pijul writes in an author's `key`
    /// field and in `.pub` files after `ssh-ed25519 `.
    pub fn to_base64(&self) -> String {
        BASE64.encode(&self.wire())
    }

    pub fn from_base64(text: &str) -> Option<Self> {
        Self::from_wire(&BASE64.decode(text.trim().as_bytes()).ok()?)
    }

    /// Base32 of the raw key: a file name that survives case-insensitive
    /// file systems.
    pub fn to_base32(&self) -> String {
        BASE32_NOPAD.encode(&self.0)
    }

    /// An OpenSSH public key line, `ssh-ed25519 <base64> <comment>`.
    pub fn to_openssh(&self, comment: &str) -> String {
        format!("{KEY_TYPE} {} {comment}", self.to_base64())
            .trim_end()
            .to_string()
    }

    /// Parse an OpenSSH public key line.
    pub fn from_openssh(line: &str) -> Option<Self> {
        let mut parts = line.split_whitespace();
        if parts.next()? != KEY_TYPE {
            return None;
        }
        Self::from_base64(parts.next()?)
    }
}

/// An ed25519 secret key.
#[derive(Clone)]
pub struct SecretKey(SigningKey);

impl std::fmt::Debug for SecretKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SecretKey({})", self.public().to_base64())
    }
}

impl SecretKey {
    pub fn from_seed(seed: &[u8; 32]) -> Self {
        Self(SigningKey::from_bytes(seed))
    }

    /// A fresh key from the system's random source.
    pub fn generate() -> Result<Self> {
        Ok(Self::from_seed(&random()?))
    }

    pub fn seed(&self) -> [u8; 32] {
        self.0.to_bytes()
    }

    pub fn public(&self) -> PublicKey {
        PublicKey(self.0.verifying_key().to_bytes())
    }
}

/// `N` bytes from the system's random source.
pub(crate) fn random<const N: usize>() -> Result<[u8; N]> {
    let mut out = [0u8; N];
    crate::engine::os_random(&mut out)?;
    Ok(out)
}

/// Why a signature does not verify.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SigError {
    /// Not an armored SSHSIG this code understands.
    Malformed(String),
    /// Signed for another purpose than the one asked for.
    WrongNamespace(String),
    /// The signature does not match the message and key.
    BadSignature,
}

impl std::fmt::Display for SigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Malformed(why) => write!(f, "malformed signature: {why}"),
            Self::WrongNamespace(ns) => write!(f, "signature namespace is '{ns}'"),
            Self::BadSignature => f.write_str("signature does not match"),
        }
    }
}

/// The bytes an SSHSIG signs: the magic, namespace, reserved field, hash
/// algorithm and the hash of the message.
fn signed_data(namespace: &str, hash_algorithm: &str, message: &[u8]) -> Result<Vec<u8>> {
    let digest = match hash_algorithm {
        "sha256" => Sha256::digest(message).to_vec(),
        other => {
            return Err(Error::new(format!(
                "unsupported signature hash algorithm '{other}'"
            )))
        }
    };
    let mut out = MAGIC.to_vec();
    put_string(&mut out, namespace.as_bytes());
    put_string(&mut out, b"");
    put_string(&mut out, hash_algorithm.as_bytes());
    put_string(&mut out, &digest);
    Ok(out)
}

/// Sign `message` in `namespace`, returned as an armored SSHSIG exactly as
/// Pijul writes it. Ed25519 is deterministic, so the same key and message
/// always give the same bytes.
pub fn sign(key: &SecretKey, namespace: &str, message: &[u8]) -> String {
    let data = signed_data(namespace, HASH_ALGORITHM, message).expect("sha256 is supported");
    let signature = key.0.sign(&data).to_bytes();
    let mut sig_wire = Vec::with_capacity(83);
    put_string(&mut sig_wire, KEY_TYPE.as_bytes());
    put_string(&mut sig_wire, &signature);

    let mut blob = MAGIC.to_vec();
    blob.extend_from_slice(&VERSION.to_be_bytes());
    put_string(&mut blob, &key.public().wire());
    put_string(&mut blob, namespace.as_bytes());
    put_string(&mut blob, b"");
    put_string(&mut blob, HASH_ALGORITHM.as_bytes());
    put_string(&mut blob, &sig_wire);
    armor(SIG_BEGIN, SIG_END, &blob, SIG_WIDTH)
}

/// Check an armored SSHSIG over `message` in `namespace`. Returns the key
/// that made it; whether that key may sign is the caller's question.
pub fn verify(
    armored: &str,
    namespace: &str,
    message: &[u8],
) -> std::result::Result<PublicKey, SigError> {
    let malformed = |why: &str| SigError::Malformed(why.to_string());
    let blob = dearmor(armored, SIG_BEGIN, SIG_END).ok_or_else(|| malformed("armor"))?;
    let mut r = Reader::new(&blob);
    if r.take(MAGIC.len()).ok() != Some(MAGIC) {
        return Err(malformed("magic"));
    }
    if r.u32().ok() != Some(VERSION) {
        return Err(malformed("version"));
    }
    let key = r
        .string()
        .ok()
        .and_then(PublicKey::from_wire)
        .ok_or_else(|| malformed("not an ed25519 key"))?;
    let ns = r.string().map_err(|_| malformed("namespace"))?;
    // One change and key must have one valid signature: the reserved field
    // empty, sha256 only (Pijul's choice), nothing after the signature.
    if r.string() != Ok(&b""[..]) {
        return Err(malformed("reserved field"));
    }
    let hash_algorithm = r.string().map_err(|_| malformed("hash algorithm"))?;
    let sig_wire = r.string().map_err(|_| malformed("signature"))?;
    if !r.is_empty() {
        return Err(malformed("trailing bytes"));
    }
    let ns = String::from_utf8_lossy(ns).to_string();
    if ns != namespace {
        return Err(SigError::WrongNamespace(ns));
    }
    if hash_algorithm != HASH_ALGORITHM.as_bytes() {
        return Err(malformed("hash algorithm"));
    }
    let mut s = Reader::new(sig_wire);
    if s.string().ok() != Some(KEY_TYPE.as_bytes()) {
        return Err(malformed("signature type"));
    }
    let sig: [u8; 64] = s
        .string()
        .ok()
        .and_then(|b| b.try_into().ok())
        .ok_or_else(|| malformed("signature length"))?;
    if !s.is_empty() {
        return Err(malformed("bytes after the signature"));
    }
    let data = signed_data(&ns, HASH_ALGORITHM, message).map_err(|e| malformed(&e.to_string()))?;
    let verifying = VerifyingKey::from_bytes(key.as_bytes()).map_err(|_| malformed("key"))?;
    verifying
        .verify_strict(&data, &Signature::from_bytes(&sig))
        .map_err(|_| SigError::BadSignature)?;
    Ok(key)
}

pub(crate) fn armor(begin: &str, end: &str, blob: &[u8], width: usize) -> String {
    let b64 = BASE64.encode(blob);
    let mut out =
        String::with_capacity(b64.len() + b64.len() / width + begin.len() + end.len() + 4);
    out.push_str(begin);
    out.push('\n');
    for chunk in b64.as_bytes().chunks(width) {
        out.push_str(std::str::from_utf8(chunk).expect("base64 is ascii"));
        out.push('\n');
    }
    out.push_str(end);
    out.push('\n');
    out
}

pub(crate) fn dearmor(text: &str, begin: &str, end: &str) -> Option<Vec<u8>> {
    let text = text.trim();
    let body = text.strip_prefix(begin)?.strip_suffix(end)?;
    let b64: String = body.split_whitespace().collect();
    BASE64.decode(b64.as_bytes()).ok()
}

pub(crate) fn put_string(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(bytes);
}

/// Reads SSH wire fields.
pub(crate) struct Reader<'a> {
    buf: &'a [u8],
}

impl<'a> Reader<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    pub(crate) fn take(&mut self, n: usize) -> std::result::Result<&'a [u8], ()> {
        if self.buf.len() < n {
            return Err(());
        }
        let (head, tail) = self.buf.split_at(n);
        self.buf = tail;
        Ok(head)
    }

    pub(crate) fn u32(&mut self) -> std::result::Result<u32, ()> {
        let bytes: [u8; 4] = self.take(4)?.try_into().map_err(|_| ())?;
        Ok(u32::from_be_bytes(bytes))
    }

    pub(crate) fn string(&mut self) -> std::result::Result<&'a [u8], ()> {
        let n = self.u32()? as usize;
        self.take(n)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(n: u8) -> SecretKey {
        SecretKey::from_seed(&[n; 32])
    }

    #[test]
    fn sign_then_verify_returns_the_signer() {
        let k = key(1);
        let pem = sign(&k, NAMESPACE, b"message");
        assert_eq!(verify(&pem, NAMESPACE, b"message"), Ok(k.public()));
    }

    #[test]
    fn verify_rejects_another_message() {
        let pem = sign(&key(1), NAMESPACE, b"message");
        assert_eq!(
            verify(&pem, NAMESPACE, b"other"),
            Err(SigError::BadSignature)
        );
    }

    #[test]
    fn verify_rejects_wrong_namespace() {
        let pem = sign(&key(1), "git", b"message");
        assert_eq!(
            verify(&pem, NAMESPACE, b"message"),
            Err(SigError::WrongNamespace("git".into()))
        );
    }

    #[test]
    fn verify_rejects_garbage() {
        let garbage = format!("{SIG_BEGIN}\nAAAA\n{SIG_END}\n");
        assert!(matches!(
            verify(&garbage, NAMESPACE, b"m"),
            Err(SigError::Malformed(_))
        ));
        assert!(matches!(
            verify("not armored", NAMESPACE, b"m"),
            Err(SigError::Malformed(_))
        ));
    }

    #[test]
    fn verify_accepts_any_line_width() {
        let k = key(2);
        let pem = sign(&k, NAMESPACE, b"m");
        let blob = dearmor(&pem, SIG_BEGIN, SIG_END).unwrap();
        let narrow = armor(SIG_BEGIN, SIG_END, &blob, 70);
        assert_ne!(narrow, pem);
        assert_eq!(verify(&narrow, NAMESPACE, b"m"), Ok(k.public()));
    }

    /// An SSHSIG by `k` over `message` with the given fields, signed
    /// properly over what it says, so only the field under test is odd.
    fn custom(k: &SecretKey, reserved: &[u8], hash: &str, sig_trailer: &[u8]) -> String {
        let digest = match hash {
            "sha512" => sha2::Sha512::digest(b"m").to_vec(),
            _ => Sha256::digest(b"m").to_vec(),
        };
        let mut data = MAGIC.to_vec();
        put_string(&mut data, NAMESPACE.as_bytes());
        put_string(&mut data, reserved);
        put_string(&mut data, hash.as_bytes());
        put_string(&mut data, &digest);
        let mut sig_wire = Vec::new();
        put_string(&mut sig_wire, KEY_TYPE.as_bytes());
        put_string(&mut sig_wire, &k.0.sign(&data).to_bytes());
        sig_wire.extend_from_slice(sig_trailer);
        let mut blob = MAGIC.to_vec();
        blob.extend_from_slice(&VERSION.to_be_bytes());
        put_string(&mut blob, &k.public().wire());
        put_string(&mut blob, NAMESPACE.as_bytes());
        put_string(&mut blob, reserved);
        put_string(&mut blob, hash.as_bytes());
        put_string(&mut blob, &sig_wire);
        armor(SIG_BEGIN, SIG_END, &blob, SIG_WIDTH)
    }

    /// One change and key have exactly one valid signature form: no bytes
    /// after the signature, an empty reserved field, sha256 only.
    #[test]
    fn verify_is_strict_about_form() {
        let k = key(4);
        assert_eq!(
            verify(&custom(&k, b"", "sha256", b""), NAMESPACE, b"m"),
            Ok(k.public())
        );
        for (name, pem) in [
            ("trailing", custom(&k, b"", "sha256", &[0; 13])),
            ("reserved", custom(&k, b"\0", "sha256", b"")),
            ("sha512", custom(&k, b"", "sha512", b"")),
        ] {
            assert!(
                matches!(verify(&pem, NAMESPACE, b"m"), Err(SigError::Malformed(_))),
                "{name}"
            );
        }
    }

    /// Bounded mutation test (fixed seed) of the decoded blob: no panic, and
    /// nothing verifies except the original bytes.
    #[test]
    fn mutated_signatures_never_verify() {
        let k = key(5);
        let pem = sign(&k, NAMESPACE, b"m");
        let blob = dearmor(&pem, SIG_BEGIN, SIG_END).unwrap();
        let mut seed: u64 = 0x0dd5_eed0_0000_0001;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for _ in 0..20_000 {
            let mut b = blob.clone();
            match next() % 3 {
                0 => {
                    let i = (next() as usize) % b.len();
                    b[i] ^= 1 << (next() % 8);
                }
                1 => b.truncate((next() as usize) % b.len()),
                _ => {
                    let i = (next() as usize) % b.len();
                    b.insert(i, next() as u8);
                }
            }
            let text = armor(SIG_BEGIN, SIG_END, &b, SIG_WIDTH);
            if b != blob {
                assert!(verify(&text, NAMESPACE, b"m").is_err(), "{text}");
            }
        }
    }

    #[test]
    fn public_key_text_forms_roundtrip() {
        let public = key(3).public();
        assert_eq!(PublicKey::from_base64(&public.to_base64()), Some(public));
        assert_eq!(
            PublicKey::from_openssh(&public.to_openssh("ana@laptop")),
            Some(public)
        );
        assert_eq!(public.to_base32().len(), 52);
        assert!(public.to_base64().starts_with("AAAAC3NzaC1lZDI1NTE5AAAAI"));
    }
}
