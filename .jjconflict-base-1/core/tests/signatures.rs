//! Runes' signing and verification against Pijul's format, using the fixed
//! vectors in `data/pijul-sig-vectors/` (see its README).

use runes_core::authorship::keys::PrivateKeyFile;
use runes_core::authorship::sshsig::{self, PublicKey, NAMESPACE};
use runes_core::engine::{
    change_file_authors, verify_change_file, ChangeHash, Invalid, KnownKeys, Verdict,
};
use std::fs;
use std::path::PathBuf;

const HASH: &str = "KK235DCOG3KX6IU5C7ZZJBBCE5OZK6LVTYF5SFIUFADCTZ46QF6QC";
/// `Hash::to_bytes()` of `HASH`: the algorithm byte (1, BLAKE3), then the hash.
const HASH_BYTES: &str = "0152b5be8c4e36d57f229d17f3948422275d9579759e0bd91514280629e79e817d";

fn data(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data/pijul-sig-vectors")
        .join(name)
}

fn read(name: &str) -> String {
    fs::read_to_string(data(name)).unwrap()
}

fn hash() -> ChangeHash {
    ChangeHash::parse(HASH).unwrap()
}

fn message() -> Vec<u8> {
    (0..HASH_BYTES.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&HASH_BYTES[i..i + 2], 16).unwrap())
        .collect()
}

fn vector_key() -> PrivateKeyFile {
    PrivateKeyFile::decode(&read("key")).unwrap()
}

fn public() -> PublicKey {
    PublicKey::from_openssh(&read("key.pub")).unwrap()
}

#[test]
fn verify_accepts_pijul_vector() {
    let known: KnownKeys = [(public().to_base64(), "vec@example.invalid".to_string())].into();
    let verdict = verify_change_file(&data(&format!("{HASH}.change")), hash(), &known).unwrap();
    assert_eq!(
        verdict,
        Verdict::Signed {
            key: public().to_base64(),
            person: "vec@example.invalid".into()
        }
    );
    // The bare SSHSIG check, on both wrappings of the same blob.
    for file in ["pijul-signature.pem", "ssh-keygen-signature.pem"] {
        assert_eq!(
            sshsig::verify(&read(file), NAMESPACE, &message()),
            Ok(public()),
            "{file}"
        );
    }
}

#[test]
fn sign_matches_pijul_vector() {
    let signed = sshsig::sign(&vector_key().key, NAMESPACE, &message());
    assert_eq!(signed, read("pijul-signature.pem"));
}

#[test]
fn author_key_encoding_matches_pijul_vector() {
    let key = vector_key().key.public();
    assert_eq!(key, public());
    // Pijul's identity file and the change's author entry carry the same text.
    let identity = read("pijul-identity.toml");
    assert!(
        identity.contains(&format!("key = \"{}\"", key.to_base64())),
        "{identity}"
    );
    let authors = change_file_authors(&data(&format!("{HASH}.change")), hash()).unwrap();
    assert_eq!(authors.len(), 1);
    assert_eq!(authors[0].key, key.to_base64());
    assert!(authors[0].email.is_empty() && authors[0].extra.is_empty());
}

#[test]
fn private_key_file_matches_ssh_keygen() {
    // Re-encoding ssh-keygen's file (same check value and comment) gives
    // its exact bytes: Runes writes keys `ssh` can use.
    let file = vector_key();
    assert_eq!(file.comment, "vector");
    assert_eq!(file.encode(), read("key"));
}

#[test]
fn hash_bytes_are_what_pijul_signs() {
    assert_eq!(message().len(), 33);
    assert_eq!(message()[0], 1);
    assert_eq!(hash().to_bytes(), message());
}

/// A copy of the vector change file with header word `index` (0-based,
/// little-endian u64s) set to `value`, or truncated to `len` bytes.
fn crafted(edit: impl FnOnce(&mut Vec<u8>)) -> PathBuf {
    let mut bytes = fs::read(data(&format!("{HASH}.change"))).unwrap();
    edit(&mut bytes);
    let dir = std::env::temp_dir().join(format!("runes-crafted-{}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!(
        "{:x}.change",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::write(&path, bytes).unwrap();
    path
}

fn set_word(bytes: &mut [u8], index: usize, value: u64) {
    bytes[index * 8..index * 8 + 8].copy_from_slice(&value.to_le_bytes());
}

/// Header fields that made pijul-core panic or abort the process on
/// allocation (review rn-zoy finding 1) are refused as malformed.
#[test]
fn crafted_change_headers_are_refused() {
    let known = KnownKeys::new();
    // (header word, value): 1 hashed_len, 2 unhashed_off, 3 unhashed_len,
    // 4 contents_off, 5 contents_len, 6 total.
    let cases: Vec<(&str, PathBuf)> = vec![
        ("ten bytes", crafted(|b| b.truncate(10))),
        ("unhashed_off huge", crafted(|b| set_word(b, 2, 1 << 40))),
        ("unhashed_off inside header", crafted(|b| set_word(b, 2, 8))),
        ("contents_off huge", crafted(|b| set_word(b, 4, 1 << 40))),
        ("total below contents_off", crafted(|b| set_word(b, 6, 60))),
        ("hashed_len huge", crafted(|b| set_word(b, 1, 1 << 46))),
        ("contents_len huge", crafted(|b| set_word(b, 5, 1 << 46))),
        ("unhashed_len huge", crafted(|b| set_word(b, 3, 1 << 46))),
        ("version", crafted(|b| set_word(b, 0, 99))),
        ("truncated body", crafted(|b| b.truncate(b.len() - 20))),
    ];
    for (name, path) in cases {
        let got = verify_change_file(&path, hash(), &known);
        assert!(
            matches!(got, Ok(Verdict::Invalid(Invalid::Malformed(_)))),
            "{name}: {got:?}"
        );
        assert!(change_file_authors(&path, hash()).is_err(), "{name}");
        let _ = fs::remove_file(path);
    }
}

/// Bounded mutation test (fixed seed): no mutated change file panics or
/// aborts the verifier, and none verifies with other hashed content.
#[test]
fn mutated_change_files_never_panic() {
    let original = fs::read(data(&format!("{HASH}.change"))).unwrap();
    let known: KnownKeys = [(public().to_base64(), "vec@example.invalid".to_string())].into();
    let dir = std::env::temp_dir().join(format!("runes-mutate-{}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("m.change");
    let mut seed: u64 = 0x5eed_1234_abcd_0001;
    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for _ in 0..3000 {
        let mut bytes = original.clone();
        match next() % 4 {
            0 => {
                let len = (next() as usize) % bytes.len();
                bytes.truncate(len);
            }
            1 => {
                // Any byte, header included.
                let i = (next() as usize) % bytes.len();
                bytes[i] = next() as u8;
            }
            2 => {
                for _ in 0..1 + next() % 4 {
                    let i = (next() as usize) % bytes.len();
                    bytes[i] ^= 1 << (next() % 8);
                }
            }
            _ => {
                let word = (next() as usize) % 7;
                set_word(&mut bytes, word, next() >> (next() % 64));
            }
        }
        fs::write(&path, &bytes).unwrap();
        let got = std::panic::catch_unwind(|| verify_change_file(&path, hash(), &known));
        let got = got.expect("the verifier panicked");
        if let Ok(Verdict::Signed { .. }) = got {
            // Only byte changes outside the hashed content can keep a valid
            // signature; the authors read back must be the original ones.
            let authors = change_file_authors(&path, hash()).unwrap();
            assert_eq!(authors[0].key, public().to_base64());
        }
    }
    let _ = fs::remove_dir_all(dir);
}

/// Runes' own changes (store root, project and bucket directories) carry
/// exactly `{name = "runes"}` and no signature, so every replica builds the
/// same bytes (rn-a2j).
#[test]
fn runes_bookkeeping_author_is_constant() {
    use runes_core::engine::{Author, Engine, StoreId, RUNES_AUTHOR};
    let root = std::env::temp_dir().join(format!("runes-bookkeeping-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let engine = Engine::init_with_id(&root, &StoreId::new([7; 32], 2026)).unwrap();
    let lock = engine.lock_write().unwrap();
    engine
        .ensure_dir(
            &lock,
            std::path::Path::new("proj"),
            "runes: project proj",
            1_767_225_600,
        )
        .unwrap();
    engine
        .ensure_dir(
            &lock,
            std::path::Path::new("proj/20260101"),
            "runes: bucket proj/20260101",
            1_767_225_600,
        )
        .unwrap();
    drop(lock);
    let mut changes = Vec::new();
    for dir in fs::read_dir(root.join(".pijul/changes")).unwrap() {
        let dir = dir.unwrap();
        for file in fs::read_dir(dir.path()).unwrap() {
            let file = file.unwrap();
            let name = file.file_name().to_string_lossy().to_string();
            let Some(stem) = name.strip_suffix(".change") else {
                continue;
            };
            let hash = format!("{}{stem}", dir.file_name().to_string_lossy());
            changes.push((file.path(), ChangeHash::parse(&hash).unwrap()));
        }
    }
    assert_eq!(changes.len(), 3, "root, project and bucket changes");
    for (path, hash) in &changes {
        let authors = change_file_authors(path, *hash).unwrap();
        assert_eq!(authors, vec![Author::runes()]);
        assert_eq!(authors[0].name, RUNES_AUTHOR);
        assert!(authors[0].email.is_empty() && authors[0].key.is_empty());
        assert_eq!(
            verify_change_file(path, *hash, &KnownKeys::new()).unwrap(),
            Verdict::Bookkeeping
        );
    }
    let _ = fs::remove_dir_all(&root);
}

/// Review rn-zoy finding 4: a change that merely claims to be Runes'
/// bookkeeping (author `runes`, a `runes: ` message) but is not the exact
/// change Runes builds is shown in the log and is invalid.
#[test]
fn forged_bookkeeping_is_shown_and_invalid() {
    use runes_core::engine::{Author, ChangeMeta, Engine, StoreId};
    let root = std::env::temp_dir().join(format!("runes-forged-bk-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let engine = Engine::init_with_id(&root, &StoreId::new([7; 32], 2026)).unwrap();
    let lock = engine.lock_write().unwrap();
    let genuine = engine
        .ensure_dir(
            &lock,
            std::path::Path::new("proj"),
            "runes: project proj",
            1_767_225_600,
        )
        .unwrap();
    fs::write(root.join("d.md"), "hidden?\n").unwrap();
    let forged = engine
        .record(
            &lock,
            &[PathBuf::from("d.md")],
            &ChangeMeta::new("runes: directory x", Author::runes()),
        )
        .unwrap()
        .unwrap();
    drop(lock);
    assert!(engine.is_bookkeeping(genuine).unwrap());
    assert!(!engine.is_bookkeeping(forged).unwrap());
    let log: Vec<ChangeHash> = engine
        .log(100, false)
        .unwrap()
        .into_iter()
        .map(|c| c.hash)
        .collect();
    assert_eq!(log, vec![forged], "only the forged change is listed");
    assert_eq!(
        engine.verify(forged, &KnownKeys::new()).unwrap(),
        Verdict::Invalid(Invalid::NotBookkeeping)
    );
    let _ = fs::remove_dir_all(&root);
}
