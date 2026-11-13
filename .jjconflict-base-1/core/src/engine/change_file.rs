//! Reading a change file that came from someone else (rn-zoy review finding
//! 1, rn-esd). pijul-core's readers trust the file's 56-byte header: they
//! slice and allocate by its offsets and lengths, so a 10-byte file panics
//! and a forged length aborts the process on allocation. Every change file a
//! peer sends goes through [`parse`]: the header is checked first, then the
//! sections are decompressed from the one buffer that was checked (no second
//! read of the file), the hashed section is hashed, and the contents hash is
//! compared.

use crate::{Error, Result};
use pc::change::{Change, Hashed, Hunk, Local, Offsets, VERSION};
use pc::Hash;
use pijul_core as pc;

/// The largest change file Runes accepts from a peer. A rune change is a few
/// KB; a bulk import of 500 runes about 1 MB.
pub const MAX_CHANGE_BYTES: usize = 32 << 20;

/// The largest decompressed section a change may claim.
pub const MAX_SECTION_BYTES: u64 = 64 << 20;

/// Why a change file is refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChangeFileError {
    /// The bytes cannot be a change file.
    Malformed(String),
    /// A well-formed change whose hashed or contents section does not match
    /// its hash.
    Tampered,
}

impl std::fmt::Display for ChangeFileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Malformed(why) => write!(f, "malformed change file: {why}"),
            Self::Tampered => f.write_str("the change does not match its hash"),
        }
    }
}

impl From<ChangeFileError> for Error {
    fn from(e: ChangeFileError) -> Self {
        Error::new(e.to_string())
    }
}

fn malformed(why: impl Into<String>) -> ChangeFileError {
    ChangeFileError::Malformed(why.into())
}

/// The header, checked: Runes' format version (pijul-core's `VERSION`; the
/// older unencoded format is refused), sections in order and inside the
/// file, the file exactly as long as the header says, and no section larger
/// than [`MAX_SECTION_BYTES`] once decompressed.
pub fn check_header(bytes: &[u8]) -> std::result::Result<Offsets, ChangeFileError> {
    if bytes.len() > MAX_CHANGE_BYTES {
        return Err(malformed("larger than allowed"));
    }
    let size = Change::OFFSETS_SIZE as usize;
    if bytes.len() < size {
        return Err(malformed("shorter than its header"));
    }
    let word = |i: usize| {
        let mut w = [0u8; 8];
        w.copy_from_slice(&bytes[i * 8..i * 8 + 8]);
        u64::from_le_bytes(w)
    };
    let o = Offsets {
        version: word(0),
        hashed_len: word(1),
        unhashed_off: word(2),
        unhashed_len: word(3),
        contents_off: word(4),
        contents_len: word(5),
        total: word(6),
    };
    if o.version != VERSION {
        return Err(malformed(format!("format version {}", o.version)));
    }
    let size = size as u64;
    if !(size < o.unhashed_off && o.unhashed_off <= o.contents_off && o.contents_off <= o.total) {
        return Err(malformed("section offsets out of order"));
    }
    if o.total != bytes.len() as u64 {
        return Err(malformed("length does not match its header"));
    }
    if o.unhashed_off == o.contents_off && o.unhashed_len != 0 {
        return Err(malformed("unhashed length without an unhashed section"));
    }
    if [o.hashed_len, o.unhashed_len, o.contents_len]
        .iter()
        .any(|n| *n > MAX_SECTION_BYTES)
    {
        return Err(malformed("a section is too large"));
    }
    Ok(o)
}

/// Decompress one zstd-seekable section that must give exactly `len` bytes.
fn section(raw: &[u8], len: u64, what: &str) -> std::result::Result<Vec<u8>, ChangeFileError> {
    let mut out = vec![0u8; len as usize];
    if len == 0 {
        return Ok(out);
    }
    let mut s = zstd_seekable::Seekable::init_buf(raw)
        .map_err(|e| malformed(format!("{what} section: {e}")))?;
    let mut done = 0;
    while done < out.len() {
        let n = s
            .decompress(&mut out[done..], done as u64)
            .map_err(|e| malformed(format!("{what} section: {e}")))?;
        if n == 0 {
            return Err(malformed(format!("{what} section is short")));
        }
        done += n;
    }
    Ok(out)
}

fn parse_inner(
    bytes: &[u8],
    hash: &Hash,
    skip_unhashed: bool,
) -> std::result::Result<Change, ChangeFileError> {
    let o = check_header(bytes)?;
    let size = Change::OFFSETS_SIZE as usize;
    let (uoff, coff) = (o.unhashed_off as usize, o.contents_off as usize);
    let hashed_raw = section(&bytes[size..uoff], o.hashed_len, "hashed")?;
    let mut hasher = pc::pristine::Hasher::default();
    hasher.update(&hashed_raw);
    if &hasher.finish() != hash {
        return Err(ChangeFileError::Tampered);
    }
    let hashed: Hashed<Hunk<Option<Hash>, Local>, pc::change::Author> =
        bincode::deserialize(&hashed_raw).map_err(|e| malformed(format!("hashed section: {e}")))?;
    if hashed.version != VERSION {
        return Err(malformed("hashed section has another version"));
    }
    // Pijul writes an (empty) unhashed section even when there is none.
    let unhashed = if skip_unhashed || uoff == coff || o.unhashed_len == 0 {
        None
    } else {
        let raw = section(&bytes[uoff..coff], o.unhashed_len, "unhashed")?;
        // pijul-core drops unparsable unhashed JSON silently; refuse it.
        Some(
            serde_json::from_slice(&raw)
                .map_err(|e| malformed(format!("unhashed section: {e}")))?,
        )
    };
    let contents = if coff == bytes.len() {
        if o.contents_len != 0 {
            return Err(malformed("contents length without a contents section"));
        }
        Vec::new()
    } else {
        section(&bytes[coff..], o.contents_len, "contents")?
    };
    let mut hasher = pc::pristine::Hasher::default();
    hasher.update(&contents);
    if hasher.finish() != hashed.contents_hash {
        return Err(ChangeFileError::Tampered);
    }
    Ok(Change {
        offsets: o,
        hashed,
        unhashed,
        contents,
    })
}

/// Parse the change file `bytes`, which must hold the change `hash`. The
/// only reader Runes uses on change files it did not write itself.
pub fn parse(bytes: &[u8], hash: &Hash) -> std::result::Result<Change, ChangeFileError> {
    // The header checks rule out every panic seen in pijul-core's readers;
    // a panic still left in a decoder must not take the process down.
    std::panic::catch_unwind(|| parse_inner(bytes, hash, false))
        .unwrap_or_else(|_| Err(malformed("the decoder failed")))
}

/// [`parse`] without the unhashed section (the signature), which is outside
/// the hash: whether the change itself is sound when its signature is not
/// (e2e finding H4).
pub fn parse_hashed(bytes: &[u8], hash: &Hash) -> std::result::Result<Change, ChangeFileError> {
    std::panic::catch_unwind(|| parse_inner(bytes, hash, true))
        .unwrap_or_else(|_| Err(malformed("the decoder failed")))
}

/// Read the change file at `path` once, with a size cap, and [`parse`] it.
pub fn read(
    path: &std::path::Path,
    hash: &Hash,
) -> Result<std::result::Result<Change, ChangeFileError>> {
    use std::io::Read;
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(MAX_CHANGE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    Ok(parse(&bytes, hash))
}
