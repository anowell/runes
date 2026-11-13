//! Runes-built resolution changes: their fixed header and byte format.

use crate::engine::raw::runes_header;
use crate::{Error, Result};
use pc::change::{Change, Hashed, Hunk, Local, Offsets};
use pc::Hash;
use pijul_core as pc;

use super::graph::b32;
use super::PROTOCOL_VERSION;

/// A change built by hand, with its hash.
pub(crate) struct Built {
    pub change: Change,
    pub hash: Hash,
}

pub(crate) enum Outcome {
    /// Nothing to resolve.
    Nothing,
    /// A resolution, and for fields the block it must produce.
    Built(Box<Built>, Option<String>),
    /// Cannot be resolved by the protocol; the reason.
    Escalate(String),
}

thread_local! {
    /// Test hook: the version this thread's resolutions claim.
    pub(crate) static CLAIMED: std::cell::Cell<u32> = const { std::cell::Cell::new(PROTOCOL_VERSION) };
}

/// `runes: resolve <kind> v<version>`.
pub(crate) fn message(kind: &str) -> String {
    format!("runes: resolve {kind} v{}", CLAIMED.with(|c| c.get()))
}

/// The kind and protocol version a resolution's message names.
pub(crate) fn parse_message(message: &str) -> Option<(String, u32)> {
    let rest = message.strip_prefix("runes: resolve ")?;
    let (kind, version) = rest.split_once(' ')?;
    let version = version.strip_prefix('v')?.parse().ok()?;
    Some((kind.to_string(), version))
}

/// Build a resolution change. Never through `make_change` or record:
/// dependencies and `extra_known` are sorted by base32 hash (pijul-core
/// lists them in local apply order, so two replicas would differ),
/// `metadata` stays empty and `unhashed` absent, so the hash is a function
/// of the arguments alone.
pub(crate) fn resolution(
    kind: &str,
    timestamp: jiff::Timestamp,
    mut dependencies: Vec<Hash>,
    mut extra_known: Vec<Hash>,
    changes: Vec<Hunk<Option<Hash>, Local>>,
    contents: Vec<u8>,
) -> Result<Built> {
    dependencies.sort_by_key(b32);
    dependencies.dedup();
    extra_known.sort_by_key(b32);
    extra_known.dedup();
    let mut hasher = pc::pristine::Hasher::default();
    hasher.update(&contents);
    let change = Change {
        offsets: Offsets::default(),
        hashed: Hashed {
            version: pc::change::VERSION,
            header: runes_header(&message(kind), timestamp),
            dependencies,
            extra_known,
            metadata: Vec::new(),
            changes,
            contents_hash: hasher.finish(),
        },
        unhashed: None,
        contents,
    };
    let hash = change
        .hash()
        .map_err(|e| Error::new(format!("hash a resolution: {e:?}")))?;
    Ok(Built { change, hash })
}

impl Outcome {
    pub fn built(b: Built, want: Option<String>) -> Self {
        Outcome::Built(Box::new(b), want)
    }
}
