//! What an exchange server accepts (rn-esd): the policy point an embedder
//! (a hub) plugs into [`super::Server`], and what it is told about each
//! change of a push.
//!
//! A `put` is received in this order:
//! 1. each change file is parsed with Runes' checked reader and the change
//!    itself checked (header bounds, both hashes, hunk count, safe paths and
//!    names, vertices inside its contents), with the push's byte bounds
//!    enforced as the frames arrive;
//! 2. the policy is called once with the whole batch, judged as below;
//! 3. only if it accepts are the change files saved and the batch applied
//!    whole, under the store's write lock. The apply leaves out an amended
//!    change and what depends on it (the amend rule, reported to the policy
//!    as [`ReceivedChange::amended`]) and refuses the whole batch if it
//!    would create or move a file to a path a rune store may not hold (the
//!    path allow-rule, which needs the batch applied to know the paths).
//!
//! A refusal at step 2 writes nothing: no change file, no signature added
//! to a held change, no index or working-copy change. A refusal at step 3
//! removes the files step 3 saved. Either way the peer gets one error and
//! the session ends.

use crate::authorship::trust::KeyRegistry;
use crate::engine::{Author, ChangeHash, Engine, KnownKeys, SignatureState, StoreId, Verdict};
use pijul_core::change::Change;
use std::sync::Arc;

/// One change of a received batch, judged before any of the batch is saved.
#[derive(Clone)]
pub struct ReceivedChange {
    pub hash: ChangeHash,
    /// The change's author entries, as recorded (a person entry first, then
    /// an agent entry when an agent acted; `runes` alone for Runes' own
    /// changes).
    pub authors: Vec<Author>,
    pub message: String,
    /// What the signature shows by itself: none, valid over this change
    /// by a key, or not valid. Whose key it is, and whether it is the first
    /// author's, is [`ReceivedChange::verdict`]'s question.
    pub signature: SignatureState,
    /// Genuine Runes bookkeeping: authored `runes` alone and exactly what
    /// Runes builds. The fixed changes (store root, project and bucket
    /// directories, `.mailmap`, key-claim directories) are judged from the
    /// file; a merge resolution by rebuilding it, deterministically, from
    /// the changes it names, read from the store and from this batch (in
    /// memory, whatever their order in the batch). A resolution whose
    /// inputs are in neither is not genuine.
    pub bookkeeping: bool,
    /// The store already holds this change (it is in the channel). A held
    /// change is never applied again; a copy that adds a valid signature by
    /// its first author replaces the stored file when the batch is accepted.
    pub held: bool,
    /// The change amends another (rn-ghj): the apply leaves it, and the
    /// changes of the batch that depend on it, out.
    pub amended: bool,
    pub(crate) change: Arc<Change>,
    pub(crate) epoch_year: i16,
}

impl ReceivedChange {
    /// The verdict [`Engine::verify`] would give this change once saved,
    /// against `known` (the keys the caller trusts → their person):
    /// `Bookkeeping` for genuine bookkeeping (resolutions included),
    /// `Signed` only for a valid signature by the first author's key, in a
    /// person entry, whose email (if any) is the key's person.
    pub fn verdict(&self, known: &KnownKeys) -> Verdict {
        let verdict =
            crate::engine::signatures_verdict_on(&self.change, self.hash, known, self.epoch_year);
        if self.bookkeeping && verdict == Verdict::Invalid(crate::engine::Invalid::NotBookkeeping) {
            return Verdict::Bookkeeping;
        }
        verdict
    }
}

impl std::fmt::Debug for ReceivedChange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReceivedChange")
            .field("hash", &self.hash)
            .field("authors", &self.authors)
            .field("signature", &self.signature)
            .field("bookkeeping", &self.bookkeeping)
            .field("held", &self.held)
            .field("amended", &self.amended)
            .finish()
    }
}

/// Why a policy refuses a push. The whole batch is refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    /// A short stable token for programs (`unsigned`, `unknown-key`, ...).
    pub code: String,
    /// What the pusher is told; it should name the change.
    pub message: String,
}

impl Refusal {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }

    /// A refusal of change `hash`: the message is `change <hash>: <why>`.
    pub fn change(code: impl Into<String>, hash: ChangeHash, why: impl std::fmt::Display) -> Self {
        Self::new(code, format!("change {hash}: {why}"))
    }

    /// The error the peer is sent (as the `error` of the reply, which the
    /// client shows as `remote: <text>`).
    pub(crate) fn to_error(&self) -> crate::Error {
        crate::Error::new(format!(
            "push refused ({}): {}; nothing of this push was applied",
            self.code, self.message
        ))
    }
}

/// The session a push arrived in, as the embedder set it up.
///
/// The protocol carries no identity (`docs/exchange-protocol.md`,
/// "Embedding the exchange server"): who pushes is what the transport
/// authenticated, and the embedder says so in [`super::ServeOptions`]. A
/// policy reads it here, never from the peer.
pub struct PushContext<'a> {
    /// Who pushes, as the embedder named them ([`super::ServeOptions::pusher`]).
    /// Opaque to Runes: never interpreted, never sent to the peer.
    pub pusher: Option<&'a str>,
    /// The receiving store (read it; do not write it from a policy).
    pub engine: &'a Engine,
    /// The embedder's key registry ([`super::ServeOptions::registry`]).
    pub registry: Option<&'a KeyRegistry>,
    /// The receiving store's id.
    pub store: StoreId,
    /// The protocol version the session agreed on at `hello`.
    pub protocol: u64,
    /// This session created the store at `hello` ([`super::ServeOptions::init`]).
    pub created: bool,
}

impl PushContext<'_> {
    /// The pusher's registered keys → their email ([`KeyRegistry::keys_of`]):
    /// what [`ReceivedChange::verdict`] judges a change by the pusher
    /// against. Empty without a pusher or a registry.
    pub fn pusher_keys(&self) -> KnownKeys {
        match (self.pusher, self.registry) {
            (Some(user), Some(registry)) => registry.keys_of(user),
            _ => KnownKeys::new(),
        }
    }
}

/// Decides whether a received batch may be saved and applied. Called once
/// per `put`, with every change of the batch in the order sent, held ones
/// included, before anything is written, while no lock of the store is
/// held. Must not block for long: the peer is waiting.
///
/// The default ([`AcceptAll`]) is Runes' own policy (protocol v1): every
/// change that passed the checks is accepted, and signature problems are
/// reported back in the `put` reply rather than refused.
pub trait ReceivePolicy: Send + Sync {
    fn review(&self, ctx: &PushContext<'_>, batch: &[ReceivedChange]) -> Result<(), Refusal>;
}

impl<F> ReceivePolicy for F
where
    F: Fn(&PushContext<'_>, &[ReceivedChange]) -> Result<(), Refusal> + Send + Sync,
{
    fn review(&self, ctx: &PushContext<'_>, batch: &[ReceivedChange]) -> Result<(), Refusal> {
        self(ctx, batch)
    }
}

/// Runes' own receive policy: accept.
#[derive(Clone, Copy, Debug, Default)]
pub struct AcceptAll;

impl ReceivePolicy for AcceptAll {
    fn review(&self, _: &PushContext<'_>, _: &[ReceivedChange]) -> Result<(), Refusal> {
        Ok(())
    }
}

/// How a [`super::Server`] serves one session.
#[derive(Clone, Default)]
pub struct ServeOptions {
    /// Create the store on `hello` when there is none (`store publish`).
    pub init: bool,
    /// Serve reads only: `put` is refused (the peer is told why), and so is
    /// `init`, at `hello`.
    pub read_only: bool,
    /// Who the peer is, for the policy ([`PushContext::pusher`]), as the
    /// transport authenticated them. The wire carries no identity.
    pub pusher: Option<String>,
    /// The embedder's registry of users' keys, for the policy
    /// ([`PushContext::registry`], [`PushContext::pusher_keys`]).
    pub registry: Option<Arc<KeyRegistry>>,
    /// `None`: [`AcceptAll`], with no judging work done.
    pub policy: Option<Arc<dyn ReceivePolicy>>,
}

impl std::fmt::Debug for ServeOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServeOptions")
            .field("init", &self.init)
            .field("read_only", &self.read_only)
            .field("pusher", &self.pusher)
            .field("registry", &self.registry)
            .field("policy", &self.policy.is_some())
            .finish()
    }
}
