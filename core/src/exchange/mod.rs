//! Runes' exchange (rn-esd): moving changes between replicas of one store.
//!
//! Protocol v1 (`docs/exchange-protocol.md`): a session opens with `hello`
//! (protocol versions and the store id; stores with different ids refuse
//! each other), then the client asks for the peer's `state`, pages of its
//! `log`, which changes it `lacks`, and `get`s or `put`s change files. The
//! receiving side checks every change file against its hash, saves it, and
//! applies a batch whole, under its own write lock; merge's post-apply step
//! (resolutions, drafts folded, `merge::after_apply`) runs once per batch,
//! inside [`Engine::apply_received`].
//!
//! Transports: [`Server`] in process for a local path, [`wire`] over a byte
//! stream for `runes serve --stdio` and ssh. Applying is idempotent, so an
//! interrupted exchange is finished by running it again.

mod policy;
pub mod wire;

pub use policy::{AcceptAll, PushContext, ReceivePolicy, ReceivedChange, Refusal, ServeOptions};

use crate::authorship::keys::load_claims;
use crate::authorship::sshsig::SecretKey;
use crate::engine::{
    is_state, Applied, ChangeHash, Engine, KnownKeys, LogPage, LogPosition, Saving, StoreId,
    Verdict,
};

/// A state the peer sent, checked before it is kept or sent back.
fn their_state(state: String) -> Result<String> {
    if is_state(&state) {
        Ok(state)
    } else {
        Err(Error::new("exchange: a bad state from the peer"))
    }
}
use crate::{Error, Result};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub const PROTOCOL_MIN: u64 = 1;
pub const PROTOCOL_MAX: u64 = 1;

/// Changes per `get`, and at most this many bytes per `put`.
const GET_BATCH: usize = 200;
const PUT_BATCH: usize = 1000;
const PUT_BATCH_BYTES: usize = 64 << 20;
/// The most a peer may push in one `put`, or send in reply to one `get`.
pub const MAX_PUT_BYTES: usize = 256 << 20;
/// The most changes a peer may claim to hold in one session.
pub const MAX_SESSION_CHANGES: u64 = 10_000_000;

/// What a `put` did on the receiving side.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PutReport {
    pub applied: Vec<ChangeHash>,
    pub paths: Vec<PathBuf>,
    /// Files left in conflict after the receiver's resolvers ran.
    pub conflicts: Vec<PathBuf>,
    /// Complete standing conflict details when supplied by an authority.
    pub conflict_details: Option<Vec<crate::merge::Conflict>>,
    /// Files whose unrecorded edit on the receiving side was left alone.
    pub drafts_kept: Vec<PathBuf>,
    /// Changes whose signature did not verify, and why.
    pub signatures: Vec<(ChangeHash, String)>,
    /// Same-store dependency targets missing or tombstoned on the authority.
    pub dangling: Vec<(String, String)>,
    pub missing_references: Vec<crate::merge::MissingReference>,
    /// Dependency edges forming cycles on the authority.
    pub cycles: Vec<(String, String)>,
    /// The receiver's state afterwards.
    pub state: String,
}

/// The other side of a session, as the client sees it.
pub trait Peer {
    /// Negotiate the protocol version and check the store id (`None` when
    /// cloning). Returns the peer's store id.
    fn hello(&mut self, store: Option<&StoreId>) -> Result<StoreId>;
    fn state(&mut self) -> Result<LogPosition>;
    /// The log position just after the change at which the peer had
    /// `state`, if it ever had it.
    fn position(&mut self, state: &str) -> Result<Option<u64>>;
    fn log(&mut self, from: u64, limit: usize) -> Result<LogPage>;
    fn lacks(&mut self, hashes: &[ChangeHash]) -> Result<Vec<ChangeHash>>;
    fn get(&mut self, hashes: &[ChangeHash]) -> Result<Vec<Vec<u8>>>;
    fn put(&mut self, changes: &[(ChangeHash, Vec<u8>)]) -> Result<PutReport>;
    /// Whether the peer is its store's authority (said at `hello`): what
    /// stays in conflict here is settled there once pushed.
    fn authority(&self) -> bool {
        false
    }
    fn domain_report(&self) -> PutReport {
        PutReport::default()
    }
    fn bye(&mut self) -> Result<()> {
        Ok(())
    }
}

/// The outcome of applying a received batch.
#[derive(Clone, Debug, Default)]
pub struct ApplyOutcome {
    pub applied: Applied,
    pub conflicts: Vec<PathBuf>,
    /// Applied changes whose signature does not verify (see
    /// [`signature_problems`]).
    pub signatures: Vec<(ChangeHash, String)>,
}

/// Check, judge with `policy`, then save and apply received change files
/// as one batch (the order and guarantees are in [`ReceivePolicy`]'s
/// module docs: a refusal writes nothing).
pub fn receive_batch_with(
    engine: &Engine,
    changes: &[(ChangeHash, Vec<u8>)],
    ctx: &PushContext<'_>,
    policy: &dyn ReceivePolicy,
) -> Result<ApplyOutcome> {
    receive_batch_with_hashes(engine, changes, ctx, policy, None)
}

fn receive_batch_with_hashes(
    engine: &Engine,
    changes: &[(ChangeHash, Vec<u8>)],
    ctx: &PushContext<'_>,
    policy: &dyn ReceivePolicy,
    source: Option<&dyn crate::engine::RecordedHashSource>,
) -> Result<ApplyOutcome> {
    let batch: Vec<(ChangeHash, &[u8])> = changes.iter().map(|(h, b)| (*h, b.as_slice())).collect();
    let checked = engine.check_received(&batch)?;
    let judged = engine.judge_received(&checked)?;
    policy.review(ctx, &judged).map_err(|r| r.to_error())?;
    drop(judged);
    let mut saved = Vec::new();
    let result = (|| {
        for r in engine.save_received(checked, Saving::Atomic)? {
            if r.saved {
                saved.push(r.hash);
            }
        }
        let hashes: Vec<ChangeHash> = changes.iter().map(|(h, _)| *h).collect();
        apply_batch_cached(engine, &hashes, source)
    })();
    if result.is_err() {
        let lock = engine.lock_write()?;
        engine.discard_received(&lock, &saved)?;
    }
    result
}

/// Check, save and apply received change files as one batch.
pub fn receive_batch(engine: &Engine, changes: &[(ChangeHash, Vec<u8>)]) -> Result<ApplyOutcome> {
    receive_batch_cached(engine, changes, None)
}

fn receive_batch_cached(
    engine: &Engine,
    changes: &[(ChangeHash, Vec<u8>)],
    source: Option<&dyn crate::engine::RecordedHashSource>,
) -> Result<ApplyOutcome> {
    let mut saved = Vec::new();
    let result = (|| {
        let batch: Vec<(ChangeHash, &[u8])> =
            changes.iter().map(|(h, b)| (*h, b.as_slice())).collect();
        for r in engine.receive_changes(&batch, Saving::Atomic)? {
            if r.saved {
                saved.push(r.hash);
            }
        }
        let hashes: Vec<ChangeHash> = changes.iter().map(|(h, _)| *h).collect();
        apply_batch_cached(engine, &hashes, source)
    })();
    if result.is_err() {
        // A refused batch leaves no change file behind.
        let lock = engine.lock_write()?;
        engine.discard_received(&lock, &saved)?;
    }
    result
}

/// Apply saved change files as one batch, under the store's write lock,
/// (merge's post-apply step included), then check their signatures.
pub fn apply_batch(engine: &Engine, hashes: &[ChangeHash]) -> Result<ApplyOutcome> {
    apply_batch_cached(engine, hashes, None)
}

fn apply_batch_cached(
    engine: &Engine,
    hashes: &[ChangeHash],
    source: Option<&dyn crate::engine::RecordedHashSource>,
) -> Result<ApplyOutcome> {
    let lock = engine.lock_write()?;
    let applied = engine.apply_received_with_recorded_hashes(&lock, hashes, source)?;
    let mut clock = crate::profile::clock();
    let conflicts = applied.conflicts.clone();
    drop(lock);
    let signatures = signature_problems_of(engine, &applied)?;
    clock.lap("batch.signatures");
    Ok(ApplyOutcome {
        applied,
        conflicts,
        signatures,
    })
}

/// Policy on receive (v1): a change is accepted whatever its signature
/// says; changes that are unsigned are accepted silently (recording needs no
/// key, and Runes' own bookkeeping is never signed); a signature that does
/// not verify, is not the first author's, or is by a key the store has no
/// claim for is reported. A hub may refuse such changes instead.
pub fn signature_problems(
    engine: &Engine,
    hashes: &[ChangeHash],
) -> Result<Vec<(ChangeHash, String)>> {
    if hashes.is_empty() {
        return Ok(Vec::new());
    }
    let known: KnownKeys = load_claims(engine, &Default::default())
        .into_iter()
        .map(|(k, c)| (k, c.person))
        .collect();
    let mut out = Vec::new();
    for h in hashes {
        if let Verdict::Invalid(why) = engine.verify(*h, &known)? {
            out.push((*h, why.to_string()));
        }
    }
    Ok(out)
}

/// [`signature_problems`] of an applied batch, judged on the change files
/// the apply already read and checked against their hashes (rn-esd review
/// finding 12: not read and parsed a second time).
fn signature_problems_of(engine: &Engine, applied: &Applied) -> Result<Vec<(ChangeHash, String)>> {
    if applied.applied.is_empty() {
        return Ok(Vec::new());
    }
    let known: KnownKeys = load_claims(engine, &Default::default())
        .into_iter()
        .map(|(k, c)| (k, c.person))
        .collect();
    let mut out = Vec::new();
    for h in &applied.applied {
        let verdict = match applied.parsed(*h) {
            Some(change) => engine.verdict_of(*h, change, &known)?,
            None => engine.verify(*h, &known)?,
        };
        if let Verdict::Invalid(why) = verdict {
            out.push((*h, why.to_string()));
        }
    }
    Ok(out)
}

/// The serving side of a session, for one store.
///
/// An embedder (a hub) builds one per session with
/// [`Server::with_options`] and runs it with [`wire::serve`]: the options
/// carry who the peer is, whether it may write, and the
/// [`ReceivePolicy`] every `put` is judged by before anything is written.
/// Messages sent to the peer never name a path on the server.
pub struct Server {
    root: PathBuf,
    engine: Option<Engine>,
    options: ServeOptions,
    version: Option<u64>,
    /// `hello` created the store ([`ServeOptions::init`]).
    created: bool,
    /// This replica is the store's authority: it settles what a push leaves
    /// in conflict ([`crate::merge::settle_as_authority`]) and says so at
    /// `hello`.
    authority: bool,
    domain: PutReport,
    recorded_hashes: Option<Arc<dyn crate::engine::RecordedHashSource>>,
}

/// A store whose engine directory (`engine::DOT_DIR`) holds this file is its store's authority when
/// served ([`Server::authority`]).
pub const AUTHORITY_MARKER: &str = "runes-authority";

/// What a read-only server tells a peer that pushes.
pub const READ_ONLY: &str =
    "push refused (read-only): this store is served read-only to you; nothing was pushed";

/// The code of `hello`'s answer when no store is served at the address the
/// peer asked for and it did not ask to create one ([`NO_STORE_MESSAGE`]).
pub const NO_STORE: &str = "no-store";
/// What the peer is told then. It names no path on the server.
pub const NO_STORE_MESSAGE: &str = "session refused (no-store): there is no runes store at this remote yet; `runes store publish <remote>` creates it";
/// The code of `hello`'s answer when the peer asked to create the store
/// ([`ServeOptions::init`]) where something that is not a store already is
/// ([`NOT_EMPTY_MESSAGE`]).
pub const NOT_EMPTY: &str = "not-empty";
/// What the peer is told then. Nothing is created or changed.
pub const NOT_EMPTY_MESSAGE: &str = "publish refused (not-empty): the place for this store on the remote holds files but no runes store; nothing was created";

/// The code of a refusal message, `<what> refused (<code>): <why>`, as the
/// server sends it and the client shows it (`remote: …`): [`NO_STORE`],
/// [`NOT_EMPTY`], `read-only`, or a [`Refusal`]'s code. `None` for any other
/// message.
pub fn refusal_code(message: &str) -> Option<&str> {
    let (_, rest) = message.split_once(" refused (")?;
    let (code, rest) = rest.split_once(')')?;
    let token = |b: u8| b.is_ascii_alphanumeric() || b == b'-' || b == b'_';
    (rest.starts_with(':') && !code.is_empty() && code.bytes().all(token)).then_some(code)
}

/// Whether `root` holds anything, or is something other than a directory.
/// A directory that does not exist holds nothing.
fn holds_anything(root: &Path) -> bool {
    match fs::read_dir(root) {
        Ok(mut entries) => entries.next().is_some(),
        Err(e) => e.kind() != std::io::ErrorKind::NotFound,
    }
}

impl Server {
    pub fn new(root: &Path, init: bool) -> Self {
        Self::with_options(
            root,
            ServeOptions {
                init,
                ..ServeOptions::default()
            },
        )
    }

    pub fn with_options(root: &Path, options: ServeOptions) -> Self {
        Self {
            root: root.to_path_buf(),
            engine: None,
            options,
            version: None,
            created: false,
            authority: false,
            domain: PutReport::default(),
            recorded_hashes: None,
        }
    }

    /// Receiver-owned optional index evidence. The peer cannot choose its source;
    /// absent/stale evidence uses native rendering without changing acceptance.
    pub fn with_recorded_hashes(
        mut self,
        source: Arc<dyn crate::engine::RecordedHashSource>,
    ) -> Self {
        self.recorded_hashes = Some(source);
        self
    }

    /// Serve as the store's authority (also when the store holds
    /// [`AUTHORITY_MARKER`]): what a push leaves in conflict is settled
    /// here, and `hello` tells the peer. Only one replica of a store may.
    pub fn with_authority(mut self, on: bool) -> Self {
        self.authority = on;
        self
    }

    /// Whether this session serves the store's authority (known after
    /// `hello`).
    pub fn is_authority(&self) -> bool {
        self.authority
    }

    pub fn greeted(&self) -> bool {
        self.version.is_some()
    }

    /// Whether `put` is refused ([`ServeOptions::read_only`]).
    pub fn read_only(&self) -> bool {
        self.options.read_only
    }

    /// The store, once `hello` opened it.
    pub fn store(&self) -> Option<&Engine> {
        self.engine.as_ref()
    }

    /// `message` as the peer may see it: the store's path on this side
    /// (as given and as resolved) replaced by `<store>`, so no error names
    /// where the server keeps its stores.
    pub fn public_message(&self, message: &str) -> String {
        let mut out = message.to_string();
        let mut roots = vec![self.root.clone()];
        if let Ok(real) = self.root.canonicalize() {
            roots.push(real);
        }
        // Longest first, so a resolved path is not left half replaced.
        roots.sort_by_key(|r| std::cmp::Reverse(r.as_os_str().len()));
        for root in roots {
            let text = root.to_string_lossy();
            if text.len() > 1 {
                out = out.replace(text.as_ref(), "<store>");
            }
        }
        out
    }

    fn engine(&self) -> Result<&Engine> {
        self.engine
            .as_ref()
            .ok_or_else(|| Error::new("exchange: the session must start with hello"))
    }

    /// Agree on a version in `lo..=hi` and check the store id.
    pub fn hello(&mut self, lo: u64, hi: u64, id: Option<&StoreId>) -> Result<(u64, StoreId)> {
        let version = hi.min(PROTOCOL_MAX);
        if lo > hi || version < lo.max(PROTOCOL_MIN) {
            return Err(Error::new(format!(
                "exchange: protocol version mismatch: this runes speaks {PROTOCOL_MIN} to {PROTOCOL_MAX}, the peer {lo} to {hi}"
            )));
        }
        if self.options.init && self.options.read_only {
            return Err(Error::new(
                "publish refused (read-only): this store is served read-only to you; it cannot be created or pushed to",
            ));
        }
        let mut created = false;
        let engine = match (crate::engine::is_store(&self.root), self.options.init, id) {
            (true, _, _) => Engine::open(&self.root)?,
            (false, true, Some(id)) => {
                if holds_anything(&self.root) {
                    return Err(Error::new(NOT_EMPTY_MESSAGE));
                }
                created = true;
                Engine::init_with_id(&self.root, id)?
            }
            (false, true, None) => {
                return Err(Error::new("exchange: creating a store needs its store id"))
            }
            // Never the path: the peer is told what it asked for is not here.
            (false, false, _) => return Err(Error::new(NO_STORE_MESSAGE)),
        };
        let mine = engine.store_id()?;
        if let Some(id) = id {
            if *id != mine {
                return Err(Error::new(
                    "exchange: these are different stores (their store ids differ); they never sync",
                ));
            }
        }
        self.authority |= engine.raw_dot_dir().join(AUTHORITY_MARKER).is_file();
        if self.authority {
            let _lock = engine.lock_write()?;
            let found = crate::merge::standing_domain(&engine)?;
            let conflicts = engine.standing_conflicts()?;
            let conflict_details = Some(crate::merge::conflict_reports(&engine, &conflicts)?);
            self.domain = PutReport {
                conflicts,
                conflict_details,
                dangling: found.dangling,
                missing_references: found.missing_references,
                cycles: found.cycles,
                state: engine.channel_position()?.state,
                ..PutReport::default()
            };
        }
        self.engine = Some(engine);
        self.version = Some(version);
        self.created = created;
        Ok((version, mine))
    }

    pub fn state(&self) -> Result<LogPosition> {
        self.engine()?.channel_position()
    }

    pub fn position(&self, state: &str) -> Result<Option<u64>> {
        self.engine()?.state_position(state)
    }

    pub fn log(&self, from: u64, limit: usize) -> Result<LogPage> {
        self.engine()?.log_page(from, limit)
    }

    pub fn lacks(&self, hashes: &[ChangeHash]) -> Result<Vec<ChangeHash>> {
        self.engine()?.lacks(hashes)
    }

    /// Refuse a `get` whose files would come to more than
    /// [`MAX_PUT_BYTES`], from their sizes, before reading any of them.
    pub fn check_get(&self, hashes: &[ChangeHash]) -> Result<()> {
        let engine = self.engine()?;
        let mut seen = std::collections::HashSet::new();
        if !hashes.iter().all(|h| seen.insert(*h)) {
            return Err(Error::new("exchange: the same change twice in one list"));
        }
        if let Some(h) = engine.lacks(hashes)?.first() {
            return Err(Error::new(format!("change {h} is not in this store")));
        }
        let mut total = 0u64;
        for h in hashes {
            total += engine.change_size(*h)?;
            if total > MAX_PUT_BYTES as u64 {
                return Err(Error::new(format!(
                    "exchange: a get of more than {MAX_PUT_BYTES} bytes; ask for fewer changes"
                )));
            }
        }
        Ok(())
    }

    /// The file of one change, read when it is sent.
    pub fn change_bytes(&self, hash: ChangeHash) -> Result<Vec<u8>> {
        self.engine()?.change_bytes(hash)
    }

    pub fn get(&self, hashes: &[ChangeHash]) -> Result<Vec<Vec<u8>>> {
        self.check_get(hashes)?;
        hashes.iter().map(|h| self.change_bytes(*h)).collect()
    }

    pub fn put(&self, changes: &[(ChangeHash, Vec<u8>)]) -> Result<PutReport> {
        if self.options.read_only {
            return Err(Error::new(READ_ONLY));
        }
        let total: usize = changes.iter().map(|(_, b)| b.len()).sum();
        if total > MAX_PUT_BYTES {
            return Err(Error::new("exchange: the push is larger than allowed"));
        }
        let engine = self.engine()?;
        put_barrier();
        let out = match &self.options.policy {
            None => receive_batch_cached(engine, changes, self.recorded_hashes.as_deref())?,
            Some(policy) => {
                let ctx = PushContext {
                    pusher: self.options.pusher.as_deref(),
                    engine,
                    registry: self.options.registry.as_deref(),
                    store: engine.store_id()?,
                    protocol: self.version.unwrap_or(PROTOCOL_MIN),
                    created: self.created,
                };
                receive_batch_with_hashes(
                    engine,
                    changes,
                    &ctx,
                    policy.as_ref(),
                    self.recorded_hashes.as_deref(),
                )?
            }
        };
        let mut paths = out.applied.paths;
        let mut drafts_kept = out.applied.drafts_kept;
        let mut dangling = Vec::new();
        let mut missing_references = Vec::new();
        let mut cycles = Vec::new();
        if self.authority {
            let lock = engine.lock_write()?;
            let (report, incoming) = crate::merge::settle_as_authority(engine, &lock, &paths)?;
            let found = crate::merge::standing_domain(engine)?;
            dangling = found.dangling;
            missing_references = found.missing_references;
            cycles = found.cycles;
            paths.extend(incoming.written);
            drafts_kept.extend(report.drafts_kept);
            paths.sort();
            paths.dedup();
            drafts_kept.sort();
            drafts_kept.dedup();
        }
        let (conflicts, conflict_details) = if self.authority {
            let _lock = engine.lock_write()?;
            let conflicts = engine.standing_conflicts()?;
            let details = crate::merge::conflict_reports(engine, &conflicts)?;
            (conflicts, Some(details))
        } else {
            (out.conflicts, None)
        };
        Ok(PutReport {
            applied: out.applied.applied,
            paths,
            conflicts,
            conflict_details,
            drafts_kept,
            dangling,
            missing_references,
            cycles,
            signatures: out.signatures,
            state: engine.channel_position()?.state,
        })
    }
}

/// Test hook: with `RUNES_TEST_PUT_BARRIER=<dir>`, a `put` waits here,
/// before taking the store's write lock, until two have arrived, so a test
/// can make two pushes overlap for certain (at most 10 s).
fn put_barrier() {
    let Some(dir) = std::env::var_os("RUNES_TEST_PUT_BARRIER") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let _ = fs::write(dir.join(std::process::id().to_string()), "");
    let start = std::time::Instant::now();
    while start.elapsed() < std::time::Duration::from_secs(10) {
        if fs::read_dir(&dir).map(|d| d.count()).unwrap_or(0) >= 2 {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

impl Peer for Server {
    fn hello(&mut self, store: Option<&StoreId>) -> Result<StoreId> {
        Server::hello(self, PROTOCOL_MIN, PROTOCOL_MAX, store).map(|(_, id)| id)
    }
    fn state(&mut self) -> Result<LogPosition> {
        Server::state(self)
    }
    fn position(&mut self, state: &str) -> Result<Option<u64>> {
        Server::position(self, state)
    }
    fn log(&mut self, from: u64, limit: usize) -> Result<LogPage> {
        Server::log(self, from, limit)
    }
    fn lacks(&mut self, hashes: &[ChangeHash]) -> Result<Vec<ChangeHash>> {
        Server::lacks(self, hashes)
    }
    fn get(&mut self, hashes: &[ChangeHash]) -> Result<Vec<Vec<u8>>> {
        Server::get(self, hashes)
    }
    fn put(&mut self, changes: &[(ChangeHash, Vec<u8>)]) -> Result<PutReport> {
        Server::put(self, changes)
    }
    fn authority(&self) -> bool {
        self.authority
    }
    fn domain_report(&self) -> PutReport {
        self.domain.clone()
    }
}

/// What the client remembers about a remote between sessions, so a
/// session asks only for what is new: the remote's state when we last had
/// all of it (`pulled`), and how much of our log it held when we last
/// pushed (`pushed`, with the remote state then). Hints only: a hint the
/// remote does not recognise is ignored and the full log is compared.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Hints {
    pub pulled: Option<String>,
    pub pushed: Option<(u64, String)>,
}

fn hints_path(root: &Path) -> PathBuf {
    root.join(crate::engine::DOT_DIR).join("runes-remotes.json")
}

impl Hints {
    pub fn load(root: &Path, remote: &str) -> Self {
        let Some(all) = fs::read(hints_path(root))
            .ok()
            .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
        else {
            return Self::default();
        };
        let Some(v) = all.get(remote) else {
            return Self::default();
        };
        Self {
            pulled: v.get("pulled").and_then(|s| s.as_str()).map(str::to_string),
            pushed: v
                .get("pushed")
                .and_then(|p| Some((p.get(0)?.as_u64()?, p.get(1)?.as_str()?.to_string()))),
        }
    }

    /// Save atomically (write, then rename). Two processes saving at once
    /// keep one of their hints; both were true when written.
    pub fn save(&self, root: &Path, remote: &str) -> Result<()> {
        let path = hints_path(root);
        let mut all = fs::read(&path)
            .ok()
            .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
            .filter(|v| v.is_object())
            .unwrap_or_else(|| serde_json::json!({}));
        all[remote] = serde_json::json!({
            "pulled": self.pulled,
            "pushed": self.pushed.as_ref().map(|(n, s)| serde_json::json!([n, s])),
        });
        let tmp = path.with_extension(format!("tmp{}", std::process::id()));
        fs::write(&tmp, all.to_string())?;
        fs::rename(&tmp, &path)?;
        Ok(())
    }
}

/// What a pull did.
#[derive(Clone, Debug, Default)]
pub struct PullReport {
    pub fetched: usize,
    /// Damaged change files fetched again ([`Engine::damaged`]).
    pub repaired: usize,
    pub outcome: ApplyOutcome,
}

/// What a push did.
#[derive(Clone, Debug, Default)]
pub struct PushReport {
    pub sent: Vec<ChangeHash>,
    pub signed: Vec<ChangeHash>,
    pub report: PutReport,
}

/// Fetch the changes the peer has and this store lacks, and apply them
/// here as one batch (under this store's lock, with `hook`).
pub fn pull(engine: &Engine, peer: &mut dyn Peer, remote: &str) -> Result<PullReport> {
    pull_with_recorded_hashes(engine, peer, remote, None)
}

/// Pull with optional receiver-configured recorded hashes. Every apply batch
/// obtains a fresh snapshot for its exact native pre-batch state.
pub fn pull_with_recorded_hashes(
    engine: &Engine,
    peer: &mut dyn Peer,
    remote: &str,
    source: Option<&dyn crate::engine::RecordedHashSource>,
) -> Result<PullReport> {
    pull_saving(engine, peer, remote, Saving::Atomic, source)
}

fn pull_saving(
    engine: &Engine,
    peer: &mut dyn Peer,
    remote: &str,
    saving: Saving,
    source: Option<&dyn crate::engine::RecordedHashSource>,
) -> Result<PullReport> {
    let root = engine.root().to_path_buf();
    let mut hints = Hints::load(&root, remote);
    engine.sweep_incoming()?;
    peer.hello(Some(&engine.store_id()?))?;
    // The files the last pull fetched: a crash soon after it can have cut
    // or lost one that was renamed into place before it reached the disk.
    let fetched = engine.last_fetched()?;
    if !fetched.is_empty() && engine.check_lengths(&fetched)?.is_empty() {
        engine.note_fetched(&[])?;
    }
    let mut repaired = repair_damaged(engine, peer)?;
    let theirs = peer.state()?;
    let theirs = LogPosition {
        state: their_state(theirs.state)?,
        ..theirs
    };
    let ours = engine.channel_position()?;
    if theirs.state == ours.state {
        peer.bye()?;
        return Ok(PullReport {
            repaired,
            ..PullReport::default()
        });
    }
    if theirs.changes > MAX_SESSION_CHANGES {
        return Err(Error::new(format!(
            "exchange: the peer claims {} changes; a session handles at most {MAX_SESSION_CHANGES}",
            theirs.changes
        )));
    }
    let mut from = 0;
    if let Some(state) = &hints.pulled {
        from = peer
            .position(state)?
            .filter(|n| *n <= theirs.changes)
            .unwrap_or(0);
    }
    // The log is read up to the length the peer claimed, each page exactly
    // where the last ended: a peer cannot keep a pull paging forever.
    let mut missing = Vec::new();
    let mut cut = Vec::new();
    let mut end_state = theirs.state.clone();
    while from < theirs.changes {
        let want = (theirs.changes - from).min(wire::PAGE as u64) as usize;
        let page = peer.log(from, want)?;
        if page.hashes.is_empty()
            || page.hashes.len() > want
            || page.next != from + page.hashes.len() as u64
        {
            return Err(Error::new("exchange: the peer's log pages do not add up"));
        }
        let lacks = engine.lacks(&page.hashes)?;
        // What the peer's log names and this store holds: its file must be
        // whole (a header read each), or it is fetched again below.
        let have: std::collections::HashSet<&ChangeHash> = lacks.iter().collect();
        let held: Vec<ChangeHash> = page
            .hashes
            .iter()
            .filter(|h| !have.contains(h))
            .copied()
            .collect();
        cut.extend(engine.check_lengths(&held)?);
        missing.extend(lacks);
        from = page.next;
        end_state = their_state(page.state)?;
    }
    if !cut.is_empty() {
        repaired += repair_damaged(engine, peer)?;
    }
    let mut seen = std::collections::HashSet::new();
    if !missing.iter().all(|h| seen.insert(*h)) {
        return Err(Error::new("exchange: the peer's log lists a change twice"));
    }
    let mut clock = crate::profile::clock();
    clock.lap("pull.log");
    if !missing.is_empty() {
        engine.note_fetched(&missing)?;
    }
    for chunk in missing.chunks(GET_BATCH) {
        let bytes = crate::profile::time("pull.get", || peer.get(chunk))?;
        if bytes.len() != chunk.len() {
            return Err(Error::new(
                "exchange: the peer sent the wrong number of changes",
            ));
        }
        let batch: Vec<(ChangeHash, &[u8])> = chunk
            .iter()
            .zip(&bytes)
            .map(|(h, b)| (*h, b.as_slice()))
            .collect();
        engine.receive_changes(&batch, saving)?;
    }
    peer.bye()?;
    let outcome = if missing.is_empty() {
        ApplyOutcome::default()
    } else {
        match apply_batch_cached(engine, &missing, source) {
            Ok(outcome) => outcome,
            Err(e) => {
                // A refused batch leaves no change file behind.
                let lock = engine.lock_write()?;
                engine.discard_received(&lock, &missing)?;
                return Err(e);
            }
        }
    };
    hints.pulled = Some(end_state);
    hints.save(&root, remote)?;
    crate::profile::dump();
    Ok(PullReport {
        fetched: missing.len(),
        repaired,
        outcome,
    })
}

/// Fetch again, from a peer that has them, the files of changes this store
/// holds but found damaged (rn-esd review finding 7).
fn repair_damaged(engine: &Engine, peer: &mut dyn Peer) -> Result<usize> {
    let damaged = engine.damaged()?;
    if damaged.is_empty() {
        return Ok(0);
    }
    let mut repaired = 0;
    for chunk in damaged.chunks(GET_BATCH) {
        let lacks = peer.lacks(chunk)?;
        let have: Vec<ChangeHash> = chunk
            .iter()
            .filter(|h| !lacks.contains(h))
            .copied()
            .collect();
        if have.is_empty() {
            continue;
        }
        let bytes = peer.get(&have)?;
        if bytes.len() != have.len() {
            return Err(Error::new(
                "exchange: the peer sent the wrong number of changes",
            ));
        }
        for (hash, bytes) in have.iter().zip(bytes) {
            engine.receive_change(*hash, &bytes)?;
            repaired += 1;
        }
    }
    Ok(repaired)
}

/// Send the peer the changes it lacks. Before sending, each unsigned change
/// whose first author's key is `key`'s is signed (Runes' own bookkeeping
/// changes carry no key and stay unsigned).
pub fn push(
    engine: &Engine,
    peer: &mut dyn Peer,
    remote: &str,
    key: Option<&SecretKey>,
) -> Result<PushReport> {
    let root = engine.root().to_path_buf();
    let mut hints = Hints::load(&root, remote);
    peer.hello(Some(&engine.store_id()?))?;
    let theirs = peer.state()?;
    let theirs = LogPosition {
        state: their_state(theirs.state)?,
        ..theirs
    };
    let ours = engine.channel_position()?;
    if theirs.state == ours.state {
        let report = peer.domain_report();
        peer.bye()?;
        return Ok(PushReport {
            report,
            ..PushReport::default()
        });
    }
    let mut from = 0;
    if let Some((n, state)) = &hints.pushed {
        if peer.position(state)?.is_some() {
            from = (*n).min(ours.changes);
        }
    }
    let mut missing = Vec::new();
    let mut end = from;
    loop {
        let page = engine.log_page(from, wire::PAGE)?;
        if !page.hashes.is_empty() {
            let lacks = peer.lacks(&page.hashes)?;
            let asked: std::collections::HashSet<_> = page.hashes.iter().collect();
            if !lacks.iter().all(|h| asked.contains(h)) {
                return Err(Error::new(
                    "exchange: the peer lacks changes it was not asked about",
                ));
            }
            missing.extend(lacks);
        }
        from = page.next;
        end = end.max(page.next);
        if page.done {
            break;
        }
    }
    let mut signed = Vec::new();
    if let (Some(key), false) = (key, missing.is_empty()) {
        let lock = engine.lock_write()?;
        signed = engine.sign_unsigned(&lock, &missing, key)?;
    }
    let mut report = PutReport {
        state: theirs.state.clone(),
        ..peer.domain_report()
    };
    let mut batch: Vec<(ChangeHash, Vec<u8>)> = Vec::new();
    let mut batch_bytes = 0;
    let flush = |batch: &mut Vec<(ChangeHash, Vec<u8>)>,
                 report: &mut PutReport,
                 peer: &mut dyn Peer|
     -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let r = peer.put(batch)?;
        report.applied.extend(r.applied);
        report.paths.extend(r.paths);
        if r.conflict_details.is_some() {
            report.conflicts = r.conflicts;
            report.conflict_details = r.conflict_details;
        } else {
            report.conflicts.extend(r.conflicts);
        }
        report.drafts_kept.extend(r.drafts_kept);
        report.signatures.extend(r.signatures);
        // Each reply rechecks the authority's unresolved sources, including earlier batches.
        report.dangling = r.dangling;
        report.missing_references = r.missing_references;
        report.cycles = r.cycles;
        report.state = their_state(r.state)?;
        batch.clear();
        Ok(())
    };
    for h in &missing {
        let bytes = engine.change_bytes(*h)?;
        if !batch.is_empty()
            && (batch.len() >= PUT_BATCH || batch_bytes + bytes.len() > PUT_BATCH_BYTES)
        {
            flush(&mut batch, &mut report, peer)?;
            batch_bytes = 0;
        }
        batch_bytes += bytes.len();
        batch.push((*h, bytes));
    }
    flush(&mut batch, &mut report, peer)?;
    peer.bye()?;
    crate::profile::dump();
    report.conflicts.sort();
    report.conflicts.dedup();
    hints.pushed = Some((end, report.state.clone()));
    hints.save(&root, remote)?;
    Ok(PushReport {
        sent: missing,
        signed,
        report,
    })
}

/// Make a new store at `root` that replicates the peer's: the same store id
/// (so the same root change), then everything the peer has.
///
/// A new store is built in a hidden sibling, `.<name>.partial-<pid>`, and
/// renamed to `root` only once complete, so a failed or interrupted clone
/// leaves no half store behind and can simply be retried (rn-esd review
/// finding 13). Partials of dead processes are removed first. A `root` that
/// already holds this store is pulled into in place.
pub fn clone(root: &Path, peer: &mut dyn Peer, remote: &str) -> Result<PullReport> {
    let id = peer.hello(None)?;
    if crate::engine::is_store(root) {
        let engine = Engine::open(root)?;
        if engine.store_id()? != id {
            return Err(Error::new(format!(
                "{} already holds a different store",
                root.display()
            )));
        }
        return pull(&engine, peer, remote);
    }
    if root.exists() && root.read_dir()?.next().is_some() {
        return Err(Error::new(format!("{} is not empty", root.display())));
    }
    let (parent, name) = match (root.parent(), root.file_name()) {
        (Some(p), Some(n)) => (p, n.to_string_lossy().to_string()),
        _ => return Err(Error::new(format!("cannot clone into {}", root.display()))),
    };
    fs::create_dir_all(parent)?;
    sweep_partials(parent, &name);
    let partial = parent.join(format!(".{name}.partial-{}", std::process::id()));
    if partial.exists() {
        fs::remove_dir_all(&partial)?;
    }
    let built = Engine::init_with_id(&partial, &id).and_then(|engine| {
        let report = pull_saving(&engine, peer, remote, Saving::Building, None)?;
        drop(engine);
        if root.exists() {
            fs::remove_dir(root)?;
        }
        fs::rename(&partial, root)?;
        Ok(report)
    });
    if built.is_err() {
        let _ = fs::remove_dir_all(&partial);
    }
    built
}

/// Remove the clone partials of `name` in `parent` left by dead processes.
fn sweep_partials(parent: &Path, name: &str) {
    let prefix = format!(".{name}.partial-");
    let Ok(entries) = fs::read_dir(parent) else {
        return;
    };
    for entry in entries.flatten() {
        let file = entry.file_name().to_string_lossy().to_string();
        let Some(pid) = file
            .strip_prefix(&prefix)
            .and_then(|p| p.parse::<i32>().ok())
        else {
            continue;
        };
        if pid != std::process::id() as i32 && !crate::engine::process_alive(pid) {
            let _ = fs::remove_dir_all(entry.path());
        }
    }
}
