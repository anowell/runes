//! The storage engine: one typed API over `pijul-core`, opened once per
//! process. This module is the only code that names `pijul_core`.
//!
//! - Reads take no lock: sanakirja serializes pristine transactions across
//!   processes and gives readers a consistent snapshot.
//! - Writes (record, move, delete) need a [`WriteLock`]: an exclusive `flock`
//!   on `<store>/.pijul/runes.lock`, held only around read-merge-record-apply,
//!   never across an editor session. It protects the working copy and the
//!   change files; the pristine transaction itself is atomic.
//! - Crash safety: a change file is saved before the transaction that applies
//!   it commits. A process killed in between leaves at most an orphan change
//!   file and the edit still on disk, which the next record picks up.

use crate::identity::MAILMAP_FILE;
use crate::{Error, Result};
use pc::change::{
    Atom, Author as PcAuthor, Change, ChangeHeader, Hashed, Hunk, NewVertex, Offsets,
};
use pc::changestore::filesystem::FileSystem as ChangeFiles;
use pc::changestore::{ChangeStore, FileMetadata};
use pc::pristine::sanakirja::{MutTxn0, Pristine};
use pc::pristine::{ChangePosition, InodeMetadata, Position};
use pc::vertex_buffer::VertexBuffer;
use pc::working_copy::filesystem::FileSystem as WorkingCopy;
use pc::{
    ArcTxn, Base32, ChangeId, ChannelRef, ChannelTxnT, DepsTxnT, EdgeFlags, GraphTxnT, Hash,
    MutTxnT, MutTxnTExt, TreeTxnT, TxnT, TxnTExt, Vertex,
};
use pijul_core as pc;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

pub mod diff;
pub use diff::{DiffHunk, DiffLine, FileDiff};
pub mod change_file;
mod exchange;
mod signatures;
pub mod store_paths;
pub use change_file::MAX_CHANGE_BYTES;
pub use exchange::{is_state, process_alive, Applied, LogPage, Received};
pub use signatures::{change_file_authors, verify_change_file, Invalid, KnownKeys, Verdict};

/// The engine pinned by this build (rn-j5m). Benchmark fixtures are cached
/// per engine version, so bump it with the dependency.
pub const ENGINE_VERSION: &str = "pijul-core-1.0.0-beta.26";

const DOT_DIR: &str = ".pijul";
const CHANNEL: &str = "main";
const LOCK_FILE: &str = "runes.lock";
/// Author of Runes' own bookkeeping changes (rn-a2j).
pub const RUNES_AUTHOR: &str = "runes";
const ROOT_MESSAGE: &str = "runes: store root";
/// Messages of Runes' own bookkeeping changes (store root, project and
/// bucket directories) start with this; with author `runes` alone they are
/// left out of the log.
const BOOKKEEPING_PREFIX: &str = "runes: ";
/// The local list of changes recorded in this store, under `.pijul`.
const RECORDED_HERE: &str = "runes-recorded";
/// The local list of drafts left behind by a pull, under `.pijul`.
const DRAFTS_BEHIND: &str = "runes-drafts-behind";

fn channel_name() -> pc::small_string::SmallString {
    pc::small_string::SmallString::from_str(CHANNEL)
}

static OPENS: AtomicUsize = AtomicUsize::new(0);

/// How many times this process opened an engine (test hook for "opened once
/// per command").
pub fn opens() -> usize {
    OPENS.load(Ordering::Relaxed)
}

macro_rules! e {
    ($what:expr, $x:expr) => {
        $x.map_err(|err| Error::new(format!("{}: {}", $what, err)))
    };
}

type Txn = ArcTxn<MutTxn0>;
type Channel = ChannelRef<MutTxn0>;

/// A change, by its hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ChangeHash(Hash);

impl ChangeHash {
    pub fn parse(text: &str) -> Option<Self> {
        Hash::from_base32(text.as_bytes()).map(Self)
    }
}

impl std::fmt::Display for ChangeHash {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0.to_base32())
    }
}

/// One author entry of a change: a map of text fields inside the change
/// hash. `name`, `email` and `key` (an ed25519 public key as Pijul writes
/// it) have fields of their own; any other field is in `extra`
/// (`crate::authorship` names them).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Author {
    pub name: String,
    pub email: String,
    pub key: String,
    pub extra: BTreeMap<String, String>,
}

impl Author {
    pub fn new(name: impl Into<String>, email: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            email: email.into(),
            ..Self::default()
        }
    }

    /// The author of Runes' own bookkeeping changes: exactly `{name =
    /// "runes"}`, never signed, so every replica builds the same change.
    pub fn runes() -> Self {
        Self::new(RUNES_AUTHOR, "")
    }

    fn to_pijul(&self) -> PcAuthor {
        let mut map = self.extra.clone();
        for (field, value) in [
            ("name", &self.name),
            ("email", &self.email),
            ("key", &self.key),
        ] {
            if !value.is_empty() {
                map.insert(field.to_string(), value.clone());
            }
        }
        PcAuthor(map)
    }

    fn from_pijul(author: &PcAuthor) -> Self {
        let mut extra = author.0.clone();
        let mut take = |k: &str| extra.remove(k).unwrap_or_default();
        let (mut name, email, key) = (take("name"), take("email"), take("key"));
        if name.is_empty() {
            name = if email.is_empty() {
                key.clone()
            } else {
                email.clone()
            };
        }
        Self {
            name,
            email,
            key,
            extra,
        }
    }
}

/// What a recorded change says about itself.
#[derive(Clone, Debug)]
pub struct ChangeMeta {
    pub message: String,
    pub authors: Vec<Author>,
    /// Tag shared by the changes of one multi-rune command (one change per
    /// rune, rn-4gx); stored in the change description as `batch <tag>`.
    pub batch: Option<String>,
}

impl ChangeMeta {
    pub fn new(message: impl Into<String>, author: Author) -> Self {
        Self {
            message: message.into(),
            authors: vec![author],
            batch: None,
        }
    }
}

/// A recorded change, as the log shows it.
#[derive(Clone, Debug)]
pub struct ChangeInfo {
    pub hash: ChangeHash,
    pub authors: Vec<Author>,
    /// Seconds since the epoch.
    pub timestamp: i64,
    pub message: String,
    pub deps: Vec<ChangeHash>,
    /// Store-relative paths the change touches (files added, edited, moved
    /// or deleted), when the caller asked for them.
    pub paths: Vec<String>,
    /// The tag shared by the changes of one multi-rune commit.
    pub batch: Option<String>,
}

impl ChangeInfo {
    pub fn author(&self) -> Author {
        self.authors.first().cloned().unwrap_or_default()
    }
}

/// Where the channel stands: how many changes it holds and its state hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogPosition {
    pub changes: u64,
    pub state: String,
}

/// The change that introduced a run of lines (0-based, end exclusive) of a
/// file's recorded text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Credit {
    pub lines: Range<usize>,
    pub change: ChangeHash,
}

/// [`Engine::file_at`] rewinds at most this many later changes of the
/// file; further back it replays forward instead.
const REWIND_MAX: usize = 8;

/// A move found by [`Engine::infer_moves`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InferredMove {
    pub from: PathBuf,
    pub to: PathBuf,
}

/// Proof that the caller holds the store's write lock. Dropping the last
/// guard releases the lock. Taking it again on the same engine while a guard
/// lives is free, so a command can hold it around a read-modify-write and
/// still call helpers that lock.
pub struct WriteLock {
    _file: Arc<fs::File>,
}

/// A store's engine: pristine, change files and the `main` channel.
pub struct Engine {
    root: PathBuf,
    pristine: Pristine,
    changes: ChangeFiles,
    held: Mutex<Weak<fs::File>>,
    store_id: std::sync::OnceLock<StoreId>,
}

fn dot_dir(root: &Path) -> PathBuf {
    root.join(DOT_DIR)
}

/// The message for a store that still uses jj (rn-uf6 migrates it).
pub fn jj_store_message(store: &Path) -> String {
    format!(
        "This store uses jj. Convert it once with `runes store doctor {} --from-jj`.",
        store.display()
    )
}

/// Whether `path` holds a store this engine can open.
pub fn is_store(path: &Path) -> bool {
    dot_dir(path).join("pristine").is_dir()
}

/// `path` as the engine names it: `/`-separated, relative to the store root.
fn internal(path: &Path) -> Result<String> {
    let raw = path.to_string_lossy().replace('\\', "/");
    let raw = raw
        .trim_start_matches("./")
        .trim_end_matches('/')
        .to_string();
    if raw.is_empty() || raw == "." || Path::new(&raw).is_absolute() {
        return Err(Error::new(format!(
            "not a store-relative path: {}",
            path.display()
        )));
    }
    Ok(raw)
}

/// `n` bytes from the operating system's random source.
pub fn os_random(buf: &mut [u8]) -> Result<()> {
    getrandom::fill(buf).map_err(|e| Error::new(format!("OS randomness: {e}")))
}

/// Seconds since the epoch of `year`-01-01T00:00:00Z.
pub fn new_year_utc(year: i16) -> i64 {
    jiff::civil::date(year, 1, 1)
        .to_zoned(jiff::tz::TimeZone::UTC)
        .map(|z| z.timestamp().as_second())
        .unwrap_or(0)
}

/// A store's identity. Replicas of one store share it: its root change is a
/// fixed function of it, so two replicas initialised separately from the same
/// id hold the same root, and stores with different ids never merge
/// (rn-cjn). The epoch year is the year bucket names count from (rn-ypb).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoreId {
    pub bytes: [u8; 32],
    pub epoch_year: i16,
}

impl StoreId {
    pub fn new(bytes: [u8; 32], epoch_year: i16) -> Self {
        Self { bytes, epoch_year }
    }

    /// A fresh id: OS randomness, epoch the current UTC year.
    pub fn generate() -> Result<Self> {
        let mut bytes = [0u8; 32];
        os_random(&mut bytes)?;
        let year = jiff::Timestamp::now()
            .to_zoned(jiff::tz::TimeZone::UTC)
            .year();
        Ok(Self::new(bytes, year))
    }
}

/// What a recorded change holds besides its hunks: for checking that
/// Runes' fixed-content changes stay fixed.
#[derive(Clone, Debug)]
pub struct ChangeShape {
    pub info: ChangeInfo,
    pub metadata_empty: bool,
    /// Whether the change carries an unhashed section (a signature).
    pub unhashed: bool,
}

fn timestamp(secs: i64) -> jiff::Timestamp {
    jiff::Timestamp::from_second(secs).unwrap_or(jiff::Timestamp::UNIX_EPOCH)
}

/// A store's root change, built by hand as a fixed function of its store id.
/// pijul-core would mint one with random contents and the current time
/// (apply.rs), so two independent inits could never merge; with a fixed
/// construction, replicas of one store share their root and stores with
/// different ids stay apart.
fn root_change(store_id: &StoreId) -> Change {
    let cp = |x: u64| ChangePosition(x.into());
    let root = Position {
        change: Some(Hash::None),
        pos: cp(0),
    };
    let hunk = Hunk::AddRoot {
        name: Atom::NewVertex(NewVertex {
            up_context: vec![root],
            down_context: vec![],
            start: cp(0),
            end: cp(0),
            flag: EdgeFlags::FOLDER | EdgeFlags::BLOCK,
            inode: root,
        }),
        inode: Atom::NewVertex(NewVertex {
            up_context: vec![Position {
                change: None,
                pos: cp(0),
            }],
            down_context: vec![],
            start: cp(1),
            end: cp(1),
            flag: EdgeFlags::FOLDER | EdgeFlags::BLOCK,
            inode: root,
        }),
    };
    fixed_change(
        fixed_header(ROOT_MESSAGE, new_year_utc(store_id.epoch_year)),
        vec![],
        hunk,
        store_id.bytes.to_vec(),
    )
}

fn fixed_header(message: &str, secs: i64) -> ChangeHeader {
    ChangeHeader {
        message: message.to_string(),
        description: None,
        timestamp: timestamp(secs),
        authors: vec![Author::runes().to_pijul()],
    }
}

/// A change built by hand, never through `make_change`: no metadata, no
/// unhashed section, so its hash is a function of the arguments alone.
fn fixed_change(
    header: ChangeHeader,
    dependencies: Vec<Hash>,
    hunk: Hunk<Option<Hash>, pc::change::Local>,
    contents: Vec<u8>,
) -> Change {
    let mut hasher = pc::pristine::Hasher::default();
    hasher.update(&contents);
    Change {
        offsets: Offsets::default(),
        hashed: Hashed {
            version: pc::change::VERSION,
            header,
            dependencies,
            extra_known: vec![],
            metadata: vec![],
            changes: vec![hunk],
            contents_hash: hasher.finish(),
        },
        unhashed: None,
        contents,
    }
}

/// Where a fixed directory change puts the new directory's inode vertex.
const DIR_INODE_POS: u64 = 1;

/// A change adding only the directory `path` (basename `name`) under the
/// directory whose inode is `parent`: the shape pijul-core's record gives a
/// folder, with permissions 0o100 (only that bit enters the hash, so the
/// umask does not matter). Ported from the WP0.5 spike (`dir_change`).
/// With `file` (its encoding), an empty file instead: the shape record
/// gives an empty text file (an empty contents block before the name,
/// permission bit 0o100 clear).
fn entry_change(
    parent: Position<Option<Hash>>,
    name: &str,
    path: &str,
    header: ChangeHeader,
    file: Option<pc::Encoding>,
) -> Change {
    let cp = |x: u64| ChangePosition(x.into());
    let mut contents = vec![0u8];
    let inode_pos = cp(contents.len() as u64);
    debug_assert_eq!(contents.len() as u64, DIR_INODE_POS);
    contents.push(0);
    let is_dir = file.is_none();
    if !is_dir {
        contents.push(0);
    }
    let name_start = cp(contents.len() as u64);
    FileMetadata {
        metadata: InodeMetadata::new(if is_dir { 0o100 } else { 0 }, is_dir),
        basename: name,
        encoding: file.clone(),
    }
    .write(&mut contents);
    let name_end = cp(contents.len() as u64);
    contents.push(0);
    let hunk = Hunk::FileAdd {
        add_name: Atom::NewVertex(NewVertex {
            up_context: vec![parent],
            down_context: vec![],
            start: name_start,
            end: name_end,
            flag: EdgeFlags::FOLDER | EdgeFlags::BLOCK,
            inode: parent,
        }),
        add_inode: Atom::NewVertex(NewVertex {
            up_context: vec![Position {
                change: None,
                pos: name_end,
            }],
            down_context: vec![],
            start: inode_pos,
            end: inode_pos,
            flag: EdgeFlags::FOLDER | EdgeFlags::BLOCK,
            inode: parent,
        }),
        contents: None,
        path: path.to_string(),
        encoding: file,
    };
    let deps = parent
        .change
        .filter(|h| *h != Hash::None)
        .into_iter()
        .collect();
    fixed_change(header, deps, hunk, contents)
}

/// Whether a change's header claims to be Runes' own bookkeeping: author
/// `runes` alone and a `runes: ` message. A claim only; see
/// [`is_genuine_bookkeeping`].
fn claims_bookkeeping(info: &ChangeInfo) -> bool {
    info.message.starts_with(BOOKKEEPING_PREFIX)
        && matches!(&info.authors[..], [a] if *a == Author::runes())
}

/// Whether `change`, named `hash`, is byte for byte a change Runes builds
/// itself (rn-zoy review finding 4): a store root, or a directory change made
/// by [`Engine::ensure_dir`]. It is rebuilt from what it says (its message,
/// timestamp, path, dependency, and for a root its store id) and the hashes
/// compared, so a content change authored `runes` never passes. A directory
/// change must also be one Runes makes in a store of epoch `epoch_year`:
/// its path, message and timestamp those [`store_paths::bookkeeping_entry`]
/// gives (rn-esd review finding 11), so no peer can pass off a directory of
/// its choosing, or a canonical one at another time, as bookkeeping.
pub(crate) fn is_genuine_bookkeeping(change: &Change, hash: &Hash, epoch_year: i16) -> bool {
    let header = &change.hashed.header;
    let runes = Author::runes().to_pijul();
    if header.authors != [runes] || !header.message.starts_with(BOOKKEEPING_PREFIX) {
        return false;
    }
    let rebuilt = match (
        change.hashed.changes.as_slice(),
        &change.hashed.dependencies[..],
    ) {
        ([Hunk::AddRoot { .. }], []) => {
            let Ok(bytes) = <[u8; 32]>::try_from(change.contents.as_slice()) else {
                return false;
            };
            let year = header.timestamp.to_zoned(jiff::tz::TimeZone::UTC).year();
            root_change(&StoreId::new(bytes, year))
        }
        (
            [Hunk::FileAdd {
                path,
                add_name: Atom::NewVertex(name),
                encoding,
                ..
            }],
            [dep],
        ) => {
            let canonical = store_paths::bookkeeping_entry(path, epoch_year);
            if canonical != Some((header.message.clone(), header.timestamp.as_second())) {
                return false;
            }
            let basename = path.rsplit('/').next().unwrap_or_default();
            // The parent's inode position is whatever the hunk names; the
            // rebuilt change must still match it byte for byte.
            let parent = match name.up_context.as_slice() {
                [p] if p.change == Some(*dep) => *p,
                _ => return false,
            };
            // `.mailmap` is the one file; every other entry a directory.
            let file = (path == MAILMAP_FILE).then(|| encoding.clone()).flatten();
            if (path == MAILMAP_FILE) != file.is_some() {
                return false;
            }
            entry_change(
                parent,
                basename,
                path,
                fixed_header(&header.message, header.timestamp.as_second()),
                file,
            )
        }
        _ => return false,
    };
    rebuilt.hash().ok().as_ref() == Some(hash)
}

/// Paths a change touches, from its hunks.
fn change_paths(change: &Change) -> Vec<String> {
    let mut out = BTreeSet::new();
    for hunk in &change.changes {
        let path = match hunk {
            Hunk::FileMove { path, .. }
            | Hunk::FileDel { path, .. }
            | Hunk::FileUndel { path, .. }
            | Hunk::FileAdd { path, .. }
            | Hunk::SolveNameConflict { path, .. }
            | Hunk::UnsolveNameConflict { path, .. } => path.clone(),
            Hunk::Edit { local, .. }
            | Hunk::Replacement { local, .. }
            | Hunk::SolveOrderConflict { local, .. }
            | Hunk::UnsolveOrderConflict { local, .. }
            | Hunk::ResurrectZombies { local, .. } => local.path.clone(),
            _ => continue,
        };
        if !path.is_empty() {
            out.insert(path);
        }
    }
    out.into_iter().collect()
}

/// Collects a file's output as lines tagged with the change that introduced
/// them. Its bytes are exactly what pijul-core's working-copy output writes
/// for the file (`vertex_buffer::ConflictsWriter`, which is private to it),
/// conflict markers included, so "the file on disk is what the pristine
/// outputs" is a byte comparison even for a conflicted file (rn-esd review
/// finding 2a). `output_matches_pijul` pins this to the engine version.
struct LineCapture {
    text: Vec<u8>,
    /// (byte offset where a vertex's bytes start, its change).
    starts: Vec<(usize, ChangeId)>,
    new_line: bool,
}

impl Default for LineCapture {
    fn default() -> Self {
        Self {
            text: Vec::new(),
            starts: Vec::new(),
            new_line: true,
        }
    }
}

impl VertexBuffer for LineCapture {
    fn output_line<E, F>(
        &mut self,
        key: Vertex<ChangeId>,
        contents: F,
    ) -> std::result::Result<(), E>
    where
        E: From<std::io::Error>,
        F: FnOnce(&mut [u8]) -> std::result::Result<(), E>,
    {
        let mut buf = vec![0; key.end - key.start];
        contents(&mut buf)?;
        self.starts.push((self.text.len(), key.change));
        if !buf.is_empty() {
            self.new_line = buf.ends_with(b"\n");
        }
        self.text.extend_from_slice(&buf);
        Ok(())
    }

    fn output_conflict_marker<C: ChangeStore>(
        &mut self,
        marker: &str,
        id: usize,
        sides: Option<(&C, &[&Hash])>,
    ) -> std::result::Result<(), std::io::Error> {
        use std::io::Write;
        if !self.new_line {
            self.text.push(b'\n');
        }
        self.starts.push((self.text.len(), ChangeId::ROOT));
        write!(self.text, "{marker} {id}")?;
        if let Some((changes, sides)) = sides {
            for side in sides {
                let h = side.to_base32();
                write!(
                    self.text,
                    " [{} {}]",
                    h.split_at(8).0,
                    pc::vertex_buffer::change_message(changes, side)
                )?;
            }
        }
        self.text.push(b'\n');
        self.new_line = true;
        Ok(())
    }
}

impl Engine {
    /// Create a store at `root` with a fresh store id.
    pub fn init(root: &Path) -> Result<Engine> {
        Self::init_with_id(root, &StoreId::generate()?)
    }

    /// Create a store whose root change derives from `store_id`.
    pub fn init_with_id(root: &Path, store_id: &StoreId) -> Result<Engine> {
        let dot = dot_dir(root);
        if dot.join("pristine").exists() {
            return Self::open(root);
        }
        fs::create_dir_all(dot.join("pristine"))?;
        fs::create_dir_all(dot.join("changes"))?;
        let pristine = e!(
            "open pristine",
            Pristine::new(dot.join("pristine").join("db"))
        )?;
        let changes = ChangeFiles::from_root(root, 256);
        let mut root_change = root_change(store_id);
        let hash = e!(
            "save root change",
            changes.save_change(&mut root_change, |_, _| Ok::<
                _,
                pc::changestore::filesystem::Error,
            >(()))
        )?;
        let txn = e!("begin", pristine.arc_txn_begin())?;
        {
            let mut t = txn.write();
            let channel = e!("create channel", t.open_or_create_channel(&channel_name()))?;
            e!("set channel", t.set_current_channel(CHANNEL))?;
            e!(
                "apply root change",
                t.apply_change(&changes, &mut *channel.write(), &hash)
            )?;
        }
        e!("commit", txn.commit())?;
        OPENS.fetch_add(1, Ordering::Relaxed);
        Ok(Engine {
            root: root.to_path_buf(),
            pristine,
            changes,
            held: Mutex::new(Weak::new()),
            store_id: std::sync::OnceLock::new(),
        })
    }

    /// Open the store at `root`.
    pub fn open(root: &Path) -> Result<Engine> {
        let dot = dot_dir(root);
        if !dot.join("pristine").is_dir() {
            if root.join(".jj").is_dir() {
                return Err(Error::new(jj_store_message(root)));
            }
            return Err(Error::new(format!(
                "Not a runes store: {} (create one with `runes store init`)",
                root.display()
            )));
        }
        let pristine = e!(
            "open pristine",
            Pristine::new(dot.join("pristine").join("db"))
        )?;
        OPENS.fetch_add(1, Ordering::Relaxed);
        Ok(Engine {
            root: root.to_path_buf(),
            pristine,
            changes: ChangeFiles::from_root(root, 256),
            held: Mutex::new(Weak::new()),
            store_id: std::sync::OnceLock::new(),
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Take the store's write lock, waiting for another writer to finish.
    pub fn lock_write(&self) -> Result<WriteLock> {
        let mut held = self.held.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(file) = held.upgrade() {
            return Ok(WriteLock { _file: file });
        }
        let path = dot_dir(&self.root).join(LOCK_FILE);
        let file = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)?;
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            // SAFETY: flock on a descriptor this function owns.
            let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) };
            if rc != 0 {
                return Err(Error::new(format!(
                    "lock {}: {}",
                    path.display(),
                    std::io::Error::last_os_error()
                )));
            }
        }
        let file = Arc::new(file);
        *held = Arc::downgrade(&file);
        Ok(WriteLock { _file: file })
    }

    fn txn(&self) -> Result<(Txn, Channel)> {
        let txn = e!("begin", self.pristine.arc_txn_begin())?;
        let channel = e!("load channel", txn.read().load_channel(channel_name()))?
            .ok_or_else(|| Error::new("the store has no main channel"))?;
        Ok((txn, channel))
    }

    fn read_txn(
        &self,
    ) -> Result<(
        ArcTxn<pc::pristine::sanakirja::Txn>,
        ChannelRef<pc::pristine::sanakirja::Txn>,
    )> {
        let txn = ArcTxn::new(e!("begin", self.pristine.txn_begin())?);
        let channel = e!("load channel", txn.read().load_channel(channel_name()))?
            .ok_or_else(|| Error::new("the store has no main channel"))?;
        Ok((txn, channel))
    }

    /// Whether the engine tracks `path`.
    pub fn is_tracked(&self, path: &Path) -> Result<bool> {
        let (txn, _) = self.read_txn()?;
        let path = internal(path)?;
        let tracked = e!("is_tracked", txn.read().is_tracked(&path))?;
        Ok(tracked)
    }

    /// Every tracked file (not directory), store-relative.
    pub fn tracked_files(&self) -> Result<Vec<PathBuf>> {
        let (txn, _) = self.read_txn()?;
        let t = txn.read();
        let mut out = Vec::new();
        for item in t.iter_working_copy() {
            let (inode, name, is_dir) = e!("tree", item)?;
            let _ = inode;
            if !is_dir {
                out.push(PathBuf::from(name));
            }
        }
        Ok(out)
    }

    /// The text `path` holds in the channel, or `None` when it is not tracked
    /// or was never recorded.
    pub fn recorded_text(&self, path: &Path) -> Result<Option<String>> {
        let (txn, channel) = self.read_txn()?;
        let Some(pos) = Self::file_vertex(&txn, &internal(path)?)? else {
            return Ok(None);
        };
        let mut out = LineCapture::default();
        e!(
            "output file",
            pc::output::output_file(&self.changes, &txn, &channel, pos, &mut out)
        )?;
        Ok(Some(String::from_utf8_lossy(&out.text).into_owned()))
    }

    /// The file's inode vertex, looked up through the tree table.
    fn file_vertex<T: TreeTxnT>(txn: &ArcTxn<T>, path: &str) -> Result<Option<Position<ChangeId>>> {
        let t = txn.read();
        let inode = match pc::fs::find_inode(&*t, path) {
            Ok(inode) => inode,
            Err(_) => return Ok(None),
        };
        let pos = e!("inodes", t.get_inodes(&inode, None))?.copied();
        Ok(pos)
    }

    /// Whether the file on disk differs from its recorded text (an untracked
    /// file that exists counts as modified; a missing tracked one too).
    pub fn is_modified(&self, path: &Path) -> Result<bool> {
        let disk = fs::read(self.root.join(path)).ok();
        let recorded = self.recorded_text(path)?;
        Ok(match (disk, recorded) {
            (None, None) => false,
            (Some(disk), Some(rec)) => disk != rec.as_bytes(),
            _ => true,
        })
    }

    /// The unrecorded edit of `path`: its recorded text against the file on
    /// disk.
    pub fn diff(&self, path: &Path) -> Result<FileDiff> {
        let before = self.recorded_text(path)?;
        let after = fs::read_to_string(self.root.join(path)).ok();
        Ok(FileDiff::new(path, before, after))
    }

    /// Record the named paths only, one change. A path missing on disk that
    /// the engine tracks is recorded as deleted. Returns `None` when nothing
    /// changed.
    pub fn record(
        &self,
        lock: &WriteLock,
        paths: &[PathBuf],
        meta: &ChangeMeta,
    ) -> Result<Option<ChangeHash>> {
        let mut out = self.record_each(lock, &[(paths.to_vec(), meta.clone())])?;
        Ok(out.pop().flatten())
    }

    /// Record several groups of paths, one change per group, applied in
    /// order in one transaction.
    pub fn record_each(
        &self,
        _lock: &WriteLock,
        groups: &[(Vec<PathBuf>, ChangeMeta)],
    ) -> Result<Vec<Option<ChangeHash>>> {
        self.check_drafts_behind(groups.iter().flat_map(|(paths, _)| paths))?;
        let (txn, channel) = self.txn()?;
        let wc = WorkingCopy::from_root(&self.root);
        let mut out = Vec::new();
        for (paths, meta) in groups {
            out.push(self.record_group(&txn, &channel, &wc, paths, meta, None)?);
        }
        // Before the commit: a hash noted for a change that never lands is
        // harmless, a change that lands unnoted would never be signed.
        self.note_recorded_here(out.iter().flatten())?;
        crash_point("before-commit");
        e!("commit", txn.commit())?;
        Ok(out)
    }

    /// [`Engine::record`] with the change dated `secs` (seconds since the
    /// epoch) instead of now: for replaying history that keeps its dates
    /// (the jj migration, rn-uf6). The change is not noted as recorded
    /// here, so a later push never signs it: nobody signed that history.
    pub fn record_dated(
        &self,
        _lock: &WriteLock,
        paths: &[PathBuf],
        meta: &ChangeMeta,
        secs: i64,
    ) -> Result<Option<ChangeHash>> {
        self.check_drafts_behind(paths.iter())?;
        let (txn, channel) = self.txn()?;
        let wc = WorkingCopy::from_root(&self.root);
        let out = self.record_group(&txn, &channel, &wc, paths, meta, Some(secs))?;
        e!("commit", txn.commit())?;
        Ok(out)
    }

    fn record_group(
        &self,
        txn: &Txn,
        channel: &Channel,
        wc: &WorkingCopy,
        paths: &[PathBuf],
        meta: &ChangeMeta,
        secs: Option<i64>,
    ) -> Result<Option<ChangeHash>> {
        let mut present = Vec::new();
        let mut deleted_parents = BTreeSet::new();
        for path in paths {
            let name = internal(path)?;
            let full = self.root.join(path);
            if full.exists() {
                self.track(txn, &name, full.is_dir())?;
                present.push(name);
            } else if e!("is_tracked", txn.read().is_tracked(&name))? {
                e!("remove", txn.write().remove_file(&name))?;
                let parent = Path::new(&name)
                    .parent()
                    .map(|p| p.to_string_lossy().to_string())
                    .unwrap_or_default();
                deleted_parents.insert(parent);
            }
        }
        let mut builder = pc::RecordBuilder::new();
        builder.ignore_missing = true;
        builder.force_rediff = true;
        for prefix in &present {
            e!(
                "record",
                builder.record(
                    txn.clone(),
                    pc::Algorithm::default(),
                    false,
                    &pc::DEFAULT_SEPARATOR,
                    channel.clone(),
                    wc,
                    &self.changes,
                    prefix,
                    1,
                )
            )?;
        }
        // A scoped record with `ignore_missing` does not see deletions: the
        // parent directory is recorded alone (shallow) to pick them up.
        builder.ignore_missing = false;
        builder.shallow = true;
        for parent in &deleted_parents {
            e!(
                "record deletion",
                builder.record(
                    txn.clone(),
                    pc::Algorithm::default(),
                    false,
                    &pc::DEFAULT_SEPARATOR,
                    channel.clone(),
                    wc,
                    &self.changes,
                    parent,
                    1,
                )
            )?;
        }
        let recorded = builder.finish();
        let stats = recorded.take_stat_updates();
        if recorded.actions.is_empty() {
            return Ok(None);
        }
        let actions = recorded
            .actions
            .into_iter()
            .map(|a| e!("globalize", a.globalize(&*txn.read())))
            .collect::<Result<Vec<_>>>()?;
        let contents = std::mem::take(&mut *recorded.contents.lock());
        let header = ChangeHeader {
            message: meta.message.clone(),
            description: meta.batch.as_ref().map(|tag| format!("batch {tag}")),
            timestamp: secs.map_or_else(jiff::Timestamp::now, timestamp),
            authors: meta.authors.iter().map(Author::to_pijul).collect(),
        };
        let mut change = e!(
            "make change",
            Change::make_change(&*txn.read(), channel, actions, contents, header, Vec::new())
        )?;
        let hash = e!(
            "save change",
            self.changes.save_change(&mut change, |_, _| Ok::<
                _,
                pc::changestore::filesystem::Error,
            >(()))
        )?;
        crash_point("after-save");
        e!(
            "apply",
            txn.write()
                .apply_local_change(channel, &change, &hash, &recorded.updatables)
        )?;
        e!(
            "stat cache",
            pc::record::update_stat_cache(&mut *txn.write(), &stats, false)
        )?;
        crash_point("after-apply");
        Ok(Some(ChangeHash(hash)))
    }

    /// Add `path` and its ancestors to the tree, if they are not there yet.
    fn track(&self, txn: &Txn, path: &str, is_dir: bool) -> Result<()> {
        let mut t = txn.write();
        if e!("is_tracked", t.is_tracked(path))? {
            return Ok(());
        }
        let mut prefix = String::new();
        let parts: Vec<&str> = path.split('/').collect();
        for (i, part) in parts.iter().enumerate() {
            if !prefix.is_empty() {
                prefix.push('/');
            }
            prefix.push_str(part);
            let last = i + 1 == parts.len();
            if e!("is_tracked", t.is_tracked(&prefix))? {
                continue;
            }
            match t.add(&prefix, !last || is_dir, 0) {
                Ok(_) | Err(pc::FsError::AlreadyInRepo(_)) => {}
                Err(err) => return Err(Error::new(format!("add {prefix}: {err}"))),
            }
        }
        Ok(())
    }

    /// Move `from` to `to`, on disk and in the engine's tree. The next record
    /// of `to` records a native move, so the file keeps its history.
    pub fn move_path(&self, _lock: &WriteLock, from: &Path, to: &Path) -> Result<()> {
        let (src, dst) = (internal(from)?, internal(to)?);
        let (full_from, full_to) = (self.root.join(from), self.root.join(to));
        if full_from.exists() {
            if let Some(parent) = full_to.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::rename(&full_from, &full_to)?;
        }
        let (txn, _) = self.txn()?;
        if e!("is_tracked", txn.read().is_tracked(&src))? {
            if let Some(parent) = Path::new(&dst).parent() {
                let parent = parent.to_string_lossy();
                if !parent.is_empty() {
                    self.track(&txn, &parent, true)?;
                }
            }
            e!("move", txn.write().move_file(&src, &dst, 0))?;
        }
        e!("commit", txn.commit())?;
        Ok(())
    }

    /// Find moves made outside Runes (a shell `mv`): a tracked file missing
    /// on disk whose recorded text has the same identity (`id_of`) as an
    /// untracked file. Only `dirs` are searched, never the whole store. The
    /// moves are applied to the tree; the next record of each `to` records
    /// them.
    pub fn infer_moves(
        &self,
        lock: &WriteLock,
        dirs: &[PathBuf],
        id_of: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Vec<InferredMove>> {
        let mut missing: HashMap<String, PathBuf> = HashMap::new();
        let mut untracked: Vec<(String, PathBuf)> = Vec::new();
        {
            let (txn, _) = self.read_txn()?;
            let t = txn.read();
            for dir in dirs {
                let dir_name = internal(dir)?;
                // Tracked files under `dir` that are gone from disk.
                if let Ok(inode) = pc::fs::find_inode(&*t, &dir_name) {
                    for child in pc::fs::working_copy_children(&*t, inode)
                        .map_err(|e| Error::new(format!("tree: {e}")))?
                    {
                        let (name, _) = e!("tree", child)?;
                        let rel = dir.join(name.as_str());
                        if !self.root.join(&rel).exists() {
                            missing.insert(internal(&rel)?, rel);
                        }
                    }
                }
                // Untracked files on disk under `dir`.
                for entry in fs::read_dir(self.root.join(dir))
                    .into_iter()
                    .flatten()
                    .flatten()
                {
                    if !entry.file_type().is_ok_and(|k| k.is_file()) {
                        continue;
                    }
                    let rel = dir.join(entry.file_name());
                    let name = internal(&rel)?;
                    if !e!("is_tracked", t.is_tracked(&name))? {
                        if let Some(id) = fs::read_to_string(entry.path())
                            .ok()
                            .and_then(|text| id_of(&text))
                        {
                            untracked.push((id, rel));
                        }
                    }
                }
            }
        }
        let mut moves = Vec::new();
        for (from_name, from) in &missing {
            let Some(text) = self.recorded_text(from)? else {
                continue;
            };
            let Some(id) = id_of(&text) else { continue };
            let candidates: Vec<&PathBuf> = untracked
                .iter()
                .filter(|(other, _)| *other == id)
                .map(|(_, p)| p)
                .collect();
            if let [to] = candidates[..] {
                let _ = from_name;
                moves.push(InferredMove {
                    from: from.clone(),
                    to: to.clone(),
                });
            }
        }
        for mv in &moves {
            self.move_path(lock, &mv.from, &mv.to)?;
        }
        Ok(moves)
    }

    /// Paths the working copy changed, found by a full record that is not
    /// kept (stat cache first, then content). Deleted tracked files count.
    pub fn changed_paths(&self) -> Result<Vec<PathBuf>> {
        let (txn, channel) = self.txn()?;
        let wc = WorkingCopy::from_root(&self.root);
        // Untracked runes are not in the tree yet: add them so record sees them.
        let mut added = Vec::new();
        walk_md(&self.root, &self.root, &mut added)?;
        for rel in &added {
            let name = internal(rel)?;
            if !e!("is_tracked", txn.read().is_tracked(&name))? {
                self.track(&txn, &name, false)?;
            }
        }
        let mut builder = pc::RecordBuilder::new();
        e!(
            "record",
            builder.record(
                txn.clone(),
                pc::Algorithm::default(),
                false,
                &pc::DEFAULT_SEPARATOR,
                channel.clone(),
                &wc,
                &self.changes,
                "",
                1,
            )
        )?;
        let recorded = builder.finish();
        let mut out = BTreeSet::new();
        for action in recorded.actions {
            let global = e!("globalize", action.globalize(&*txn.read()))?;
            let hunk: Hunk<Option<Hash>, pc::change::Local> = global;
            let path = match &hunk {
                Hunk::FileMove { path, .. }
                | Hunk::FileDel { path, .. }
                | Hunk::FileUndel { path, .. }
                | Hunk::FileAdd { path, .. } => path.clone(),
                Hunk::Edit { local, .. } | Hunk::Replacement { local, .. } => local.path.clone(),
                _ => continue,
            };
            if !path.is_empty() && !self.root.join(&path).is_dir() {
                out.insert(PathBuf::from(path));
            }
        }
        // Dropped without commit: nothing of this record is kept.
        drop(txn);
        Ok(out.into_iter().collect())
    }

    /// Delete `path` on disk and record the deletion.
    pub fn delete_path(
        &self,
        lock: &WriteLock,
        path: &Path,
        meta: &ChangeMeta,
    ) -> Result<Option<ChangeHash>> {
        let full = self.root.join(path);
        if full.is_file() {
            fs::remove_file(&full)?;
        }
        self.record(lock, &[path.to_path_buf()], meta)
    }

    fn info(&self, hash: Hash, with_paths: bool) -> Result<ChangeInfo> {
        let damaged =
            |e: &dyn std::fmt::Display| self.note_damaged(ChangeHash(hash), &e.to_string());
        let (header, deps, paths) = if with_paths {
            let change = self.changes.get_change(&hash).map_err(|e| damaged(&e))?;
            let paths = change_paths(&change);
            (
                change.hashed.header.clone(),
                change.hashed.dependencies.clone(),
                paths,
            )
        } else {
            let header = self.changes.get_header(&hash).map_err(|e| damaged(&e))?;
            (header, Vec::new(), Vec::new())
        };
        // Messages and paths may come from any peer: control characters are
        // escaped here, before anything shows them (rn-esd review finding 10).
        use crate::authorship::{escape, escape_lines};
        Ok(ChangeInfo {
            hash: ChangeHash(hash),
            authors: header.authors.iter().map(Author::from_pijul).collect(),
            timestamp: header.timestamp.as_second(),
            message: escape_lines(&header.message),
            deps: deps.into_iter().map(ChangeHash).collect(),
            paths: paths.iter().map(|p| escape(p)).collect(),
            batch: header
                .description
                .as_deref()
                .and_then(|d| d.strip_prefix("batch "))
                .map(escape),
        })
    }

    /// The channel's changes, newest first. `with_paths` reads each change
    /// in full to list the paths it touches.
    pub fn log(&self, limit: usize, with_paths: bool) -> Result<Vec<ChangeInfo>> {
        let hashes = {
            let (txn, channel) = self.read_txn()?;
            let t = txn.read();
            let mut hashes = Vec::new();
            for item in e!("log", t.reverse_log(&*channel.read(), None))?.take(limit) {
                let (_, (hash, _)) = e!("log", item)?;
                hashes.push(Hash::from(hash));
            }
            hashes
        };
        let mut out = Vec::new();
        for hash in hashes {
            let info = self.info(hash, with_paths)?;
            if !(claims_bookkeeping(&info) && self.is_bookkeeping(info.hash)?) {
                out.push(info);
            }
        }
        Ok(out)
    }

    /// Whether change `hash` is one of Runes' own bookkeeping changes, as
    /// Runes would build it (see [`is_genuine_bookkeeping`]).
    pub fn is_bookkeeping(&self, hash: ChangeHash) -> Result<bool> {
        let change = e!("read change", self.changes.get_change(&hash.0))?;
        Ok(is_genuine_bookkeeping(
            &change,
            &hash.0,
            self.store_id()?.epoch_year,
        ))
    }

    /// The store's id, read back from its root change (the first change of
    /// the channel).
    pub fn store_id(&self) -> Result<StoreId> {
        if let Some(id) = self.store_id.get() {
            return Ok(*id);
        }
        let id = self.read_store_id()?;
        Ok(*self.store_id.get_or_init(|| id))
    }

    fn read_store_id(&self) -> Result<StoreId> {
        let root = {
            let (txn, channel) = self.read_txn()?;
            let t = txn.read();
            let first = e!("log", t.log(&*channel.read(), 0))?.next();
            match first {
                Some(item) => Hash::from(e!("log", item)?.1 .0),
                None => return Err(Error::new("the store has no root change")),
            }
        };
        let change = e!("read root change", self.changes.get_change(&root))?;
        let bytes: [u8; 32] = change.contents.as_slice().try_into().map_err(|_| {
            Error::new("the store's root change was not made by Runes (no store id)")
        })?;
        if change.hashed.header.message != ROOT_MESSAGE {
            return Err(Error::new("the store's root change was not made by Runes"));
        }
        let year = change
            .hashed
            .header
            .timestamp
            .to_zoned(jiff::tz::TimeZone::UTC)
            .year();
        Ok(StoreId::new(bytes, year))
    }

    /// The root change's hash and its root directory's inode position.
    fn root_inode(&self, txn: &Txn, channel: &Channel) -> Result<Position<Option<Hash>>> {
        let t = txn.read();
        let first = e!("log", t.log(&*channel.read(), 0))?.next();
        let hash = match first {
            Some(item) => Hash::from(e!("log", item)?.1 .0),
            None => return Err(Error::new("the store has no root change")),
        };
        Ok(Position {
            change: Some(hash),
            pos: ChangePosition(1u64.into()),
        })
    }

    /// Create directory `path` by its own fixed-content change (rn-ypb): the
    /// change holds only the directory, author `runes`, the given message and
    /// timestamp, no signature, and depends only on the change that created
    /// the parent directory. Every replica that creates the same directory
    /// under the same parent makes the identical change, so syncing them
    /// gives no name conflict. The parent must already be tracked (or be the
    /// store root).
    ///
    /// Returns the change that introduced the directory. A directory already
    /// tracked is left alone, whatever change made it. Safe to repeat, and
    /// to race with another process: the change file has fixed bytes, and
    /// the write lock serializes applying it.
    pub fn ensure_dir(
        &self,
        lock: &WriteLock,
        path: &Path,
        message: &str,
        secs: i64,
    ) -> Result<ChangeHash> {
        self.ensure_entry(lock, path, message, secs, None)
    }

    /// [`Engine::ensure_dir`] for a text file: the change creating `path`
    /// empty (UTF-8), the same on every replica, so two replicas that
    /// both write the file first edit one file (an order conflict, shown
    /// with markers) instead of each adding their own (a name conflict,
    /// one side hidden; rn-esd review finding 8). A file already on disk
    /// keeps its text, recorded later as an edit of the empty file.
    pub fn ensure_file(
        &self,
        lock: &WriteLock,
        path: &Path,
        message: &str,
        secs: i64,
    ) -> Result<ChangeHash> {
        let utf8: pc::Encoding =
            serde_json::from_str("\"UTF-8\"").map_err(|e| Error::new(format!("encoding: {e}")))?;
        self.ensure_entry(lock, path, message, secs, Some(utf8))
    }

    fn ensure_entry(
        &self,
        _lock: &WriteLock,
        path: &Path,
        message: &str,
        secs: i64,
        file: Option<pc::Encoding>,
    ) -> Result<ChangeHash> {
        let name = internal(path)?;
        let full = self.root.join(path);
        if file.is_none() {
            fs::create_dir_all(&full)?;
        } else if !full.exists() {
            fs::write(&full, "")?;
        }
        let (txn, channel) = self.txn()?;
        if let Some(pos) = Self::file_vertex(&txn, &name)? {
            let hash: Hash = e!("external", txn.read().get_external(&pos.change))?.into();
            return Ok(ChangeHash(hash));
        }
        let parent_name = Path::new(&name)
            .parent()
            .map(|p| p.to_string_lossy().to_string())
            .unwrap_or_default();
        let parent = if parent_name.is_empty() {
            self.root_inode(&txn, &channel)?
        } else {
            let pos = Self::file_vertex(&txn, &parent_name)?.ok_or_else(|| {
                Error::new(format!(
                    "{parent_name} must be recorded before {name} is created in it"
                ))
            })?;
            let hash: Hash = e!("external", txn.read().get_external(&pos.change))?.into();
            Position {
                change: Some(hash),
                pos: pos.pos,
            }
        };
        let basename = Path::new(&name)
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_default();
        let is_dir = file.is_none();
        let mut change = entry_change(parent, &basename, &name, fixed_header(message, secs), file);
        let hash = e!(
            "save change",
            self.changes.save_change(&mut change, |_, _| Ok::<
                _,
                pc::changestore::filesystem::Error,
            >(()))
        )?;
        if e!("has", txn.read().has_change(&channel, &hash))?.is_none() {
            // Bind the directory's inode in the tree (an existing untracked
            // entry, else a new one) to the change's inode vertex.
            let inode = {
                let mut t = txn.write();
                match pc::fs::find_inode(&*t, &name) {
                    Ok(inode) => inode,
                    Err(_) if is_dir => e!("add dir", t.add_dir(&name, 0))?,
                    Err(_) => e!("add file", t.add_file(&name, 0))?,
                }
            };
            let mut updates = HashMap::new();
            updates.insert(
                0,
                pc::InodeUpdate::Add {
                    pos: ChangePosition(DIR_INODE_POS.into()),
                    inode,
                },
            );
            e!(
                "apply",
                txn.write()
                    .apply_local_change(&channel, &change, &hash, &updates)
            )?;
        } else {
            // In the channel but missing from the tree: write it out.
            let wc = WorkingCopy::from_root(&self.root);
            e!(
                "output",
                pc::output::output_repository_no_pending(
                    &wc,
                    &self.changes,
                    &txn,
                    &channel,
                    &name,
                    true,
                    None,
                    1,
                    0
                )
            )?;
        }
        e!("commit", txn.commit())?;
        Ok(ChangeHash(hash))
    }

    /// Files whose unrecorded edit a pull kept while applying changes to the
    /// file underneath it (store-relative). Recording such a draft as it is
    /// would undo the pulled changes, so [`Engine::record_each`] refuses it
    /// until the draft equals the recorded text again or is accepted with
    /// [`Engine::accept_drafts_behind`]. Until fold (rn-ghj) merges drafts
    /// over pulled changes, this is what keeps them from being lost.
    pub fn drafts_behind(&self) -> Result<Vec<PathBuf>> {
        match fs::read_to_string(dot_dir(&self.root).join(DRAFTS_BEHIND)) {
            Ok(text) => Ok(text
                .lines()
                .filter(|l| !l.is_empty())
                .map(PathBuf::from)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(e.into()),
        }
    }

    fn set_drafts_behind(&self, paths: &BTreeSet<PathBuf>) -> Result<()> {
        let file = dot_dir(&self.root).join(DRAFTS_BEHIND);
        if paths.is_empty() {
            return match fs::remove_file(&file) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.into()),
                _ => Ok(()),
            };
        }
        let text: String = paths
            .iter()
            .map(|p| format!("{}\n", p.to_string_lossy()))
            .collect();
        let tmp = file.with_extension(format!("tmp{}", std::process::id()));
        fs::write(&tmp, text)?;
        fs::rename(&tmp, &file)?;
        Ok(())
    }

    /// Mark `paths` as holding a draft behind pulled changes.
    pub(crate) fn mark_drafts_behind(&self, _lock: &WriteLock, paths: &[PathBuf]) -> Result<()> {
        if paths.is_empty() {
            return Ok(());
        }
        let mut all: BTreeSet<PathBuf> = self.drafts_behind()?.into_iter().collect();
        all.extend(paths.iter().cloned());
        self.set_drafts_behind(&all)
    }

    /// Accept the drafts at `paths` as they are now, over the pulled
    /// changes beneath them: the next record of them may undo those changes.
    pub fn accept_drafts_behind(&self, _lock: &WriteLock, paths: &[PathBuf]) -> Result<()> {
        let mut all: BTreeSet<PathBuf> = self.drafts_behind()?.into_iter().collect();
        let before = all.len();
        for p in paths {
            all.remove(p);
        }
        if all.len() != before {
            self.set_drafts_behind(&all)?;
        }
        Ok(())
    }

    /// Refuse to record a draft that a pull left behind (see
    /// [`Engine::drafts_behind`]); forget those whose file now matches the
    /// recorded text or is gone.
    fn check_drafts_behind<'a>(&self, paths: impl Iterator<Item = &'a PathBuf>) -> Result<()> {
        let behind: BTreeSet<PathBuf> = self.drafts_behind()?.into_iter().collect();
        if behind.is_empty() {
            return Ok(());
        }
        let mut cleared = BTreeSet::new();
        let mut refused = Vec::new();
        for path in paths {
            let rel = PathBuf::from(internal(path)?);
            if !behind.contains(&rel) {
                continue;
            }
            let disk = fs::read_to_string(self.root.join(&rel)).ok();
            if disk.is_none() || disk == self.recorded_text(&rel)? {
                cleared.insert(rel);
            } else {
                refused.push(rel.display().to_string());
            }
        }
        if !cleared.is_empty() {
            let rest = behind.difference(&cleared).cloned().collect();
            self.set_drafts_behind(&rest)?;
        }
        if refused.is_empty() {
            return Ok(());
        }
        Err(Error::new(format!(
            "{} changed underneath your uncommitted edit: a pull applied changes to it \
             after you began editing, and recording your edit as it is would undo them. \
             The pulled text is what `runes diff` compares against. Fold the pulled \
             changes into your edit (or discard your edit), then commit; to record your \
             edit over them anyway, commit with --over-pulled.",
            refused.join(", ")
        )))
    }

    /// Note changes recorded in this store, so that only they are signed
    /// at push: a change that arrived from a peer naming my key must never
    /// get my signature. The list is local (under `.pijul`, never sent).
    fn note_recorded_here<'a>(&self, hashes: impl Iterator<Item = &'a ChangeHash>) -> Result<()> {
        let lines: String = hashes.map(|h| format!("{h}\n")).collect();
        if lines.is_empty() {
            return Ok(());
        }
        let mut f = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dot_dir(&self.root).join(RECORDED_HERE))?;
        std::io::Write::write_all(&mut f, lines.as_bytes())?;
        Ok(())
    }

    /// Changes recorded in this store (see [`Engine::note_recorded_here`]).
    pub fn recorded_here(&self) -> Result<BTreeSet<ChangeHash>> {
        match fs::read_to_string(dot_dir(&self.root).join(RECORDED_HERE)) {
            Ok(text) => Ok(text.lines().filter_map(ChangeHash::parse).collect()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(BTreeSet::new()),
            Err(e) => Err(e.into()),
        }
    }

    /// Where the change file of `hash` lives in this store.
    #[doc(hidden)]
    pub fn change_file(&self, hash: ChangeHash) -> PathBuf {
        self.changes.filename(&hash.0)
    }

    /// A change's header, dependencies and whether it carries metadata or
    /// an unhashed section.
    pub fn change_shape(&self, hash: ChangeHash) -> Result<ChangeShape> {
        let change = e!("read change", self.changes.get_change(&hash.0))?;
        Ok(ChangeShape {
            info: self.info(hash.0, true)?,
            metadata_empty: change.hashed.metadata.is_empty(),
            unhashed: change.unhashed.is_some(),
        })
    }

    /// Changes that touched `path`'s file, newest first: its own history,
    /// across moves, read from the touched-files table (cost grows with the
    /// file's history, not the store's).
    pub fn history(&self, path: &Path, limit: usize) -> Result<Vec<ChangeInfo>> {
        let ids = self.history_ids(path)?;
        let mut out = Vec::new();
        for (_, hash) in ids.into_iter().rev().take(limit) {
            out.push(self.info(hash, false)?);
        }
        Ok(out)
    }

    /// (channel position, hash) of each change touching `path`, oldest first.
    fn history_ids(&self, path: &Path) -> Result<Vec<(u64, Hash)>> {
        let (txn, channel) = self.read_txn()?;
        let Some(pos) = Self::file_vertex(&txn, &internal(path)?)? else {
            return Ok(Vec::new());
        };
        let t = txn.read();
        let ch = channel.read();
        let mut ids = BTreeMap::new();
        // Creation and moves touch the parent directories, not the file: they
        // show as the file's name edges (alive or deleted), whose introducing
        // changes are found from its inode vertex.
        let mut name_changes = vec![pos.change];
        let inode_vertex = Vertex {
            change: pos.change,
            start: pos.pos,
            end: pos.pos,
        };
        for edge in e!(
            "graph",
            pc::pristine::iter_adjacent(
                &*t,
                t.graph(&ch),
                inode_vertex,
                EdgeFlags::FOLDER | EdgeFlags::PARENT,
                EdgeFlags::all()
            )
        )? {
            let edge = e!("graph", edge)?;
            if edge.flag().contains(EdgeFlags::FOLDER | EdgeFlags::PARENT) {
                name_changes.push(edge.introduced_by());
                name_changes.push(edge.dest().change);
            }
        }
        for change in name_changes {
            if change.is_root() {
                continue;
            }
            if let Some(n) = e!("changeset", t.get_changeset(t.changes(&ch), &change))? {
                ids.insert(u64::from(*n), change);
            }
        }
        for item in e!("touched", t.iter_touched(&pos))? {
            let (p, change) = e!("touched", item)?;
            if *p != pos {
                break;
            }
            if let Some(n) = e!("changeset", t.get_changeset(t.changes(&ch), change))? {
                ids.insert(u64::from(*n), *change);
            }
        }
        let mut out = Vec::new();
        for (n, id) in ids {
            let hash: Hash = e!("external", t.get_external(&id))?.into();
            out.push((n, hash));
        }
        Ok(out)
    }

    /// Resolve a change hash or unique prefix of one.
    pub fn resolve_change(&self, prefix: &str) -> Result<ChangeHash> {
        let (txn, _) = self.read_txn()?;
        let (hash, _) = txn
            .read()
            .hash_from_prefix(prefix)
            .map_err(|e| Error::new(format!("unknown change `{prefix}`: {e}")))?;
        Ok(ChangeHash(hash))
    }

    /// `path`'s text as of `change`'s position in the channel: after it when
    /// `inclusive`, else just before it. `None` when the file did not exist.
    ///
    /// Computed in a transaction that is never committed, by unrecording
    /// the file's own later changes (newest first), so the cost grows with
    /// the file's history. If one of them has dependents outside the file,
    /// every later change of the channel is unrecorded instead.
    pub fn file_at(
        &self,
        path: &Path,
        change: ChangeHash,
        inclusive: bool,
    ) -> Result<Option<String>> {
        // Rewinding costs one unrecord per later change of the file;
        // replaying costs the change's dependencies. Rewind only a short way.
        let later = {
            let history = self.history_ids(path)?;
            let (txn, channel) = self.txn()?;
            let t = txn.read();
            let target = t
                .get_internal(&change.0.into())
                .ok()
                .flatten()
                .copied()
                .and_then(|id| {
                    t.get_changeset(t.changes(&*channel.read()), &id)
                        .ok()
                        .flatten()
                })
                .map(|n| u64::from(*n));
            match target {
                Some(target) => history.iter().filter(|(n, _)| *n > target).count(),
                None => return Err(Error::new(format!("change {change} is not in this store"))),
            }
        };
        if later <= REWIND_MAX {
            let mut texts = self.rewind(path, &[(change, inclusive)])?;
            return Ok(texts.pop().flatten());
        }
        self.replay(path, change, inclusive)
    }

    /// The file's text at one change, built forward: the change (or, when
    /// not `inclusive`, only its dependencies) applied with everything it
    /// depends on to a scratch channel, in a transaction never committed.
    fn replay(&self, path: &Path, change: ChangeHash, inclusive: bool) -> Result<Option<String>> {
        let name = internal(path)?;
        let (txn, _) = self.txn()?;
        let Some(vertex) = Self::file_vertex(&txn, &name)? else {
            return Ok(None);
        };
        let scratch = self.scratch_at(&txn, change, inclusive)?;
        let text = self.output_vertex(&txn, &scratch, vertex)?;
        // Never committed: dropping the transaction discards the channel.
        drop(txn);
        Ok(text)
    }

    /// A scratch channel holding `change` (or only its dependencies) and
    /// everything it depends on.
    fn scratch_at(&self, txn: &Txn, change: ChangeHash, inclusive: bool) -> Result<Channel> {
        let scratch = e!(
            "scratch channel",
            txn.write()
                .open_or_create_channel(&pc::small_string::SmallString::from_str("runes-replay"))
        )?;
        e!(
            "replay",
            pc::apply::apply_change_rec(
                &self.changes,
                &mut *txn.write(),
                &mut *scratch.write(),
                &change.0,
                !inclusive,
            )
        )?;
        Ok(scratch)
    }

    /// The file's text after each of its last `limit` changes up to and
    /// including `at`, newest first: [`Engine::file_versions`] as of a past
    /// change. Far back, it rewinds a replayed channel rather than the tip.
    pub fn file_versions_at(
        &self,
        path: &Path,
        at: ChangeHash,
        limit: usize,
    ) -> Result<Vec<(ChangeInfo, Option<String>)>> {
        let (ids, later, infos) = self.history_until(path, at, limit)?;
        let points: Vec<(ChangeHash, bool)> = infos.iter().map(|c| (c.hash, true)).collect();
        let history: Vec<Hash> = ids.iter().map(|(_, h)| *h).collect();
        let (txn, channel) = self.txn()?;
        let texts = if later <= REWIND_MAX {
            self.rewind_on(&txn, &channel, path, &history, &points)?
        } else {
            let scratch = self.scratch_at(&txn, at, true)?;
            self.rewind_on(&txn, &scratch, path, &history, &points)?
        };
        drop(txn);
        Ok(infos.into_iter().zip(texts).collect())
    }

    /// [`Engine::history`] as of a past change: the file's last `limit`
    /// changes up to and including `at`, newest first.
    pub fn history_at(&self, path: &Path, at: ChangeHash, limit: usize) -> Result<Vec<ChangeInfo>> {
        Ok(self.history_until(path, at, limit)?.2)
    }

    /// The file's change ids, how many of them come after `at`, and the
    /// infos of the last `limit` up to `at`.
    #[allow(clippy::type_complexity)]
    fn history_until(
        &self,
        path: &Path,
        at: ChangeHash,
        limit: usize,
    ) -> Result<(Vec<(u64, Hash)>, usize, Vec<ChangeInfo>)> {
        let ids = self.history_ids(path)?;
        let target = {
            let (txn, channel) = self.read_txn()?;
            let t = txn.read();
            let id = e!("internal", t.get_internal(&at.0.into()))?
                .copied()
                .ok_or_else(|| Error::new(format!("change {at} is not in this store")))?;
            let n = e!(
                "changeset",
                t.get_changeset(t.changes(&*channel.read()), &id)
            )?
            .ok_or_else(|| Error::new(format!("change {at} is not in this store")))?;
            u64::from(*n)
        };
        let later = ids.iter().filter(|(n, _)| *n > target).count();
        let mut kept: Vec<Hash> = ids
            .iter()
            .filter(|(n, _)| *n <= target)
            .map(|(_, h)| *h)
            .collect();
        // Newest first, `limit` of them.
        kept.reverse();
        kept.truncate(limit);
        let infos: Vec<ChangeInfo> = kept
            .iter()
            .map(|h| self.info(*h, false))
            .collect::<Result<_>>()?;
        Ok((ids, later, infos))
    }

    /// The file's text after each of its last `limit` changes, newest first.
    pub fn file_versions(
        &self,
        path: &Path,
        limit: usize,
    ) -> Result<Vec<(ChangeInfo, Option<String>)>> {
        let history = self.history(path, limit)?;
        let points: Vec<(ChangeHash, bool)> = history.iter().map(|c| (c.hash, true)).collect();
        let texts = self.rewind(path, &points)?;
        Ok(history.into_iter().zip(texts).collect())
    }

    /// The file's text at each point (newest first), rewinding one
    /// uncommitted transaction.
    fn rewind(&self, path: &Path, points: &[(ChangeHash, bool)]) -> Result<Vec<Option<String>>> {
        let history: Vec<Hash> = self
            .history_ids(path)?
            .into_iter()
            .map(|(_, h)| h)
            .collect();
        let (txn, channel) = self.txn()?;
        let out = self.rewind_on(&txn, &channel, path, &history, points)?;
        // Never committed: dropping the transaction discards the rewind.
        drop(txn);
        Ok(out)
    }

    /// [`Engine::rewind`] on any channel of an open, never-committed
    /// transaction; `history` is the file's changes, in any order.
    fn rewind_on(
        &self,
        txn: &Txn,
        channel: &Channel,
        path: &Path,
        history: &[Hash],
        points: &[(ChangeHash, bool)],
    ) -> Result<Vec<Option<String>>> {
        let name = internal(path)?;
        let Some(vertex) = Self::file_vertex(txn, &name)? else {
            return Ok(points.iter().map(|_| None).collect());
        };
        let position = |hash: &Hash| -> Result<Option<u64>> {
            let t = txn.read();
            let Some(id) = e!("internal", t.get_internal(&hash.into()))?.copied() else {
                return Ok(None);
            };
            let n = e!(
                "changeset",
                t.get_changeset(t.changes(&*channel.read()), &id)
            )?;
            Ok(n.map(|n| u64::from(*n)))
        };
        // Changes still applied, newest last.
        let mut applied: Vec<(u64, Hash)> = Vec::new();
        for hash in history {
            if let Some(n) = position(hash)? {
                applied.push((n, *hash));
            }
        }
        applied.sort();
        let mut whole_channel = false;
        let mut out = Vec::new();
        for (change, inclusive) in points {
            let target = position(&change.0)?
                .ok_or_else(|| Error::new(format!("change {change} is not in this store")))?;
            let keep = |n: u64| if *inclusive { n <= target } else { n < target };
            while let Some(&(n, hash)) = applied.last() {
                if keep(n) {
                    break;
                }
                if !whole_channel && self.unrecord(txn, channel, &hash).is_err() {
                    whole_channel = true;
                }
                if whole_channel {
                    self.unrecord_tail(txn, channel, &keep)?;
                    applied.retain(|(n, _)| keep(*n));
                    break;
                }
                applied.pop();
            }
            out.push(self.output_vertex(txn, channel, vertex)?);
        }
        Ok(out)
    }

    fn unrecord(&self, txn: &Txn, channel: &Channel, hash: &Hash) -> Result<()> {
        let mut touched = Default::default();
        e!(
            "unrecord",
            txn.write()
                .unrecord(&self.changes, channel, hash, 0, &mut touched)
        )?;
        Ok(())
    }

    /// Unrecord every change of the channel whose position fails `keep`.
    fn unrecord_tail(
        &self,
        txn: &Txn,
        channel: &Channel,
        keep: &dyn Fn(u64) -> bool,
    ) -> Result<()> {
        let tail: Vec<Hash> = {
            let t = txn.read();
            let ch = channel.read();
            let mut tail = Vec::new();
            for item in e!("log", t.reverse_log(&*ch, None))? {
                let (n, (hash, _)) = e!("log", item)?;
                if keep(n) {
                    break;
                }
                tail.push(hash.into());
            }
            tail
        };
        for hash in tail {
            self.unrecord(txn, channel, &hash)?;
        }
        Ok(())
    }

    fn output_vertex(
        &self,
        txn: &Txn,
        channel: &Channel,
        vertex: Position<ChangeId>,
    ) -> Result<Option<String>> {
        let alive = {
            let t = txn.read();
            let ch = channel.read();
            let v = Vertex {
                change: vertex.change,
                start: vertex.pos,
                end: vertex.pos,
            };
            e!("graph", t.is_alive(&ch, &v))?
                && t.get_changeset(t.changes(&ch), &vertex.change)
                    .ok()
                    .flatten()
                    .is_some()
        };
        if !alive {
            return Ok(None);
        }
        let mut out = LineCapture::default();
        e!(
            "output file",
            pc::output::output_file(&self.changes, txn, channel, vertex, &mut out)
        )?;
        Ok(Some(String::from_utf8_lossy(&out.text).into_owned()))
    }

    /// The change that introduced each line of `path`'s recorded text, read
    /// from the graph in one output of the file.
    pub fn credit(&self, path: &Path) -> Result<Vec<Credit>> {
        let (txn, channel) = self.read_txn()?;
        let Some(pos) = Self::file_vertex(&txn, &internal(path)?)? else {
            return Ok(Vec::new());
        };
        let mut cap = LineCapture::default();
        e!(
            "output file",
            pc::output::output_file(&self.changes, &txn, &channel, pos, &mut cap)
        )?;
        // Line number at each byte offset where a vertex starts.
        let mut out: Vec<Credit> = Vec::new();
        let t = txn.read();
        let mut line = 0usize;
        let mut cursor = 0usize;
        for (i, (start, change)) in cap.starts.iter().enumerate() {
            let end = cap.starts.get(i + 1).map(|s| s.0).unwrap_or(cap.text.len());
            line += cap.text[cursor..*start]
                .iter()
                .filter(|b| **b == b'\n')
                .count();
            cursor = *start;
            let lines_in = cap.text[*start..end]
                .iter()
                .filter(|b| **b == b'\n')
                .count();
            if lines_in == 0 || change.is_root() {
                continue;
            }
            let hash: Hash = e!("external", t.get_external(change))?.into();
            let range = line..line + lines_in;
            match out.last_mut() {
                Some(last) if last.change.0 == hash && last.lines.end == range.start => {
                    last.lines.end = range.end
                }
                _ => out.push(Credit {
                    lines: range,
                    change: ChangeHash(hash),
                }),
            }
        }
        Ok(out)
    }

    /// Every file of the channel as a full library output writes it, from
    /// scratch into memory (the contract scoped records must meet).
    pub fn checkout(&self) -> Result<BTreeMap<String, Vec<u8>>> {
        use pc::working_copy::WorkingCopyRead;
        let (txn, channel) = self.txn()?;
        let mem = pc::working_copy::memory::Memory::new();
        e!(
            "output",
            pc::output::output_repository_no_pending(
                &mem,
                &self.changes,
                &txn,
                &channel,
                "",
                true,
                None,
                1,
                0
            )
        )?;
        // Never committed: the output's tree updates are discarded.
        drop(txn);
        let mut out = BTreeMap::new();
        for path in mem.list_files() {
            if e!("metadata", mem.file_metadata(&path))?.is_dir() {
                continue;
            }
            let mut buf = Vec::new();
            e!("read", mem.read_file(&path, &mut buf))?;
            out.insert(path, buf);
        }
        Ok(out)
    }

    /// Apply every change `other` has and this store lacks, then write the
    /// working copy. Overwrites unrecorded edits. Test support for
    /// cross-replica behaviour until rn-esd's exchange replaces it.
    #[doc(hidden)]
    pub fn apply_from(&self, _lock: &WriteLock, other: &Engine) -> Result<Vec<ChangeHash>> {
        let theirs: Vec<Hash> = {
            let (txn, channel) = other.read_txn()?;
            let t = txn.read();
            let mut v = Vec::new();
            for item in e!("log", t.log(&*channel.read(), 0))? {
                let (_, (hash, _)) = e!("log", item)?;
                v.push(Hash::from(hash));
            }
            v
        };
        let (txn, channel) = self.txn()?;
        let mut applied = Vec::new();
        for hash in theirs {
            if e!("has", txn.read().has_change(&channel, &hash))?.is_some() {
                continue;
            }
            let (src, dst) = (other.changes.filename(&hash), self.changes.filename(&hash));
            if !dst.exists() {
                if let Some(parent) = dst.parent() {
                    fs::create_dir_all(parent)?;
                }
                fs::copy(&src, &dst)?;
            }
            e!(
                "apply",
                txn.write()
                    .apply_change_rec(&self.changes, &mut *channel.write(), &hash)
            )?;
            applied.push(ChangeHash(hash));
        }
        let wc = WorkingCopy::from_root(&self.root);
        e!(
            "output",
            pc::output::output_repository_no_pending(
                &wc,
                &self.changes,
                &txn,
                &channel,
                "",
                true,
                None,
                1,
                0
            )
        )?;
        e!("commit", txn.commit())?;
        Ok(applied)
    }

    /// Where the channel stands.
    pub fn channel_position(&self) -> Result<LogPosition> {
        let (txn, channel) = self.read_txn()?;
        let t = txn.read();
        let ch = channel.read();
        let changes = e!("log", t.reverse_log(&*ch, None))?
            .next()
            .transpose()
            .map_err(|e| Error::new(format!("log: {e}")))?
            .map(|(n, _)| n + 1)
            .unwrap_or(0);
        let state = e!("state", t.current_state(&*ch))?.to_base32();
        Ok(LogPosition { changes, state })
    }
}

/// Every `.md` file under `dir`, relative to `root`, skipping dot-dirs.
fn walk_md(root: &Path, dir: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let name = entry.file_name();
        if name.to_string_lossy().starts_with('.') {
            continue;
        }
        let kind = entry.file_type()?;
        if kind.is_dir() {
            walk_md(root, &path, out)?;
        } else if path.extension().is_some_and(|e| e == "md") {
            if let Ok(rel) = path.strip_prefix(root) {
                out.push(rel.to_path_buf());
            }
        }
    }
    Ok(())
}

/// Test hook: with `RUNES_TEST_CRASH_AT=<step>`, the process kills itself
/// with SIGKILL at that step, like `kill -9` would.
fn crash_point(step: &str) {
    if std::env::var("RUNES_TEST_CRASH_AT").as_deref() == Ok(step) {
        #[cfg(unix)]
        // SAFETY: sending a signal to this process.
        unsafe {
            libc::kill(libc::getpid(), libc::SIGKILL);
        }
    }
}

thread_local! {
    static SHARED: std::cell::RefCell<HashMap<PathBuf, std::rc::Rc<Engine>>> =
        std::cell::RefCell::new(HashMap::new());
}

/// The engine of the store at `root`, opened at most once per thread: every
/// part of a command shares it.
pub fn shared(root: &Path) -> Result<std::rc::Rc<Engine>> {
    if let Some(engine) = SHARED.with(|m| m.borrow().get(root).cloned()) {
        return Ok(engine);
    }
    let engine = std::rc::Rc::new(Engine::open(root)?);
    SHARED.with(|m| m.borrow_mut().insert(root.to_path_buf(), engine.clone()));
    Ok(engine)
}
