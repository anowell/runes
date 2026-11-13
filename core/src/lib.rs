pub mod authorship;
pub mod index;
/// The index's former name; `cache::` callers read the index.
pub use index as cache;
pub mod config;
pub mod engine;
pub mod exchange;
pub mod identity;
pub mod layout;
pub mod merge;
#[cfg(feature = "migrate-jj")]
pub mod migrate;
pub mod model;
pub mod paths;
pub mod profile;
pub mod refs;
pub mod schema;
pub mod state;
pub mod view;

use std::fmt::{Display, Formatter};
use std::io;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub struct Error {
    message: String,
    /// sqlite said a database file is damaged (the index heals itself).
    corrupt: bool,
}

impl Error {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            corrupt: false,
        }
    }

    /// A damaged sqlite file: the index rebuilds on this.
    pub fn is_corrupt_db(&self) -> bool {
        self.corrupt
    }
}

impl Display for Error {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for Error {}

impl From<io::Error> for Error {
    fn from(value: io::Error) -> Self {
        Self::new(value.to_string())
    }
}

impl From<std::string::FromUtf8Error> for Error {
    fn from(value: std::string::FromUtf8Error) -> Self {
        Self::new(value.to_string())
    }
}

impl From<rusqlite::Error> for Error {
    fn from(value: rusqlite::Error) -> Self {
        let corrupt = matches!(
            value.sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseCorrupt | rusqlite::ErrorCode::NotADatabase)
        );
        Self {
            message: value.to_string(),
            corrupt,
        }
    }
}

/// Replace `path` with `contents` atomically: write a temporary file in the
/// same directory, fsync it, then rename it over `path`. A reader sees the
/// old file or the new one, never a partial one; a crash leaves one of the
/// two (plus at most a stray `.<name>.<pid>.tmp`).
///
/// Durability: the file's data is flushed with plain `fsync(2)` before the
/// rename (on macOS that orders the write but does not flush the drive's
/// cache, unlike `F_FULLFSYNC`); the directory is not fsynced, so a power
/// loss may undo the rename and leave the previous complete version.
/// [`write_atomic`] without the fsync: readers see the old or the new
/// bytes, never a mix, but a crash may lose the write. For files about to
/// be recorded in the same command (a bulk edit), where losing the write
/// before the record loses nothing recorded.
pub fn write_replace(path: &std::path::Path, contents: impl AsRef<[u8]>) -> Result<()> {
    note_written(path, contents.as_ref());
    let dir = path
        .parent()
        .ok_or_else(|| Error::new(format!("{} has no directory", path.display())))?;
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let tmp = dir.join(format!(".{name}.{}.tmp", std::process::id()));
    let written =
        std::fs::write(&tmp, contents.as_ref()).and_then(|()| std::fs::rename(&tmp, path));
    if let Err(err) = written {
        let _ = std::fs::remove_file(&tmp);
        return Err(Error::new(format!("write {}: {err}", path.display())));
    }
    Ok(())
}

pub fn write_atomic(path: &std::path::Path, contents: impl AsRef<[u8]>) -> Result<()> {
    note_written(path, contents.as_ref());
    use std::io::Write;
    let dir = path
        .parent()
        .ok_or_else(|| Error::new(format!("{} has no directory", path.display())))?;
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let tmp = dir.join(format!(".{name}.{}.tmp", std::process::id()));
    let written = (|| -> io::Result<()> {
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(contents.as_ref())?;
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            // SAFETY: fsync on a descriptor this closure owns.
            if unsafe { libc::fsync(file.as_raw_fd()) } != 0 {
                return Err(io::Error::last_os_error());
            }
        }
        std::fs::rename(&tmp, path)
    })();
    if let Err(err) = written {
        let _ = std::fs::remove_file(&tmp);
        return Err(Error::new(format!("write {}: {err}", path.display())));
    }
    Ok(())
}

/// What this process last wrote to each file, as a hash: a record checks
/// the file still holds it, so an edit another process (an editor, which
/// takes no lock) made in between is never recorded as this command's
/// (review H2).
static WRITTEN: std::sync::Mutex<Option<std::collections::HashMap<std::path::PathBuf, u64>>> =
    std::sync::Mutex::new(None);

fn content_hash(bytes: &[u8]) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    bytes.hash(&mut h);
    h.finish()
}

fn note_written(path: &std::path::Path, bytes: &[u8]) {
    if let Ok(mut m) = WRITTEN.lock() {
        m.get_or_insert_with(Default::default)
            .insert(path.to_path_buf(), content_hash(bytes));
    }
}

/// A file this process wrote moved from `from` to `to`.
pub fn note_moved(from: &std::path::Path, to: &std::path::Path) {
    if let Ok(mut m) = WRITTEN.lock() {
        if let Some(m) = m.as_mut() {
            if let Some(h) = m.remove(from) {
                m.insert(to.to_path_buf(), h);
            }
        }
    }
}

/// Whether `path` (as this process wrote it) holds something else now:
/// `true` only for a file this process wrote whose bytes changed since.
pub fn changed_since_written(path: &std::path::Path) -> bool {
    let Some(want) = WRITTEN
        .lock()
        .ok()
        .and_then(|m| m.as_ref().and_then(|m| m.get(path).copied()))
    else {
        return false;
    };
    std::fs::read(path).map(|b| content_hash(&b)).ok() != Some(want)
}
