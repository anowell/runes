//! Where Runes keeps its state.
//!
//! Only `$HOME` and `RUNES_HOME` locate state. The Runes home holds the global
//! config, the stores, the drafts and the cache; `$HOME` is used for `~`
//! expansion, the installed skill, and (through pijul's own config lookup) the
//! pijul identity directory.

use crate::{Error, Result};
use std::path::{Path, PathBuf};

/// Exit code (EX_SOFTWARE) when the test guard refuses to run.
pub const TEST_GUARD_EXIT: i32 = 70;

/// The user's home directory, `$HOME`.
pub fn user_home() -> Result<PathBuf> {
    match std::env::var_os("HOME") {
        Some(home) if !home.is_empty() => Ok(PathBuf::from(home)),
        _ => Err(Error::new("HOME is not set")),
    }
}

/// The Runes home: `RUNES_HOME` if set, else `$HOME/.runes`.
pub fn runes_home() -> Result<PathBuf> {
    match std::env::var_os("RUNES_HOME") {
        Some(dir) if !dir.is_empty() => Ok(PathBuf::from(dir)),
        _ => Ok(user_home()?.join(".runes")),
    }
}

/// The real user's home from the password database, independent of `$HOME`.
/// `RUNES_TEST_REAL_HOME` overrides it so the guard itself can be tested.
pub fn real_user_home() -> Option<PathBuf> {
    if let Some(dir) = std::env::var_os("RUNES_TEST_REAL_HOME") {
        if !dir.is_empty() {
            return Some(PathBuf::from(dir));
        }
    }
    passwd_home()
}

#[cfg(unix)]
fn passwd_home() -> Option<PathBuf> {
    use std::ffi::CStr;
    use std::os::unix::ffi::OsStrExt;
    // SAFETY: getpwuid returns a pointer into static storage or null; the
    // directory string is copied out before any other passwd call.
    unsafe {
        let pw = libc::getpwuid(libc::getuid());
        if pw.is_null() || (*pw).pw_dir.is_null() {
            return None;
        }
        let dir = CStr::from_ptr((*pw).pw_dir);
        Some(PathBuf::from(std::ffi::OsStr::from_bytes(dir.to_bytes())))
    }
}

#[cfg(not(unix))]
fn passwd_home() -> Option<PathBuf> {
    None
}

/// With `RUNES_TEST_GUARD=1`, the reason this process must not run: its Runes
/// home or `$HOME` is the real user's. `None` when the guard is off or the
/// environment is isolated.
pub fn test_guard_violation() -> Option<String> {
    if std::env::var("RUNES_TEST_GUARD").as_deref() != Ok("1") {
        return None;
    }
    let Some(real_home) = real_user_home() else {
        return Some("cannot determine the real user's home directory".to_string());
    };
    let real_runes = real_home.join(".runes");
    let runes_home = match runes_home() {
        Ok(dir) => dir,
        Err(e) => return Some(e.to_string()),
    };
    if within(&runes_home, &real_runes) || same_path(&runes_home, &real_home) {
        return Some(format!(
            "the Runes home {} is the real user's ({})",
            runes_home.display(),
            real_runes.display()
        ));
    }
    if let Ok(home) = user_home() {
        if same_path(&home, &real_home) {
            return Some(format!("HOME {} is the real user's home", home.display()));
        }
    }
    None
}

/// With `RUNES_TEST_GUARD=1`, the reason `store` must not be used: it lies in
/// the real user's `~/.runes`. Store paths come from config and flags, so an
/// isolated `RUNES_HOME` alone does not keep a store out of the real home.
pub fn guard_store_path(store: &Path) -> Option<String> {
    if std::env::var("RUNES_TEST_GUARD").as_deref() != Ok("1") {
        return None;
    }
    let Some(real_home) = real_user_home() else {
        return Some("cannot determine the real user's home directory".to_string());
    };
    let real_runes = real_home.join(".runes");
    within(store, &real_runes).then(|| {
        format!(
            "the store {} is inside the real user's {}",
            store.display(),
            real_runes.display()
        )
    })
}

/// Canonical form where the path exists, else the path made absolute against
/// its deepest existing ancestor, so `/var` and `/private/var` compare equal.
fn normalize(path: &Path) -> PathBuf {
    if let Ok(canon) = path.canonicalize() {
        return canon;
    }
    let mut tail = Vec::new();
    let mut cursor = path.to_path_buf();
    while let Some(name) = cursor.file_name().map(|n| n.to_os_string()) {
        cursor.pop();
        tail.push(name);
        if let Ok(canon) = cursor.canonicalize() {
            let mut out = canon;
            for part in tail.iter().rev() {
                out.push(part);
            }
            return out;
        }
    }
    path.to_path_buf()
}

fn same_path(a: &Path, b: &Path) -> bool {
    normalize(a) == normalize(b)
}

fn within(path: &Path, root: &Path) -> bool {
    normalize(path).starts_with(normalize(root))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn within_handles_missing_tails() {
        let tmp = std::env::temp_dir();
        assert!(within(&tmp.join("a/b"), &tmp.join("a")));
        assert!(!within(&tmp.join("ab"), &tmp.join("a")));
        // macOS: the temp dir sits behind the /var -> /private/var symlink.
        assert!(same_path(
            &tmp.join("missing"),
            &normalize(&tmp).join("missing")
        ));
    }
}
