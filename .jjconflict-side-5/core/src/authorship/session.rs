//! The session id an agent's author entry carries, so a session's changes
//! can be grouped.
//!
//! `RUNES_SESSION` wins when set. Otherwise the id is anchored on the agent
//! process: the nearest ancestor of this process that is not a shell.
//! Measured in Claude Code (2026-11-13): each tool call runs `runes` under a
//! fresh `zsh` whose parent is the long-lived `claude` process, so the
//! parent process changes on every call and the first non-shell ancestor
//! does not. The id is kept in `$RUNES_HOME/sessions/<pid>-<start
//! time>-<day>`; the start time keeps a reused pid from inheriting an old
//! session. Where the process table cannot be read (not macOS or Linux),
//! every process is its own session.
//!
//! Lifetime (Decided): a session lasts as long as its agent process, and at
//! most until the next 00:00 UTC, when a long-lived agent process starts a
//! new one. So one id never links more than a day of changes. Every
//! subagent of one agent process shares its session (Not shown otherwise:
//! the anchor cannot tell them apart). Session files older than a week are
//! removed.

use super::sshsig;
use crate::Result;
use data_encoding::BASE32_NOPAD;
use std::fs;
use std::path::Path;

pub const SESSION_VAR: &str = "RUNES_SESSION";

/// Process names treated as glue between the agent and `runes`.
const SHELLS: &[&str] = &[
    "sh", "bash", "zsh", "dash", "fish", "ksh", "mksh", "tcsh", "csh", "nu", "env", "timeout",
    "xargs", "nice", "nohup", "login", "sudo",
];

/// The session id for this process. `env` is how environment variables are
/// read (injected so tests need not change the process environment).
pub fn session_id(runes_home: &Path, env: &dyn Fn(&str) -> Option<String>) -> Result<String> {
    if let Some(id) = env(SESSION_VAR) {
        let id = id.trim();
        if !id.is_empty() {
            let ok = id.len() <= 64
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b));
            if !ok {
                return Err(crate::Error::new(format!(
                    "{SESSION_VAR} must be 1 to 64 characters from [A-Za-z0-9._-]"
                )));
            }
            return Ok(id.to_string());
        }
    }
    match agent_process() {
        Some((pid, start)) => {
            let day = now_secs() / DAY;
            let dir = runes_home.join("sessions");
            sweep(&dir);
            anchored(&dir, &format!("{pid}-{start}-{day}"))
        }
        None => new_id(),
    }
}

const DAY: u64 = 86_400;

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default()
}

/// Remove session files older than a week (best effort).
fn sweep(dir: &Path) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let week = std::time::Duration::from_secs(7 * DAY);
    for entry in entries.flatten() {
        let old = entry
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|age| age > week);
        if old {
            let _ = fs::remove_file(entry.path());
        }
    }
}

fn new_id() -> Result<String> {
    Ok(BASE32_NOPAD.encode(&sshsig::random::<10>()?).to_lowercase())
}

/// The id stored under `name` in `dir`, created on first use. Concurrent
/// callers agree: the file is published with a hard link, which only one
/// can make.
fn anchored(dir: &Path, name: &str) -> Result<String> {
    let path = dir.join(name);
    if let Ok(id) = fs::read_to_string(&path) {
        if !id.trim().is_empty() {
            return Ok(id.trim().to_string());
        }
    }
    create_private_dir(dir)?;
    let id = new_id()?;
    let tmp = dir.join(format!(
        ".{name}.tmp-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    fs::write(&tmp, &id)?;
    let linked = fs::hard_link(&tmp, &path);
    let _ = fs::remove_file(&tmp);
    match linked {
        Ok(()) => Ok(id),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            Ok(fs::read_to_string(&path)?.trim().to_string())
        }
        Err(e) => Err(e.into()),
    }
}

#[cfg(unix)]
fn create_private_dir(dir: &Path) -> Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)?;
    Ok(())
}

#[cfg(not(unix))]
fn create_private_dir(dir: &Path) -> Result<()> {
    fs::create_dir_all(dir)?;
    Ok(())
}

/// (pid, start time) of the nearest ancestor that is not a shell.
#[cfg(not(unix))]
fn agent_process() -> Option<(u32, u64)> {
    None
}

/// (pid, start time) of the nearest ancestor that is not a shell.
#[cfg(unix)]
fn agent_process() -> Option<(u32, u64)> {
    let mut pid = std::os::unix::process::parent_id();
    for _ in 0..16 {
        if pid <= 1 {
            return None;
        }
        let info = process_info(pid)?;
        let name = info.name.rsplit('/').next().unwrap_or_default();
        let name = name.trim_start_matches('-');
        if !SHELLS.contains(&name) {
            return Some((pid, info.start));
        }
        pid = info.parent;
    }
    None
}

#[cfg(unix)]
struct ProcessInfo {
    name: String,
    parent: u32,
    start: u64,
}

#[cfg(target_os = "macos")]
fn process_info(pid: u32) -> Option<ProcessInfo> {
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
    // SAFETY: proc_pidinfo writes at most `size` bytes into `info`.
    let n = unsafe {
        libc::proc_pidinfo(
            pid as libc::c_int,
            libc::PROC_PIDTBSDINFO,
            0,
            (&mut info as *mut libc::proc_bsdinfo).cast(),
            size,
        )
    };
    if n != size {
        return None;
    }
    let comm: Vec<u8> = info
        .pbi_comm
        .iter()
        .take_while(|&&c| c != 0)
        .map(|&c| c as u8)
        .collect();
    Some(ProcessInfo {
        name: String::from_utf8_lossy(&comm).to_string(),
        parent: info.pbi_ppid,
        start: info.pbi_start_tvsec * 1_000_000 + info.pbi_start_tvusec,
    })
}

#[cfg(target_os = "linux")]
fn process_info(pid: u32) -> Option<ProcessInfo> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let open = stat.find('(')?;
    let close = stat.rfind(')')?;
    let name = stat[open + 1..close].to_string();
    // Fields after the name: state (3), ppid (4), ..., starttime (22).
    let rest: Vec<&str> = stat[close + 1..].split_whitespace().collect();
    Some(ProcessInfo {
        name,
        parent: rest.get(1)?.parse().ok()?,
        start: rest.get(19)?.parse().ok()?,
    })
}

#[cfg(all(unix, not(any(target_os = "macos", target_os = "linux"))))]
fn process_info(_pid: u32) -> Option<ProcessInfo> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_session_wins() {
        let home = std::env::temp_dir().join("runes-session-unused");
        let env = |k: &str| (k == SESSION_VAR).then(|| " s-42 ".to_string());
        assert_eq!(session_id(&home, &env).unwrap(), "s-42");
    }

    #[test]
    fn explicit_session_is_checked() {
        let home = std::env::temp_dir().join("runes-session-unused");
        for bad in ["s\u{1b}[31m", "a b", &"x".repeat(65)] {
            let env = |k: &str| (k == SESSION_VAR).then(|| bad.to_string());
            assert!(session_id(&home, &env).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn anchored_session_is_stable_and_shared() {
        let dir = std::env::temp_dir().join(format!("runes-session-{}", std::process::id()));
        let first = anchored(&dir, "123-456").unwrap();
        assert_eq!(anchored(&dir, "123-456").unwrap(), first);
        assert_ne!(anchored(&dir, "123-789").unwrap(), first);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn this_test_has_an_agent_process() {
        // The test runner is not a shell, so it anchors the session.
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        assert!(agent_process().is_some());
    }
}
