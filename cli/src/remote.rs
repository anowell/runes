//! Remotes (rn-esd): where a store's other replicas live, how to reach them,
//! and the commands that exchange changes with them. The protocol is
//! `runes_core::exchange`; this module picks the transport.
//!
//! - A local path is served in process: the other store is opened directly,
//!   and a push to it applies under its own write lock, as its own `serve`
//!   would.
//! - `ssh://[user@]host[:port]/path` or `host:path` runs the system `ssh -o
//!   BatchMode=yes <host> runes serve --stdio <path>` and speaks the protocol
//!   over its stdin and stdout. Host keys, agents and credentials are ssh's;
//!   `BatchMode=yes` makes ssh fail rather than prompt. `RUNES_SSH` replaces
//!   the `ssh` program (a command line, split on spaces), and
//!   `RUNES_REMOTE_RUNES` the `runes` run on the far side.

use runes_core::authorship::escape;
use runes_core::engine::{ChangeHash, LogPage, LogPosition, StoreId};
use runes_core::exchange::wire::{self, TimeoutReader, Wire};
use runes_core::exchange::{Peer, PutReport, Server};
use runes_core::{Error, Result};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::{Arc, Mutex};

/// Where a remote replica is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Location {
    Local(PathBuf),
    Ssh {
        /// `[user@]host`.
        host: String,
        port: Option<u16>,
        /// The path as the far side's shell should see it.
        path: String,
    },
}

impl Location {
    pub fn parse(url: &str) -> Result<Self> {
        let bad = || Error::new(format!("not a remote location: {url:?}"));
        if url.is_empty() || url.chars().any(char::is_control) {
            return Err(bad());
        }
        if let Some(rest) = url.strip_prefix("ssh://") {
            let (authority, path) = rest.split_at(rest.find('/').ok_or_else(bad)?);
            let (host, port) = match authority.rsplit_once(':') {
                Some((h, p)) => (h, Some(p.parse::<u16>().map_err(|_| bad())?)),
                None => (authority, None),
            };
            // `ssh://host/~/x` names a path under the remote home.
            let path = path
                .strip_prefix("/~/")
                .map_or(path.to_string(), |p| format!("~/{p}"));
            if host.is_empty() || host.starts_with('-') || path == "/" {
                return Err(bad());
            }
            return Ok(Self::Ssh {
                host: host.to_string(),
                port,
                path,
            });
        }
        if let Some(path) = url.strip_prefix("file://") {
            return Ok(Self::Local(PathBuf::from(path)));
        }
        // scp-like `host:path`: a colon before any slash.
        if let Some((host, path)) = url.split_once(':') {
            if !host.is_empty() && !host.contains('/') && !path.is_empty() {
                if host.starts_with('-') {
                    return Err(bad());
                }
                return Ok(Self::Ssh {
                    host: host.to_string(),
                    port: None,
                    path: path.to_string(),
                });
            }
        }
        let path = PathBuf::from(url);
        let path = if path.is_absolute() {
            path
        } else {
            std::env::current_dir()?.join(path)
        };
        Ok(Self::Local(path))
    }
}

/// `text` quoted for a POSIX shell, keeping a leading `~/` unquoted so the
/// far side expands it.
fn sh_quote(text: &str) -> String {
    let (home, rest) = match text.strip_prefix("~/") {
        Some(rest) => ("~/", rest),
        None => ("", text),
    };
    format!("{home}'{}'", rest.replace('\'', r"'\''"))
}

/// The command line that reaches `host` for `path`: program, then its
/// arguments.
pub fn ssh_command(host: &str, port: Option<u16>, path: &str, init: bool) -> Vec<String> {
    let program = std::env::var("RUNES_SSH").unwrap_or_else(|_| "ssh".to_string());
    let mut argv: Vec<String> = program.split_whitespace().map(str::to_string).collect();
    argv.extend(["-o".into(), "BatchMode=yes".into()]);
    if let Some(port) = port {
        argv.extend(["-p".into(), port.to_string()]);
    }
    let remote = std::env::var("RUNES_REMOTE_RUNES").unwrap_or_else(|_| "runes".to_string());
    let init = if init { " --init" } else { "" };
    argv.push("--".into());
    argv.push(host.to_string());
    argv.push(format!("{remote} serve --stdio{init} {}", sh_quote(path)));
    argv
}

/// What a session's far side wrote on stderr: the last bytes, kept for
/// error reports (ssh's own messages, a shell's "not found").
const STDERR_KEEP: usize = 4096;

/// A session over `ssh` (or `RUNES_SSH`).
struct SshPeer {
    wire: Wire<TimeoutReader, ChildStdin>,
    child: Child,
    closed: bool,
    stderr: Arc<Mutex<Vec<u8>>>,
    reader: Option<std::thread::JoinHandle<()>>,
    /// The `runes` run on the far side, for messages.
    remote_runes: String,
    /// `[user@]host` and port, for messages that say what to run.
    host: String,
    port: Option<u16>,
    /// Whether the far side ever answered (a `hello` reply).
    answered: bool,
    _sigpipe: SigpipeIgnored,
}

/// SIGPIPE ignored while a session lives, the previous disposition back on
/// drop. `main` makes SIGPIPE kill the process (so `runes list | head`
/// ends quietly), but ssh may exit before the first request is written (a
/// refused connection fails in milliseconds), and the write must then fail
/// with EPIPE and be reported, not kill runes without a word.
struct SigpipeIgnored(#[cfg(unix)] libc::sighandler_t);

impl SigpipeIgnored {
    fn new() -> Self {
        // SAFETY: changing a signal disposition; the previous one is put
        // back on drop.
        #[cfg(unix)]
        unsafe {
            Self(libc::signal(libc::SIGPIPE, libc::SIG_IGN))
        }
        #[cfg(not(unix))]
        Self()
    }
}

impl Drop for SigpipeIgnored {
    fn drop(&mut self) {
        // SAFETY: restoring the disposition saved in `new`.
        #[cfg(unix)]
        unsafe {
            libc::signal(libc::SIGPIPE, self.0);
        }
    }
}

/// What ssh prints when it refuses the far side's host key: a changed key,
/// or none known under `StrictHostKeyChecking` or `BatchMode`.
const HOST_KEY_SIGNS: &[&str] = &[
    "Host key verification failed",
    "REMOTE HOST IDENTIFICATION HAS CHANGED",
    "host key is known",
];

/// What ssh prints when the far side refuses every key it offered.
const AUTH_SIGNS: &[&str] = &["Permission denied", "Too many authentication failures"];

impl SshPeer {
    fn spawn(argv: &[String], host: &str, port: Option<u16>) -> Result<Self> {
        let mut child = Command::new(&argv[0])
            .args(&argv[1..])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| {
                Error::new(format!(
                    "cannot reach the remote: cannot run {}: {e}",
                    escape(&argv[0])
                ))
            })?;
        let stdin = child.stdin.take().expect("piped");
        let stdout = child.stdout.take().expect("piped");
        let mut err_pipe = child.stderr.take().expect("piped");
        let stderr = Arc::new(Mutex::new(Vec::new()));
        let keep = stderr.clone();
        let reader = std::thread::spawn(move || {
            let mut chunk = [0u8; 1024];
            while let Ok(n) = err_pipe.read(&mut chunk) {
                if n == 0 {
                    break;
                }
                let mut kept = keep.lock().unwrap_or_else(|e| e.into_inner());
                kept.extend_from_slice(&chunk[..n]);
                let over = kept.len().saturating_sub(STDERR_KEEP);
                kept.drain(..over);
            }
        });
        Ok(Self {
            wire: Wire::new(TimeoutReader::new(stdout, wire::idle_timeout()), stdin),
            child,
            closed: false,
            stderr,
            reader: Some(reader),
            remote_runes: std::env::var("RUNES_REMOTE_RUNES").unwrap_or_else(|_| "runes".into()),
            host: host.to_string(),
            port,
            answered: false,
            _sigpipe: SigpipeIgnored::new(),
        })
    }

    /// `ssh-keygen -R` and `ssh` arguments naming this host as ssh's
    /// known_hosts does (`[host]:port` off port 22).
    fn host_hint(&self) -> (String, String) {
        let name = self.host.rsplit('@').next().unwrap_or(&self.host);
        match self.port {
            Some(port) if port != 22 => (
                format!("'[{name}]:{port}'"),
                format!("-p {port} {}", self.host),
            ),
            _ => (name.to_string(), self.host.clone()),
        }
    }

    /// The far side's exit status, if it ends within a second; else it is
    /// killed.
    fn finish(&mut self) -> Option<std::process::ExitStatus> {
        self.closed = true;
        let start = std::time::Instant::now();
        let status = loop {
            match self.child.try_wait() {
                Ok(Some(status)) => break Some(status),
                Ok(None) if start.elapsed() < std::time::Duration::from_secs(1) => {
                    std::thread::sleep(std::time::Duration::from_millis(10))
                }
                _ => {
                    let _ = self.child.kill();
                    let _ = self.child.wait();
                    break None;
                }
            }
        };
        self.join_reader();
        status
    }

    /// Let the stderr reader finish, for a short while: a far side's child
    /// can hold the pipe open after the far side itself is gone.
    fn join_reader(&mut self) {
        let start = std::time::Instant::now();
        while self.reader.as_ref().is_some_and(|r| !r.is_finished())
            && start.elapsed() < std::time::Duration::from_millis(200)
        {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        if let Some(reader) = self.reader.take().filter(|r| r.is_finished()) {
            let _ = reader.join();
        }
    }

    /// The last lines the far side wrote on stderr, escaped.
    fn stderr_tail(&self) -> String {
        let kept = self.stderr.lock().unwrap_or_else(|e| e.into_inner());
        let text = String::from_utf8_lossy(&kept);
        let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
        let tail = lines[lines.len().saturating_sub(3)..].join(" / ");
        escape(&tail)
    }

    /// Say what went wrong as precisely as the far side's exit status and
    /// stderr allow: ssh exits 255 when it cannot connect, a shell 127 or
    /// 126 when the command is missing or not executable.
    fn explain(&self, err: Error, status: Option<std::process::ExitStatus>) -> Error {
        let tail = self.stderr_tail();
        let said = if tail.is_empty() {
            String::new()
        } else {
            format!(": {tail}")
        };
        let msg = err.to_string();
        let code = status.and_then(|s| s.code());
        let all = {
            let kept = self.stderr.lock().unwrap_or_else(|e| e.into_inner());
            String::from_utf8_lossy(&kept).into_owned()
        };
        let (known_host, ssh_args) = self.host_hint();
        // ssh ends its last line with a period; these messages go on after it.
        let said_end = said.trim_end_matches('.');
        match code {
            Some(255) if HOST_KEY_SIGNS.iter().any(|s| all.contains(s)) => Error::new(format!(
                "the remote's ssh host key is not trusted here, so nothing was sent \
                 (ssh exit 255){said_end}. Runes never accepts a host key itself: check the \
                 key's fingerprint with the server's owner, then add it to known_hosts \
                 (`ssh {ssh_args}` once; if the key changed, first `ssh-keygen -R {known_host}`)"
            )),
            Some(255) if AUTH_SIGNS.iter().any(|s| all.contains(s)) => Error::new(format!(
                "the remote refused this machine's ssh credentials (ssh exit 255){said_end}. \
                 Check that `ssh {ssh_args}` logs in without a prompt (runes runs ssh with \
                 BatchMode=yes: a key with a passphrase must be in ssh-agent) and that the \
                 key is in the remote's authorized_keys"
            )),
            Some(255) => Error::new(format!(
                "cannot reach the remote: ssh failed (exit 255){said}"
            )),
            // Killed after the idle timeout without a word from the far side:
            // ssh never got through (a listener that is not sshd, or a
            // connection that hangs before ssh's banner).
            None if !self.answered && msg.contains("(timeout)") => Error::new(format!(
                "cannot reach the remote: no answer within {} s ({msg}){said}",
                wire::idle_timeout().as_secs_f64()
            )),
            Some(126 | 127) => Error::new(format!(
                "the far side has no runes: `{}` could not be run there (exit {}){said}",
                escape(&self.remote_runes),
                code.unwrap_or_default()
            )),
            _ if msg.contains("closed the connection") || msg.contains("closed the stream") => {
                let how = match status {
                    Some(s) => format!(" ({s})"),
                    None => String::new(),
                };
                Error::new(format!("{msg}{how}{said}"))
            }
            _ => err,
        }
    }

    fn check<T>(&mut self, r: Result<T>) -> Result<T> {
        match r {
            Ok(v) => Ok(v),
            Err(e) => {
                let status = self.finish();
                Err(self.explain(e, status))
            }
        }
    }
}

impl Drop for SshPeer {
    fn drop(&mut self) {
        if !self.closed {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

impl Peer for SshPeer {
    fn hello(&mut self, store: Option<&StoreId>) -> Result<StoreId> {
        let r = self.wire.hello(store);
        let r = self.check(r);
        self.answered |= r.is_ok();
        r
    }
    fn state(&mut self) -> Result<LogPosition> {
        let r = self.wire.state();
        self.check(r)
    }
    fn position(&mut self, state: &str) -> Result<Option<u64>> {
        let r = self.wire.position(state);
        self.check(r)
    }
    fn log(&mut self, from: u64, limit: usize) -> Result<LogPage> {
        let r = self.wire.log(from, limit);
        self.check(r)
    }
    fn lacks(&mut self, hashes: &[ChangeHash]) -> Result<Vec<ChangeHash>> {
        let r = self.wire.lacks(hashes);
        self.check(r)
    }
    fn get(&mut self, hashes: &[ChangeHash]) -> Result<Vec<Vec<u8>>> {
        let r = self.wire.get(hashes);
        self.check(r)
    }
    fn put(&mut self, changes: &[(ChangeHash, Vec<u8>)]) -> Result<PutReport> {
        let r = self.wire.put(changes);
        self.check(r)
    }
    fn authority(&self) -> bool {
        self.wire.authority()
    }
    fn domain_report(&self) -> PutReport {
        self.wire.domain_report()
    }
    fn bye(&mut self) -> Result<()> {
        let r = self.wire.bye();
        let r = self.check(r);
        if !self.closed {
            self.closed = true;
            let status = self.child.wait()?;
            self.join_reader();
            if r.is_ok() && !status.success() {
                return Err(Error::new(format!(
                    "the remote session ended with {status}"
                )));
            }
        }
        r
    }
}

/// Open a session with the replica at `location`. `init` creates the store
/// there on `hello` if there is none (`store publish`). A store's index
/// needs no hook: it catches up from its channel checkpoint when next
/// opened, whoever applied the changes.
pub fn connect(location: &Location, init: bool) -> Result<Box<dyn Peer>> {
    match location {
        Location::Local(path) => {
            let mut server = Server::new(path, init);
            let source = (|| {
                let (_, cfg, _) = crate::load_context().ok()?;
                let known = crate::known_stores(&cfg).ok()?;
                let store = known.iter().find(|s| same_path(&s.path, path))?;
                runes_core::index::recorded_hash_source(store).ok()
            })();
            if let Some(source) = source {
                server = server.with_recorded_hashes(source);
            }
            Ok(Box::new(server))
        }
        Location::Ssh { host, port, path } => Ok(Box::new(SshPeer::spawn(
            &ssh_command(host, *port, path, init),
            host,
            *port,
        )?)),
    }
}

pub fn same_path(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => a == b,
    }
}

/// Serve one session of the exchange on stdin and stdout for the store at
/// `path` (`runes serve --stdio`).
pub fn serve_stdio(
    path: &Path,
    init: bool,
    read_only: bool,
    source: Option<std::sync::Arc<dyn runes_core::engine::RecordedHashSource>>,
) -> Result<()> {
    let mut server = Server::with_options(
        path,
        runes_core::exchange::ServeOptions {
            init,
            read_only,
            ..Default::default()
        },
    );
    if let Some(source) = source {
        server = server.with_recorded_hashes(source);
    }
    let mut input = TimeoutReader::new(std::io::stdin(), wire::idle_timeout());
    let stdout = std::io::stdout();
    let mut output = stdout.lock();
    wire::serve(&mut server, &mut input, &mut output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locations_parse() {
        assert_eq!(
            Location::parse("ssh://ana@host:2222/srv/runes").unwrap(),
            Location::Ssh {
                host: "ana@host".into(),
                port: Some(2222),
                path: "/srv/runes".into()
            }
        );
        assert_eq!(
            Location::parse("ssh://host/~/stores/x").unwrap(),
            Location::Ssh {
                host: "host".into(),
                port: None,
                path: "~/stores/x".into()
            }
        );
        assert_eq!(
            Location::parse("host:stores/x").unwrap(),
            Location::Ssh {
                host: "host".into(),
                port: None,
                path: "stores/x".into()
            }
        );
        assert_eq!(
            Location::parse("/srv/x").unwrap(),
            Location::Local("/srv/x".into())
        );
        assert_eq!(
            Location::parse("file:///srv/x").unwrap(),
            Location::Local("/srv/x".into())
        );
        for bad in [
            "ssh://-oProxyCommand=x/p",
            "-oProxyCommand=x:p",
            "ssh://host",
            "a\nb",
        ] {
            assert!(Location::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn ssh_uses_batch_mode_and_quotes_the_path() {
        let argv = ssh_command("host", Some(22), "/srv/it's here", true);
        let tail: Vec<&str> = argv.iter().map(String::as_str).skip(1).collect();
        assert_eq!(
            tail,
            [
                "-o",
                "BatchMode=yes",
                "-p",
                "22",
                "--",
                "host",
                r"runes serve --stdio --init '/srv/it'\''s here'"
            ]
        );
        assert_eq!(sh_quote("~/a b"), "~/'a b'");
    }
}
