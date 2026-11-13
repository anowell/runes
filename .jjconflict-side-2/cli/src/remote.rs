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

use runes_core::cache;
use runes_core::config::Store;
use runes_core::engine::{Applied, ChangeHash, Engine, LogPage, LogPosition, StoreId, WriteLock};
use runes_core::exchange::wire::{self, TimeoutReader, Wire};
use runes_core::exchange::{Peer, PostApply, PutReport, Server};
use runes_core::{Error, Result};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};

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

/// The store a receiving path belongs to, if this machine's config names
/// it: its index is refreshed after a batch applies.
pub struct CliHook {
    pub store: Option<Store>,
}

impl PostApply for CliHook {
    fn after_apply(
        &self,
        engine: &Engine,
        _: &WriteLock,
        applied: &Applied,
    ) -> Result<Vec<PathBuf>> {
        match &self.store {
            Some(store) => cache::refresh(store, &applied.paths, Some(now()))?,
            // No index of this store here: whoever indexes it next rebuilds.
            None => std::fs::write(engine.root().join(cache::REINDEX_MARKER), "")?,
        }
        Ok(applied.conflicts.clone())
    }
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or_default()
}

/// A session over `ssh` (or `RUNES_SSH`).
struct SshPeer {
    wire: Wire<TimeoutReader, ChildStdin>,
    child: Child,
    closed: bool,
}

impl SshPeer {
    fn spawn(argv: &[String]) -> Result<Self> {
        let mut child = Command::new(&argv[0])
            .args(&argv[1..])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .map_err(|e| Error::new(format!("cannot run {}: {e}", argv[0])))?;
        let stdin = child.stdin.take().expect("piped");
        let stdout = child.stdout.take().expect("piped");
        Ok(Self {
            wire: Wire::new(TimeoutReader::new(stdout, wire::idle_timeout()), stdin),
            child,
            closed: false,
        })
    }

    fn check<T>(&mut self, r: Result<T>) -> Result<T> {
        if r.is_err() {
            self.closed = true;
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        r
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
        self.check(r)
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
    fn bye(&mut self) -> Result<()> {
        let r = self.wire.bye();
        let r = self.check(r);
        if !self.closed {
            self.closed = true;
            let status = self.child.wait()?;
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
/// there on `hello` if there is none (`store publish`). `known` is this
/// machine's store definitions, to find a local remote's index.
pub fn connect(location: &Location, init: bool, known: &[Store]) -> Result<Box<dyn Peer>> {
    match location {
        Location::Local(path) => {
            let store = known.iter().find(|s| same_path(&s.path, path)).cloned();
            Ok(Box::new(Server::new(
                path,
                init,
                Box::new(CliHook { store }),
            )))
        }
        Location::Ssh { host, port, path } => Ok(Box::new(SshPeer::spawn(&ssh_command(
            host, *port, path, init,
        ))?)),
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
pub fn serve_stdio(path: &Path, init: bool, known: &[Store]) -> Result<()> {
    let store = known.iter().find(|s| same_path(&s.path, path)).cloned();
    let mut server = Server::new(path, init, Box::new(CliHook { store }));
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
