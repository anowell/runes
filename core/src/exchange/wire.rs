//! The exchange on a byte stream (`runes serve --stdio`, ssh): length-framed
//! messages, read with a size bound and an idle timeout.
//!
//! A frame is its length in ASCII decimal (at most 10 digits), `\n`, then that
//! many bytes. Requests and replies are JSON objects; change files travel as
//! raw frames after the JSON frame that names them. Anything else ends the
//! session with an error.

use super::{Peer, PutReport, Server, MAX_PUT_BYTES, PROTOCOL_MAX, PROTOCOL_MIN};
use crate::engine::{ChangeHash, LogPage, LogPosition, StoreId, MAX_CHANGE_BYTES};
use crate::{Error, Result};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::io::{self, BufWriter, Read, Write};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// The largest JSON frame: a page of 10 000 hashes is about 550 KB.
pub const MAX_CONTROL_FRAME: usize = 4 << 20;
/// The largest frame of any kind.
pub const MAX_FRAME: usize = MAX_CHANGE_BYTES;
/// Hashes per `log` page and per `lacks` request, and the most entries any
/// list in any message may have.
pub const PAGE: usize = 10_000;
/// The longest path or text a reply may carry in a list.
pub const MAX_TEXT: usize = 4096;
const MAX_LENGTH_DIGITS: usize = 10;
/// Frames are read in steps of this many bytes, so a peer that announces a
/// large frame and sends little makes the reader allocate little.
const READ_STEP: usize = 64 << 10;

/// A stream frames are read from. A transport that can give up on a slow
/// peer is told when a frame starts (with its length) and ends.
pub trait FrameRead: Read {
    /// A frame of `len` bytes starts (`Some`), or the frame ended (`None`).
    fn frame(&mut self, _len: Option<usize>) {}
}

impl<T: AsRef<[u8]>> FrameRead for io::Cursor<T> {}
impl FrameRead for &[u8] {}
impl<R: FrameRead + ?Sized> FrameRead for &mut R {
    fn frame(&mut self, len: Option<usize>) {
        (**self).frame(len)
    }
}

/// Write one frame.
pub fn write_frame(w: &mut impl Write, payload: &[u8]) -> Result<()> {
    writeln!(w, "{}", payload.len())?;
    w.write_all(payload)?;
    Ok(())
}

/// Read one frame of at most `max` bytes. `None` at a clean end of stream
/// (before the first byte of a frame). The buffer grows as bytes arrive.
pub fn read_frame(r: &mut impl FrameRead, max: usize) -> Result<Option<Vec<u8>>> {
    let mut digits = Vec::new();
    loop {
        let mut b = [0u8; 1];
        let n = read_some(r, &mut b)?;
        if n == 0 {
            if digits.is_empty() {
                return Ok(None);
            }
            return Err(Error::new("exchange: the peer closed the stream mid-frame"));
        }
        match b[0] {
            b'\n' if !digits.is_empty() => break,
            b'0'..=b'9' if digits.len() < MAX_LENGTH_DIGITS => digits.push(b[0]),
            _ => return Err(Error::new("exchange: garbage from the peer (not a frame)")),
        }
    }
    let len: usize = std::str::from_utf8(&digits)
        .ok()
        .and_then(|d| d.parse().ok())
        .ok_or_else(|| Error::new("exchange: bad frame length"))?;
    if len > max {
        return Err(Error::new(format!(
            "exchange: the peer sent a frame of {len} bytes; the limit is {max}"
        )));
    }
    r.frame(Some(len));
    let mut buf = Vec::new();
    while buf.len() < len {
        let got = buf.len();
        buf.resize((got + READ_STEP).min(len), 0);
        let n = read_some(r, &mut buf[got..])?;
        if n == 0 {
            return Err(Error::new("exchange: the peer closed the stream mid-frame"));
        }
        buf.truncate(got + n);
    }
    r.frame(None);
    Ok(Some(buf))
}

fn read_some(r: &mut impl Read, buf: &mut [u8]) -> Result<usize> {
    loop {
        match r.read(buf) {
            Ok(n) => return Ok(n),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::TimedOut => {
                return Err(Error::new(format!("exchange: {e}")))
            }
            Err(e) => return Err(Error::new(format!("exchange: {e}"))),
        }
    }
}

fn read_json(r: &mut impl FrameRead) -> Result<Option<Value>> {
    let Some(bytes) = read_frame(r, MAX_CONTROL_FRAME)? else {
        return Ok(None);
    };
    let v: Value = serde_json::from_slice(&bytes)
        .map_err(|_| Error::new("exchange: garbage from the peer (not JSON)"))?;
    if !v.is_object() {
        return Err(Error::new(
            "exchange: garbage from the peer (not an object)",
        ));
    }
    Ok(Some(v))
}

fn write_json(w: &mut impl Write, v: &Value) -> Result<()> {
    write_frame(w, v.to_string().as_bytes())
}

/// A reader that gives up on a peer that is silent, slow, or simply takes
/// too long (rn-esd review finding 9): no byte for the idle timeout; a
/// frame not finished within the idle timeout plus its length at the
/// minimum rate; or the whole session past its deadline. A thread moves the
/// stream's bytes into a channel.
pub struct TimeoutReader {
    rx: mpsc::Receiver<io::Result<Vec<u8>>>,
    buf: Vec<u8>,
    pos: usize,
    timeout: Duration,
    session_end: Instant,
    frame_end: Option<Instant>,
    /// Bytes a second a frame must arrive at, at least.
    min_rate: u64,
    eof: bool,
}

impl TimeoutReader {
    pub fn new(inner: impl Read + Send + 'static, timeout: Duration) -> Self {
        Self::with_limits(inner, timeout, session_deadline(), min_rate())
    }

    /// A reader whose session ends `deadline` from now, and whose frames
    /// must arrive at `min_rate` bytes a second or faster.
    pub fn with_limits(
        mut inner: impl Read + Send + 'static,
        timeout: Duration,
        deadline: Duration,
        min_rate: u64,
    ) -> Self {
        let (tx, rx) = mpsc::sync_channel(4);
        std::thread::spawn(move || {
            let mut chunk = vec![0u8; 64 << 10];
            loop {
                match inner.read(&mut chunk) {
                    Ok(0) => break,
                    Ok(n) => {
                        if tx.send(Ok(chunk[..n].to_vec())).is_err() {
                            break;
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => {
                        let _ = tx.send(Err(e));
                        break;
                    }
                }
            }
        });
        Self {
            rx,
            buf: Vec::new(),
            pos: 0,
            timeout,
            session_end: Instant::now() + deadline,
            frame_end: None,
            min_rate: min_rate.max(1),
            eof: false,
        }
    }
}

impl FrameRead for TimeoutReader {
    fn frame(&mut self, len: Option<usize>) {
        self.frame_end = len.map(|len| {
            let allowance = (len as u64).saturating_mul(1000) / self.min_rate;
            Instant::now() + self.timeout + Duration::from_millis(allowance)
        });
    }
}

impl Read for TimeoutReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.pos == self.buf.len() {
            if self.eof {
                return Ok(0);
            }
            let now = Instant::now();
            let (end, why) = match self.frame_end {
                Some(f) if f < self.session_end => (f, "the peer sends too slowly"),
                _ => (self.session_end, "the session took too long"),
            };
            let (wait, why) = if now + self.timeout < end {
                (self.timeout, "the peer stopped responding")
            } else {
                (end.saturating_duration_since(now), why)
            };
            match self.rx.recv_timeout(wait) {
                Ok(Ok(chunk)) => {
                    self.buf = chunk;
                    self.pos = 0;
                }
                Ok(Err(e)) => return Err(e),
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!("{why} (timeout)"),
                    ))
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    self.eof = true;
                    return Ok(0);
                }
            }
        }
        let n = out.len().min(self.buf.len() - self.pos);
        out[..n].copy_from_slice(&self.buf[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

fn env_u64(var: &str) -> Option<u64> {
    std::env::var(var).ok().and_then(|v| v.parse().ok())
}

/// The idle timeout of a session: `RUNES_EXCHANGE_TIMEOUT_MS`, else 120 s.
pub fn idle_timeout() -> Duration {
    env_u64("RUNES_EXCHANGE_TIMEOUT_MS")
        .map(Duration::from_millis)
        .unwrap_or(Duration::from_secs(120))
}

/// The longest a session may last: `RUNES_EXCHANGE_DEADLINE_S`, else 4 h.
pub fn session_deadline() -> Duration {
    Duration::from_secs(env_u64("RUNES_EXCHANGE_DEADLINE_S").unwrap_or(4 * 3600))
}

/// The slowest a peer may send a frame, in bytes a second:
/// `RUNES_EXCHANGE_MIN_RATE`, else 4096.
pub fn min_rate() -> u64 {
    env_u64("RUNES_EXCHANGE_MIN_RATE").unwrap_or(4096).max(1)
}

/// The most change bytes one session may move in either direction:
/// `RUNES_EXCHANGE_MAX_BYTES`, else 4 GiB.
pub fn session_bytes() -> u64 {
    env_u64("RUNES_EXCHANGE_MAX_BYTES").unwrap_or(4 << 30)
}

fn hashes_json(hashes: &[ChangeHash]) -> Value {
    Value::Array(
        hashes
            .iter()
            .map(|h| Value::String(h.to_string()))
            .collect(),
    )
}

/// A list of at most [`PAGE`] distinct change hashes.
fn parse_hashes(v: &Value, field: &str) -> Result<Vec<ChangeHash>> {
    let list = v
        .get(field)
        .and_then(Value::as_array)
        .ok_or_else(|| Error::new(format!("exchange: `{field}` missing")))?;
    if list.len() > PAGE {
        return Err(Error::new(format!(
            "exchange: more than {PAGE} hashes at once"
        )));
    }
    let mut seen = HashSet::with_capacity(list.len());
    list.iter()
        .map(|h| {
            let h = h
                .as_str()
                .and_then(ChangeHash::parse)
                .ok_or_else(|| Error::new("exchange: bad change hash from the peer"))?;
            if !seen.insert(h) {
                return Err(Error::new("exchange: the same change twice in one list"));
            }
            Ok(h)
        })
        .collect()
}

fn get_u64(v: &Value, field: &str) -> Result<u64> {
    v.get(field)
        .and_then(Value::as_u64)
        .ok_or_else(|| Error::new(format!("exchange: `{field}` missing")))
}

fn get_str<'a>(v: &'a Value, field: &str) -> Result<&'a str> {
    v.get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| Error::new(format!("exchange: `{field}` missing")))
}

fn paths_json(paths: &[std::path::PathBuf]) -> Value {
    Value::Array(
        paths
            .iter()
            .map(|p| Value::String(p.to_string_lossy().into_owned()))
            .collect(),
    )
}

/// A list of at most [`PAGE`] texts of at most [`MAX_TEXT`] bytes (paths
/// and reasons in a reply: data to show, never opened).
fn parse_texts(v: &Value, field: &str) -> Result<Vec<String>> {
    let Some(list) = v.get(field) else {
        return Ok(Vec::new());
    };
    let list = list
        .as_array()
        .ok_or_else(|| Error::new(format!("exchange: `{field}` is not a list")))?;
    if list.len() > PAGE {
        return Err(Error::new(format!(
            "exchange: more than {PAGE} entries in `{field}`"
        )));
    }
    list.iter()
        .map(|t| {
            t.as_str()
                .filter(|t| t.len() <= MAX_TEXT)
                .map(str::to_string)
                .ok_or_else(|| Error::new(format!("exchange: a bad entry in `{field}`")))
        })
        .collect()
}

fn parse_paths(v: &Value, field: &str) -> Result<Vec<std::path::PathBuf>> {
    Ok(parse_texts(v, field)?
        .into_iter()
        .map(std::path::PathBuf::from)
        .collect())
}

/// Serve one session: read requests from `r`, answer on `w`, until the
/// peer says `bye`, closes the stream, or breaks the protocol (an error is
/// sent, then returned).
pub fn serve(server: &mut Server, r: &mut impl FrameRead, w: &mut impl Write) -> Result<()> {
    let mut w = BufWriter::new(w);
    let mut frames_out = 0usize;
    let die_after: Option<usize> = std::env::var("RUNES_TEST_EXCHANGE_DIE_AFTER")
        .ok()
        .and_then(|v| v.parse().ok());
    // Change bytes this session may still receive.
    let mut budget = session_bytes();
    loop {
        let req = match read_json(r) {
            Ok(Some(req)) => req,
            Ok(None) => return Ok(()),
            Err(err) => {
                let _ = write_json(&mut w, &json!({"error": err.to_string()}));
                let _ = w.flush();
                return Err(err);
            }
        };
        let op = req.get("op").and_then(Value::as_str).unwrap_or("");
        if op == "bye" {
            write_json(&mut w, &json!({"ok": true}))?;
            w.flush()?;
            return Ok(());
        }
        let result = handle(server, op, &req, r, &mut budget);
        let (reply, extra) = match result {
            Ok(pair) => pair,
            Err(err) => {
                let msg = server.public_message(&err.to_string());
                let _ = write_json(&mut w, &json!({ "error": msg }));
                let _ = w.flush();
                return Err(err);
            }
        };
        write_json(&mut w, &reply)?;
        frames_out += 1;
        // Change files are read and sent one at a time.
        for h in extra {
            if die_after.is_some_and(|n| frames_out >= n) {
                w.flush()?;
                // Test hook: the server dies in the middle of a transfer.
                std::process::exit(9);
            }
            let bytes = server.change_bytes(h)?;
            write_frame(&mut w, &bytes)?;
            frames_out += 1;
        }
        w.flush()?;
    }
}

/// One request: its JSON reply and the changes whose files follow it.
fn handle(
    server: &mut Server,
    op: &str,
    req: &Value,
    r: &mut impl FrameRead,
    budget: &mut u64,
) -> Result<(Value, Vec<ChangeHash>)> {
    if op != "hello" && !server.greeted() {
        return Err(Error::new("exchange: the session must start with hello"));
    }
    Ok(match op {
        "hello" => {
            let versions = req
                .get("versions")
                .and_then(Value::as_array)
                .ok_or_else(|| Error::new("exchange: hello without versions"))?;
            let lo = versions.first().and_then(Value::as_u64).unwrap_or(0);
            let hi = versions.get(1).and_then(Value::as_u64).unwrap_or(0);
            let id = match req.get("store").and_then(Value::as_str) {
                Some(text) => Some(
                    StoreId::from_text(text)
                        .ok_or_else(|| Error::new("exchange: bad store id from the peer"))?,
                ),
                None => None,
            };
            let (version, id) = server.hello(lo, hi, id.as_ref())?;
            let mut reply = json!({"version": version, "versions": [PROTOCOL_MIN, PROTOCOL_MAX], "store": id.to_text()});
            if server.is_authority() {
                reply["authority"] = json!(true);
                reply["domain"] = put_json(&server.domain_report());
            }
            (reply, vec![])
        }
        "state" => {
            let pos = server.state()?;
            (json!({"changes": pos.changes, "state": pos.state}), vec![])
        }
        "position" => {
            let n = server.position(get_str(req, "state")?)?;
            (json!({ "position": n }), vec![])
        }
        "log" => {
            let limit = get_u64(req, "limit")?.min(PAGE as u64) as usize;
            let page = server.log(get_u64(req, "from")?, limit)?;
            (
                json!({"hashes": hashes_json(&page.hashes), "next": page.next, "state": page.state, "done": page.done}),
                vec![],
            )
        }
        "lacks" => {
            let lacks = server.lacks(&parse_hashes(req, "hashes")?)?;
            (json!({ "hashes": hashes_json(&lacks) }), vec![])
        }
        "get" => {
            let hashes = parse_hashes(req, "hashes")?;
            server.check_get(&hashes)?;
            (json!({ "count": hashes.len() }), hashes)
        }
        "put" => {
            let hashes = parse_hashes(req, "hashes")?;
            let read_only = server.read_only();
            let mut changes = Vec::with_capacity(hashes.len());
            // The totals are bounded as the frames arrive, not after.
            let mut total = 0usize;
            for h in hashes {
                let left =
                    (MAX_PUT_BYTES - total).min(usize::try_from(*budget).unwrap_or(usize::MAX));
                let bytes = read_frame(r, MAX_FRAME.min(left))?.ok_or_else(|| {
                    Error::new("exchange: the peer closed the stream in the middle of a push")
                })?;
                total += bytes.len();
                *budget = budget.saturating_sub(bytes.len() as u64);
                // Read-only: the frames are read (within the same bounds)
                // and dropped, so the client, which sends them all before
                // it reads the reply, gets the refusal, not a broken pipe.
                if !read_only {
                    changes.push((h, bytes));
                }
            }
            if read_only {
                return Err(Error::new(super::READ_ONLY));
            }
            let report = server.put(&changes)?;
            (put_json(&report), vec![])
        }
        _ => return Err(Error::new(format!("exchange: unknown request {op:?}"))),
    })
}

fn put_json(r: &PutReport) -> Value {
    json!({
        "applied": hashes_json(&r.applied),
        "paths": paths_json(&r.paths),
        "conflicts": paths_json(&r.conflicts),
        "conflict_details": r.conflict_details.as_ref().map(|details| details.iter().map(|c| json!({
            "path": c.path, "id": c.id, "area": match c.area {
                crate::merge::Area::Frontmatter => "frontmatter", crate::merge::Area::Comments => "comments",
                crate::merge::Area::Prose => "prose", crate::merge::Area::NewerProtocol => "newer-protocol",
            }, "reason": c.reason, "prompt": c.prompt,
        })).collect::<Vec<_>>()),
        "drafts_kept": paths_json(&r.drafts_kept),
        "signatures": r.signatures.iter().map(|(h, why)| json!([h.to_string(), why])).collect::<Vec<_>>(),
        "dangling": r.dangling,
        "missing_references": r.missing_references.iter().map(|r| json!({"id":r.id,"kind":r.kind,"target":r.target})).collect::<Vec<_>>(),
        "cycles": r.cycles,
        "state": r.state,
    })
}

/// A `put` reply, every list bounded; nothing in it is trusted beyond
/// being shown.
fn parse_put(v: &Value) -> Result<PutReport> {
    let signatures = match v.get("signatures") {
        None => Vec::new(),
        Some(list) => {
            let list = list
                .as_array()
                .filter(|l| l.len() <= PAGE)
                .ok_or_else(|| Error::new("exchange: bad `signatures` from the peer"))?;
            list.iter()
                .map(|p| {
                    let h = p.get(0)?.as_str().and_then(ChangeHash::parse)?;
                    let why = p.get(1)?.as_str().filter(|w| w.len() <= MAX_TEXT)?;
                    Some((h, why.to_string()))
                })
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| Error::new("exchange: bad `signatures` from the peer"))?
        }
    };
    let dependency_pairs = |key: &str| -> Result<Vec<(String, String)>> {
        Ok(match v.get(key) {
            None => Vec::new(),
            Some(list) => list
                .as_array()
                .filter(|l| l.len() <= PAGE)
                .and_then(|list| {
                    list.iter()
                        .map(|pair| {
                            let id = pair.get(0)?.as_str().filter(|s| s.len() <= MAX_TEXT)?;
                            let target = pair.get(1)?.as_str().filter(|s| s.len() <= MAX_TEXT)?;
                            Some((id.to_string(), target.to_string()))
                        })
                        .collect::<Option<Vec<_>>>()
                })
                .ok_or_else(|| Error::new(format!("exchange: bad `{key}` from the peer")))?,
        })
    };
    let missing_references = match v.get("missing_references") {
        None => Vec::new(),
        Some(value) => {
            let list = value
                .as_array()
                .filter(|l| l.len() <= PAGE)
                .ok_or_else(|| Error::new("exchange: bad missing references from peer"))?;
            let mut refs = Vec::with_capacity(list.len());
            for item in list {
                let text = |key: &str| {
                    item.get(key)
                        .and_then(Value::as_str)
                        .filter(|s| s.len() <= MAX_TEXT)
                        .map(str::to_owned)
                        .ok_or_else(|| Error::new("exchange: bad missing reference from peer"))
                };
                let kind = text("kind")?;
                if !matches!(kind.as_str(), "parent" | "milestone") {
                    return Err(Error::new("exchange: bad reference kind from peer"));
                }
                refs.push(crate::merge::MissingReference {
                    id: text("id")?,
                    kind,
                    target: text("target")?,
                });
            }
            refs
        }
    };
    let conflict_details = match v.get("conflict_details").filter(|v| !v.is_null()) {
        None => None,
        Some(value) => {
            let list = value
                .as_array()
                .filter(|l| l.len() <= PAGE)
                .ok_or_else(|| Error::new("exchange: bad conflict details from peer"))?;
            let mut details = Vec::with_capacity(list.len());
            for item in list {
                let text = |key: &str, limit: usize| {
                    item.get(key)
                        .and_then(Value::as_str)
                        .filter(|s| s.len() <= limit)
                        .map(str::to_owned)
                        .ok_or_else(|| Error::new("exchange: bad conflict details from peer"))
                };
                let area = match text("area", MAX_TEXT)?.as_str() {
                    "frontmatter" => crate::merge::Area::Frontmatter,
                    "comments" => crate::merge::Area::Comments,
                    "prose" => crate::merge::Area::Prose,
                    "newer-protocol" => crate::merge::Area::NewerProtocol,
                    _ => return Err(Error::new("exchange: bad conflict area from peer")),
                };
                details.push(crate::merge::Conflict {
                    path: text("path", MAX_TEXT)?.into(),
                    id: match item.get("id").filter(|v| !v.is_null()) {
                        None => None,
                        Some(_) => Some(text("id", MAX_TEXT)?),
                    },
                    area,
                    reason: text("reason", MAX_TEXT)?,
                    prompt: text("prompt", MAX_CONTROL_FRAME)?,
                });
            }
            Some(details)
        }
    };
    Ok(PutReport {
        conflict_details,
        missing_references,
        dangling: dependency_pairs("dangling")?,
        cycles: dependency_pairs("cycles")?,
        applied: match v.get("applied") {
            Some(_) => parse_hashes(v, "applied")?,
            None => Vec::new(),
        },
        paths: parse_paths(v, "paths")?,
        conflicts: parse_paths(v, "conflicts")?,
        drafts_kept: parse_paths(v, "drafts_kept")?,
        signatures,
        state: get_str(v, "state")?.to_string(),
    })
}

/// The client end of a session over a byte stream.
pub struct Wire<R: FrameRead, W: Write> {
    r: R,
    w: W,
    /// Change bytes this session may still receive.
    budget: u64,
    /// The peer said at `hello` it is its store's authority.
    authority: bool,
    domain: PutReport,
}

impl<R: FrameRead, W: Write> Wire<R, W> {
    pub fn new(r: R, w: W) -> Self {
        Self {
            r,
            w,
            budget: session_bytes(),
            authority: false,
            domain: PutReport::default(),
        }
    }

    fn call(&mut self, req: Value) -> Result<Value> {
        write_json(&mut self.w, &req)?;
        self.w.flush()?;
        self.reply()
    }

    fn reply(&mut self) -> Result<Value> {
        let v = read_json(&mut self.r)?
            .ok_or_else(|| Error::new("exchange: the peer closed the connection"))?;
        if let Some(err) = v.get("error") {
            let msg = err.as_str().unwrap_or("unknown error");
            let msg: String = msg.chars().take(MAX_TEXT).collect();
            return Err(Error::new(format!(
                "remote: {}",
                crate::authorship::escape(&msg)
            )));
        }
        Ok(v)
    }
}

impl<R: FrameRead, W: Write> Peer for Wire<R, W> {
    fn hello(&mut self, store: Option<&StoreId>) -> Result<StoreId> {
        let mut req = json!({"op": "hello", "versions": [PROTOCOL_MIN, PROTOCOL_MAX]});
        if let Some(id) = store {
            req["store"] = Value::String(id.to_text());
        }
        let v = self.call(req)?;
        let version = get_u64(&v, "version")?;
        if !(PROTOCOL_MIN..=PROTOCOL_MAX).contains(&version) {
            return Err(Error::new(format!(
                "exchange: the peer chose protocol version {version}; this runes speaks {PROTOCOL_MIN} to {PROTOCOL_MAX}"
            )));
        }
        self.authority = v.get("authority").and_then(Value::as_bool) == Some(true);
        self.domain = v
            .get("domain")
            .map(parse_put)
            .transpose()?
            .unwrap_or_default();
        StoreId::from_text(get_str(&v, "store")?)
            .ok_or_else(|| Error::new("exchange: bad store id from the peer"))
    }

    fn authority(&self) -> bool {
        self.authority
    }
    fn domain_report(&self) -> PutReport {
        self.domain.clone()
    }

    fn state(&mut self) -> Result<LogPosition> {
        let v = self.call(json!({"op": "state"}))?;
        Ok(LogPosition {
            changes: get_u64(&v, "changes")?,
            state: get_str(&v, "state")?.to_string(),
        })
    }

    fn position(&mut self, state: &str) -> Result<Option<u64>> {
        let v = self.call(json!({"op": "position", "state": state}))?;
        Ok(v.get("position").and_then(Value::as_u64))
    }

    fn log(&mut self, from: u64, limit: usize) -> Result<LogPage> {
        let limit = limit.min(PAGE);
        let v = self.call(json!({"op": "log", "from": from, "limit": limit}))?;
        let hashes = parse_hashes(&v, "hashes")?;
        if hashes.len() > limit {
            return Err(Error::new(
                "exchange: the peer sent a longer log page than asked",
            ));
        }
        Ok(LogPage {
            hashes,
            next: get_u64(&v, "next")?,
            state: get_str(&v, "state")?.to_string(),
            done: v.get("done").and_then(Value::as_bool).unwrap_or(true),
        })
    }

    fn lacks(&mut self, hashes: &[ChangeHash]) -> Result<Vec<ChangeHash>> {
        let v = self.call(json!({"op": "lacks", "hashes": hashes_json(hashes)}))?;
        parse_hashes(&v, "hashes")
    }

    fn get(&mut self, hashes: &[ChangeHash]) -> Result<Vec<Vec<u8>>> {
        let v = self.call(json!({"op": "get", "hashes": hashes_json(hashes)}))?;
        let count = get_u64(&v, "count")?;
        if count != hashes.len() as u64 {
            return Err(Error::new(
                "exchange: the peer sent the wrong number of changes",
            ));
        }
        let mut out = Vec::with_capacity(hashes.len());
        let mut total = 0usize;
        for _ in 0..count {
            let left =
                (MAX_PUT_BYTES - total).min(usize::try_from(self.budget).unwrap_or(usize::MAX));
            let bytes = read_frame(&mut self.r, MAX_FRAME.min(left))?.ok_or_else(|| {
                Error::new("exchange: the peer closed the connection mid-transfer")
            })?;
            total += bytes.len();
            self.budget = self.budget.saturating_sub(bytes.len() as u64);
            out.push(bytes);
        }
        Ok(out)
    }

    fn put(&mut self, changes: &[(ChangeHash, Vec<u8>)]) -> Result<PutReport> {
        let hashes: Vec<ChangeHash> = changes.iter().map(|(h, _)| *h).collect();
        write_json(
            &mut self.w,
            &json!({"op": "put", "hashes": hashes_json(&hashes)}),
        )?;
        for (_, bytes) in changes {
            write_frame(&mut self.w, bytes)?;
        }
        self.w.flush()?;
        parse_put(&self.reply()?)
    }

    fn bye(&mut self) -> Result<()> {
        self.call(json!({"op": "bye"})).map(|_| ())
    }
}
