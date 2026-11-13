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
use std::io::{self, BufWriter, Read, Write};
use std::sync::mpsc;
use std::time::Duration;

/// The largest JSON frame: a page of 10 000 hashes is about 550 KB.
pub const MAX_CONTROL_FRAME: usize = 4 << 20;
/// The largest frame of any kind.
pub const MAX_FRAME: usize = MAX_CHANGE_BYTES;
/// Hashes per `log` page and per `lacks` request.
pub const PAGE: usize = 10_000;
const MAX_LENGTH_DIGITS: usize = 10;

/// Write one frame.
pub fn write_frame(w: &mut impl Write, payload: &[u8]) -> Result<()> {
    writeln!(w, "{}", payload.len())?;
    w.write_all(payload)?;
    Ok(())
}

/// Read one frame of at most `max` bytes. `None` at a clean end of stream
/// (before the first byte of a frame).
pub fn read_frame(r: &mut impl Read, max: usize) -> Result<Option<Vec<u8>>> {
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
    let mut buf = vec![0u8; len];
    let mut got = 0;
    while got < len {
        let n = read_some(r, &mut buf[got..])?;
        if n == 0 {
            return Err(Error::new("exchange: the peer closed the stream mid-frame"));
        }
        got += n;
    }
    Ok(Some(buf))
}

fn read_some(r: &mut impl Read, buf: &mut [u8]) -> Result<usize> {
    loop {
        match r.read(buf) {
            Ok(n) => return Ok(n),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::TimedOut => {
                return Err(Error::new(
                    "exchange: the peer stopped responding (timeout)",
                ))
            }
            Err(e) => return Err(Error::new(format!("exchange: {e}"))),
        }
    }
}

fn read_json(r: &mut impl Read) -> Result<Option<Value>> {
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

/// A reader that gives up when no byte arrives for `timeout`: a thread
/// moves the stream's bytes into a channel.
pub struct TimeoutReader {
    rx: mpsc::Receiver<io::Result<Vec<u8>>>,
    buf: Vec<u8>,
    pos: usize,
    timeout: Duration,
    eof: bool,
}

impl TimeoutReader {
    pub fn new(mut inner: impl Read + Send + 'static, timeout: Duration) -> Self {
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
            eof: false,
        }
    }
}

impl Read for TimeoutReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.pos == self.buf.len() {
            if self.eof {
                return Ok(0);
            }
            match self.rx.recv_timeout(self.timeout) {
                Ok(Ok(chunk)) => {
                    self.buf = chunk;
                    self.pos = 0;
                }
                Ok(Err(e)) => return Err(e),
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    return Err(io::Error::new(io::ErrorKind::TimedOut, "timeout"))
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

/// The idle timeout of a session: `RUNES_EXCHANGE_TIMEOUT_MS`, else 120 s.
pub fn idle_timeout() -> Duration {
    std::env::var("RUNES_EXCHANGE_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .map(Duration::from_millis)
        .unwrap_or(Duration::from_secs(120))
}

fn hashes_json(hashes: &[ChangeHash]) -> Value {
    Value::Array(
        hashes
            .iter()
            .map(|h| Value::String(h.to_string()))
            .collect(),
    )
}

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
    list.iter()
        .map(|h| {
            h.as_str()
                .and_then(ChangeHash::parse)
                .ok_or_else(|| Error::new("exchange: bad change hash from the peer"))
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

fn parse_paths(v: &Value, field: &str) -> Vec<std::path::PathBuf> {
    v.get(field)
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(std::path::PathBuf::from)
                .collect()
        })
        .unwrap_or_default()
}

/// Serve one session: read requests from `r`, answer on `w`, until the
/// peer says `bye`, closes the stream, or breaks the protocol (an error is
/// sent, then returned).
pub fn serve(server: &mut Server, r: &mut impl Read, w: &mut impl Write) -> Result<()> {
    let mut w = BufWriter::new(w);
    let mut frames_out = 0usize;
    let die_after: Option<usize> = std::env::var("RUNES_TEST_EXCHANGE_DIE_AFTER")
        .ok()
        .and_then(|v| v.parse().ok());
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
        let result = handle(server, op, &req, r);
        let (reply, extra) = match result {
            Ok(pair) => pair,
            Err(err) => {
                let _ = write_json(&mut w, &json!({"error": err.to_string()}));
                let _ = w.flush();
                return Err(err);
            }
        };
        write_json(&mut w, &reply)?;
        frames_out += 1;
        for bytes in extra {
            if die_after.is_some_and(|n| frames_out >= n) {
                w.flush()?;
                // Test hook: the server dies in the middle of a transfer.
                std::process::exit(9);
            }
            write_frame(&mut w, &bytes)?;
            frames_out += 1;
        }
        w.flush()?;
    }
}

/// One request: its JSON reply and any raw frames that follow it.
fn handle(
    server: &mut Server,
    op: &str,
    req: &Value,
    r: &mut impl Read,
) -> Result<(Value, Vec<Vec<u8>>)> {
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
            (
                json!({"version": version, "versions": [PROTOCOL_MIN, PROTOCOL_MAX], "store": id.to_text()}),
                vec![],
            )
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
            let bytes = server.get(&hashes)?;
            (json!({ "count": bytes.len() }), bytes)
        }
        "put" => {
            let hashes = parse_hashes(req, "hashes")?;
            let mut changes = Vec::with_capacity(hashes.len());
            // The total is bounded as the frames arrive, not after.
            let mut total = 0usize;
            for h in hashes {
                let bytes =
                    read_frame(r, MAX_FRAME.min(MAX_PUT_BYTES - total))?.ok_or_else(|| {
                        Error::new("exchange: the peer closed the stream in the middle of a push")
                    })?;
                total += bytes.len();
                changes.push((h, bytes));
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
        "drafts_kept": paths_json(&r.drafts_kept),
        "signatures": r.signatures.iter().map(|(h, why)| json!([h.to_string(), why])).collect::<Vec<_>>(),
        "state": r.state,
    })
}

fn parse_put(v: &Value) -> Result<PutReport> {
    Ok(PutReport {
        applied: v
            .get("applied")
            .map(|_| parse_hashes_unbounded(v, "applied"))
            .transpose()?
            .unwrap_or_default(),
        paths: parse_paths(v, "paths"),
        conflicts: parse_paths(v, "conflicts"),
        drafts_kept: parse_paths(v, "drafts_kept"),
        signatures: v
            .get("signatures")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|p| {
                        let h = ChangeHash::parse(p.get(0)?.as_str()?)?;
                        Some((h, p.get(1)?.as_str()?.to_string()))
                    })
                    .collect()
            })
            .unwrap_or_default(),
        state: get_str(v, "state")?.to_string(),
    })
}

fn parse_hashes_unbounded(v: &Value, field: &str) -> Result<Vec<ChangeHash>> {
    v.get(field)
        .and_then(Value::as_array)
        .ok_or_else(|| Error::new(format!("exchange: `{field}` missing")))?
        .iter()
        .map(|h| {
            h.as_str()
                .and_then(ChangeHash::parse)
                .ok_or_else(|| Error::new("exchange: bad change hash from the peer"))
        })
        .collect()
}

/// The client end of a session over a byte stream.
pub struct Wire<R: Read, W: Write> {
    r: R,
    w: W,
}

impl<R: Read, W: Write> Wire<R, W> {
    pub fn new(r: R, w: W) -> Self {
        Self { r, w }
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
            return Err(Error::new(format!("remote: {msg}")));
        }
        Ok(v)
    }
}

impl<R: Read, W: Write> Peer for Wire<R, W> {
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
        StoreId::from_text(get_str(&v, "store")?)
            .ok_or_else(|| Error::new("exchange: bad store id from the peer"))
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
        let v = self.call(json!({"op": "log", "from": from, "limit": limit.min(PAGE)}))?;
        Ok(LogPage {
            hashes: parse_hashes(&v, "hashes")?,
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
        let count = get_u64(&v, "count")? as usize;
        if count != hashes.len() {
            return Err(Error::new(
                "exchange: the peer sent the wrong number of changes",
            ));
        }
        let mut out = Vec::with_capacity(count);
        let mut total = 0usize;
        for _ in 0..count {
            let bytes = read_frame(&mut self.r, MAX_FRAME.min(MAX_PUT_BYTES - total))?.ok_or_else(
                || Error::new("exchange: the peer closed the connection mid-transfer"),
            )?;
            total += bytes.len();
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
