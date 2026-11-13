//! Reading a rune's file from the graph: its lines with the vertex each comes
//! from, and conflict boundaries, as pijul-core's output renders them.

use crate::engine::raw::{RawChanges, RawChannel, RawTxn};
use crate::Result;
use pc::change::Change;
use pc::changestore::ChangeStore;
use pc::pristine::{ChangePosition, Position};
use pc::vertex_buffer::VertexBuffer;
use pc::{Base32, ChangeId, ChannelTxnT, GraphTxnT, Hash, Vertex};
use pijul_core as pc;
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

macro_rules! e {
    ($what:expr, $x:expr) => {
        $x.map_err(|err| $crate::Error::new(format!("{}: {:?}", $what, err)))
    };
}
pub(crate) use e;

pub(crate) fn cp(x: u64) -> ChangePosition {
    ChangePosition(x.into())
}

pub(crate) fn b32(h: &Hash) -> String {
    h.to_base32()
}

/// One rendered line (or empty vertex) and the graph vertex it comes from.
#[derive(Clone, Debug)]
pub(crate) struct Line {
    pub v: Vertex<ChangeId>,
    pub start: ChangePosition,
    pub end: ChangePosition,
    pub text: String,
    /// Conflict nesting depth (0 = outside any conflict).
    pub depth: i32,
}

/// Conflict kinds as the output reports them.
pub(crate) const ORDER: u8 = 0;
pub(crate) const ZOMBIE: u8 = 1;
pub(crate) const CYCLIC: u8 = 2;

#[derive(Clone, Debug)]
pub(crate) enum Item {
    Line(Line),
    Begin(u8),
    Next,
    End,
}

impl Item {
    pub fn line(&self) -> Option<&Line> {
        match self {
            Item::Line(l) => Some(l),
            _ => None,
        }
    }
}

#[derive(Debug)]
enum Ev {
    Line(Vertex<ChangeId>, Vec<u8>),
    Begin(u8),
    Next,
    End,
}

#[derive(Default)]
struct Capture(Vec<Ev>);

impl VertexBuffer for Capture {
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
        self.0.push(Ev::Line(key, buf));
        Ok(())
    }
    fn output_conflict_marker<C: ChangeStore>(
        &mut self,
        _s: &str,
        _id: usize,
        _sides: Option<(&C, &[&Hash])>,
    ) -> std::result::Result<(), std::io::Error> {
        self.0.push(Ev::Next);
        Ok(())
    }
    fn begin_conflict<C: ChangeStore>(
        &mut self,
        _id: usize,
        _s: Option<(&C, &[&Hash])>,
    ) -> std::result::Result<(), std::io::Error> {
        self.0.push(Ev::Begin(ORDER));
        Ok(())
    }
    fn begin_zombie_conflict<C: ChangeStore>(
        &mut self,
        _id: usize,
        _s: Option<(&C, &[&Hash])>,
    ) -> std::result::Result<(), std::io::Error> {
        self.0.push(Ev::Begin(ZOMBIE));
        Ok(())
    }
    fn begin_cyclic_conflict<C: ChangeStore>(
        &mut self,
        _id: usize,
    ) -> std::result::Result<(), std::io::Error> {
        self.0.push(Ev::Begin(CYCLIC));
        Ok(())
    }
    fn conflict_next<C: ChangeStore>(
        &mut self,
        _id: usize,
        _s: Option<(&C, &[&Hash])>,
    ) -> std::result::Result<(), std::io::Error> {
        self.0.push(Ev::Next);
        Ok(())
    }
    fn end_conflict<C: ChangeStore>(
        &mut self,
        _id: usize,
    ) -> std::result::Result<(), std::io::Error> {
        self.0.push(Ev::End);
        Ok(())
    }
    fn end_zombie_conflict<C: ChangeStore>(
        &mut self,
        _id: usize,
    ) -> std::result::Result<(), std::io::Error> {
        self.0.push(Ev::End);
        Ok(())
    }
    fn end_cyclic_conflict<C: ChangeStore>(
        &mut self,
        _id: usize,
    ) -> std::result::Result<(), std::io::Error> {
        self.0.push(Ev::End);
        Ok(())
    }
}

/// A transaction, a channel in it, and the store's change files: one
/// state of the store to read and resolve against.
pub(crate) struct View<'a> {
    pub changes: &'a RawChanges,
    pub txn: &'a RawTxn,
    pub channel: &'a RawChannel,
    /// Changes read in full, by hash (a change file never changes).
    loaded: RefCell<HashMap<Hash, Rc<Change>>>,
}

impl<'a> View<'a> {
    pub fn new(changes: &'a RawChanges, txn: &'a RawTxn, channel: &'a RawChannel) -> Self {
        Self {
            changes,
            txn,
            channel,
            loaded: RefCell::new(HashMap::new()),
        }
    }

    pub fn change(&self, h: &Hash) -> Result<Rc<Change>> {
        if let Some(c) = self.loaded.borrow().get(h) {
            return Ok(c.clone());
        }
        let c = Rc::new(e!("read change", self.changes.get_change(h))?);
        self.loaded.borrow_mut().insert(*h, c.clone());
        Ok(c)
    }

    pub fn ext(&self, c: ChangeId) -> Result<Option<Hash>> {
        if c.is_root() {
            return Ok(None);
        }
        Ok(Some(
            (*e!("external", self.txn.read().get_external(&c))?).into(),
        ))
    }

    pub fn ext_pos(&self, p: Position<ChangeId>) -> Result<Position<Option<Hash>>> {
        Ok(Position {
            change: self.ext(p.change)?,
            pos: p.pos,
        })
    }

    pub fn internal(&self, h: &Hash) -> Result<Option<ChangeId>> {
        Ok(e!("internal", self.txn.read().get_internal(&h.into()))?.copied())
    }

    /// Whether the channel holds `h`.
    pub fn has(&self, h: &Hash) -> Result<bool> {
        let t = self.txn.read();
        let Some(id) = e!("internal", t.get_internal(&h.into()))?.copied() else {
            return Ok(false);
        };
        Ok(e!(
            "changeset",
            t.get_changeset(t.changes(&*self.channel.read()), &id)
        )?
        .is_some())
    }

    /// The file rendered as items: lines (split per line, with positions)
    /// and conflict boundaries.
    pub fn items(&self, v0: Position<ChangeId>) -> Result<Vec<Item>> {
        let mut cap = Capture::default();
        e!(
            "output file",
            pc::output::output_file(self.changes, self.txn, self.channel, v0, &mut cap)
        )?;
        let mut items = Vec::new();
        let mut depth = 0;
        for ev in cap.0 {
            match ev {
                Ev::Line(v, bytes) => {
                    if bytes.is_empty() {
                        items.push(Item::Line(Line {
                            v,
                            start: v.start,
                            end: v.end,
                            text: String::new(),
                            depth,
                        }));
                        continue;
                    }
                    let mut off = 0u64;
                    for piece in bytes.split_inclusive(|b| *b == b'\n') {
                        let s = cp(v.start.0.as_u64() + off);
                        let e = cp(v.start.0.as_u64() + off + piece.len() as u64);
                        items.push(Item::Line(Line {
                            v,
                            start: s,
                            end: e,
                            text: String::from_utf8_lossy(piece).into_owned(),
                            depth,
                        }));
                        off += piece.len() as u64;
                    }
                }
                Ev::Begin(k) => {
                    depth += 1;
                    items.push(Item::Begin(k))
                }
                Ev::Next => items.push(Item::Next),
                Ev::End => {
                    depth -= 1;
                    items.push(Item::End)
                }
            }
        }
        Ok(items)
    }

    /// The file as text, with conflict markers (as a working copy shows it).
    pub fn text(&self, v0: Position<ChangeId>) -> Result<String> {
        let mut w = pc::vertex_buffer::Writer::new(Vec::new());
        e!(
            "output file",
            pc::output::output_file(self.changes, self.txn, self.channel, v0, &mut w)
        )?;
        Ok(String::from_utf8_lossy(&w.into_inner()).into_owned())
    }

    /// The graph vertex holding position `p` of change `h`.
    pub fn block(&self, h: Hash, pos: u64) -> Result<Option<Vertex<ChangeId>>> {
        let Some(id) = self.internal(&h)? else {
            return Ok(None);
        };
        let t = self.txn.read();
        let ch = self.channel.read();
        let r = t.find_block(
            t.graph(&*ch),
            Position {
                change: id,
                pos: cp(pos),
            },
        );
        Ok(r.ok().copied())
    }
}
