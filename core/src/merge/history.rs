//! A rune file's history as the resolvers see it: every change in the
//! channel that touches the file, with what each inserted and deleted, in a
//! deterministic order (rn-52k's ladder), and reachability between them.

use super::graph::{b32, e, View};
use crate::Result;
use pc::change::{Atom, Hunk};
use pc::pristine::Position;
use pc::{ChangeId, DepsTxnT, EdgeFlags, GraphTxnT, Hash};
use pijul_core as pc;
use std::cmp::Reverse;
use std::collections::{BTreeSet, HashMap, HashSet};

/// The ladder key: a larger key is later. Later timestamp first, then the
/// lower hash (base32 string order).
pub(crate) type Key = (jiff::Timestamp, Reverse<String>);

/// One change touching the file.
#[derive(Clone, Debug)]
pub(crate) struct Node {
    pub hash: Hash,
    pub b32: String,
    pub ts: jiff::Timestamp,
    pub deps: Vec<Hash>,
    /// Authored by `runes` alone (a resolution or bookkeeping change).
    pub runes: bool,
    pub message: String,
    pub authors: Vec<String>,
    /// Lines this change inserted into the file: (owner, position, text).
    pub ins: Vec<(Hash, u64, String)>,
    /// Lines this change deleted from the file: (owner, position, text).
    pub del: Vec<(Hash, u64, String)>,
}

impl Node {
    pub fn key(&self) -> Key {
        (self.ts, Reverse(self.b32.clone()))
    }
}

/// The file a history is about.
#[derive(Clone, Debug)]
pub(crate) struct FileRef {
    pub v0: Position<ChangeId>,
    /// The inode vertex, by hash.
    pub inode: Position<Option<Hash>>,
    /// The path the file was added at (fixed for the file's life, so a
    /// resolution's bytes do not depend on later moves).
    pub added_path: String,
    pub encoding: Option<pc::Encoding>,
}

impl FileRef {
    pub fn new(view: &View, v0: Position<ChangeId>) -> Result<Self> {
        let inode = view.ext_pos(v0)?;
        let (mut added_path, mut encoding) = (String::new(), None);
        if let Some(h) = inode.change {
            let c = view.change(&h)?;
            for hunk in &c.changes {
                if let Hunk::FileAdd {
                    add_inode: Atom::NewVertex(nv),
                    path,
                    encoding: enc,
                    ..
                } = hunk
                {
                    if nv.start == v0.pos {
                        added_path = path.clone();
                        encoding = enc.clone();
                    }
                }
            }
        }
        Ok(Self {
            v0,
            inode,
            added_path,
            encoding,
        })
    }
}

fn author_names(c: &pc::change::Change) -> Vec<String> {
    c.header
        .authors
        .iter()
        .map(|a| {
            a.0.get("email")
                .or_else(|| a.0.get("name"))
                .or_else(|| a.0.get("key"))
                .cloned()
                .unwrap_or_default()
        })
        .collect()
}

/// Whether `c` is one of Runes' own bookkeeping changes: author exactly
/// `{name = "runes"}` and a `runes: ` message. A person who calls themself
/// `runes` writes other messages, and is a person (review L5).
pub(crate) fn is_runes_author(c: &pc::change::Change) -> bool {
    c.header.message.starts_with("runes: ")
        && matches!(&c.header.authors[..], [a] if a.0.len() == 1 && a.0.get("name").map(String::as_str) == Some(crate::engine::raw::AUTHOR))
}

/// What change `h` did to the file `inode`, or `None` when it does not
/// touch it.
fn read_node(view: &View, h: Hash, inode: Position<Option<Hash>>) -> Result<Option<Node>> {
    let c = view.change(&h)?;
    let mut touches = false;
    let mut ins = Vec::new();
    let mut del_ranges = BTreeSet::new();
    let on_file = |p: Position<Option<Hash>>| {
        Position {
            change: p.change.or(Some(h)),
            pos: p.pos,
        } == inode
    };
    for hunk in &c.changes {
        for a in hunk.iter() {
            match a {
                Atom::NewVertex(v) if on_file(v.inode) => {
                    touches = true;
                    let (s, e) = (v.start.0.as_u64() as usize, v.end.0.as_u64() as usize);
                    let mut off = s;
                    for piece in c.contents[s..e].split_inclusive(|b| *b == b'\n') {
                        ins.push((h, off as u64, String::from_utf8_lossy(piece).into_owned()));
                        off += piece.len();
                    }
                }
                Atom::EdgeMap(m) if on_file(m.inode) => {
                    touches = true;
                    for e in &m.edges {
                        if e.flag.contains(EdgeFlags::DELETED)
                            && !e.previous.contains(EdgeFlags::DELETED)
                            && !e.flag.contains(EdgeFlags::FOLDER)
                        {
                            del_ranges.insert((
                                e.to.change.unwrap_or(h),
                                e.to.start.0.as_u64(),
                                e.to.end.0.as_u64(),
                            ));
                        }
                    }
                }
                _ => {}
            }
        }
    }
    if !touches {
        return Ok(None);
    }
    let mut del = Vec::new();
    for (owner, s, e) in del_ranges {
        let other = if owner == h {
            c.clone()
        } else {
            view.change(&owner)?
        };
        let (s, e) = (s as usize, (e as usize).min(other.contents.len()));
        let mut off = s;
        for piece in other.contents[s.min(e)..e].split_inclusive(|b| *b == b'\n') {
            del.push((
                owner,
                off as u64,
                String::from_utf8_lossy(piece).into_owned(),
            ));
            off += piece.len();
        }
    }
    Ok(Some(Node {
        hash: h,
        b32: b32(&h),
        ts: c.header.timestamp,
        deps: c.dependencies.clone(),
        runes: is_runes_author(&c),
        message: c.header.message.clone(),
        authors: author_names(&c),
        ins,
        del,
    }))
}

/// Reachability as bitsets over the nodes' order positions.
pub(crate) type Bits = Vec<u64>;

pub(crate) fn bit(b: &Bits, i: usize) -> bool {
    b[i / 64] >> (i % 64) & 1 == 1
}

fn set_bit(b: &mut Bits, i: usize) {
    b[i / 64] |= 1 << (i % 64);
}

/// The file's history in the ladder's deterministic order.
pub(crate) struct History {
    /// Changes touching the file, a topological order of their
    /// dependencies, earliest by the ladder first among the ready ones
    /// (Kahn's algorithm). Adding a change no other depends on never
    /// reorders the rest.
    pub nodes: Vec<Node>,
    pub index: HashMap<Hash, usize>,
    /// For each node, itself and every touching change it depends on.
    pub closure: Vec<Bits>,
}

impl History {
    pub fn read(view: &View, file: &FileRef) -> Result<Self> {
        let mut hashes: BTreeSet<Hash> = BTreeSet::new();
        {
            let t = view.txn.read();
            for item in e!("touched", t.iter_touched(&file.v0))? {
                let (p, id) = e!("touched", item)?;
                if *p != file.v0 {
                    break;
                }
                hashes.insert((*e!("external", t.get_external(id))?).into());
            }
        }
        if let Some(h) = file.inode.change {
            hashes.insert(h);
        }
        let mut nodes = Vec::new();
        for h in hashes {
            if !view.has(&h)? {
                continue;
            }
            if let Some(n) = read_node(view, h, file.inode)? {
                nodes.push(n);
            }
        }
        Self::order(view, nodes)
    }

    fn order(view: &View, nodes: Vec<Node>) -> Result<Self> {
        let set: HashSet<Hash> = nodes.iter().map(|n| n.hash).collect();
        // Nearest touching ancestors, through changes that do not touch
        // the file (directory changes, other files).
        let mut via: HashMap<Hash, Vec<Hash>> = HashMap::new();
        fn nearest(
            view: &View,
            h: &Hash,
            set: &HashSet<Hash>,
            via: &mut HashMap<Hash, Vec<Hash>>,
        ) -> Result<Vec<Hash>> {
            if let Some(v) = via.get(h) {
                return Ok(v.clone());
            }
            let mut out = BTreeSet::new();
            for d in view.change(h)?.dependencies.clone() {
                if set.contains(&d) {
                    out.insert(d);
                } else {
                    out.extend(nearest(view, &d, set, via)?);
                }
            }
            let out: Vec<Hash> = out.into_iter().collect();
            via.insert(*h, out.clone());
            Ok(out)
        }
        let mut parents: HashMap<Hash, Vec<Hash>> = HashMap::new();
        for n in &nodes {
            let mut ps = BTreeSet::new();
            for d in &n.deps {
                if set.contains(d) {
                    ps.insert(*d);
                } else {
                    ps.extend(nearest(view, d, &set, &mut via)?);
                }
            }
            parents.insert(n.hash, ps.into_iter().collect());
        }
        let mut indeg: HashMap<Hash, usize> = HashMap::new();
        let mut children: HashMap<Hash, Vec<Hash>> = HashMap::new();
        for n in &nodes {
            indeg.insert(n.hash, parents[&n.hash].len());
            for p in &parents[&n.hash] {
                children.entry(*p).or_default().push(n.hash);
            }
        }
        let by_hash: HashMap<Hash, &Node> = nodes.iter().map(|n| (n.hash, n)).collect();
        let mut ready: BTreeSet<(Key, Hash)> = BTreeSet::new();
        for n in &nodes {
            if indeg[&n.hash] == 0 {
                ready.insert((n.key(), n.hash));
            }
        }
        let mut order = Vec::new();
        while let Some((_, h)) = ready.pop_first() {
            order.push(h);
            for c in children.get(&h).cloned().unwrap_or_default() {
                let d = indeg.get_mut(&c).expect("child has a degree");
                *d -= 1;
                if *d == 0 {
                    ready.insert((by_hash[&c].key(), c));
                }
            }
        }
        if order.len() != nodes.len() {
            return Err(crate::Error::new("cycle in change dependencies"));
        }
        let index: HashMap<Hash, usize> = order.iter().enumerate().map(|(i, h)| (*h, i)).collect();
        let words = order.len().div_ceil(64).max(1);
        let mut closure: Vec<Bits> = Vec::with_capacity(order.len());
        for (i, h) in order.iter().enumerate() {
            let mut b = vec![0u64; words];
            set_bit(&mut b, i);
            for p in &parents[h] {
                let pb = &closure[index[p]];
                for (w, x) in b.iter_mut().zip(pb) {
                    *w |= x;
                }
            }
            closure.push(b);
        }
        let mut by_hash: HashMap<Hash, Node> = nodes.into_iter().map(|n| (n.hash, n)).collect();
        let nodes = order
            .iter()
            .map(|h| by_hash.remove(h).expect("ordered node"))
            .collect();
        Ok(Self {
            nodes,
            index,
            closure,
        })
    }

    /// The latest of `cands` by the ladder (assumes no dependency between
    /// them, as in a frontier).
    pub fn latest(&self, cands: &[usize]) -> Option<usize> {
        cands.iter().copied().max_by_key(|&i| self.nodes[i].key())
    }
}
