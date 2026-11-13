//! Benchmark stores, generated through runes-core's own API.
//!
//! Placement (`model::rune_relpath`), rendering (`model::render_doc`) and
//! recording (`Engine::record`) all come from runes-core, so a
//! fixture follows whatever layout and authorship rules the code has: when
//! rn-6at moves runes into buckets, fixtures move with it.
//!
//! Fixtures are cached under `<target>/bench-fixtures/<tier>-<key>/`, where the
//! key hashes the spec and `runes_core::engine::ENGINE_VERSION`.

use runes_core::engine::{Author, ChangeMeta, Engine, ENGINE_VERSION};
use runes_core::model::{new_rune_doc, parse_doc, render_doc, rune_relpath};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;

pub const STORE_NAME: &str = "t";
pub const PROJECT: &str = "rn";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tier {
    Small,
    Standard,
    Smoke1m,
}

impl Tier {
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "small" => Some(Self::Small),
            "standard" => Some(Self::Standard),
            "smoke-1m" | "1m" => Some(Self::Smoke1m),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Small => "small",
            Self::Standard => "standard",
            Self::Smoke1m => "smoke-1m",
        }
    }

    pub fn spec(self) -> Spec {
        match self {
            // 5k runes; a little history so `log` has something to walk.
            Self::Small => Spec::new(5_000, 200),
            // 100k runes of ~1KB in 500-rune changes, then 20k one-rune edits.
            Self::Standard => Spec::new(100_000, 20_000),
            // 1M runes with 1k edits only (rn-4wp).
            Self::Smoke1m => Spec::new(1_000_000, 1_000),
        }
    }
}

/// What a fixture holds. Every field feeds the cache key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Spec {
    pub runes: usize,
    pub edits: usize,
    /// Share of edits (percent) that go to the newest `hot_runes_pct` of runes.
    pub hot_edits_pct: u64,
    pub hot_runes_pct: u64,
    /// Runes per import change.
    pub chunk: usize,
    /// Extra one-rune edits to [`DEEP_RUNE`], spread through the others, so
    /// revision reads have a rune with a long history.
    pub deep_edits: usize,
    pub seed: u64,
}

/// The rune (1-based) with a long history: steady, outside the hot set.
pub const DEEP_RUNE: usize = 5;

impl Spec {
    pub fn new(runes: usize, edits: usize) -> Self {
        Self {
            runes,
            edits,
            hot_edits_pct: 80,
            hot_runes_pct: 5,
            chunk: 500,
            deep_edits: 120,
            seed: 0x0bad_5eed,
        }
    }

    /// Stable across builds of this crate: FNV-1a over the spec and engine.
    pub fn key(&self) -> String {
        let text = format!("{self:?}|{ENGINE_VERSION}");
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for byte in text.bytes() {
            hash ^= byte as u64;
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
        format!("{hash:016x}")
    }

    /// Which rune (1-based) edit `k` touches.
    pub fn edit_target(&self, rng: &mut SplitMix) -> usize {
        let hot = ((self.runes as u64 * self.hot_runes_pct) / 100).max(1) as usize;
        if rng.below(100) < self.hot_edits_pct as usize {
            self.runes - rng.below(hot)
        } else {
            1 + rng.below(self.runes)
        }
    }
}

pub struct SplitMix(u64);

impl SplitMix {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    pub fn below(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }
}

/// Short id of rune `i` (1-based). Full id is `rn-r<i>`.
pub fn short_id(i: usize) -> String {
    format!("r{i}")
}

pub fn title(i: usize) -> String {
    format!("Rune {i}")
}

/// A token only rune `i` contains, for one-match searches.
pub fn token(i: usize) -> String {
    format!("tok{i}x")
}

pub fn relpath(i: usize) -> PathBuf {
    rune_relpath(PROJECT, &short_id(i), &title(i))
}

fn body(i: usize) -> String {
    let mut out = String::from("## Description\n\n");
    for j in 0..8 {
        out.push_str(&format!(
            "Paragraph {j}: some ordinary prose about the work, its context and the plan.\n"
        ));
    }
    out.push_str(&format!(
        "\nMarker {}.\n\n## Comments\n\nbase comment\n\n---\n",
        token(i)
    ));
    out
}

pub struct Built {
    pub store: PathBuf,
    pub key: String,
    /// Seconds the build took; `None` when the cache was reused.
    pub build_secs: Option<f64>,
}

/// The fixture store for `spec`, built once and then reused.
pub fn ensure(tier: Tier, spec: &Spec, root: &Path) -> Result<Built, String> {
    let key = spec.key();
    let dir = root.join(format!("{}-{key}", tier.name()));
    let store = dir.join("store");
    if dir.join("complete").is_file() {
        return Ok(Built {
            store,
            key,
            build_secs: None,
        });
    }
    let building = root.join(format!("{}-{key}.building", tier.name()));
    let _ = fs::remove_dir_all(&building);
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&building).map_err(|e| e.to_string())?;
    let started = Instant::now();
    build(spec, &building.join("store"))?;
    let secs = started.elapsed().as_secs_f64();
    fs::write(
        building.join("complete"),
        format!("{spec:?}\nengine {ENGINE_VERSION}\nbuild_secs {secs:.1}\n"),
    )
    .map_err(|e| e.to_string())?;
    fs::rename(&building, &dir).map_err(|e| e.to_string())?;
    Ok(Built {
        store,
        key,
        build_secs: Some(secs),
    })
}

/// Generate a store at `path` (which must not exist).
pub fn build(spec: &Spec, path: &Path) -> Result<(), String> {
    let engine = Engine::init(path).map_err(|e| e.to_string())?;
    let lock = engine.lock_write().map_err(|e| e.to_string())?;
    let author = Author::new("Bench", "bench@runes.dev");
    let commit = |paths: &[PathBuf], message: &str| {
        engine
            .record(&lock, paths, &ChangeMeta::new(message, author.clone()))
            .map(|_| ())
            .map_err(|e| format!("{message}: {e}"))
    };

    let started = Instant::now();
    let mut chunk = Vec::with_capacity(spec.chunk);
    for i in 1..=spec.runes {
        let id = format!("{PROJECT}-{}", short_id(i));
        let mut doc = new_rune_doc(&id, "task", &title(i), &body(i), None);
        doc.labels = vec![format!("area-{}", i % 20)];
        let rel = relpath(i);
        let full = path.join(&rel);
        if let Some(parent) = full.parent() {
            fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        fs::write(&full, render_doc(&doc)).map_err(|e| e.to_string())?;
        chunk.push(rel);
        if chunk.len() == spec.chunk || i == spec.runes {
            commit(&chunk, &format!("import runes up to {i}"))?;
            chunk.clear();
            if i % (spec.chunk * 20) == 0 || i == spec.runes {
                eprintln!(
                    "  fixture: {i}/{} runes ({:.1}s)",
                    spec.runes,
                    started.elapsed().as_secs_f64()
                );
            }
        }
    }

    let edit = |i: usize, k: usize| -> Result<(), String> {
        let rel = relpath(i);
        let full = path.join(&rel);
        let mut doc = parse_doc(&full).map_err(|e| e.to_string())?;
        doc.body.push_str(&format!("\nedit {k}\n\n---\n"));
        fs::write(&full, render_doc(&doc)).map_err(|e| e.to_string())?;
        commit(&[rel], &format!("edit {k}"))
    };
    let mut rng = SplitMix::new(spec.seed);
    // One deep edit every `stride` regular ones; the rest at the end.
    let stride = (spec.edits / spec.deep_edits.max(1)).max(1);
    let mut deep_done = 0;
    for k in 1..=spec.edits {
        edit(spec.edit_target(&mut rng), k)?;
        if k % stride == 0 && deep_done < spec.deep_edits {
            deep_done += 1;
            edit(DEEP_RUNE, spec.edits + deep_done)?;
        }
        if k % 500 == 0 || k == spec.edits {
            eprintln!(
                "  fixture: {k}/{} edits ({:.1}s)",
                spec.edits,
                started.elapsed().as_secs_f64()
            );
        }
    }
    while deep_done < spec.deep_edits {
        deep_done += 1;
        edit(DEEP_RUNE, spec.edits + deep_done)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_changes_with_the_spec() {
        let a = Spec::new(10, 0);
        let mut b = a.clone();
        b.edits = 1;
        assert_ne!(a.key(), b.key());
        assert_eq!(a.key(), Spec::new(10, 0).key());
    }

    #[test]
    fn edits_skew_to_the_newest_runes() {
        let spec = Spec::new(1000, 0);
        let mut rng = SplitMix::new(1);
        let hot = (0..10_000)
            .filter(|_| spec.edit_target(&mut rng) > 950)
            .count();
        // 80% aimed at the newest 5%, plus the uniform share landing there.
        assert!((8000..8400).contains(&hot), "{hot}");
    }
}
