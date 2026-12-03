# Pijul overhaul handoff

## Resume on another device

```sh
git clone --branch pijul-overhaul git@github.com:anowell/runes.git runes
```

The accepted implementation is `c854a107861669e9b5682133dcff8e65b74106bc`.
Its child `a38d2aa2e65a69d641db0ddadf1924876e1776eb` adds the standard remote
benchmark gates and their baseline. The acceptance runs used identical CLI and
benchmark runner binaries for both revisions. The handoff follows that child.

Transfer `proj-rune-store.tar.gz` and `restore-proj-store.md` separately. The
archive restores the jj `proj` store, including the `rn` task records and working
copy. Use a jj-compatible Runes build to read the restored store and follow the
path registration in the restore notes. `proj-editor-drafts.tar.gz` carries the
separate editor draft. Live conversion and binary replacement are user-run
steps. Use the [jj conversion procedure](../README.md#converting-a-jj-store)
for dry-run review, verification and rollback.

For hub work, clone the private Runehub repository alongside Runes from a
GitHub account with access:

```sh
git clone git@github.com:anowell/runehub.git runehub
```

Start with the [Runehub README](https://github.com/anowell/runehub/blob/main/README.md)
on `main`. Its setup instructions stage the pinned Runes source at
`runes/core` for the Runehub server manifest. The live demo uses an older
revision and has its own runtime data and credentials.

For an offline checkout of the historical Runehub snapshot, run
`git clone /path/to/runehub-909f069d.bundle runehub`. That restores a detached
checkout at `909f069d3722442e15f3cceb9ed0eeda8d83a96e`. The bundle SHA-256 is
`750d081a2e259a6ba1c9aef5f344f5f7690a7ab84bd7502f6fbe6c2b656f20a6`.

## Accepted evidence from November 16, 2026

- Runtime `c854a107` passed formatting, workspace Clippy across all targets and
  features with warnings denied, and workspace tests with all features and real
  SSH. The result was 804 passed, zero failed and one ignored child helper across
  49 suites. The benchmark-only child passed formatting, Clippy and all 14
  benchmark tests.
- All 41 small scenarios completed at 30 samples and all 22 gates passed.
  Standard completed 40 of 41 scenarios at 30 samples. All 32 assertions across
  31 gated scenarios passed. The operator stopped the optional standard clone
  measurement after 905.8 seconds. Its sample count is unknown and its
  measurement remains incomplete. The [acceptance data](../benches/baselines/acceptance-2026-11-16.json)
  records the complete gated results.
- Standard p95 was 12.6 ms for authority no-op (50 ms cap), 198.9 ms for
  catching up 1,000 stale rows (250 ms cap) and 949.6 ms for bulk 1,000
  (1,000 ms cap). Standard pull and push of 100 changes took 268.3 ms and
  292.4 ms p95, respectively. Their 395 ms and 390 ms caps were fixed in
  advance using the first valid quiet 30-sample baseline.
  [Remote budget provenance](../benches/baselines/remote-2026-11-16.json)
- Runehub passed formatting, Clippy and 22 native tests (12 unit and 10 real
  SSH/API) against `c854a107`. The Linux arm64 synthetic smoke passed with
  attributed comments, manual prose conflict resolution, read-only refusal,
  search replacement and offline backup/restore. The Linux-only non-UTF-8
  filename test also passed. External deployment, load and power-loss acceptance
  remain unverified.

To reproduce the Runes gates in a clean checkout with `sshd` available:

```sh
cargo fmt --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
RUNES_REQUIRE_SSHD=1 cargo test --workspace --all-features
cargo bench -p runes-bench -- --tier small --full-samples
cargo bench -p runes-bench -- --tier standard --full-samples
```

The standard tier builds a 100,000-rune fixture. `--full-samples` extends
optional scenarios, including clone, to the full sample count. Quiet timing
used a warm OS cache. Purged cache, the optional million-rune tier and migrated
real-store timing remain unmeasured.

## Remaining work

`rn-rzf`, `rn-25l`, `rn-xzr`, `rn-ghj` and `rn-esd` are `closed:done` in the
store. `rn-ypb`, `rn-4gx` and `rn-idn` are `closed:accepted`. The open work is:

| Rune | Remaining scope |
| --- | --- |
| `rn-c3w` | Native Pijul cases 2, 3, 4, 5 and 7 and local use-soak. The cursor fix covers new resolutions for case 1. Previously misrecorded changes need separate treatment. |
| `rn-2ki` | General logical-ID recovery for fragments and reconstruction of historical aliases after index loss. Duplicate IDs preserve ambiguity and refuse unsafe lookups. |
| `rn-uc6` | Hot and cold work bounds, including project scans for duplicate IDs. Background status work, session channels and in-memory bulk remain deferred. |
| `rn-tk5`, `rn-shi` | Conflict controls and browser editing, plus setup. |
| `rn-4wp` | Remaining review and release work, including dependency distribution and the unresolved `pijul-macros` licence question. |

Supported CLI delete and move paths preserve drafts. Raw physical orphaning
via `TreeDel` remains open. The accepted resolver preserves both alternatives
for a prose conflict and requires manual resolution. The prior 200-trial
authority run on `b15cb0a1` (base seed `0xa0f00000`) reported zero unknown
divergences, zero comment escalations, 44 prose escalations and one known case 7
at seed `0xa0f00037`. The in-tree [replica fuzz](../core/tests/replica_fuzz.rs)
and [merge protocol](merge-protocol.md#known-limits) provide pinned reproductions.

The local patch is limited to the cursor fix from `51fc28bf` after the pristine
import `eb0f6d83`. An experimental graph change improved pinned cases but
failed stricter soaks. Experimental rename ordering changed recorded bytes and
lacks a general proof. The cursor patch is ready for review after a period of
local use. Upstream submission remains pending and requires separate user
authorization. See the [dependency provenance](../third_party/README.md).
