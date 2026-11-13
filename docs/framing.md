# Runes Framing

## Vision

Runes is a developer-first work management system built on simple, file-and-VCS-native workflows. Low ceremony for personal and shared work alike, with high-signal collaboration when it matters.

## Principles

These bind the code. Each names the evidence in this repository that holds
it, and says where that evidence is still missing. Labels: **Shown** (a test
or benchmark in the repo demonstrates it), **Decided** (a choice, with its
reason), **Not shown** (expected, not yet tested).

1. **Speed is a measured claim.** Each command has a latency target at a
   stated store size, and a benchmark in the repo fails when a gated target is
   missed. A command's cost grows with what it reads or changes, never with
   the size of the store or its history.
   Evidence: targets in `benches/targets.kdl` (tier, p95, `gate`), measured
   by `benches/latency.rs` (`cargo bench -p runes-bench -- --tier small`, or
   `--tier standard` for 100k runes). Reads that never walk history:
   `cli/tests/index.rs` (`reads_never_walk_history`). Targets with
   `gate=#false` are Not shown.
2. **Convergence is a tested claim.** The same changes, applied in any order,
   give the same bytes for every part of a rune. A replica fuzz test in the
   test suite proves it and pins the engine version.
   Evidence: `core/tests/replica_fuzz.rs` runs under `cargo test`, with the
   known-failure cap in `core/tests/replica_fuzz.baseline.kdl`; in this tree
   its model is a scaffold, and the engine-backed model is added by rn-zzo.
   The engine version is pinned exactly (`pijul-core = "=1.0.0-beta.26"` in
   `core/Cargo.toml`).
   Bucket and project directories created on separate replicas merge without
   conflict: `core/tests/go_nogo_b26.rs`. Convergence of prose after a person
   resolves a conflict is Not shown: three engine bugs are known (rn-c3w), and
   the fuzz test counts them as known failures.
3. **Merge rules are written down and versioned.** Every rule Runes uses to
   combine concurrent edits is documented, and changing one is a protocol
   change. Evidence: the merge protocol document and its resolvers are added
   by rn-zzo; until then this principle is Decided, not Shown.
4. **Claims carry their evidence.** Statements in docs and runes are labelled
   Shown, Decided or Not shown and point to the test, benchmark or script in
   the repo that backs them. Evidence: `docs/schema.md` names the test behind
   each contract; `cli/tests/docs.rs` (`docs_claims_point_to_existing_evidence`)
   fails when a path cited in this file does not exist.
5. **Humans act on runes.** People and agents create, edit, comment on and
   close runes; channels, sessions and engines are internal, and Runes decides
   how a change is recorded. Decided: no command takes a channel, session or
   engine argument (`runes --help`); no test enforces it.

## Working style

- **Reduce friction**: minimal required inputs, strong inference. Daily work happens with little thought about tooling.
- **Embrace developers**: built for the terminal and editors. Runes are readable, scriptable, portable files on disk.
- **Simple mental models**: projects are folders, records are files, everything is searchable and scriptable.
- **Flexible**: accommodate many workflows, stay extensible. Teams define their layers without confusing the core.

Runes keeps issue history independent from code history while making it easy to link back when needed.

## Future Exploration

- Goal alignment and resource allocation
- Decision lifecycles (lightweight notes through RFC-like decisions)
- Estimation with forecasting and reliability signals
- Advanced insights and reporting

These ideas sit atop the low-friction, measured, flexible foundation.
