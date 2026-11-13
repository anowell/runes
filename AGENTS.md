# Runes CLI Agent Guide

This repo *is* the `runes` CLI. It also tracks its own work with runes, in the
`rn` project (see `.runes/config.kdl`).

## Using runes

Run `runes quickstart` — it is generated from the live build, so it always
describes the current commands, states, and views, plus this machine's stores
and paths. It comes in two variants: the agent guide (path + `commit <id>`
flow, `--json` contracts) and the human guide (`$EDITOR`-driven). A detected
agent gets the agent one, so you will; `--human` / `--agent` force it either
way. `runes init` installs the agent guide as a skill
(`~/.claude/skills/runes/SKILL.md`, `~/.agents/skills/runes/SKILL.md`), minus
anything machine-specific: those files are global, so their text depends only
on the binary. Every `runes init` refreshes them; a hand-edited skill is left
alone until `runes init --force-skill`.

Rune docs are markdown files with KDL frontmatter, and editing them directly is
expected: change the file, `runes diff <id>` to review, `runes commit <id>` to
record just that rune.

## Working on the CLI

- Build and test with `cargo build` / `cargo test`. `just fix` runs
  `cargo clippy --fix` then `cargo fmt`.
- `just ci` runs fmt, clippy, tests and the `small` benchmark tier
  (`cargo bench -p runes-bench -- --tier small`; targets in
  `benches/targets.kdl`). `just bench standard` runs the 100k tier (builds a
  large fixture once; check free disk first). A gated target that misses
  fails the run; a speed claim needs a target there.
- The replica fuzz gate is `core/tests/replica_fuzz.rs` and runs in
  `cargo test`. Reproduce a run with `RUNES_FUZZ_SEED` (printed on every
  run); `RUNES_FUZZ_TRIALS` and `RUNES_FUZZ_BUDGET_SECS` size it. Known
  engine bugs are counted against `core/tests/replica_fuzz.baseline.kdl`.
  The fuzz of the whole CLI path (drafts, merge on save, real sync, files on
  disk) is `seeded_sync_fuzz_full` in `cli/tests/sync_merge.rs`; it runs 2
  trials by default (`RUNES_SYNC_FUZZ_FULL_SEED`, `_TRIALS`, `_ROUNDS`).
- Tests never touch the real `~/.runes`: integration tests spawn every
  process through `cli/tests/support::TestEnv` (temp `HOME` and `RUNES_HOME`,
  `RUNES_TEST_GUARD=1`, which makes the binary exit 70 on the real home).
- `cli/src/main.rs` holds the commands (`cli/src/sync.rs` and
  `cli/src/remote.rs` pull, push, sync and remotes; `cli/src/authors.rs` who
  a change is by); `core/` holds the model, schema, layout
  (`core/src/layout.rs`), index (`core/src/index/`), authorship and keys
  (`core/src/authorship/`), the exchange (`core/src/exchange/`), the
  one-time jj conversion (`core/src/migrate/`, feature `migrate-jj`; test it
  with `cargo test --all-features`) and the storage engine
  (`core/src/engine/`, the only code that names `pijul_core`).
- Licence: GPL-3.0-or-later. Link no Pijul crate but `pijul-core`, and no
  `thrussh*`; `core/tests/licences.rs` checks every dependency's licence.
  Outside contributions need a contributor agreement.
- Vocabulary: a *status* is a *state* (`todo`, `wip`, `closed`) plus an optional
  *substate*, written `state:substate`. Keep docs, help text, errors and
  comments to that split.
- Quickstart text is the installed skill, so keep it accurate and terse. Keep
  environment-dependent lines behind `QuickstartMode.live`, and audience-
  specific ones behind its `audience` (editor-driven advice is human-only,
  `--json` and doc paths lead in the agent variant).

## Docs

- `README.md`: overview, install, store layout, benchmark targets, licence.
- `docs/framing.md`: vision and guiding principles.
- `docs/schema.md`: KDL frontmatter, ID rules, store layout, index
  freshness, references, JSON output.
- `docs/configuration.md`: global and local config keys.
- `docs/exchange-protocol.md`: remotes, pull/push/sync, the wire protocol.
- `docs/merge-protocol.md`: the merge rules (protocol v1), merge on save,
  drafts and incoming changes.
- `docs/framing.md` ends with the status table of the claims (Shown /
  Decided / Not shown); update it when evidence changes.
