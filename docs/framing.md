# Runes Framing

## Vision

Runes is a developer-first work management system built on simple, file-and-VCS-native workflows. Low ceremony for personal and shared work alike, with high-signal collaboration when it matters.

## Principles

These bind the code. Labels: **Shown** (a test or benchmark in this
repository demonstrates it), **Decided** (a choice, with its reason), **Not
shown** (expected or believed, not demonstrated). Each claim points to its
evidence; `cli/tests/docs.rs` (`docs_claims_point_to_existing_evidence`)
fails when a cited path or test does not exist.

1. **Speed is a measured claim.** Each command has a latency target at a
   stated store size, and a benchmark in the repo fails when a gated target
   is missed. A command's cost grows with what it reads or changes, never
   with the size of the store or its history. Targets: `benches/targets.kdl`,
   measured by `benches/latency.rs` (`cargo bench -p runes-bench -- --tier
   small`, or `--tier standard` for 100k runes). Reads that never walk
   history: `reads_never_walk_history` (`cli/tests/index.rs`).
2. **Convergence is a tested claim.** The same changes, applied in any order,
   give the same bytes for every part of a rune. Fuzz tests in the suite
   check it and the engine version is pinned (`pijul-core =
   "=1.0.0-beta.26"` in `core/Cargo.toml`). The claim does not hold
   everywhere yet; see the table below.
3. **Merge rules are written down and versioned.** Every rule Runes uses to
   combine concurrent edits is in `docs/merge-protocol.md` (protocol v1), and
   changing one is a protocol change. A resolution Runes builds is rebuilt
   from its inputs on every replica and must match byte for byte.
4. **Claims carry their evidence.** Statements in docs and runes are
   labelled Shown, Decided or Not shown and point to the test, benchmark or
   script that backs them.
5. **Humans act on runes.** People and agents create, edit, comment on and
   close runes; channels, sessions and engines are internal, and Runes
   decides how a change is recorded. Decided: no command takes a channel,
   session or engine argument (`runes --help`); no test enforces it.

## Status of the claims

Status reviewed 2026-11-16. The overhaul and authority extension are still under
validation. Soak and benchmark results describe the cited revisions and sampled
ranges; concurrent work on the measurement machine can affect timings.

| Claim | Status | Evidence and limits |
|-------|--------|---------------------|
| Recorded state converges (replicas holding the same changes hold the same bytes) | Shown, with known exceptions | `core/tests/replica_fuzz.rs` runs in `cargo test` and fails when a known pijul-core defect exceeds its cap in `core/tests/replica_fuzz.baseline.kdl`, or on any unknown divergence. Earlier baseline soak: 2,600 trials over 4 fresh seeds, 0 unknown, 18 known (case 4 ×11, case 3 ×5, case 2 ×2), under the caps. |
| Known pijul-core defects | Not shown fixed in the production dependency | Cases 1–4 and 7 remain pinned engine limits (`known_c3w_bug2_pull_order_divergence`, `known_c3w_bug3_resolution_as_cycle`, `known_c3w_case4_prose_deletes_drawn_by_apply_order`, `soak_unknowns_replay_as_classified`). Case 5 is nondeterministic naming (`known_concurrent_rename_name_is_nondeterministic`). Case 6 was a Runes replay/build defect: canonical replay fixed it, trial 0xc1a55165 converges, and its classification was withdrawn from `core/tests/replica_fuzz.baseline.kdl`. Experimental engine patches are not production fixes. |
| Full CLI path converges (drafts, merge on save, real sync, files on disk) | Shown in sampled runs, with known engine exceptions | `seeded_sync_fuzz_full` (`cli/tests/sync_merge.rs`; 2 trials by default, more with `RUNES_SYNC_FUZZ_FULL_TRIALS`). Earlier 40-round samples had about 450 trials over three fresh seeds with 0 unknown. The earlier 0xf6042 failure is classified and pinned as engine case 3 by `full_fuzz_f6042_is_bug3_through_an_escalated_frontmatter_conflict`; it is not an unresolved unknown or a demonstrated fix. |
| Authority comment convergence | Shown for pinned regressions and sampled runs; opt-in draft | `core/tests/authority.rs` checks causal comment ordering, both push orders, fresh clones and original credit. `authority_comment_and_stale_marker_regressions_converge` pins five prior failures. At df18224dc42db3fcb8438246165b2252de64287d, 600 authority trials over 0xa0e00000–0xa0e00257 had 0 known/unknown failures, 0 comment escalations and 4,460 successful rebuilds; clone/content/credit checks ran. Evidence: /Users/anowell/proj/runes-evidence/authority-2026-11-16/. A comment escalation fails the gate. The user confirmed preserving concurrent prose conflicts on 2026-11-16; the cited soak predates that policy change; authority is not enabled in Runehub by this work. |
| Authority domain conflicts | Reported without deleting references, within a stated scope | `clean_push_reports_dependency_cycles_without_removing_edges`, `authority_reports_missing_dependencies_after_a_clean_push`, `multi_batch_push_rechecks_earlier_dependency_warnings`, and `authority_domain_reports_survive_noop_sessions_and_target_creation` cover clean pushes, batch boundaries and standing no-op reports. Forward dependencies of touched sources and previously reported issues are checked. Untouched incoming dependents after target deletion, and parent/milestone validation, remain rn-25l; see `docs/merge-protocol.md`. |
| Recording is causal (a rune's changes each depend on the file's heads) | Shown | `sequential_pair_edits_are_not_concurrent`, `recorded_edit_sequences_reproduce_exactly` (`core/tests/reorder.rs`). Consequence: changes to one rune cannot be cherry-picked independently. |
| Deleting a rune converges | Decided | `runes delete` writes a tombstone; removing a file is never recorded, because real file deletions diverge (`known_file_deletes_diverge`). |
| Speed at the small tier (5k runes) | Shown, on an earlier line | `just ci` runs every gated `small` target in `benches/targets.kdl`. The last small-tier runs (after the second merge-review pass) passed every gate, `merge.comment-resolve` at the edge (one run 20.2 ms against 20 ms); not rerun on the final line. |
| Speed at the standard tier (100k runes) | Partly shown | The tier was last run before the final fixes and not rerun on the final line. Known miss: `bulk.1000` (p50 about 1.1 s against 1 s after the rn-ghj pass, measured on a loaded machine; the gate is left failing). `cache.catch-up-1000` was last measured at its cap (249.6 ms p95 against 250 ms). |
| Speed at 1M runes | Not shown | The `smoke-1m` tier has never been run (disk space). |
| Remotes over a local path | Shown | `cli/tests/remotes.rs`, `core/tests/exchange.rs`, `core/tests/hostile_server.rs`. |
| Remotes over ssh | Shown against a local OpenSSH server; not shown elsewhere | `cli/tests/real_ssh.rs` runs each scenario against its own unprivileged `/usr/sbin/sshd` (OpenSSH_10.3p1, LibreSSL 3.3.6, macOS) on 127.0.0.1: publish, clone, push, pull and sync converging, a forced command, 2,000 changes, an interrupted push, unreachable, host-key and auth failures, no prompts, shell characters in store names, two concurrent pushes. Not shown: other ssh servers or platforms, real networks, latency or packet loss. |
| Signatures | Shown | Signed at push, verified on read: `log_and_show_mark_signature_state` (`cli/tests/identity.rs`); checked against Pijul's own vectors (`core/tests/data/pijul-sig-vectors`). |
| Migration from jj stores | Shown on copies only | `cli/tests/migrate_jj.rs`, `core/tests/migrate_jj.rs`; copies of two real stores converted to "Verified". The live stores have not been converted. The jj-era binary is not locked out of a converted store (README, "Converting a jj store"). |
| Licence of the distributed binary | Open | GPL-3.0-or-later (`core/tests/licences.rs`); whether `pijul-macros` (GPL-2.0-only, a build-time proc-macro) reaches the binary is unresolved (README, Licence). |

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
