# The exchange protocol, v1

How two replicas of one store move changes between them (rn-esd). Runes owns
this protocol; it runs on `pijul-core` alone and does not use `pijul-remote`
(see rn-4wp, Licence). Code: `core/src/exchange/` (sessions, `wire.rs` for the
byte stream), `core/src/engine/exchange.rs` and `core/src/engine/change_file.rs`
(what the store does with what it receives), `cli/src/remote.rs` and
`cli/src/sync.rs` (transports and commands).

Claims below are labelled **Shown** (with the test), **Decided**, or **Not
shown**.

## Transports

- **Local path** (Decided): the client opens the other store in process and
  calls the same request handlers a server would; a push applies under that
  store's own write lock, never by writing its channel from outside.
- **ssh** (Decided): `ssh -o BatchMode=yes -- <host> runes serve --stdio
  '<path>'`, then the protocol on ssh's stdin and stdout. Host keys, agents and
  credentials are ssh's; with `BatchMode=yes` ssh fails instead of prompting.
  `RUNES_SSH` replaces the `ssh` command line and `RUNES_REMOTE_RUNES` the
  `runes` run on the far side (tests use both). Shown:
  `cli/tests/remotes.rs::ssh_uses_batch_mode`, `cli/src/remote.rs` unit test
  `ssh_uses_batch_mode_and_quotes_the_path`.
- `runes serve --stdio [--init] <path>` (hidden) serves one session. Shown:
  `serve_stdio_roundtrip` (plain pipes, no ssh).
- HTTP is the hub's, later, carrying the same messages (Not shown).

Remote URLs: a path or `file://path`; `ssh://[user@]host[:port]/path`
(`/~/x` for a path under the remote home); `host:path`.

## Framing

A frame is its length in ASCII decimal (1 to 10 digits), `\n`, then that many
bytes. Requests and replies are JSON objects in frames of at most 4 MiB;
change files travel as raw frames of at most 32 MiB, right after the JSON
frame that announces them. All the change files of one `put` or one `get`
reply total at most 256 MiB, counted as they arrive. Anything else (a
non-digit before `\n`, a length over its limit, a frame that is not a JSON
object, an unknown `op`) ends the session: the server replies
`{"error": "<why>"}` and closes. A session also ends when no byte arrives for
`RUNES_EXCHANGE_TIMEOUT_MS` (default 120 s). Shown:
`core/tests/exchange.rs` (`exchange_rejects_garbage_frames`,
`exchange_rejects_oversized_frame`, `exchange_times_out_on_a_silent_peer`),
`cli/tests/remotes.rs::serve_refuses_garbage`.

## Requests

Every request is `{"op": "<name>", ...}`; the first must be `hello`.

| op | request fields | reply | then |
| --- | --- | --- | --- |
| `hello` | `versions: [lo, hi]`, `store` (id text; absent when cloning) | `version`, `versions`, `store` | |
| `state` | | `changes` (log length), `state` (Merkle, base32) | |
| `position` | `state` | `position`: the log position just after the change at which the channel had that state, or null | |
| `log` | `from`, `limit` (≤ 10 000) | `hashes` (log order), `next`, `state` after the last listed, `done` | |
| `lacks` | `hashes` (≤ 10 000) | `hashes` the server does not hold | |
| `get` | `hashes` | `count` | `count` raw frames, the change files in order |
| `put` | `hashes` | `applied`, `paths`, `conflicts`, `drafts_kept`, `signatures: [[hash, why]]`, `state` | (client sends one raw frame per hash before the reply) |
| `bye` | | `ok` | the server closes |

A store id is `<64 hex digits>.<epoch year>`. Replicas of one store share it
(their root change is a fixed function of it); a `hello` naming another id
is refused: different stores never sync (Shown:
`core/tests/exchange.rs::exchange_refuses_a_different_store`). With `--init`, a server whose path holds no
store creates it from the client's id (`store publish`; Shown:
`store_publish_creates_the_remote`). Version negotiation: the server answers
with the highest version both speak, or an error (Shown:
`exchange_version_mismatch_errors`).

## A pull, a push, a clone

- **Pull**: `hello`, `state`; if the states match, `bye` (the no-op sync).
  Otherwise page through the server's `log` from the position of the state
  last pulled (a local hint, `.pijul/runes-remotes.json`; an unknown hint
  means from 0), keep the hashes this store lacks, `get` them in batches of
  200, check and save each, `bye`, then apply them all as one batch.
- **Push**: `hello`, `state`; page through this store's own log from the last
  pushed position, ask the server which it `lacks`, sign them (below), `put`
  them in batches of at most 1000 changes or 64 MiB.
- **Clone**: `hello` without a store id, create the local store from the
  server's id, then pull.

The write lock of the store being changed is held only to apply, never during
transfer.

## What a receiver does with a change file

Every change file from a peer goes through one reader
(`engine::change_file::parse`), on one buffer read once (Shown:
`core/tests/signatures.rs::crafted_change_headers_are_refused`,
`mutated_change_files_never_panic`):

1. The 56-byte header is checked before anything is decoded: Runes' format
   version, sections in order and inside the file, the file exactly as long
   as the header says, each section at most 64 MiB once decompressed.
   (pijul-core's own readers trust these numbers; a 10-byte file panicked it
   and a forged length aborted the process.)
2. The hashed section is decompressed and hashed; it must be the hash the
   change was sent under. The contents must match the contents hash.
   Unparsable unhashed JSON is refused, not dropped.
3. The names and paths the change would write are checked: plain names, no
   `.`, `..`, `/`, `\`, NUL, nothing under `.pijul` (Shown:
   `exchange_refuses_path_traversal`, with forged file names).
4. The file is saved atomically under its hash.

Then the batch is applied in one transaction under the receiver's write lock,
ordered by dependencies; a dependency neither held nor in the batch means
nothing is applied (Shown: `exchange_malicious_peer_cannot_apply_partial`).
Already-held changes are skipped, so a repeated or interrupted exchange is
finished by running it again (Shown: `exchange_idempotent_on_duplicate_put`,
`exchange_interrupted_pull_resumes`, and
`cli/tests/remotes.rs::exchange_interrupted_transfer_resumes`, where the
server's stream is cut mid-transfer). Only the touched
files are written out. Then the receiver's post-apply hook runs, still under
the lock: today it reports conflicts and refreshes the index; merge resolvers
(rn-zzo) and fold (rn-ghj) plug in here (Not shown until they land).

### Drafts (Decided)

A touched file with an unrecorded edit is left exactly as it is; its path is
reported (`drafts_kept`) and marked locally (`.pijul/runes-drafts-behind`).
Recording that file is then refused while it differs from the pulled text,
because recording it would undo the pulled changes; `runes commit
--over-pulled` accepts it as it is. The mark clears when the file matches the
recorded text again. Shown: `core/tests/exchange.rs::recording_a_draft_behind_a_pull_is_refused`,
`cli/tests/remotes.rs::pulled_change_under_a_draft_is_never_undone_silently`.
Folding the draft over pulled changes is rn-ghj's.

## Signatures (Decided)

- **At push**, the pushing person's key on this machine signs each change to
  be sent that (a) was recorded in this store (a local list,
  `.pijul/runes-recorded`, never sent), (b) has a person entry first whose key
  is that key, and (c) does not already carry a valid signature by it. A
  change relayed from another peer is never signed, whatever key it names.
  Runes' bookkeeping changes are never signed. Shown:
  `push_signs_person_changes_only`, `sign_unsigned_skips_changes_from_elsewhere`.
- **On receive**, a change is accepted whatever its signature says, and
  invalid signatures are reported (`signatures` in a `put` reply,
  `signature_problems` in `--json`). A hub may refuse instead (Not shown).

## Commands and exit codes

`runes pull`, `runes push`, `runes sync` (pull, then push, whole store) take
`--store`, `--remote` (default `origin`, else the only remote) and `--json`:
`{"schema": 1, "remote", "pulled", "pushed", "signed", "conflicts": [ids],
"drafts_kept": [ids], "signature_problems", "errors"}`. Exit codes: 0 done and
clean; 2 no remote configured; 3 done with conflicts left; 1 failure, the
report saying what succeeded (a failed push after a good pull reports the
pull). Shown: `sync_no_remote_exits_2`, `sync_with_conflict_exits_3_and_lists_ids`,
`sync_push_failure_after_pull_reports_partial`.

Remotes live in the store definition in the global config:

```kdl
store "proj" {
    path "/home/ana/.runes/stores/proj"
    remote "origin" "ssh://host/srv/runes/proj"
}
```

`runes store remote add|remove|list`; `runes store clone <url> [--name]
[--path] [--default]` (a URL some store already has as a remote is pulled into
that store instead; Shown: `clone_from_local_path_is_identical_and_reuses_matching_definition`);
`runes store publish <remote>`.

## Convergence

Three replicas syncing in a fixed shuffled order through one hub, two of them
over ssh, end with the same change set and the same bytes as the hub (Shown:
`three_replica_sync_converges_over_both_transports`); two concurrent pushes
both land (Shown: `concurrent_pushes_both_land`); the same bucket created on
two replicas is one change after an exchange (Shown:
`same_bucket_on_two_replicas_dedupes_over_exchange`).

Not shown: two replicas that first write the store's `.mailmap` (a person
recorded with a display name) independently get a conflict on it; the CLI
tests use email-only identities for that reason.

## Performance

Local-path remote, small tier (5k runes), release binary as a fresh process,
p95 of 30 runs (`cargo bench -p runes-bench -- --tier small`), gated in
`benches/targets.kdl` at the worse of two runs + 50% (Shown):

| scenario | p95, two runs | target |
| --- | --- | --- |
| `sync.noop` (pull and push, nothing to move) | 9.1, 9.4 ms | 14 ms |
| `pull.100` (100 one-rune changes) | 458, 426 ms | 690 ms |
| `push.100` (100 one-rune changes, signed) | 569, 565 ms | 855 ms |

Received change files are not fsynced (as Pijul does not fsync the ones it
records): with it, `pull.100` took 991 ms on macOS, where `sync_all` is a full
device flush. A crash can lose a received file not yet applied; the next
exchange fetches it again. Standard tier (100k runes): Not shown (rn-4wp's
goal for `pull.100` there is 300 ms; small tier is already above it). Over
ssh: Not shown.
