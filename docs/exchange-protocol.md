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
- **ssh** (Decided): `ssh -o BatchMode=yes [-p <port>] -- <host> runes
  serve --stdio '<path>'`, then the protocol on ssh's stdin and stdout. Host
  keys, agents and credentials are ssh's; with `BatchMode=yes` ssh fails
  instead of prompting, and Runes never accepts a host key itself. The port
  comes from `ssh://host:port/…`; every other ssh option (identity, known
  hosts, jump hosts, timeouts) is ssh's own configuration, or goes in
  `RUNES_SSH`, which replaces the `ssh` command line (split on spaces, so
  `RUNES_SSH="ssh -F /path/to/config"` works; an `-o` option given there
  comes before Runes' own and wins). `RUNES_REMOTE_RUNES` replaces the `runes` run on
  the far side. The path is quoted for the far side's shell (a leading `~/`
  left for it to expand), so a path is never read as shell code.
  - Shown against a real server: `cli/tests/real_ssh.rs` starts, per test,
    an unprivileged `/usr/sbin/sshd -D -e` (OpenSSH_10.3p1, LibreSSL 3.3.6,
    on macOS) on 127.0.0.1 and a random port, with its own host key, an
    `authorized_keys` of its own, `UsePAM no`, `StrictModes no`, and
    `SetEnv` giving the far side a temp `HOME` and `RUNES_HOME`; clients use
    `RUNES_SSH="ssh -F <temp config>"` (a fresh ed25519 key, a pre-seeded
    `UserKnownHostsFile`, `StrictHostKeyChecking yes`, no agent). Shown
    there: `store publish` and `store clone`, push, pull and sync with
    concurrent edits converging to byte-identical trees
    (`publish_clone_and_sync_converge`); a key whose `authorized_keys` entry
    is `command="runes serve --stdio <path>",restrict`, which serves the
    pinned store whatever path the client names
    (`forced_command_serves_the_pinned_store`); 2,000 changes each way
    (`two_thousand_changes_push_and_pull`); a push killed while its first
    batch is in flight and again between batches, then retried: nothing
    lost, nothing left over, the far session ends by itself
    (`interrupted_push_then_retry`); no server on the port, exit 4 at once
    (`unreachable_server_exits_4`); a listener that never speaks, exit 4
    after the idle timeout (`silent_listener_is_unreachable_not_a_hang`); a
    changed or unknown host key, exit 4 `host-key`, nothing sent, known_hosts
    untouched (`host_key_mismatch_fails_closed`); an unauthorized key, exit 4
    `auth` (`wrong_key_is_an_auth_failure`); with stdin closed, neither an
    unknown host key nor a key locked by a passphrase prompts, and a forced
    `SSH_ASKPASS` is never run (`batch_mode_never_prompts`); store names
    with spaces, `;`, `$()`, backquotes, quotes, `|` or `&&` refused by
    `store clone` and `store publish` before ssh runs, reaching the far side
    as literal paths otherwise, and a store whose path holds them served
    intact (`shell_characters_in_store_names_are_never_code`); two clients
    pushing at once, both landing (`two_clients_push_at_once`). A test
    skips, saying why, where `sshd`, `ssh` or `ssh-keygen` is missing or
    `sshd` cannot start (`RUNES_REQUIRE_SSHD=1` makes that a failure).
    Also: `cli/tests/remotes.rs` with a stand-in script for `ssh`, and the
    unit test `ssh_uses_batch_mode_and_quotes_the_path`.
  - Not shown: other ssh servers (Dropbear, Windows OpenSSH, a hub's), other
    client platforms, `sshd` run by root with PAM, real networks (latency,
    loss, a connection dropped by the network rather than a killed client),
    ssh multiplexing (`ControlMaster`), and agents or hardware keys.
- `runes serve --stdio [--init] <path>` (hidden) serves one session. Shown:
  `serve_stdio_roundtrip` (plain pipes, no ssh). The path comes from the
  client, so `serve` serves only a store its Runes home knows (one under
  `$RUNES_HOME/stores/` or defined in the global config; a local config in
  the working directory is ignored), and `--init` creates a store only as
  `$RUNES_HOME/stores/<name>`, with a valid name, in an empty or missing
  directory (Shown: `serve_is_scoped_to_known_stores`). A restricted ssh
  key (`command="runes serve --stdio /srv/x"`) must still pin the path
  itself. There is no authentication of the pusher in v1 beyond ssh's; a
  hub needs its own (Not shown).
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
`{"error": "<why>"}` and closes. Buffers grow as bytes arrive (64 KiB steps),
never to an announced length up front.

Both sides bound a session (rn-esd review findings 4, 5, 9), configurable by
environment for tests and hubs:

| bound | default | variable |
| --- | --- | --- |
| no byte arrives | 120 s | `RUNES_EXCHANGE_TIMEOUT_MS` |
| one frame takes longer than the timeout + its length at the minimum rate | 4096 B/s | `RUNES_EXCHANGE_MIN_RATE` |
| the whole session | 4 h | `RUNES_EXCHANGE_DEADLINE_S` |
| change bytes moved in one session, either way | 4 GiB | `RUNES_EXCHANGE_MAX_BYTES` |
| changes listed in one session's log | 10 000 000 | |
| hashes or texts in one request or reply | 10 000, texts ≤ 4096 bytes | |
| hunks in one change | 100 000 | |

A server checks a `get` before reading any file (no duplicates, every hash
held, the files' total ≤ 256 MiB) and streams the files one at a time. A
client checks every reply: `log` pages must continue where asked
(`next == from + len`), be non-empty until `done`, hold no duplicates and
stop at the length the server claimed; a `get` must return as many files as
asked; states must be well formed; a `lacks` reply may name only hashes it
was asked about; an error text from the peer is truncated and its control
characters escaped. Shown: `core/tests/hostile_server.rs` (a looping or lying
log, bad `get` replies, push replies, bounded wire replies, slow peers cut
off, the server's `get` bounded before reading). Shown also:
`core/tests/exchange.rs` (`exchange_rejects_garbage_frames`,
`exchange_rejects_oversized_frame`, `exchange_times_out_on_a_silent_peer`),
`cli/tests/remotes.rs::serve_refuses_garbage`.

## Requests

Every request is `{"op": "<name>", ...}`; the first must be `hello`.

| op | request fields | reply | then |
| --- | --- | --- | --- |
| `hello` | `versions: [lo, hi]`, `store` (id text; absent when cloning) | `version`, `versions`, `store`, and `authority: true` plus optional `domain` (a `put` report snapshot) from a store's authority (docs/merge-protocol.md, Authority resolutions) | |
| `state` | | `changes` (log length), `state` (Merkle, base32) | |
| `position` | `state` | `position`: the log position just after the change at which the channel had that state, or null | |
| `log` | `from`, `limit` (≤ 10 000) | `hashes` (log order), `next`, `state` after the last listed, `done` | |
| `lacks` | `hashes` (≤ 10 000) | `hashes` the server does not hold | |
| `get` | `hashes` | `count` | `count` raw frames, the change files in order |
| `put` | `hashes` | `applied`, `paths`, `conflicts`, `drafts_kept`, `signatures: [[hash, why]]`, optional `dangling: [[rune, target]]`, `cycles: [[rune, target]]`, `missing_references: [{id, kind, target}]`, `conflict_details: [{path, id, area, reason, prompt}]`, `state` | (client sends one raw frame per hash before the reply) |
| `bye` | | `ok` | the server closes |

An authority's `dangling`, `cycles`, and `missing_references` lists are current
snapshots of observed issues. `dangling` retains dependency pairs;
`missing_references` identifies `parent` (milestone-container placement) or
`milestone` targets that are absent or deleted. Explicit foreign-store references
are not checked. Each batch
rechecks unresolved sources from earlier batches, so a target created later or a
repaired cycle removes its earlier warning. `hello` also returns the snapshot in
optional `domain`; no-op pushes still report standing domain conflicts. Missing
optional fields mean no reported domain conflicts, for compatibility with older
peers.

An authority also includes a complete standing conflict snapshot in optional
`conflict_details`, both after `put` and in the `hello` report. Prompts identify
recorded conflicting authors, times and changes. Missing or null means an older
peer did not supply details; an empty list means no reported textual conflict.
The client replaces earlier batch snapshots so resolved conflicts do not leave
stale prompts. Strings and lists are bounded by the wire frame limits, and peer
text is escaped for terminal display. A push leaving an acknowledged prose
conflict returns exit 3 with details even without a pull; changes remain accepted
on the hub. No-op sessions repeat standing conflicts until resolved.

The authority keeps recorded references, file identities, unresolved source IDs
and a validated channel checkpoint in `.pijul-runes/runes-domain.sqlite`. This is
derived data; the earlier JSON pending-source cache is ignored. Rows come from the
recorded graph, never from draft-influenced search rows or working files. Under the
engine write lock, new feed identities update their rows and invalidate incoming
references by both old and new rune ID. Removing or tombstoning a target therefore
reports unchanged dependents too; renaming it preserves identity, and a new live
target with the same ID clears the missing-target report.

Warm validation reads only changed recorded files, then checks affected incoming
references, pending sources and reachable dependency edges. A no-op with no pending
issues reads no rune contents and writes no cache rows. Missing, damaged,
version-mismatched or invalidated cache state rebuilds from the engine change feed
(one header read per historical change and current recorded rune contents), not a
store-file scan. Reference rows and checkpoint commit in one SQLite transaction;
a crash cannot publish a checkpoint ahead of its reference data. The optional wire
fields retain the existing bounded-list/frame limits; this is not a paginated
unbounded conflict feed.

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
  last pulled (a local hint, `.pijul-runes/runes-remotes.json`; an unknown hint
  means from 0), keep the hashes this store lacks, `get` them in batches of
  200, check and save each, `bye`, then apply them all as one batch.
- **Push**: `hello`, `state`; page through this store's own log from the last
  pushed position, ask the server which it `lacks`, sign them (below), `put`
  them in batches of at most 1000 changes or 64 MiB.
- **Clone**: `hello` without a store id, create the local store from the
  server's id, then pull. The new store is built in a hidden sibling,
  `.<name>.partial-<pid>`, and renamed into place only when complete; a
  failure removes it, and partials of dead processes are removed by the next
  clone. Store discovery skips hidden directories (store names may not start
  with `.`). Shown: `a_failed_clone_leaves_nothing_and_retries`.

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
3. The names and paths the change would write are checked: plain printable
   ASCII names, no `.`, `..`, `/`, `\`, NUL, nothing under `.pijul` or `.pijul-runes` in any
   case (Shown: `exchange_refuses_path_traversal`, with forged file names).
4. The file is saved under its hash: written to
   `.pijul-runes/runes-incoming/<pid>-<hash>.tmp`, fsynced (a plain `fsync`, not
   `F_FULLFSYNC`), renamed. A file already held is never replaced, unless it
   is damaged or the new copy adds a valid signature by the change's first
   author (so a relay cannot strip or swap a signature; Shown:
   `a_stored_signature_is_never_stripped_or_replaced`). Each receiving
   process lists what it saved in `.pijul-runes/runes-incoming/<pid>-….pending`;
   files of a batch that is refused are removed (Shown:
   `refused_pushes_leave_no_change_files`), and the next exchange sweeps what
   a killed receiver left (Shown: `a_killed_receivers_leftovers_are_swept`).

### The store allow-rule (Decided)

What a change would create is decided from the graph after applying it,
never from the hunks' own path fields (which a sender chooses; Shown:
`forged_hunk_paths_change_nothing`): every new or moved path, and everything
under a moved directory, must be one a store may hold
(`core/src/engine/store_paths.rs`), or the whole batch is refused before any
file is written:

- `.mailmap`; `.runes`, `.runes/keys`, `.runes/keys/<KEY>-<tag>.kdl`
- `.kinds`, `.kinds/schema.kdl`, `.kinds/<kind>.md`, at the root or in a
  project
- a project `[a-z0-9][a-z0-9_]{0,63}`, not a Windows device name; its
  buckets (names of the store's epoch) and `_archive`
- in those: rune files `<short>--<slug>.md` and milestone containers
  `<short>--<slug>` holding `_milestone.md` and rune files (`short`
  `[a-z0-9]{1,32}`, `slug` `[a-z0-9-]+`, at most 240 bytes)

Every allowed name is lowercase ASCII from a fixed grammar (a key claim's key
excepted, uppercase base32), so no two differ only in case or Unicode
normalisation and none ends in a dot or space: `.PIJUL`, an NFD `.pijul`,
`rn.` and `RN/` next to `rn/` are all refused. Runes directly in a project
or `_archive` (the layout before buckets) stay allowed for migrated stores.
The rule applies to what is received, not to what a person records locally;
the CLI makes nothing it refuses: `new` and `move` refuse a project name or a
custom `--id` outside the grammar, and a rune's slug is cut to 100 bytes
(`layout::SLUG_MAX`). Shown: `received_paths_follow_the_store_allow_rule`
(21 hostile names), `a_move_out_of_the_allowed_layout_is_refused`, the unit
tests in `store_paths.rs`, and
`cli/tests/remotes.rs::a_store_with_every_kind_of_object_clones_whole` (two
projects, a full bucket and its `.1` overflow, a milestone with a child, an
archived rune, doc and decision kinds, a custom kind with its files, a long
and an odd title, a moved rune, comments, the mailmap).

### Bookkeeping (Decided)

A change authored `runes` alone is bookkeeping only when it is byte for byte
one Runes builds: a store root, or the creation of `.mailmap` (empty),
`.runes`, `.runes/keys`, a project or a bucket, each with the message and
timestamp Runes gives it (a project 1 January of the epoch year, a bucket its
date, at 00:00 UTC). A merge resolution (`runes: resolve
... v1`) is listed in `log` and verifies as bookkeeping when it is the
change the resolver rebuilds from its inputs. Anything else authored `runes`
is listed in `log` and reported `NotBookkeeping` by verify; it is not
refused. Shown:
`bookkeeping_is_only_the_directories_runes_makes`.

### Damaged change files

A change file found unreadable (a crash can leave an applied change's file
short) is noted in `.pijul-runes/runes-damaged`; reading it is an error, not a
panic, and the next pull fetches it again before anything else (`repaired`
in the report). Shown: `a_truncated_change_file_is_repaired_by_pull`.

A pull also finds damage nothing has read yet, by length alone (the
56-byte header gives the file's length; `Engine::check_lengths`): (a) the
changes the last pull fetched, listed in `.pijul-runes/runes-fetched`,
written with `fsync` before any of their files, and cleared once a pull
finds them whole; (b) every change the peer's log pages name that this
store holds, so a pull that compares the whole log (no hint) checks every
held file. A cut or missing file is noted damaged and fetched again in the
same pull. Shown: `core/tests/exchange.rs::pull_refetches_a_file_the_last_pull_fetched_and_a_crash_cut`,
`pull_checks_held_files_the_peers_log_names`. Not shown: damage inside a
file of the right length (a hash check reads the whole file; `runes store
doctor` does that), and a file cut after the pull that last checked it
cleared the list, outside a page a later pull reads.

One damaged file never stops the store (e2e finding H4). Any read that
fails on a change file checks it (`Engine::heal_change`) and notes it, so a
missing file is fetched again too (before, only a read through `log` noted
it, so a missing file was never repaired):

- **Damaged signature** (the unhashed section, outside the hash; the hashed
  section and contents still match): the change is sound and stays usable.
  Its unhashed section is replaced by the signature `damaged on disk`, so
  pijul-core reads it again and `log`/`show` mark it `(invalid signature)`
  (`verification.state: "invalid"`); it is noted, and the next pull
  replaces the file with a copy carrying a valid signature.
- **Damaged contents or a missing file** (hash mismatch, truncated,
  unreadable): never applied or trusted. `log`/`show` mark it `(change file
  unreadable)` (`verification.state: "unreadable"`; `log` shows the
  message `(change file unreadable)`), the index takes the files it touched
  as unedited and indexes the change with that message, `show` of a rune
  that needs it prints the text without line credits, and a record that
  needs it (a `new` in its directory) fails naming `runes pull`. The next
  pull fetches it again.

`runes store doctor` checks every change file and lists both kinds under
`changeFiles`. A pull that repaired a change file rebuilds the index, so a
change indexed while unreadable shows its authors and time again (Shown:
`a_repaired_change_shows_its_author_without_a_rebuild`); `store doctor`
rebuilds it too. Shown: `cli/tests/damaged_changes.rs`.

Then the batch is applied in one transaction under the receiver's write lock,
ordered by dependencies; a dependency neither held nor in the batch means
nothing is applied (Shown: `exchange_malicious_peer_cannot_apply_partial`).
Already-held changes are skipped, so a repeated or interrupted exchange is
finished by running it again (Shown: `exchange_idempotent_on_duplicate_put`,
`exchange_interrupted_pull_resumes`, and
`cli/tests/remotes.rs::exchange_interrupted_transfer_resumes`, where the
server's stream is cut mid-transfer). Only the touched
files are written out. Then merge's post-apply step
(`merge::after_apply`, docs/merge-protocol.md) runs once per batch, still
under the lock and inside every apply (pull, push into a store, `serve`,
clone, migration's verify): resolvers record their resolutions, drafts are
folded, and the conflicts left are reported. A marker
(`.pijul-runes/runes-applying`) written before the batch lets the next write lock
finish the step if a crash comes between the two (Shown:
`cli/tests/sync_merge.rs::a_pull_killed_before_the_merge_step_is_finished_by_the_next_write`).
The touched files are written before the transaction commits, so before
writing them the receiver saves the log length and a hash of each file it
may write (`.pijul-runes/runes-applying.output`); if the commit never comes (a
crash, crash point `exchange-after-output`, or an error), the failed apply
or the next write lock puts each changed file back to its recorded text
(or removes it if it was absent). Before this, the next pull took such
files for drafts and folded them, repeating the pulled comments in a rune
nobody edited (e2e finding H2). Shown: `cli/tests/killed_apply.rs`.
An amended change (one that replaces others) is left out of the batch with
every change of the batch that depends on it, and its file is removed; the
rest applies, and a pull lists what was left out (`refused` in `--json`,
`not applied:` lines otherwise; a `put` does not report it). Shown:
`core/tests/incoming.rs::exchange_leaves_an_amended_change_out_of_a_batch`.
The index needs no step
here: every index of the store compares its channel checkpoint with the
store on its next read and ingests the changes since (docs/schema.md, Index),
whoever applied them, a `serve` for another machine included (Shown:
`cli/tests/remotes.rs::pulled_changes_reach_the_index_without_fresh`).

### Drafts (Decided)

A touched file with an unrecorded edit is folded onto the pulled text, as on
save (docs/merge-protocol.md, Incoming changes): it stays on disk,
uncommitted, now on top of the pulled changes, and its path is reported
(`draftsKept`, and `merge.draftKept`). Recording it afterwards keeps the
pulled changes. Shown:
`core/tests/exchange.rs::a_draft_behind_a_pull_is_folded_and_records_without_undoing`,
`core/tests/exchange.rs::push_into_store_with_draft_folds_it`,
`cli/tests/remotes.rs::pulled_change_under_a_draft_is_never_undone_silently`,
and for hand-edited fields under pulled field edits
`cli/tests/sync_merge.rs::draft_field_edit_survives_a_pull_after_a_field_merge`,
`hand_edited_fields_survive_pulled_field_edits`.

## Signatures (Decided)

- **At push**, the pushing person's key on this machine signs each change to
  be sent that (a) was recorded in this store (a local list,
  `.pijul-runes/runes-recorded`, never sent), (b) has a person entry first whose key
  is that key, and (c) does not already carry a valid signature by it. A
  change relayed from another peer is never signed, whatever key it names.
  Runes' bookkeeping changes are never signed. Shown:
  `push_signs_person_changes_only`, `sign_unsigned_skips_changes_from_elsewhere`.
- **On receive**, a change is accepted whatever its signature says, and
  invalid signatures are reported (`signatures` in a `put` reply,
  `signatureProblems` in `--json`). A hub may refuse instead (Not shown).

## Commands and exit codes

`runes pull`, `runes push`, `runes sync` (pull, then push, whole store) take
`--store` and `--remote` (default `origin`, else the only remote). With the
global `--json` they print one object (docs/schema.md, JSON output):
`{"schema": 1, "store", "remote", "pulled", "pushed", "signed",
"conflicts": [ids], "pending": [ids], "authority", "draftsKept": [ids],
"signatureProblems", "duplicateIds": [{"id", "paths"}], "dangling": [{"id", "target"}], "dependencyCycles": [{"id", "target"}], "missingReferences": [{"id", "kind", "target"}], "refused", "repaired", "merge"}`, where `merge` is null when nothing was pulled, else
`{"merged", "draftKept", "resolutions", "conflicts": [{"area", "reason",
"prompt"}]}` for the pull side;
a failure adds `"error": {"code", "message"}` beside what did succeed, early
ones (an unknown store or remote) included, and the message also goes to
stderr. Paths a peer names are only labels (by file name, control
characters escaped); no file is opened for them. `conflicts` lists every
conflict standing in the store, not only those this exchange made: the files
an apply left in conflict are noted in `.pijul-runes/runes-conflicts`, re-checked
on every report, and dropped from that file at the next apply once resolved
(`the_conflict_list_forgets_resolved_files`). Exit
codes, with the error `code`: 0 done and clean; 3 done with conflicts left
(no error), unless the remote is its store's authority and the exchange
has not acknowledged the conflict (a pull alone, a failed push): then the
conflicts are listed as `pending` (awaiting hub), `conflicts` is empty and
the exit is 0; 1 `error`, any other failure; 4 `unreachable`, the remote cannot
be reached (ssh failed, exit 255, or connection refused; no answer within the
idle timeout; or no store at a local path,
`a_missing_local_remote_is_unreachable`), also exit 4 with code `host-key`
(ssh refused the far side's host key: the message says to check its
fingerprint and fix known_hosts) or `auth` (the far side refused this
machine's credentials: the message says to check that `ssh` logs in
without a prompt and the key is authorized); 5
`no-remote-runes`, the far side has no `runes` (exit 126/127); 6 `protocol`,
a protocol error (version, different stores, garbage); 7 `closed`, the peer
closed the connection (with its exit status and the tail of its stderr); 8
`no-remote`, the store has no remote. Exit 2 is a usage error, as for every
command (it was "no remote" before the exchange met rn-eg2's conventions).
The report says what succeeded (a failed push after a good pull reports the
pull). Shown: `sync_no_remote_exits_8`, `sync_with_conflict_exits_3_and_lists_ids`,
`sync_push_failure_after_pull_reports_partial`, `json_report_on_every_failure`,
`ssh_failures_are_told_apart`, `cli/tests/json_ux.rs::json_sync`, and over a
real sshd `cli/tests/real_ssh.rs` (above). `store clone` and `store
publish` exit 1 on any failure, with the same messages.

Change messages and paths from any peer have their control characters
escaped before `log`, `show` or `blame` print them (lines stay lines; Shown:
`peer_messages_are_escaped`).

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
`three_replica_sync_converges_over_both_transports`); two pushes that meet at
a barrier in the hub's `put`, one over a local path and one over ssh, both
land (Shown: `concurrent_pushes_both_land`); the same bucket created on two
replicas is one change after an exchange (Shown:
`same_bucket_on_two_replicas_dedupes_over_exchange`). A seeded fuzz of three
replicas (new runes, concurrent edits, pulls and pushes between random
pairs) ends with one change set, the same standing conflicts everywhere, and
every unconflicted file the same bytes as its recorded text everywhere
(Shown: `seeded_replica_fuzz_converges`).

`.mailmap` is created by a fixed-content change (empty, `runes: file
.mailmap`), so two people whose first commits both write it make two edits
of one file. The mailmap resolver (docs/merge-protocol.md, The mailmap)
merges them as a set of lines with no conflict, and every replica ends with
the same bytes and change set; a further sync moves nothing (Shown:
`core/tests/exchange.rs::first_mailmap_writes_merge_as_a_set`,
`cli/tests/remotes.rs::first_display_names_merge_as_a_set` for two and
three replicas in different sync orders,
`same_person_on_two_machines_is_one_mailmap_line`,
`one_email_two_names_takes_the_later_name`).

Conflicted files do not have the same bytes on every replica: Pijul writes
the sides of a conflict in each replica's local order, so two replicas show
the same sides in different orders (Shown, same tests: equal once each side's
order is set aside). Resolvers (rn-zzo) must give the same result whatever
the order.

## Performance

Local-path remote, small tier (5k runes), release binary as a fresh process,
p95 of 30 runs (`cargo bench -p runes-bench -- --tier small`), gated in
`benches/targets.kdl` at the worse of two runs + 50% (Shown; first
measurement, before the index integration):

| scenario | p95, two runs | target |
| --- | --- | --- |
| `sync.noop` (pull and push, nothing to move) | 9.1, 9.4 ms | 14 ms |
| `pull.100` (100 one-rune changes) | 458, 426 ms | 690 ms |
| `push.100` (100 one-rune changes, signed) | 569, 565 ms | 855 ms |

### Cost proportional to what moves (rn-esd review finding 12)

Before 2026-11-13 a pull of k runes into a directory of n entries cost
about k × n change-file reads: every touched file was output on its own,
and pijul-core's output lists every entry of each directory on the
prefix's path, reading each entry's name from its change file (a
256-entry cache). `pull.500` took 9-14 s, and grew with the bucket. Now
(Shown, `core/src/engine/exchange.rs`, `batch_store.rs`):

- an apply reads through the batch: its changes parsed once (by Runes'
  checked reader) and served from memory to pijul-core, and every file
  name read once per batch;
- several touched files in one directory are output as that directory,
  with a working copy that writes only them, when every entry the graph has
  there is in the tree or new in the batch, none moved, and the subtree is
  no larger than k × n; otherwise file by file as before (Shown:
  `a_pull_into_a_filled_bucket_outputs_the_bucket_once`,
  `a_kept_new_file_draft_makes_its_bucket_output_file_by_file`);
- received files are parsed and checked all before any is saved, with the
  incoming list, damaged list and channel lookup once per batch; a clone
  writes them in place (its store is private until renamed; Shown:
  `received_changes_are_all_checked_before_any_is_saved`,
  `a_batch_that_fails_to_save_leaves_no_change_files`,
  `a_clone_writes_change_files_in_place_and_leaves_no_temporaries`);
- signatures are judged on the apply's parse, not read again (Shown:
  `a_pull_reports_invalid_signatures`).

`RUNES_PROFILE=1` prints per-phase timings of a pull, push or clone to
stderr.

Three alternating runs each of the old (`e848545c`) and new binary,
2026-11-13, load 11-23 (two other agents benchmarking), p50 / p95:

| scenario | before | after | target |
| --- | --- | --- | --- |
| `pull.500` (500 new runes, mostly one existing bucket) | 9.2-14.2 s / 10.8-14.9 s | 191-232 / 412-572 ms | 860 ms |
| `clone` (a copy of the fixture: 5k runes, 641 changes) | 1.08-1.14 / 1.35-2.39 s | 0.80-1.30 / 1.13-1.95 s | 2.9 s |
| `pull.100` | 84-98 / 143-260 ms | 65-79 / 113-169 ms | 690 ms |
| `push.100` | 90-108 / 131-275 ms | 102-136 / 168-562 ms | 855 ms |
| `sync.noop` | 7.2-8.1 / 8.0-8.8 ms | 7.5-10.6 / 8.8-11.8 ms | 14 ms |

The fixture clone is bound by writing its 5k files and did not change
beyond noise. A clone of a larger store (the bench mirror after one run:
8 609 changes, 13 278 files; `RUNES_PROFILE`, single runs) went from 8.5 s
to 5.8-6.6 s; what is left is per change or per file (writing change files
and rune files, reading them back for the post-apply check, pijul-core's
apply). Not shown: standard tier.

What stays O(directory) is inside pijul-core (Shown by `RUNES_PROFILE`): an
output prefix lists every entry of each directory on its path and reads
each entry's name from its change file, so even one rune pulled into a
bucket of 900 spends 105-133 ms in output, against 8-12 ms into a bucket of
5. Upstream, matching the prefix against the tree's names before reading
name metadata would make it O(path depth); smaller buckets would cut it in
proportion (a 250-rune bucket about 4×, Not shown).

Received change files get a plain `fsync` before they are renamed into
place (a full `sync_all`, `F_FULLFSYNC` on macOS, took `pull.100` to 991 ms).
A file a crash still loses or shortens is repaired by the next pull (see
Damaged change files). Standard tier (100k runes): Not shown (rn-4wp's
goal for `pull.100` there is 300 ms; small tier is already above it).

Over ssh to a local sshd (`two_thousand_changes_push_and_pull`, debug build,
printed, not gated; 2026-11-13, one run): a push of 2,002 one-rune changes
took 3.0 s and a pull of them 2.5 s, against a store of a few runes; a
retried push of 502 changes 0.9 s. Not a benchmark: no gate, no tier, no
network latency.

## Embedding the exchange server

A host that serves stores to many people (a hub) runs the same server as
`runes serve --stdio`, from the library, with its own policy. Nothing here
changes the protocol: the bytes on the wire and the merge rules are v1's.

- **Session.** `exchange::Server::with_options(root, ServeOptions { init,
  read_only, pusher, registry, policy })`, then `exchange::wire::serve(&mut
  server, reader, writer)` on the connection. `pusher` is the host's name
  for who connected and `registry` its `authorship::trust::KeyRegistry`
  (user → email and Runes keys, built in memory); Runes passes both to the
  policy and nowhere else.
- **Identity.** The wire carries no identity, by design (Decided): who
  pushes is what the transport authenticated (ssh's key, a forced command
  naming the user), and the host says so in `ServeOptions`. A name the
  client sent would be a claim the server cannot check, and a change's
  authors are already claims, checked only by their signature against keys
  someone trusts; a second, unchecked claim would add nothing a policy
  could rely on. The policy's `PushContext` carries what the session knows:
  `pusher`, `registry` (and `pusher_keys()`, the pusher's keys → email, to
  pass to `ReceivedChange::verdict`), `engine` (read only), `store` (its
  id), `protocol` (the version agreed at `hello`) and `created` (this
  session created the store). Shown by
  `core/tests/embed.rs::the_policy_is_told_the_session`.
- **Creating a store.** `init` creates the store only where nothing is: a
  missing directory or an empty one. A directory holding anything else (or
  a file in its place) is refused at `hello`, before anything is written:
  `publish refused (not-empty): …` (`exchange::NOT_EMPTY_MESSAGE`, code
  `exchange::NOT_EMPTY`). Without `init`, a missing store is `session
  refused (no-store): there is no runes store at this remote yet; …`
  (`exchange::NO_STORE_MESSAGE`, code `exchange::NO_STORE`); the CLI
  reports it as `unreachable` (exit 4), as before.
  `exchange::refusal_code(message)` reads the code of any such refusal
  (`no-store`, `not-empty`, `read-only`, a policy's), with or without the
  client's `remote: ` prefix
  (`core/tests/embed.rs::init_refuses_what_is_not_a_store`).
- **Key trust.** `authorship::trust::Trust::new(engine, own, registry)` is
  the store's backed key claims overlaid with a host's `KeyRegistry` (the
  registry wins for a key both name; `own` is empty on a server).
  `person(key)`, `attribute(authors)`, `verify(engine, hash)` (writes
  nothing; a change file in doubt is `Unreadable`) and
  `verify_mending(engine, hash)` (what `runes log` and `show` do: a damaged
  signature section is mended, a damaged file noted for the next pull).
  The CLI's own trust is this, with an empty registry
  (`core/tests/embed.rs::trust_takes_a_registry_without_files`).
- **Receive policy** (`exchange::ReceivePolicy`, a trait, or any
  `Fn(&PushContext, &[ReceivedChange]) -> Result<(), Refusal>`). Called once
  per `put` with the whole batch, after every change file is parsed with the
  checked reader and the change checked (bounds, hashes, safe paths and
  names), before anything is written, and with no store lock held. Each
  `ReceivedChange` gives the hash, the author entries, the message, the
  signature's own state (`SignatureState`: none, valid by a key, invalid),
  whether it is genuine Runes bookkeeping, whether the store holds it
  (`held`), and whether the amend rule leaves it out (`amended`);
  `verdict(known)` is what `Engine::verify` would say with the host's keys.
  A merge resolution counts as bookkeeping only if it rebuilds to its own
  hash from the changes it names, read from the store and from the batch
  (served from memory, in any order): a resolution and its inputs can
  arrive in one push. A `Refusal { code, message }` refuses the whole push;
  the peer reads `remote: push refused (<code>): <message>; nothing of this
  push was applied` and nothing of the push is left (no change file, no
  replaced signature, no file). The rules that need the batch applied (the
  store allow-rule) still run during the apply and refuse it whole too. No
  policy is today's behaviour: accept, report signature problems in the
  reply. Shown by `core/tests/embed.rs` (an in-test hub that accepts only
  held changes, changes signed by the pusher's registered keys, and
  genuine bookkeeping).
- **Read-only.** `read_only` refuses `put` (its frames are read and dropped
  within the usual bounds, so the client gets the reason, not a broken
  pipe) and `init` (at `hello`, before anything is created). The CLI exposes
  it as `runes serve --stdio --read-only <path>` for a forced ssh command; a
  push then fails with exit 1, code `error`, message `remote: push refused
  (read-only): …` (`cli/tests/real_ssh.rs::read_only_forced_command_refuses_pushes`).
- **No server paths.** Messages sent to the peer never name the store's path
  on the server: a missing store is the `no-store` refusal above, and every
  error is passed through `Server::public_message`, which replaces
  the store's path (as given and resolved) with `<store>`
  (`core/tests/embed.rs::no_server_path_reaches_the_peer`).
- **Bytes.** `engine::verify_change_bytes(bytes, hash, known, epoch_year)`
  judges a change file before it has a path; a resolution is
  `NotBookkeeping` there (judging it needs its inputs), so a host judges
  pushes through the policy. `merge::is_genuine_resolution(engine, hash)`
  judges a change the store holds.
- **Reading.** `runes_core::view` builds the `--json` shapes
  (docs/schema.md), with `Paths::Omit` to leave out absolute paths;
  `config::Store::with_index(path)` puts a store's index where the host
  wants it (no `RUNES_HOME`), and `index::Index::open(&store)` is a handle a
  thread owns (`Send`; open one per request or pool them), with
  `recent(limit)` for the store's latest commits and the runes they touched
  (`core/tests/view.rs`). A reference's `deleted` is read from the recorded
  text of the target, never its working file
  (`core/tests/view.rs::deleted_reads_the_recorded_text`).


A pull that receives another recorded rune with a local draft's ID reports both
absolute paths in CLI `duplicateIds` and returns exit 3, including an authority
pull otherwise awaiting hub resolution. Paths are combined by ID across the
pulls of one sync; later conflict-list refreshes do not clear that ambiguity.
This reports collisions observed during the exchange, not a full-store scan or
an additional persistent remote conflict protocol. Both files remain intact.
