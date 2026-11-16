# Runes

A local-first, CLI-driven issue tracker. Runes keeps issues as markdown files
with KDL frontmatter in a store, a directory whose history Runes records itself
with the Pijul engine (`pijul-core`, linked in process). No server, no web UI:
files, your editor, and the `runes` command.

A rune is a file in a store: `myapp/0bc/a3xk7--add-soft-deletes-to-billing.md`

```markdown
---
task "myapp-a3xk7" {
  status "wip"
  assignee "anthony@example.com"
  labels "api" "billing"
  dep "myapp-q7m2p"
}
---

# Add soft deletes to the billing models

## Description

Hard-deleting subscriptions and invoices breaks audit trails and makes
support debugging impossible after cancellation. Add a deleted_at
timestamp and filter them from default queries so the app behaves the
same but the data survives.

## Acceptance

- [ ] Deleted records excluded from all default query scopes
- [ ] Admin API can still retrieve soft-deleted records
- [ ] Existing DELETE endpoints set deleted_at instead of removing rows
```

Metadata, context and acceptance criteria sit in one file you can read, grep
and edit directly. A local SQLite index (rebuildable, never canonical) serves
`list`, `search` and `show`.

## Install

```bash
cargo install --git https://github.com/anowell/runes runes
```

Building needs a Rust toolchain and a C compiler (SQLite is bundled).
`pijul-core` needs libgit2 through the `git2` crate: the build links a system
libgit2 when `pkg-config` finds one (the binary then needs that library at run
time; on macOS with Homebrew it does), and compiles a bundled copy otherwise.

At run time Runes needs no `pijul`, `jj` or `git` command (remotes over ssh
run the system `ssh`). Who you record as is, first hit wins: `--author`,
`RUNES_USER`, `user.email`/`user.name` in runes config, then `git config
user.email` if `git` is installed. A detected AI agent acts for that person:
its changes name the person first and the agent second (`log` and `show`
print "Ana via claude"). Each person gets an ed25519 key per machine on
their first change, kept in `$RUNES_HOME/keys/`; the store records a claim
for it naming the person and a random machine label (never the host name).
Changes are recorded unsigned and signed at push; `log` and `show` mark a
change `(signed)` only when its signature checks out (see
[docs/configuration.md](docs/configuration.md#keys)).

## Getting Started

Initialize runes:
- Creates global config and default store (first run only)
- Installs agent skill (~/.claude and/or ~/.agents)
- Creates project config

```bash
runes init
```

The project config lives in `<repo>/.runes/`, which ignores itself — nothing about runes lands in your repo's history.

Create your first rune, writing the description in your editor:

```bash
runes new "My first issue" -e
```

You get back an ID like `proj-a3xk7`, and saving records the rune. Or pipe the
content in:

```bash
echo "Some details" | runes new "My first issue" -f -
```

`runes quickstart` prints a guide to everything below, generated from the build
you have and describing this machine's stores and schema. It comes in a human
variant and an agent variant (`--human` / `--agent`; an agent in the environment
selects the agent one) — `runes init` installs the agent variant as a skill for
Claude Code and friends.

Detection also decides what `runes new` does with no `--commit`/`--no-commit`:
an agent gets an uncommitted draft to fill in and `runes commit <id>` itself,
while for a human the new rune is recorded right away.

Scripts can skip the text output entirely: every command but `init` takes
`--json` and prints one JSON object with `"schema": 1` — `runes new "..."
--json` carries `id`, `path` (absolute) and `committed`. The shapes are in
[docs/schema.md](docs/schema.md#json-output).

List your runes:

```bash
runes list
```

## Usage Guide

### Creating and editing runes

```bash
# Create an issue (recorded right away; --no-commit leaves it as a draft)
runes new "Fix the login bug"

# Create and open in $EDITOR
runes new "Design the API" -e

# Create with metadata
runes new "Refactor auth" --status wip --label backend --assignee self

# Create a milestone
runes new "v1 Release" --kind milestone

# Docs and decisions are kinds too, for the context work items keep referring to
runes new "How sync works" --kind doc
runes new "Use SQLite for the index" --kind decision --status closed:accepted

# Edit metadata
runes edit proj-a3xk7 --status closed
runes edit proj-a3xk7 --label urgent --assignee alice

# Same field edits on many runes, recorded in one commit
runes edit proj-a3x proj-b7k proj-c2m --label q3

# Edit body in $EDITOR
runes edit proj-a3xk7 -e

# Replace body from file (- for stdin)
runes edit proj-a3xk7 -f notes.md
```

### Browsing and filtering

```bash
# List open runes (the default view)
runes list

# Filter by status, assignee, kind
runes list --status wip --assignee self       # a state matches its substates too
runes list --status closed:canceled           # or filter on an exact substate
runes list --kind milestones
runes list --kind docs

# Built-in views: open, mine, all, closed
runes list mine
runes list closed

# Full-text search titles and bodies (every status, including closed)
runes search login
runes search "auth flow" --with-archived

# Show a specific rune
runes show proj-a3xk7

# View change history
runes log proj-a3xk7
```

### Status

Every rune has a `status`: one of three core states, optionally refined by a
substate and written `state:substate`.

| State | Default substates |
|-------|-------------------|
| `todo` (not started) | any |
| `wip` (in progress) | `design`, `impl`, `review` |
| `closed` (terminal) | `done`, `canceled`, `duplicate` |

Filtering by a bare state includes its substates (`--status closed` matches
`closed:canceled`); filtering by `state:substate` is exact. The core states are
fixed; their substates are configurable:

```bash
runes config set state.wip.substate "design,impl,review,qa"
```

### Other operations

```bash
# Move a rune to another project
runes move proj-a3xk7 --project otherproject

# Archive a rune (to undo: remove `archived #true` from its file, then `runes commit <id>`)
runes archive proj-a3xk7

# Delete a recorded rune: it becomes a tombstone (`archived` and `deleted`),
# its id stays taken; `runes list --with-deleted` shows it. There is no purge.
runes delete proj-a3xk7 --force

# Exchange changes with the store's remote (see Remotes below)
runes sync
```

A rune file removed by hand is not a deletion: `runes commit` writes it back
from history and says to use `runes delete`. Removing files is never
recorded, because a file deletion that meets a concurrent edit gives
different bytes on different replicas
(`known_file_deletes_diverge`, `core/tests/replica_fuzz.rs`).

### Editing while others edit

Editing a rune file directly is expected. What happens when the rune changes
underneath you:

- A **draft** is a rune file whose text differs from what was last recorded
  (an unrecorded edit), or a new rune never recorded. `runes diff <id>` shows
  it; `runes commit <id>` records it; `list` marks it `*` (`modified`) or
  `draft`.
- **Merge on save.** If another process or a pull recorded a change to the
  rune after you started editing, your save (`runes commit <id>`, `runes
  edit`, `runes comment`, an `-e` session) is recorded as a concurrent edit
  from your base and merged with theirs under the merge protocol
  ([docs/merge-protocol.md](docs/merge-protocol.md)): fields, labels, deps
  and comments merge automatically; overlapping prose is left between
  conflict markers. A save that leaves such a conflict still exits 0 (your
  edit was saved, nothing was lost); the conflict is printed on stderr and
  listed in the JSON `merge.conflicts`. Edit the markers away and commit
  again.
- **A command on a rune that holds someone else's draft** records only its
  own edit; the draft is folded on top and stays unrecorded for its owner to
  commit.
- **A pull under a draft** folds the draft onto the pulled changes: it stays
  on disk, unrecorded, now on top of them (`draftsKept` in `sync --json`).
  Recording it afterwards undoes nothing that was pulled. There is no
  `--over-pulled` flag any more.
- A record refuses a conflict-marker block that no recorded conflict draws,
  so marker-shaped text of your own cannot be committed.
- Every recorded change to a rune depends on the rune file's latest changes
  (its heads), so one person's sequential edits are never taken for
  concurrent ones (`core/tests/reorder.rs`). Consequence: changes to one rune
  cannot be cherry-picked independently.

### Configuration

Runes uses KDL config files at two levels, git-config style — both personal, neither committed:

- **Global** (`~/.runes/config.kdl`) — user identity, stores, default queries
- **Local** (`<repo>/.runes/config.kdl`) — the same vocabulary, plus the repo's store/project pointer

`runes init` creates both. The local config sets `defaults.project` so commands like `runes new` know which project to target.

Read and write config values with `runes config`:

```bash
runes config get defaults.project
runes config set new.task.assignee self
runes config list
runes config list --global
```

See [docs/configuration.md](docs/configuration.md) for the full configuration reference.

### Stores

A store is a directory that holds your runes and their history. Runes
records each change itself, in process, with the Pijul engine
(`pijul-core`); one rune's change is one Pijul change: no `pijul` or `jj`
binary is needed. Stores live in the Runes home (`$RUNES_HOME`, default
`~/.runes`) under `stores/<name>/`. A store made by an older runes on jj
reports `This store uses jj` and is converted once with
`runes store doctor <store> --from-jj`, in a build with the `migrate-jj`
feature (see [Converting a jj store](#converting-a-jj-store)).

`runes init` creates the first store for you, so `store init` is only needed for a second one.

```bash
# List configured stores (* marks the default)
runes store list

# Add a new store (--path defaults to $RUNES_HOME/stores/<name>)
runes store init mystore

# Rebuild the index and migrate legacy statuses
runes store doctor mystore
```

How a store is laid out (details and the rules behind them in
[docs/schema.md](docs/schema.md)):

```text
<store>/
  myproject/                      # a project is a directory
    0bc/                          # bucket started 2026-11-12, about 1000 runes
      a3xk7--fix-login-bug.md     # rune myproject-a3xk7
      m4q2z--v1-release/          # milestone container
        _milestone.md
    0bc.1/                        # the next bucket started that day
```

- A bucket is named for the UTC date it was started, counted from the year
  the store was created; a rune never changes bucket. Status, archive and
  everything else about a rune live in its frontmatter, never in its path.
- A path cannot be derived from an ID; `runes show <id> --json` gives it.
- New IDs have 5 characters (6 from 32,768 runes in a project, 7 from
  1,048,576), random base32. A custom `--id` is 1 to 32 characters of
  `a`-`z`, `0`-`9`. The slug after `--` is cut to 100 bytes.
- A project name is 1 to 64 characters of `a`-`z`, `0`-`9` and `_`,
  starting with a letter or digit.
- When a bucket holds 1000 entries, the next is named for today, or gets the
  suffix `.1`, `.2` … if a bucket of that date exists.
- `.pijul-runes/` holds the engine's data (changes, pristine) and Runes'
  markers (not `.pijul/`, so a jj-era `runes` binary does not find the store);
  `.mailmap` and `.runes/keys/` (key claims) sit at the store root.
- The index lives in `$RUNES_HOME/cache/<store>.index.sqlite` (schema v12);
  deleting it is safe.

#### Converting a jj store

The conversion replays the store's jj history (main line) into a new Pijul store, verifies it, then swaps it in; the jj store is kept under `~/.runes/backups/<store>-jj-<date>/`.

1. Stop every agent and editor that uses runes.
2. Build into a separate target directory, so the installed binary is not replaced before the conversion succeeds: `CARGO_TARGET_DIR=target/migrate cargo build --release --features migrate-jj`.
3. Dry run first: `target/migrate/release/runes store doctor <store> --from-jj --dry-run --uncommitted carry` writes nothing and reports the plan (with `--json`, as data: [docs/schema.md](docs/schema.md#migration-plan)): duplicate ids and which copy is kept, commits off the main line (left in the backup), any path a store may not hold (rename or remove those in jj, then run the dry run again), and every uncommitted file in the jj working copy with its kind (modified, added, deleted) and what `--uncommitted carry` and `--uncommitted leave` each do with it.
4. Choose for the uncommitted files (the run refuses while there are any and no choice is given; the jj-era `runes commit` does not record deletions, so committing them first is not always possible):
   - `--uncommitted carry`: edits and new files become unrecorded edits in the new store (record them with `runes commit` afterwards; a new rune is placed in a bucket). A deleted file is absent from the new store; a deleted stale duplicate copy is dropped either way.
   - `--uncommitted leave`: the new store holds the last commit; the uncommitted files stay only in the backup's jj working copy. A deleted rune is kept as last committed.
5. `target/migrate/release/runes store doctor <store> --from-jj --uncommitted <carry|leave>`. One conversion runs at a time.
6. Only after it reports success, relink the installed `runes` to the new build (or rebuild into the usual target directory), then resume agents.

Status: Shown by the tests in `cli/tests/migrate_jj.rs` and `core/tests/migrate_jj.rs`, and on copies of two real stores (both "Verified"); no live store has been converted. The feature is off by default because it pulls in jj-lib.

Conversion removes the store from jj-era configuration and default autodetection; `.pijul-runes/` marks it as a converted store. `core/tests/migrate_jj.rs::a_jj_era_binary_does_not_find_the_converted_store` checks a static model of the old discovery code, rather than executing an old binary. Explicitly choosing the old backend and path can bypass discovery, so relink before agents resume. This build keeps a separate `<store>.index.sqlite` cache and refuses to record new rune files outside its bucket layout (`cli/tests/index.rs::foreign_runes_table_rebuilds`, `cli/tests/commit_screen.rs::a_draft_outside_a_bucket_is_never_recorded`). Edits left by an old process remain unrecorded.

If the run is killed during the swap, `runes store doctor <store>` finishes it and `runes store doctor <store> --rollback` undoes it; until then, other commands refuse that store. A rollback refuses if the new store holds changes made after the conversion, and keeps the new store in the backup directory (`rolled-back-pijul-store`) if it holds unrecorded edits.

To undo a completed conversion: stop agents, run `runes store doctor <store> --rollback` with the new build, then relink the jj-era `runes`. It puts the latest jj backup back at `~/.runes/stores/<store>`, restores `config.kdl` from `config.kdl.before`, moves the Pijul store to `~/.runes/backups/<store>-jj-<date>/rolled-back-pijul-store` (outside `stores/`, which both binaries scan) and deletes the new build's index of the store. It is refused, changing nothing, when the Pijul store holds changes made after the conversion (they would not be carried back).

### Remotes

A store's replicas exchange changes with Runes' own protocol, over a local
path or ssh (the far side runs `runes serve --stdio`; no other server). Each
change keeps its hash on every replica, and the same changes give the same
files in any order, apart from known engine defects
([docs/framing.md](docs/framing.md#status-of-the-claims)). The ssh transport
is tested against a real OpenSSH server on the same machine (Shown); other
servers and real networks are Not shown. Details, limits and what is measured:
[docs/exchange-protocol.md](docs/exchange-protocol.md).

```bash
# Replicate a store (a path, ssh://[user@]host[:port]/path, or host:path);
# its remote `origin` is that URL
runes store clone ana@host:.runes/stores/team --name team

# Or give an existing store a remote, and create the store there
runes store remote add origin ana@host:.runes/stores/team
runes store publish origin

runes pull     # apply the remote's changes here
runes push     # send this store's changes, signing yours first
runes sync     # pull, then push
```

Exit codes of `pull`, `push` and `sync`: 0 done; 3 done with conflicts left
(listed by id); 1 failed (the report says what did succeed); 4 the remote
cannot be reached; 5 no `runes` on the far side; 6 a protocol or store
mismatch; 7 the connection closed; 8 the store has no remote. 2 is a usage
error, as for every command. A pulled change to a rune you have an
uncommitted edit of is folded under it: your edit stays on disk,
uncommitted, now on top of the pulled change, and `runes commit` records it
without undoing anything pulled.

- Names in the store's `.mailmap`, written on several replicas, merge as a
  set of lines; one email given two names keeps the later one.
- A pulled change that was amended (re-recorded with other content) is not
  applied, nor anything depending on it; `sync --json` lists them under
  `refused`.
- A damaged or missing change file affects only that change: `log` marks it
  `(invalid signature)` (a damaged signature) or `(change file unreadable)`,
  `store doctor` lists it, and the next `runes pull` fetches it again from
  the remote.

## What is measured

Latency targets, p95 wall time of the release binary as a fresh process with
a warm OS cache, 30 runs, at the `standard` tier (a generated store of 100k
runes plus 20k edits). These are **targets, not results**: a gated target
that is missed fails `cargo bench -p runes-bench -- --tier standard`. The
source of truth is `benches/targets.kdl`, which also holds the `small` tier
(5k runes) that `just ci` runs; `cli/tests/docs.rs` fails if this table
drifts from it.

| Target | Command measured | p95 |
|--------|------------------|-----|
| `startup` | `runes --version` | 11 ms |
| `list.page` | `runes list` (a page of 50) | 20 ms |
| `list.all` | `runes list --all` | 500 ms |
| `list.fresh` | `runes list --fresh` | 310 ms |
| `show.one` | `runes show <id>` | 12 ms |
| `log.one` | `runes log <id>` | 10 ms |
| `search.one-match` | `runes search <term>` with one match | 12 ms |
| `search.page-all-match` | `runes search <term>` matching every rune | 93 ms |
| `new.one` | `runes new <title> --commit` | 80 ms |
| `commit.one` | `runes commit <id>` after an edit | 50 ms |
| `commit.100` | `runes commit` of 100 named runes | 760 ms |
| `diff.one` | `runes diff <id>` of an unrecorded edit | 20 ms |
| `diff.revision` | `runes diff <id> -r <rev>`, 100 changes back | 37 ms |
| `show.revision` | `runes show <id> --revision <rev>` | 54 ms |
| `restore.one` | `runes restore <id> --revision <rev>` | 95 ms |
| `move.rewrite-refs` | `runes move` of a rune with 10 referrers | 50 ms |
| `resolve.nocache` | ID to path from directory listings, no index | 60 ms |
| `cache.catch-up-1000` | first `list` after 1000 changes it has not seen | 250 ms |
| `cache.cold-rebuild` | first `list` with no index | 6000 ms |
| `list.all.after-rebuild` | first `list --all` with no index, every file newer than its change | 6500 ms |
| `list.fresh.after-touch` | `runes list --fresh` after every file's mtime moved | 5000 ms |
| `fold.detect-1000` | classify 1000 touched files including ten equal-stat drafts (in process) | 50 ms |
| `fold.detect-clean-1000` | classify 1000 clean touched files with a current recorded-hash index | 50 ms |
| `sync.noop` | local exchange with no changes | 50 ms |
| `fold.one` | fold one pulled comment onto a rune holding a draft (in process) | 20 ms |
| `apply.place-new` | place one pulled new rune (in process) | 20 ms |
| `bulk.1000` | `runes edit` of 1000 runes in one transaction | 1000 ms |

Focused measurements on integrated `2f163fd0` (2026-11-16, 30 samples) passed
`bulk.1000` at 997.9 ms and genuine stale-index `cache.catch-up-1000` at 195.3 ms.
Those measurements precede the incoming draft-detector change; the full tiers
and the new `fold.detect-1000` gate still need measurement on its final source.
Bulk writes retain per-file fsync. The detector uses exact-checkpoint recorded
hashes and reads actual bytes, with native rendering on any uncertainty.

Targets with `gate=#false` in `benches/targets.kdl` and the optional 1M-rune tier
are not claimed passed. Local `sync.noop` is gated at both small and standard;
`pull.100`, `push.100`, `pull.500` and `clone` currently have small-tier gates.
Standard pull/push budgets await the plan's quiet baseline measurement
([docs/exchange-protocol.md](docs/exchange-protocol.md)).

## Licence

Runes is licensed under the GNU General Public License, version 3 or (at your
option) any later version (`GPL-3.0-or-later`); the full text is in
[LICENSE](LICENSE). Every crate in this workspace declares it, and
`core/tests/licences.rs` fails when one does not.

Runes links `pijul-core` (GPL-2.0-or-later) and no other Pijul crate. The
same test fails if a dependency's licence cannot be combined with
GPL-3.0-or-later, or if another `pijul-*` or `thrussh*` crate enters the
build.

**Open question** (not resolved, and not legal advice): `pijul-core` depends
on `pijul-macros`, a proc-macro crate published as GPL-2.0-only, and also on
`imara-diff`, published as Apache-2.0 only. The Free Software Foundation
considers Apache-2.0 incompatible with GPL-2.0 (and compatible with GPL-3.0). Whether the licence of a proc-macro used
at build time reaches the distributed binary has not been settled with the
Pijul maintainer. Until it is, `pijul-macros` is the one listed exception in
the licence test.

Outside contributions to the crates in this repository need a contributor
agreement (Decided, 2026-11-12).
