# Runes Schema

## Core Concepts

- **Store**: an independent version-controlled directory (e.g. `proj`, `work`), recorded with the Pijul engine. Each rune change is one Pijul change.
- **Project**: a directory inside a store. Creating a directory creates a project. Its name is 1 to 64 characters from `a`-`z`, `0`-`9` and `_`, starting with a letter or digit: what a store may hold and exchange (`engine::store_paths::is_project`); `new` and `move` refuse other names.
- **Rune doc**: a markdown file with KDL frontmatter, of one kind (`task`, `bug`, `milestone`, `doc`, `decision`, or a project's own; see [Kinds](#kinds)).
- **Ref**: canonical identifier using `<store>:<project-id>` syntax (e.g. `proj:runes-cx3`).

## Store Layout

```text
~/.runes/stores/
  proj/                               # store
    .pijul-runes/                     # the engine's data: changes, pristine, Runes' markers
    .mailmap                          # canonical email -> display name
    .runes/keys/                      # key claims (one per person and machine)
    myproject/                        # project directory
      0bc/                            # bucket started 2026-11-12
        a3xk7--fix-login-bug.md       # task (id: myproject-a3xk7)
        m4q2z--v1-release/            # milestone container
          _milestone.md               # milestone doc (id: myproject-m4q2z)
          b2fzz--design-api.md        # child task
      0bc.1/                          # second bucket started that day
      0bd/                            # bucket started 2026-11-13
```

The engine's data is in `.pijul-runes/`, not `.pijul/` (rn-uf6): a jj-era
`runes` binary scans `~/.runes/stores/` and takes a directory holding `.pijul`
(or `.jj`) for a store of its own (`.pijul` meaning its libpijul beta.11
backend, which would write rune files into the store before failing to
commit). A directory holding neither is not a store to it, so it does not
list, read or write a converted store; the conversion also drops the store's
`backend` key from the global config, without which that binary ignores a
store definition. Not prevented: a store definition with a `backend` key in a
repository's own `.runes/config.kdl` still points such a binary at the
directory. A store made by a development build before the rename opens after
`mv .pijul .pijul-runes`; this runes says so instead of opening it.

Runes live in **buckets** of about 1000 (decision rn-ypb, built in rn-6at):

- A bucket is named for the UTC date it was started, `<ymd>`: `y` is the
  number of years since the store's epoch year (the UTC year of `store
  init`), `m` the month and `d` the day, each one base-36 character (`0`-`9`
  then `a`-`z`: a month is `1`-`c`, a day `1`-`v`). From year 36 the year
  takes two characters. A second bucket started the same day is `<ymd>.1`,
  then `<ymd>.2` (`layout::Bucket::name`, `Bucket::parse`; tests
  `bucket_name_from_date`, `next_bucket_fills_then_starts_a_new_one` in
  `core/src/layout.rs`).
- A new rune goes in the project's latest bucket until it holds 1000 entries
  (rune files and milestone containers), then into a new bucket named for
  today (or, if a clock ahead of this one started the latest bucket, the next
  suffix of that bucket's date). Each replica decides from what it sees, so a
  bucket can end up slightly over 1000; that is accepted (`layout::next_bucket`).
- **A rune never changes bucket** inside its project: retitling renames the
  file in place, closing and archiving only change frontmatter. `runes move` to
  another project puts it in that project's latest bucket.
- Each project and bucket directory is created by its own fixed-content change
  (author `runes`, timestamp the bucket's date at 00:00 UTC, or 1 January of
  the epoch year for a project, message `runes: bucket <project>/<name>` or
  `runes: project <name>`), so every replica that creates it makes the
  identical change and syncing gives no name conflict
  (`core/tests/go_nogo_b26.rs`). These changes are left out of `runes log`.
- A store's root change is a fixed function of its store id (32 random bytes
  and the epoch year), so replicas share it.
- A path cannot be derived from an ID: always resolve it (`runes show <id>
  --json` gives the path). Runes resolves an ID from the cache, else from the
  bucket listings by file name; no document is read. Two files with one ID are
  reported, with both paths.
- Stores written before buckets keep working: runes directly under
  `<project>/` (or under `<project>/_archive/`) still resolve and stay where
  they are; new runes go into buckets.

Index (not canonical, rebuildable; `core/src/index/`):

```text
~/.runes/cache/
  <store>.index.sqlite        # sqlite, WAL; schema version (12) in PRAGMA user_version
  <store>.index.sqlite.lock   # serializes index writers
```

`<store>.sqlite` (no `.index`) is the jj-era binary's cache: this build never
opens it, so a jj-era binary run against a converted store cannot leave the
index in its schema (e2e-migration H2).

The index is the read path of `list`, `search`, `show`, `log <id>` and ID
lookups. Deleting it is always safe; a missing, corrupt, older- or
newer-schema file, or one whose tables lack a column this build reads, is
rebuilt from the store (`cli/tests/index.rs`, `cache_schema_mismatch_rebuilds`,
`foreign_runes_table_rebuilds`). A damaged page that only shows when a
command reads it (sqlite reports the file as corrupt) drops the file, and the
command runs again on a rebuilt index (`corrupt_data_page_rebuilds`).

Freshness contract (Shown by the tests in `cli/tests/index.rs`):

- **Channel.** The index stores a checkpoint (the channel's change count and
  state). Every command compares it with the channel and ingests only the
  changes since; if the checkpoint is no longer in the channel (an unrecord),
  it rebuilds. Concurrent readers ingest each change once: writers take
  `<store>.index.sqlite.lock`, then `BEGIN IMMEDIATE` (busy timeout 5 s), and
  re-read the checkpoint inside the transaction.
- **Runes' own writes** (`new`, `edit`, `comment`, `commit`, `move`, …)
  update their rows in the same command. Changes that arrive by `pull`, or
  by a `push` to this store, are ingested by the next read through the
  checkpoint like any other channel change
  (`cli/tests/remotes.rs::pulled_changes_reach_the_index_without_fresh`).
- **Direct file edits are expected.** Each row keeps the ingested size,
  mtime (ns) and content hash. A read `stat`s only the rows it returns,
  hashes a file only when size or mtime differ, re-reads it when the hash
  differs (an unchanged hash only updates the stat), and queries again until
  no returned row has drifted, before printing: a returned row never shows
  stale fields. When drifted rows keep replacing each other (a bulk edit
  that moves rows out of the filter), the read stats the whole scope after
  four rounds. A file that is gone is looked up again by its ID's file name
  (a shell `mv`) or dropped. History is never consulted.
- **Limit: an edit that keeps size and mtime is not seen.** Detection rests
  on the stat: a same-size edit that keeps the file's mtime (`cp -p`,
  `rsync -t`, `touch -r`, or two writes within one tick of a coarse clock;
  APFS and ext4 record nanoseconds) is missed by every read, `--fresh`
  included, until `runes commit` of it or `store doctor` re-reads it
  (`same_size_edit_with_the_same_mtime_is_missed_until_reread`).
- **Filtered reads match what was last read.** After a direct edit that
  changes a field, `list --status …` or `search` without `--fresh` can miss
  the rune, or still find it (it then drops out when re-read), until it is
  re-read. A rune is re-read when a read returns it, on `runes commit`,
  `diff` or `show` of it, and on `list --all`, `--fresh` or `search --all`,
  which `stat` every file of the scope (and pick up files created outside
  Runes). Agents that edit files directly run `runes commit <id>` or pass
  `--fresh`.
- **Modified.** A row is `modified` when its content differs from its
  graph-derived recorded hash. Refreshing a writer's rows preserves that
  hash: an editor may have changed the file after recording, or a batch
  may have skipped it. Unreadable recorded content leaves the hash unknown;
  the row is conservatively modified, and write commands read the graph or
  fail before changing the draft.
  Version 12 rebuilds older caches once to discard hashes that earlier
  refreshes could have guessed from disk. A normal rebuild or catch-up
  reads recorded text once, so subsequent reads do not
  (`first_full_read_after_a_rebuild_reads_no_recorded_text`).
  Drafts (never recorded) are `draft`.
- **History.** A per-file history (keyed by the file's inode vertex, so it
  follows moves) serves `log <id>` and created/updated times: the earliest
  and the latest time of the file's changes, the same in a rebuilt index as
  in one ingested change by change. Attribution in `show` comes from the
  engine's line credits of the recorded text.
- **Identities.** When the index sees a file's ID change (`move` to another
  project, by Runes or by any other writer of the channel), it maps the old
  ID to the new one; `show <old-id>` follows it with a note. A rebuild
  (schema bump, `store doctor`, a rewritten history) carries the table over
  from the index it replaces. Lost when the index file is deleted or
  unreadable: old IDs are not derived from history.
- **Conflicts.** Files with Pijul's conflict markers (`>>>>>>>` …
  `<<<<<<<`), files that do not parse, and fragments with no frontmatter are
  indexed and listed with status `conflict` (or `conflict (fragment)`); they
  match every status and kind filter so they stay visible.

## File Naming

Task files:

```text
<short-id>--<slug>.md
```

- The ID is canonical; the slug is for readability, cut to 100 bytes
  (`layout::SLUG_MAX`) so a long title still names a file every file system
  and every replica accepts.
- A custom short ID (`new --id`) is 1 to 32 characters from `a`-`z` and
  `0`-`9`.
- The CLI auto-renames the slug on title changes, in the same directory.
- Resolution works even if the slug is stale: only the `<short-id>--` prefix
  is matched.

Milestone containers:

```text
<short-id>--<slug>/
  _milestone.md
```

Child tasks live alongside `_milestone.md` in the milestone directory.

## ID Generation

IDs are project-scoped: `<project>-<short>` (e.g. `myproject-a3xk7`).

New IDs are random base32 (`a`-`z`, `2`-`7`) from the operating system's
randomness, in every kind, milestones included:

- 5 characters, 6 once the project holds 32,768 runes, 7 from 1,048,576.
- Why 5: two replicas that each create 100 runes between syncs share an ID
  about once in 3,400 syncs (expected `100² / 32^5`); at 3 characters it
  was about once in 3 syncs (`model::tests::cross_replica_id_collision_rate`).
- Existing IDs keep their length and keep working; `--id` sets a custom one.

## Document Format

All rune docs are markdown with KDL frontmatter in a node block:

```markdown
---
task "myproject-a3xk7" {
  status "todo"
  assignee "alice"
  labels "backend" "urgent"
  milestone "myproject-m4q2z"
  relations {
    blocks "myproject-b2fzz"
  }
  dep "myproject-c6zpd"
}
---

# Fix the login bug

## Summary

Description of the issue...

## Design

Technical approach...

## Acceptance

- [ ] Criteria...

## Comments

Discussion and notes...
```

### Frontmatter fields

The top-level node declares the doc type and ID:

- `task "<id>" { ... }` — a task/issue
- `bug "<id>" { ... }` — a bug
- `milestone "<id>" { ... }` — a milestone
- `doc "<id>" { ... }` — a document: reference material work items point at
- `decision "<id>" { ... }` — a decision record

Projects can declare kinds of their own; see [Kinds](#kinds) below.

Inside the block:

| Field | Required | Description |
|-------|----------|-------------|
| `status` | yes | Current status, `state` or `state:substate` (e.g. `"todo"`, `"wip:review"`, `"closed:canceled"`) |
| `assignee` | no | Assigned user, by email (see below) |
| `labels` | no | Space-separated quoted strings |
| `milestone` | no | Parent milestone ID |
| `relations` | no | Block of typed relations: `blocks`, `supersedes`, `informs`, `relates` (see [References](#references)) |
| `dep` | no | Dependency ID (repeatable) |
| `archived` | no | `#true` when archived (`runes archive`) |
| `deleted` | no | `#true` on the tombstone of a deleted rune (`runes delete`; always with `archived #true`) |

A user field holds the canonical identity — an email address, or a bare handle
when there is no email. Passing `--assignee "Ana Ruiz <ana@example.com>"` writes
`assignee "ana@example.com"` and records the name in the store's `.mailmap`;
`runes show` renders it back per `user.format`. See
[configuration.md](configuration.md#names-and-emails).

Besides runes, a store holds (`core/src/engine/store_paths.rs`, the only
paths a pull accepts):

- `.mailmap`: canonical email to display name. Its first version is a
  fixed-content change (empty, `runes: file .mailmap`), the same on every
  replica, so two first writes are two edits of one file, never two files.
  Concurrent edits merge as a set of lines (docs/merge-protocol.md, The
  mailmap): no conflict, the same sorted bytes on every replica.
- `.runes/keys/<KEY>-<tag>.kdl`: one key claim per person and machine (the
  person and a random machine label), recorded with that person's first
  change from the machine; `.runes` and `.runes/keys` are fixed-content
  changes. The keys themselves live outside the store:
  `$RUNES_HOME/keys/<email>-<tag>` and `.pub`
  ([configuration.md](configuration.md#keys)).
- `.kinds/` at the root or in a project: `schema.kdl` and `<kind>.md`
  templates. Known gap: `runes commit` does not record files under `.kinds/`.

Each change records its authors, inside its hash: a person's entry
`{name, email, key}` (key: their ed25519 public key on that machine), and
for an agent's change a second entry `{name = <agent>, role = "agent",
session, on-behalf-of = <person's email>}`. Runes' own bookkeeping changes
have exactly `{name = "runes"}` and no signature.

### Body conventions

The `# Title` heading is the source of truth for the document title.

Every kind has a default body template:

| Kind | Sections |
|------|----------|
| `task`, `bug`, `milestone`, and any custom kind | `## Description`, `## Acceptance` |
| `doc` | `## Summary`, `## Details` |
| `decision` | `## Context`, `## Decision`, `## Consequences` |

Custom kind templates can be placed at `<store>/<project>/.kinds/<kind>.md`
or `<store>/.kinds/<kind>.md` to override the default.

### Kinds

Five kinds are built in and need no declaration:

| Kind | What it holds |
|------|---------------|
| `task` | a unit of work (`issue` is accepted as an alias on input) |
| `bug` | a defect |
| `milestone` | a container for other runes |
| `doc` | reference material — the context work items keep restating |
| `decision` | a decision and the reasoning behind it |

Docs and decisions outlive the work that prompted them: a doc can be completed
and then, months later, archived or superseded by a newer one. Both can be
depended on and related to like any other rune, so several tasks can point at
one guiding decision instead of repeating it.

A project or store declares further kinds with a `kind "<name>"` node in
`.kinds/schema.kdl`; a `<kind>.md` template in `.kinds/` only sets the body of a
kind that is declared (or built in). Custom kinds take the work-item template
and substates unless configured otherwise.

### States

A **status** is a core **state** with an optional **substate**, written
`state:substate` — `wip` and `wip:review` are both statuses, `wip` is the state,
`review` the substate. There are three fixed core states:

| State | Terminal | Default substates |
|-------|----------|-------------------|
| `todo` | no | any |
| `wip` | no | `design`, `impl`, `review` |
| `closed` | yes | `done`, `canceled`, `duplicate` (bare `closed` also means completed) |

Substates are per kind, and a kind whose lifecycle differs ships with its own:

| Kind | `wip` | `closed` |
|------|-------|----------|
| `doc` | `draft`, `review` | `done`, `canceled` |
| `decision` | `draft`, `review` | `accepted`, `rejected`, `canceled` |

Core states are not configurable and are not part of `.kinds/schema.kdl` — a
`status` or `terminal` declaration there is ignored. Allowed substates come from
config, globally or per kind (see [configuration.md](configuration.md)). A
status typed as a *filter* is kind-agnostic: `--status closed:accepted` matches
even though only decisions can hold it. `done` and `in-progress` are accepted on
input and rewritten to `closed` and `wip`; `runes store doctor` migrates stores
written with the old vocabulary.

## References

`dep`, `milestone` and the targets in `relations` refer to other runes
(rn-eg2, rn-7up):

- A bare ID (`rn-abc12`) names a rune of the **same store**, in any of its
  projects. `new` and `edit` check that it exists and was not deleted when
  they add it; a reference that was already there is not checked again (its
  target may have been deleted since). A rune cannot reference itself, and a
  `dep` that would close a cycle of deps is refused, naming the chain
  (`cli/tests/blackbox_findings.rs::self_references_and_dep_cycles_are_refused`).
- `<store>:<id>` names a rune of **another store**. It is free text: never
  checked, never rewritten, and never blocks (a store is the access
  boundary). The store's own name is dropped on input, so `proj:rn-abc12` in
  store `proj` is written `rn-abc12`.
- Values that flags write into the frontmatter (`--label`, `--status`,
  `--assignee`, `--dep`, `--relation`, `--milestone`) cannot hold a double
  quote, a backslash or a control character: fields are read as plain quoted
  strings (`flag_values_that_would_break_the_frontmatter_are_refused`).
- Relation kinds are a fixed list; any other kind is rejected where a
  relation is written. `related`, which older stores hold, is accepted and
  written as `relates`.

| Kind | Means | The target's `show` lists it as |
|------|-------|-------------------------|
| `dep` (field) | this rune waits on the target | `required-by` |
| `milestone` (field) | this rune belongs to the target milestone | `contains` |
| `blocks` | this rune holds the target up | `blocked-by` |
| `supersedes` | this rune replaces the target | `superseded-by` |
| `informs` | this rune is context for the target | `informed-by` |
| `relates` | loosely related | `relates` |

Only `dep` feeds `blocked` / `--ready`; relations never block. A dep blocks
while its target is not `closed`, or is missing from this store; a dep on a
deleted rune or on another store's rune never blocks
(`foreign_and_deleted_deps_do_not_block`).

Incoming references come from the index (table `rune_links`, plus
`rune_deps`), so `show` lists them without reading other files. They match
what the index last read (the freshness contract above).

**References follow the ID.** When `move` changes a rune's ID (another
project), `refs::rewrite(store, old_id, new_id)` (`core/src/refs.rs`) rewrites
every `dep`, `milestone` and relation target naming the old ID in the store's
other runes, changing only those frontmatter lines. `move` records the moved
rune and the rewritten runes in **one change**. A referrer holding
unrecorded edits is rewritten on disk but left out of that change (it records
with its edits; `move` says so on stderr). A move to another store rewrites
the source store's references to `<store>:<new-id>`. Mentions in bodies are
not rewritten (Not shown, later). Tests: `cli/tests/json_ux.rs`
(`move_rewrites_frontmatter_refs_in_same_change`), `core/tests/refs.rs`
(`refs_rewrite_is_reusable`); benchmark `move.rewrite-refs`.

## JSON output

Every command but `init` and the hidden `serve --stdio` (its stdout is the
exchange protocol) takes `--json` (schema 1, rn-eg2). Shown by
`cli/tests/json_ux.rs`, which runs every command with `--json`, failures
included.

- stdout carries **exactly one JSON object** and nothing else; prose, hints
  and notes go to stderr. With `--json` nothing opens an editor (`-e` is an
  error) and nothing prompts.
- Every object has `"schema": 1` first. Adding a key is not a shape change;
  removing or retyping one bumps the schema number.
- **Collections** (`list`, `search`, `log`, `store list`,
  `store remote list`, `config list`): `{"schema", "items", "total",
  "offset", "limit"}`; `limit` is null when there is none.
- **One result**: its fields beside `"schema"`.
- **Failure**: `{"schema": 1, "error": {"code", "message"}}` and a non-zero
  exit: code `usage` (exit 2) for arguments the parser rejected, `error`
  (exit 1) otherwise. The message is also written to stderr. `pull`, `push`
  and `sync` keep their report beside `error` and name the cause:
  `no-remote` (exit 8), `unreachable` (4), `no-remote-runes` (5),
  `protocol` (6), `closed` (7), `error` (1); conflicts left are exit 3 with
  no `error` ([exchange-protocol.md](exchange-protocol.md#commands-and-exit-codes);
  `cli/tests/json_ux.rs::json_sync`, `cli/tests/remotes.rs`). A write
  command whose save merged with changes recorded meanwhile and left a
  conflict exits 0: its edit was saved and nothing was lost; the conflict is
  in `merge.conflicts` and on stderr
  ([merge-protocol.md](merge-protocol.md#on-save-rn-ghj);
  `cli/tests/merge_on_save.rs::json_reports_a_folded_draft_conflict`).
- Times are RFC 3339 in UTC (`"2026-11-13T02:19:12Z"`), or null. Human
  output shows times in the local time zone (`TZ`), in every command.
- A status is `{"state": "wip", "substate": "review"}` (`substate` null when
  there is none).

**RuneSummary** — the items of `list` and `search`:

| Key | Value |
|-----|-------|
| `id`, `kind`, `title` | strings (`kind` null for an unparsable file) |
| `status` | `{state, substate}`, null for an unparsable file or fragment |
| `assignee` | canonical email, or null |
| `labels` | array of strings |
| `store`, `project` | names |
| `path` | absolute path of the file |
| `relPath` | path inside the store |
| `created`, `updated` | times of the first and last recorded change (null for a draft) |
| `draft` | never recorded |
| `modified` | the file differs from what was last recorded (drift) |
| `archived`, `deleted`, `blocked` | booleans (`deleted`: a tombstone, also `archived`; `blocked`: an unresolved `dep`) |
| `conflict` | null, `markers`, `unparsable` or `fragment` |

**Per command:**

| Command | Shape |
|---------|-------|
| `show` | RuneSummary + `milestone`, `deps` (`[{id, status, deleted}]`), `relations` (`[{kind, id, status, deleted}]`), `incoming` (`[{kind, id, status, deleted}]`, kinds as in [References](#references); `status` null for another store's rune or a missing one, `deleted` true when the target is a tombstone, whose status is its last one), `fields` (other frontmatter lines, as written), `revision` (with `--revision`, else null), `createdBy` and `updatedBy` (the rune's first and last change, as of `--revision`: `{revision, time, authors, verification}` as in `log`; null for a draft), `comments` (`[{text, revision, time, authors}]`: the entries of the `## Comments` section as `runes comment` writes them, split on `---` outside code fences; `revision`, `time` and `authors` are those of the latest change that wrote a line of the comment, null for a comment not recorded as it reads and at `--revision`; `core/src/view.rs::comments`), `body` (whole, comments included), `superseded` (the records of the authority resolutions in the rune's history, as of `--revision`, oldest first, shaped as in `log`). A file that does not parse: its summary + `body` (the raw text). |
| `new` | RuneSummary + `committed` |
| `edit`, `comment`, `archive`, `restore` | RuneSummary + `committed`, `merge` (null, or `{merged, draftKept, resolutions, conflicts: [{area, reason, prompt}]}` when the save merged with changes recorded meanwhile or kept another writer's draft; `docs/merge-protocol.md`, "On save") |
| `move` | RuneSummary of the moved rune + `committed`, `previousId`, `rewritten` (ids of the runes whose references were rewritten), `merge` (as for `edit`) |
| `delete` | `id`, `store`, `path`, `relPath`, `deleted` (true), `tombstone` (true for a committed rune, whose file stays; false for a discarded draft), `committed` |
| `commit` | `store`, `scope`, `committed` (false when nothing was recorded; exit 0), `recorded` (the number of changes recorded; 0 with `skipped` empty: nothing to commit), `reassigned` (retained compatibility field, always `[]`; taken draft IDs require explicit reconciliation), `skipped` (`[{path, id, reason, restored}]`: files not recorded — a recorded rune's file removed by hand is written back (`restored` true; use `runes delete`), a file that does not parse or is not valid KDL, one whose name carries another id, one outside the layout; `cli/tests/commit_screen.rs`) |
| `list --kind milestones` | collection of `id`, `kind`, `status`, `title`, `assignee`, `labels`, `store`, `project`, `path`, `relPath`, `archived`, `children` (`{total, closed, wip, todo, completePct}`) |
| `log` | collection of `revision`, `time`, `authors`, `verification`, `message`, `runes` (ids), `superseded` (`[{resolution, revision, text}]`: the text an authority resolution removed, by the change that wrote it; empty for every other change; docs/merge-protocol.md, Authority resolutions); with `--section`: `revision`, `time`, `message`, `diff` (lines). `authors`: `[{name, email}]`, the person as the store's key claims attribute them, then `{name, role: "agent"}` when an agent acted for them. `verification`: `{state}`, `state` one of `signed` (with `person`), `unsigned`, `invalid` (with `reason`), `unreadable` (with `reason`: the change file is damaged or missing; `runes pull` fetches it again), `bookkeeping` |
| `diff` | `id`, `store`, `path`, `relPath`, `revision`, `from`, `to`, `changed`, `diff` (unified text) |
| `pull`, `push`, `sync` | `store`, `remote`, `pulled`, `pushed`, `signed`, `conflicts` (ids), `draftsKept` (ids), `signatureProblems`, `refused` (pulled changes not applied, with why), `repaired`, `merge` (null when nothing was pulled, else `merged`, `draftKept`, `resolutions`, `conflicts`); a failure adds `error` (above) beside what did succeed |
| `store clone` | `name`, `path`, `url`, `remote` (`origin`), `fetched`, `default`, `cloned` (true); a URL a store already has is pulled instead: the fields of a pull + `name`, `path`, `url`, `cloned` (false) |
| `store publish` | `store`, `remote`, `url`, `pushed`, `signed` |
| `store remote add` | `store`, `name`, `url` |
| `store remote remove` | `store`, `name`, `removed` |
| `store remote list` | collection of `store`, `name`, `url` |
| `store list` | collection of `name`, `path`, `default` |
| `store info` | `name`, `path`, `engine`, `changes`, `state`, `uncommitted` (`[{id, relPath}]`) |
| `store init` | `name`, `path`, `default` |
| `store remove` | `name`, `path`, `removed` (false: Runes never deletes a store), `message` |
| `store doctor` | `store`, `migrated`, `indexRebuilt`, `draftsPruned`, `problems` (as `commit`'s `skipped`), `changeFiles` (`[{hash, state, reason, repair}]`, `state` `damaged` (missing, cut short or not matching its hash) or `signature-damaged`, `repair` the command that fetches it again (`runes pull`); `cli/tests/damaged_changes.rs`) |
| `store doctor --from-jj`, `--rollback`, finishing an interrupted conversion | `store`, `action` (`dry-run`, `migrated`, `rolled-back`, `undone`, `resumed`); `dry-run`: `plan` (below); `migrated`: `plan`, `seconds`, `verified` (`{runes, otherFiles, changes, directoryChanges, droppedCopies, historyChecked, sampledTexts, samples}`), `backup`; `rolled-back`: `path`, `keptNewStore` (null, or where a new store with unrecorded edits was kept); `undone` (`--rollback` after a finished conversion): `path`, `keptNewStore`; `resumed`: `backup` (`cli/tests/migrate_jj.rs::cli_migrate_json`) |
| `config list` | collection of `key`, `value`, `source` |
| `config get`, `set`, `unset` | `key`, `value` (null after an unset), `source` |
| `quickstart` | `audience`, `text` |

### Exit codes

Every command: 0 success, 1 failure, 2 usage error. `pull`, `push` and
`sync` add:

| Exit | JSON `error.code` | Meaning |
|------|-------------------|---------|
| 3 | (none) | done, with conflicts left, here or reported by the remote |
| 4 | `unreachable` | the remote cannot be reached (ssh failed, or no store at a local path) |
| 5 | `no-remote-runes` | the far side has no `runes` |
| 6 | `protocol` | another protocol version, another store, or garbage from the peer |
| 7 | `closed` | the peer closed the connection |
| 8 | `no-remote` | the store has no remote |

A test (`exit_codes_in_docs_match_the_code` in `cli/tests/docs.rs`) checks
this table against `cli/src/sync.rs`.

### Migration plan

`store doctor <store> --from-jj --dry-run --json` (feature `migrate-jj`)
prints `{schema, store, action: "dry-run", plan}`; a real run prints the same
`plan` beside `seconds`, `verified` and `backup`. The human plan goes to
stderr. `plan`:

| Key | Value |
|-----|-------|
| `opHead` | the jj operation the plan was made from (a real run refuses if it moved) |
| `commits`, `mergeCommits` | main-line commits to replay; how many are merges (diffed against their first parent) |
| `runes`, `projects`, `epochYear` | counts after the replay; the new store's epoch year |
| `buckets` | `[{project, bucket, entries}]` |
| `moves`, `movesOntoReusedPaths` | renames replayed as moves; moves onto a path another rune left in the same commit (recorded as edits) |
| `duplicates` | `{staleCopies: [{id, commit}], distinct: [{id, newId, commit}]}` (`commit` 1-based on the main line) |
| `staleCopiesDropped` | paths of stale copies in the last commit, not carried over |
| `otherFiles`, `dsStoreDropped` | non-rune files kept; `.DS_Store` files dropped |
| `offLine` | `[{commit, change, merged}]`: commits off the main line, left in the backup |
| `uncommitted` | `{choice, files}`: `choice` is `refuse`, `carry` or `leave` (the `--uncommitted` given); `files` is `[{path, kind, carry, leave}]`, `kind` `modified`, `added` or `deleted`, `carry`/`leave` what each choice does with that file |
| `config` | `{path, dropsBackend}`: the global config, and whether the run removes the store's `backend` key |
| `refusals` | `[{reason, message, paths?}]`, empty when a real run with these flags would go ahead: `uncommitted` (files and no choice), `paths` (paths a store may not hold; `paths` lists them), `backups` (the backup directory is not writable) |

Test: `cli/tests/migrate_jj.rs::cli_migrate_json`.

## Listing width

`list` and `search` fit their table to the terminal (rn-eg2): no line is
wider than it. The title takes what the other columns leave and is cut with
`…`, keeping at least 24 cells while anything else can give: wide label and
assignee cells are cut first, then columns drop (labels, created, updated,
kind, assignee, in that order). `--columns id,kind,status,assignee,labels,title,updated,created`
picks and orders the columns; picked columns never drop. When stdout is not
a terminal nothing is cut; `RUNES_WIDTH=<n>` fits to `n` columns anyway.
Tests: `list_fits_width_60` … `_200`, `list_not_truncated_when_piped`,
`columns_option` (`cli/tests/json_ux.rs`).

## Hierarchy

- Milestone containers are directories with a `_milestone.md` control doc.
- Child rune docs live in the same directory (`runes new --parent
  <milestone-id>`, `runes move --parent`; `--parent` naming any other rune is
  refused); the `milestone` field links a rune to a milestone without moving
  it.
- `list --kind milestones` counts the runes in each milestone's container by
  state (`children` in JSON; `count_milestone_children` in `cli/src/main.rs`).
  Runes linked only by the `milestone` field are not counted. Nothing changes
  a milestone's status from its children's.
- Archiving sets `archived #true` in the frontmatter (a milestone's children
  too); nothing moves. Archived runes are hidden from `list` and `search`
  unless `--archived` or `--with-archived` is given. There is no unarchive
  command: remove the `archived #true` line from the file and `runes commit
  <id>` (`unarchive_by_hand_as_documented`; a milestone's children are not
  unarchived with it).
- `runes delete --force` of a committed rune leaves a tombstone (`--force` is
  required for a recorded rune, not for a draft): `archived #true` and
  `deleted #true`, the file kept and the deletion recorded as an edit
  (removing the file diverges between replicas; `docs/merge-protocol.md`).
  A rune file removed by hand is not recorded as a deletion: `runes commit`
  writes it back from history and says to use `runes delete`
  (`cli/tests/commit_screen.rs`).
  A tombstone is hidden from `list` and `search` even with `--archived` or
  `--with-archived`; `--with-deleted` shows it, marked `[deleted]` (JSON
  `deleted: true`). Its id stays taken, `show <id>` still shows it with a
  note, a bare short id prefers a live rune, nothing new may reference it,
  and it cannot be moved. There is no purge. A draft that was never
  committed is simply removed. Tests: `deleted_rune_shows_only_with_deleted`,
  `deleted_rune_keeps_its_id_and_takes_no_new_refs` (`cli/tests/workflows.rs`).
