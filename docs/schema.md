# Runes Schema

## Core Concepts

- **Store**: an independent version-controlled directory (e.g. `proj`, `work`), recorded with the Pijul engine. Each rune change is one Pijul change.
- **Project**: a directory inside a store. Creating a directory creates a project.
- **Rune doc**: a markdown file with KDL frontmatter. Can be a task or milestone.
- **Ref**: canonical identifier using `<store>:<project-id>` syntax (e.g. `proj:runes-cx3`).

## Store Layout

```text
~/.runes/stores/
  proj/                               # store (Pijul)
    myproject/                        # project directory
      0bc/                            # bucket started 2026-11-12
        a3xk7--fix-login-bug.md       # task (id: myproject-a3xk7)
        m01q2--v1-release/            # milestone container
          _milestone.md               # milestone doc (id: myproject-m01q2)
          b2fzz--design-api.md        # child task
      0bc.1/                          # second bucket started that day
      0bd/                            # bucket started 2026-11-13
```

Runes live in **buckets** of about 1000 (decision rn-ypb, built in rn-6at):

- A bucket is named for the UTC date it was started, `<ymd>`: `y` is the
  number of years since the store's epoch year (the year it was created), `m`
  the month and `d` the day, each one base-36 character (`1`-`9`, `a`-`v`).
  From year 36 the year takes two characters. A second bucket started the same
  day is `<ymd>.1`, then `<ymd>.2`.
- A new rune goes in the project's latest bucket until it holds 1000 entries
  (rune files and milestone containers), then into a new bucket named for
  today. Each replica decides from what it sees, so a bucket can end up
  slightly over 1000; that is accepted.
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
  <store>.sqlite        # sqlite, WAL; schema version in PRAGMA user_version
  <store>.sqlite.lock   # serializes index writers
```

The index is the read path of `list`, `search`, `show`, `log <id>` and ID
lookups. Deleting it is always safe; a missing, corrupt, older- or
newer-schema file is rebuilt from the store (`cli/tests/index.rs`,
`cache_schema_mismatch_rebuilds`).

Freshness contract (Shown by the tests in `cli/tests/index.rs`):

- **Channel.** The index stores a checkpoint (the channel's change count and
  state). Every command compares it with the channel and ingests only the
  changes since; if the checkpoint is no longer in the channel (an unrecord),
  it rebuilds. Concurrent readers ingest each change once: writers take
  `<store>.sqlite.lock`, then `BEGIN IMMEDIATE` (busy timeout 5 s), and
  re-read the checkpoint inside the transaction.
- **Runes' own writes** (`new`, `edit`, `comment`, `commit`, `move`, …)
  update their rows in the same command.
- **Direct file edits are expected.** Each row keeps the ingested size,
  mtime (ns) and content hash. A read `stat`s only the rows it returns,
  hashes a file only when size or mtime differ, and re-reads it when the hash
  differs, before printing: a returned row never shows stale fields. A file
  that is gone is looked up again by its ID's file name (a shell `mv`) or
  dropped. History is never consulted.
- **Filtered reads match what was last read.** After a direct edit that
  changes a field, `list --status …` or `search` without `--fresh` can miss
  the rune, or still find it (it then drops out when re-read), until it is
  re-read. A rune is re-read when a read returns it, on `runes commit`,
  `diff` or `show` of it, and on `list --all`, `--fresh` or `search --all`,
  which `stat` every file of the scope (and pick up files created outside
  Runes). Agents that edit files directly run `runes commit <id>` or pass
  `--fresh`.
- **Modified.** A row is `modified` when its content differs from what was
  last recorded (known from the hash at record time, or checked once against
  the recorded text for changes ingested from the channel). Drafts (never
  recorded) are `uncommitted`.
- **History.** A per-file history (keyed by the file's inode vertex, so it
  follows moves) serves `log <id>` and created/updated times. Attribution in
  `show` comes from the engine's line credits of the recorded text.
- **Identities.** When the index sees a file's ID change (`move` to another
  project), it maps the old ID to the new one; `show <old-id>` follows it with
  a note. Not shown: rebuilding this table after the index is deleted (a cold
  rebuild starts it empty).
- **Conflicts.** Files with Pijul's conflict markers (`>>>>>>>` …
  `<<<<<<<`), files that do not parse, and fragments with no frontmatter are
  indexed and listed with status `conflict` (or `conflict (fragment)`); they
  match every status and kind filter so they stay visible.

## File Naming

Task files:

```text
<short-id>--<slug>.md
```

- The ID is canonical; the slug is for readability.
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
task "myproject-a3x" {
  status "todo"
  assignee "alice"
  labels "backend" "urgent"
  milestone "myproject-m01"
  relations {
    blocks "myproject-b2f"
  }
  dep "myproject-c1z"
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
| `relations` | no | Block of typed relations (e.g. `blocks`, `related`) |
| `dep` | no | Dependency ID (repeatable) |
| `archived` | no | `#true` when archived (`runes archive`) |

A user field holds the canonical identity — an email address, or a bare handle
when there is no email. Passing `--assignee "Ana Ruiz <ana@example.com>"` writes
`assignee "ana@example.com"` and records the name in the store's `.mailmap`;
`runes show` renders it back per `user.format`. See
[configuration.md](configuration.md#names-and-emails).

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

A project or store declares further kinds in `.kinds/schema.kdl`, or by dropping
a `<kind>.md` template into `.kinds/`. Custom kinds take the work-item template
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

## Hierarchy

- Milestone containers are directories with a `_milestone.md` control doc.
- Child rune docs live in the same directory.
- Parent completion can be inferred from child status (policy configurable).
- Archiving sets `archived #true` in the frontmatter (a milestone's children
  too); nothing moves. Archived runes are hidden from `list` and `search`
  unless `--archived` or `--with-archived` is given.
