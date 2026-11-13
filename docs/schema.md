# Runes Schema

## Core Concepts

- **Store**: an independent version-controlled directory (e.g. `proj`, `work`), recorded with the Pijul engine. Each rune change is one Pijul change.
- **Project**: a directory inside a store. Creating a directory creates a project.
- **Rune doc**: a markdown file with KDL frontmatter. Can be a task or milestone.
- **Ref**: canonical identifier using `<store>:<project-id>` syntax (e.g. `proj:runes-cx3`).

## Store Layout

```text
~/.runes/stores/
  proj/                               # store repo
    myproject/                        # project directory
      _archive/                       # archived runes
      a3x--fix-login-bug.md          # task (id: myproject-a3x)
      m01--v1-release/                # milestone directory
        _milestone.md                 # milestone doc (id: myproject-m01)
        b2f--design-api.md           # child task
```

Cache (not canonical, rebuildable):

```text
~/.runes/cache/
  <store>.sqlite
```

## File Naming

Task files:

```text
<short-id>--<slug>.md
```

- The ID is canonical; the slug is for readability.
- The CLI auto-renames the slug on title changes.
- Resolution works even if the slug is stale.

Milestone containers:

```text
<short-id>--<slug>/
  _milestone.md
```

Child tasks live alongside `_milestone.md` in the milestone directory.

## ID Generation

IDs are project-scoped: `<project>-<short>` (e.g. `myproject-a3x`).

Default strategy: 3-character base32 random suffix. Configurable to sequential numeric (e.g. `myproject-104`).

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
- Archive moves the directory to `<project>/_archive/`.
