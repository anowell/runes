# Runes

A local-first, CLI-driven issue tracker. Runes stores issues as markdown files with KDL frontmatter, backed by version control. No server, no web UI — just files, your editor, and your VCS.

A rune is just a file in a repo: `myapp/a3x--add-soft-deletes-to-billing.md`

```markdown
---
task myapp-a3x {
  status wip
  assignee anthony
  labels api billing
  dep myapp-q7m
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

That's the entire issue — metadata, context, and acceptance criteria in one portable, version-controlled, greppable file. No database, no API, no sync lag.

## Install

```bash
cargo install --git https://github.com/anowell/runes runes
```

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

You get back an ID like `proj-a3x`, and saving records the rune. Or pipe the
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
runes new "Use jj as the backend" --kind decision --status closed:accepted

# Edit metadata
runes edit proj-a3x --status closed
runes edit proj-a3x --label urgent --assignee alice

# Edit body in $EDITOR
runes edit proj-a3x -e

# Replace body from file (- for stdin)
runes edit proj-a3x -f notes.md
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
runes show proj-a3x

# View change history
runes log proj-a3x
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
runes move proj-a3x --project otherproject

# Archive a rune
runes archive proj-a3x

# Sync store with its remote (none yet: remotes come with rn-esd)
runes sync
```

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

A store is a version-controlled directory that holds your runes. Runes records history itself, in process, with the Pijul engine (`pijul-core`): no `pijul` or `jj` binary is needed. A store made by an older runes on jj reports `This store uses jj` and is not convertible with this build: keep using the previous runes binary for it until rn-uf6 lands.

`runes init` creates the first store for you, so `store init` is only needed for a second one.

```bash
# List configured stores (* marks the default)
runes store list

# Add a new store (--path defaults to ~/.runes/stores/<name>)
runes store init mystore

# Rebuild the query cache and migrate legacy statuses
runes store doctor mystore
```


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
`imara-diff`, published as Apache-2.0 only. GPL-2.0-only and Apache-2.0 are
generally held to be incompatible. Whether the licence of a proc-macro used
at build time reaches the distributed binary has not been settled with the
Pijul maintainer. Until it is, `pijul-macros` is the one listed exception in
the licence test.

Outside contributions to the crates in this repository need a contributor
agreement (Decided, 2026-11-12).
