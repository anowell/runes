# Configuration Reference

Runes follows the git-config model: two personal KDL config files, neither ever
committed, sharing one vocabulary.

| File | Tracked | Typical contents |
|---|---|---|
| `~/.runes/config.kdl` | never | identity, `defaults.*`, `store` definitions, `new` defaults, `attribution` |
| `<repo>/.runes/config.kdl` | never | any of the above, plus the store/project pointer for that repo |

Process config — kinds, statuses, fields, templates — lives in the *store* and
is committed there (see [schema.md](schema.md)).

The local file is found by walking ancestors of the current directory to the
repo root (marked by `.runes/`, `.git`, `.jj`, or `.pijul`). Local values
override global ones. Nothing about runes lands in the code repo's history: the
`.runes/` directory ignores itself via a `.runes/.gitignore` (honored by git
and jj) and a `.runes/.ignore` (pijul), both written when the directory is
created.

`runes init` creates both global and local configs interactively, and
initializes a store when the machine has none. Non-interactively it needs
`--project` and an identity it can read: an existing `user.email` in the global
config, or `RUNES_USER`. A repo whose local config lives at the pre-`.runes/`
location (`<repo>/runes.kdl`) is migrated automatically by `runes init`.

`runes init --help` lists the stores on this machine and marks the default.

### The Runes home

Global state lives in the *Runes home*: `$RUNES_HOME` if set, else
`~/.runes`. It holds the global `config.kdl`, `stores/`, `drafts/`,
`cache/` (the index files), `keys/` (secret and public keys), `machine` (this
machine's random label), `sessions/` (agent session ids) and, after a jj
conversion, `backups/`. `$HOME` is still used for `~` expansion in config values, for the
skill `runes init` installs (`~/.claude/skills/runes/`, `~/.agents/skills/runes/`),
and by Git for its own config. Nothing else locates state.

With `RUNES_TEST_GUARD=1`, runes exits 70 before opening anything if the Runes
home lies inside the real user's `~/.runes` or `$HOME` is the real user's home
(read from the password database, not `$HOME`). The test harness sets it for
every process it spawns.

### The store's write lock

Commands that change a store take its write lock (`<store>/.pijul-runes/runes.lock`)
for the read-modify-record of the runes they touch, never across an editor
session. A writer that waits more than 2 seconds says who holds it (the
holder's pid and since when); after `RUNES_LOCK_TIMEOUT` seconds (default 60)
it gives up with that in the error. A holder that exits, even by `kill -9`,
releases the lock.

### Output width and time zone

`list` and `search` fit their table to the terminal and cut nothing when
stdout is not one; `RUNES_WIDTH=<columns>` fits to that width either way
(see [schema.md](schema.md#listing-width)). Human output shows times in the
local time zone (`TZ`); `--json` gives them in UTC.

## Reading and writing config

```bash
runes config list              # effective config, each value naming its source file
runes config list --global     # show global config
runes config get <key>         # read a value
runes config set <key> <value> # write a value (to the repo-local config)
runes config set <key> <value> --global  # write to global config
runes config unset <key>       # remove a value
```

## Global config (`~/.runes/config.kdl`)

Created by `runes init` on first run. Typical contents:

```kdl
user {
  email "you@example.com"
}

defaults {
  store "proj"
  query "open"
}

store "proj" {
  path "/Users/you/.runes/stores/proj"
}

new {
  task {
    assignee "self"
  }
}
```

## Local config (`<repo>/.runes/config.kdl`)

Created by `runes init`. Accepts the full global vocabulary; most repos only
need the project pointer:

```kdl
defaults {
  project "myproject"
}
```

The file is personal, like `.git/config`: it never travels with the repo, so
`runes init` is per-repo per-machine. Most repos need no local file at all — a
global `defaults.store` plus a directory name matching the project is enough.

## Config blocks

### `user`

- `email` — your identity for VCS operations
- `name` — your display name, recorded alongside the email
- `format` — how users render in human-facing output (default `name`)

`user.format` accepts `name` (full name, falling back to the email),
`email`, `name-email` (`Ana Ruiz <ana@example.com>`), `username` (the email's
local part), `first-name`, and `last-name`. Underscores and spaces work
wherever a dash does, so `email_username` and `firstName` are accepted too.

Only display changes: rune docs and commits always record the canonical email,
and `--json` output stays canonical. See [Names and emails](#names-and-emails).

### `attribution`

- `detect` — automatic AI agent detection for commit authorship (default `true`)

When no `--author` flag and no `RUNES_USER` are given, runes checks well-known
agent environment markers, first match wins:

1. `RUNES_AGENT` — explicit escape hatch, its value is the agent name
2. purpose-built markers — `CLAUDECODE` → `claude`, `GEMINI_CLI` → `gemini`,
   `CODEX_*` → `codex`, `CURSOR_*` → `cursor`, then `AUGMENT_AGENT`,
   `OPENCODE*`, `JUNIE_*`, `CLINE_ACTIVE`
3. generic `AI_AGENT`, then `AGENT` — their value names the agent

Purpose-built markers beat `AI_AGENT`/`AGENT` because they map to an exact
name, while the generic vars carry whatever the agent stamped there — Claude
Code sets `AI_AGENT=claude-code_2-1-218_agent` alongside `CLAUDECODE=1`, and
attributing to a version-stamped name would fragment history. Generic values
are cut at the first `_` (`claude-code_2-1-218_agent` → `claude-code`). Names
are lowercased and must match `[a-z0-9][a-z0-9._-]*`; anything else is ignored
and the next signal is tried.

A detected agent's change has two authors: you first, then an entry naming
the agent (`{name = "claude", role = "agent", session = <id>, on-behalf-of =
<your email>}`); `log` and `show` read it as "Ana Ruiz via claude". The
session id is `RUNES_SESSION` when set, else one id per agent process (kept
under `$RUNES_HOME/sessions/`). An agent with no person to act for is
refused. Set `attribution.detect false` to record your changes without the
agent entry.

## Names and emails

Every user — an assignee, a commit author — is stored by email, the value that
does not change when someone is renamed. The name lives once per store, in a
`.mailmap` at the store root, and reading commands join the two back together.

### Who you commit as

The person is resolved in this order, first hit wins:

1. `--author` (`email` or `"Name <email>"`)
2. `RUNES_USER` (same two forms)
3. `user.email` / `user.name` from runes config
4. `git config user.name` / `user.email`, read from the repo holding the
   nearest runes config (so the machine-global `~/.gitconfig` counts too)

Steps 1 and 2 skip agent detection, except that `<agent>@agents.localhost`
(the identity agents used before) names the agent, not a person; otherwise a detected agent (unless
`attribution.detect false`) acts on behalf of whichever person 3 or 4 finds.

### Keys

Each person has one ed25519 key per machine, created by Runes on their first
change: `$RUNES_HOME/keys/<email>-<person tag>` (an unencrypted OpenSSH
private key, mode 0600 in a 0700 directory, owned by you, never read through
a symbolic link, zeroed in memory after use, usable with `ssh`) and
`<email>-<person tag>.pub`. `<email>` is the email lowercased, with any
character outside `a`-`z`, `0`-`9` and `@._+-` written `_`, cut to 64 bytes;
the tag tells apart two people whose names map to one file name. A key made under the
older names `<email>` and `<email>.pub` is linked to the new ones on first
use, not replaced. Recording reads only the `.pub`;
the author entry is `{key, email, name}`, inside the change hash, so the
email in it cannot later be removed from history. Before your first change
from a machine, the store records `.runes/keys/<key>-<person tag>.kdl` naming
you and the machine; that is how `log` maps a key to a person, one file per
machine and person. The machine is a random label kept in
`$RUNES_HOME/machine` (edit it to choose another), never the host name
(`cli/tests/identity.rs::shared_history_names_neither_host_nor_account`).
An agent's entry carries a session id: `RUNES_SESSION` (`[A-Za-z0-9._-]`, at
most 64), else one per agent process that ends at the next 00:00 UTC.

What `log` and `show` print as the author is a claim, not a proof, unless the
line says `(signed)`. Changes are recorded unsigned; signing (an SSHSIG over
the change hash, namespace `pijul`, as Pijul writes it) happens at push, and
only for changes recorded in that store, never for one that arrived from a
peer. `(signed)` means: signed by the key of the first author entry, which
is a person entry, the key has a backed claim in the store, and any email the
entry names is that claim's person. `(invalid signature)` marks a signature
that fails any of that; unsigned changes carry no marker. `(change file
unreadable)` marks a change whose file is damaged or missing on disk; it is
never trusted, and the next `runes pull` from a replica that has it fetches
it again (`cli/tests/damaged_changes.rs`). A damaged signature on an
otherwise intact change shows `(invalid signature)` until a pull replaces it. `--json` output
carries the same state as `verification`. Shown by
`cli/tests/identity.rs::log_and_show_mark_signature_state`.

A key claim is backed only when the change that added its file is by that
key (first author entry) and signed by it, or was recorded in this store with
one of this machine's keys. A claim for someone else's key is ignored; so is
a later edit of a claim file. Backing proves possession of the key, not of
the email: a key's owner can claim any address, and only a server that
authenticates the pusher can check that (Not shown). Shown by
`cli/tests/identity.rs::key_claims_need_the_key_and_cannot_be_squatted`.

Runes' own bookkeeping changes (store root, project, bucket and `.runes`
directories) have the author `{name = "runes"}`, are never signed, and are
recognised by rebuilding them from what they say and comparing hashes; any
other change authored `runes` is shown in `log` and is invalid
(`core/tests/signatures.rs::forged_bookkeeping_is_shown_and_invalid`).
`runes init` writes the same fallback chain into the global config on a
non-interactive first run.

### The store's `.mailmap`

Whenever runes sees a name *and* an email together — a commit author, an
assignee passed as `"Ana Ruiz <ana@example.com>"` — it records
`Ana Ruiz <ana@example.com>` in `<store>/.mailmap` and commits the file
alongside the change. A value that carries only an email, or only a handle,
records nothing. Both `.mailmap` forms git supports are read, including
`Proper Name <new@email> <old@email>` for someone whose address changed.
Names written on two replicas at once merge as a set of lines, sorted; one
email given two names keeps the later one ([merge protocol](merge-protocol.md#the-mailmap)).

The rune doc itself keeps only the email:

```kdl
assignee "ana@example.com"     # on disk
assignee "Ana Ruiz"            # what `runes show` prints
```

Filters follow the same mapping — `runes list --assignee "Ana Ruiz"`,
`--assignee Ana`, and `--assignee ana@example.com` all select the same runes,
and `runes log --changed-by` matches either half of an identity.

The `.mailmap` is what runes writes and reads names from.

### `defaults`

- `store` — default store when no `--store` flag or store prefix is given
- `project` — default project for `runes new` when no `--project` flag is given (accepts `store:project` syntax)
- `query` — view applied by default to `runes list` (a built-in view name; defaults to `open`)

### `store "<name>"`

Defines a named store:

- `path` — absolute path to the store
- `backend` — no longer used: `"pijul"` is accepted and ignored; any other
  value (a jj store from an older runes) is refused, for that store only,
  until it is converted once with `runes store doctor <store> --from-jj`
  (README, "Converting a jj store"); the conversion drops the key.
- `remote "<name>" "<url>"` — one child per remote of the store, in order
  (rn-esd). `<url>` is a local path, `file://<path>`,
  `ssh://[user@]host[:port]/path` or `host:path`. Written by
  `runes store remote add|remove` and `runes store clone` (which adds
  `origin`); `pull`, `push` and `sync` use `--remote`, else `origin`, else
  the only one. The protocol is in
  [docs/exchange-protocol.md](exchange-protocol.md).

  Over ssh, Runes runs `ssh -o BatchMode=yes [-p <port>] -- <host> runes
  serve --stdio '<path>'`: the port comes from an `ssh://host:port/…` URL,
  and everything else (identity, known hosts, user, jump hosts, timeouts)
  from your ssh configuration. ssh never prompts: a key with a passphrase
  must be in `ssh-agent`, and a host key must already be in known_hosts
  (connect once with `ssh` to accept it). Two environment variables
  override the defaults: `RUNES_SSH` replaces the `ssh` command line (split
  on spaces; for example `RUNES_SSH="ssh -F /path/to/ssh_config"`; an
  `-o` option given there comes before Runes' own and wins), and `RUNES_REMOTE_RUNES` the `runes` run on
  the far side (when it is not on the far side's `PATH`).

### `new`

Creation defaults applied during `runes new`:

- `new.task.assignee` — default assignee for tasks (use `"self"` to expand to your configured email)
- `new.task.status` — default status
- `new.task.labels` — default labels
- `new.milestone.status` — default status for milestones

### `state "<core>"`

Allowed substates for a core state, across every kind that has no list of its
own. The core states (`todo`, `wip`, `closed`) are fixed; only their substates
are configurable, and configuring one replaces the defaults for that state:

```kdl
state "wip" {
    substate "design" "impl" "review"
}
```

Set from the CLI with a comma-separated list:

```bash
runes config set state.closed.substate "done,canceled,duplicate,wontfix"
```

A core state with no `state` node accepts any substate (the default for `todo`).

### `kind "<name>"`

Allowed substates for one kind, overriding both the `state` nodes above and the
kind's built-in list. `doc` and `decision` ship with substates of their own (see
[schema.md](schema.md#states)); every other kind starts from the work-item list.

```kdl
kind "doc" {
    state "wip" { substate "outline" "draft" "review" }
    state "closed" { substate "published" "canceled" }
}
```

Set from the CLI the same way:

```bash
runes config set kind.decision.state.closed.substate "accepted,rejected,superseded"
```

Most specific wins: a substate list set for this kind, then one set for every
kind, then the kind's built-in list, then the built-in list for everything else.
A core state named by none of them accepts any substate. Unsetting an override
falls back to whatever it shadowed:

```bash
runes config unset kind.doc.state.wip.substate
```

### `path`

Bind directories to a store or a default view:

```kdl
path "/Users/you/work" {
  store "work"
  query "mine"
}
```

When your working directory is under a bound path, the associated store and view are used as defaults. `query` names a built-in view (`open`, `mine`, `all`, `closed`).

## Store selection order

1. Explicit prefix in the ref (`store:id` or `store:project`)
2. `--store` flag
3. Nearest `path` entry matching the current working directory
4. `defaults.store` from config
5. The single configured store (if only one exists)

## Project selection for `runes new`

When `--project` is omitted, the CLI checks in order:

1. `RUNES_PROJECT` environment variable (accepts `store:project` syntax)
2. `defaults.project` from config (the repo-local file, then global)
3. Whether the current directory name matches a project in the resolved store
4. Whether the repo root name matches a project in the resolved store
5. Fails with a prompt to pass `--project` or configure a default
