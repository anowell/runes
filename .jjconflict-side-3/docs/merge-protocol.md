# Merge protocol v1

How replicas of a store settle concurrent edits to a rune without talking to
each other. Rules from rn-52k, built in rn-zzo (`core/src/merge/`). A rule
change is a new protocol version.

## The idea

Pijul merges text: concurrent edits to different lines merge cleanly, edits
to the same place become a conflict. A rune is not only text. Its
frontmatter fields have meanings (a status and its assignee go together;
labels are a set), and its comments are an append-only list whose order does
not matter as long as every replica agrees.

So after changes from elsewhere are applied, Runes looks at each rune file
they touched and, where the fields or the comment order need it, builds a
**resolution**: an ordinary Pijul change, authored by `runes`, built by hand
from the file's graph and history alone. Every replica holding the same
changes builds the same resolution, byte for byte, so the resolutions
themselves converge: two replicas that both resolve make one change, not
two.

Prose is never resolved. A prose conflict is reported with a prompt for a
person or agent.

## When it runs

`merge::resolve(engine, lock, paths)` after a pull or apply, on the paths it
touched. Per file: the newer-version check, then the field resolver, then
the comment resolver, repeated until a pass builds nothing (at most 6
passes; a field and a comment resolution take two). Resolutions are applied
in one transaction. The working copy is rewritten only where the file on
disk still equals what was recorded before; otherwise the person's draft is
kept and listed in `Report::drafts_kept`.

Resolving is eager or lazy: running it later, after more changes arrived,
gives the same result as running it at every step (`eager_resolution_converges`).

## The ladder

Where the rules pick a winner among concurrent changes:

1. a change that depends on another (directly or through the file's
   history) is later;
2. otherwise the later header timestamp;
3. otherwise the lower hash (base32 string order).

Clock skew is followed, not corrected: a replica with a fast clock wins
ties it should not. The order changes arrive in never matters.

The file's history is every change in the channel touching the file,
topologically sorted by dependencies with the ladder breaking ties (Kahn's
algorithm), so adding a change no other depends on never reorders the rest.

## Resolution changes

Built with `pijul_core::change::Change` directly, never through record:

- author `runes` alone (name only, no email or key);
- message `runes: resolve fields v1` or `runes: resolve comments v1`;
- timestamp: for fields the latest input change touching the frontmatter,
  for comments the latest change a join connects;
- `dependencies`: what the hunks need (`pijul_core::change::dependencies`);
- `extra_known`: every change touching the file that is not a dependency;
- both lists sorted by base32 hash and deduplicated (pijul-core lists them
  in local apply order otherwise, so replicas would differ);
- `metadata` empty, `unhashed` absent, every hunk's `Local` is the path the
  file was added at, line 0 (a later rename does not change the bytes).

The hash is then a function of the file's history alone.

### Rebuild and verify

`merge::rebuild(engine, hash)` recomputes any `runes`-authored change from
what it declares: the store root (from its store id), a project or bucket
directory (from its name and date), or a resolution (by applying exactly
its `dependencies` and `extra_known`, with their dependencies, to a scratch
channel and running the resolver there). `merge::verify` checks the result
is the same hash. A peer or server can accept an unsigned `runes` change
only when it verifies. Every resolution the fuzz builds verifies.

## Fields

The frontmatter is the lines between the opening `---` and the closing
`---`. A line is a frontmatter line if its vertex was ever before the
closing fence in the graph (ancestry through deleted edges too), so a field
line Pijul draws in an odd place still counts.

Semantics, from each change's own inserted and deleted lines:

- **The pair.** `status` and `assignee` are one value. Among the changes
  that set either, take the frontier (those no other such change depends
  on); the latest by the ladder wins the whole pair. A half it did not set
  comes from the pair as that change saw it. (Alice closes a rune while Bob
  reassigns it: if Bob's change is later, the rune is Bob's and open, not
  closed and Bob's.)
- **Sets.** `labels`, `dep` and `relations` entries merge per element:
  every change's additions and removals apply in history order. Removing
  and re-adding works.
- **Other single values** (`milestone`, `archived`, anything else): last
  writer wins per key, by the same frontier rule.

The resolver writes the canonical block: `status`, `assignee`, `labels`,
`milestone`, `relations`, `dep`, `archived`, then other keys sorted. It
builds a resolution only when the frontmatter is in conflict, or when field
changes are concurrent and the merged text differs from the semantic
result. Clean concurrent edits that already give the right text build
nothing.

Construction (each rule Shown necessary by the WP0.5 spike): delete every
alive vertex of the field region and insert one vertex holding the block;
skip parent edges already deleted.

Escalated: a conflict in the opening fence, the root (kind and id) line, or
anything that does not parse as fields.

## Comments

Comments are everything after the `## Comments` heading. When the comment
section is in an order conflict, the resolver orders it by the tree rule
(the spike's `rga_order`): every vertex hangs under its origin, the vertex
its up context ends (or, for a split piece, the piece before it); siblings
are ordered empty vertices first, then inserted text by its change's place
in the file's history, then the parent's own continuation. The target
order is the preorder of that tree, and it only grows as changes arrive. One
empty vertex joins each consecutive pair the graph does not already order.

Accepted consequence: one replica's several comments can interleave with
another's. Every comment stays, exactly once.

Escalated: a deletion or cycle conflict in the comment section (someone
edited or removed a comment concurrently), or an existing edge that
disagrees with the target order.

## Prose and other escalations

`Report::conflicts` lists what was not resolved, each with an `Area`
(`Frontmatter`, `Comments`, `Prose`, `NewerProtocol`), a reason and a
prompt. The prompt names the rune, lists each side with who wrote it, when,
and in which change (authors and sides ordered by the ladder), then the base
text the sides replaced, and ends:

> To resolve: edit <rune> so it says what every side meant, remove the
> conflict markers (lines starting with >>>>>>>, ======= or <<<<<<<), then
> run `runes commit <id>`. If you cannot tell what was meant, keep both
> versions and say so in a comment on the rune; do not guess.

A prose conflict does not stop fields and comments from resolving.

The report is a function of the changes, not of the replica. Pijul draws a
conflict by the order the replica applied its changes (sides, nesting, and
in rn-c3w case 4 which lines a deletion conflict holds), so a file left in
conflict is described from a **canonical replay**: its history applied in
the history order to a scratch channel that is never committed. The
resolvers' reasons for stopping are read from the replay too. Replicas with
the same changes report the same conflicts, word for word, even where their
working copies draw them differently.

## Deleting a rune

Protocol v1 assumes a rune is deleted by a tombstone, a frontmatter flag
merged like any single value, never by deleting its file. A file deletion
concurrent with edits to the rune (a person's, or a Runes field resolution
built on a replica that had not seen the deletion) leaves the edited lines
alive as fragments of a deleted file, and Pijul renders those fragments by
apply order with no conflict marker on either side: the soak showed four
such trials in 2,400 (`known_file_deletes_diverge`). A tombstone is an edit
of one frontmatter line and cannot conflict that way. Removing a
tombstoned file from disk is a local purge, never recorded.

## Versions

The message carries the protocol version. A replica never overrides a
resolution made by a newer version than it implements: it reports the file
as `NewerProtocol` and builds nothing there. `rebuild` refuses a version it
does not know.

## Duplicate ids

Two runes made concurrently with the same id are both kept; the
`Report::duplicate_ids` lists them. They are not renumbered.

## Known limits

- **rn-c3w.** Three pijul-core bugs after a person records a prose
  resolution: it can come back with conflict markers, render differently
  by pull order, or come back as a cycle. The cycle can land in the
  comment section, where it is escalated, not resolved. The replica fuzz
  (`core/tests/replica_fuzz.rs`) counts them as known failures under a
  strict predicate and caps their rate; `known_c3w_*` tests pin each.
- **rn-c3w case 4.** Without any recorded resolution and without Runes:
  two concurrent deletes sharing a blank line, next to a rewrite and a
  comment, make Pijul mark an edge to a vertex the deleting change never
  saw as deleted, depending on apply order. The same changes then draw the
  deletion conflict differently (one replica shows an untouched comment
  inside it). The conflict is visible on every replica and reported
  identically (canonical replay); the bytes differ until a person resolves
  it. Pinned by `known_c3w_case4_prose_deletes_drawn_by_apply_order`.
- **Concurrent renames.** A rune renamed concurrently to two names is
  output under either name at random. Same id, same text, different path.
  Pinned by `known_concurrent_rename_name_is_nondeterministic`.
- **pijul-core is pinned** (`=1.0.0-beta.26`, `engine_version_pinned`). An
  upgrade re-measures the fuzz baseline.
