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

### On save (rn-ghj)

The same merge runs when a command saves a rune that was recorded by
someone else after the command read it. `merge::save` takes the command's
result and its **base** (the file's recorded state when the command read
it: its path, text and the changes touching it). When the base is still
current, the result is recorded as usual. When it is not, the result is
recorded as a change made *from the base*, on a scratch channel holding
only the base's changes (under the base's name if the rune moved since), so
on the store it is concurrent with what was recorded since, as if it came
from another replica. It is applied, and `merge::resolve` runs on the file.
No rule differs from a pull: the outcome is the one two replicas would
reach.

Who has a base:

- `runes edit -e`: the recorded state when the editor opened. A session
  started on a draft is merged only if the file still holds that draft at
  save; otherwise it is refused and kept in its draft file, as before.
- `runes comment` and `runes edit` with flags or `-f`: they read and record
  under the write lock, so their base is always current. What changes is
  the draft rule below.
- `runes commit <id>` records the file as it is: a draft is always made
  from the current recorded state (the fold keeps it so), so it has no
  older base. A draft written from a stale buffer (an editor outside Runes)
  still reverts what it does not contain; Runes cannot see that.

**Drafts that are not the command's own.** When the file on disk holds
unrecorded edits that are not the command's (a direct edit by a person or
agent), the command makes its edit on the *recorded* text and records only
that. The draft is then folded: recorded as a temporary change made from
its own base, applied with the resolvers on a fork of the channel inside a
transaction that is never committed, and the result written to the file.
The temporary change's timestamp is the newest, so a draft comment orders
last. It is authored `unrecorded draft`, not `runes`: a draft is a
person's edit, and its field lines take part in field resolution as one
(review C1; `draft_field_edits_survive_folds`,
`draft_field_edits_survive_pulls`). The draft stays an unrecorded edit, now made from the new recorded
state; `runes commit <id>` records it. A prose overlap between the draft
and the command's edit leaves conflict markers in the draft only; the
recorded text is the command's.

**Conflict markers are never text (rn-ghj, CLI fuzz).** Pijul labels a
conflict's marker lines with the changes it walks to, and two renderings
of one recorded state (the channel's, a fork with the newest changes
undone, a fork with a command's change applied) can name different
changes. So:

- A file that equals the recorded text except for the labels on marker
  lines is not a draft (`merge::same_rendering`, used by the save, the
  incoming plan, `modified` and the index hash, which hashes a marker line
  by its marker alone; index schema 10). Before, the next pull folded such
  a file and recorded the marker lines into the temporary change
  (`cli/tests/divergence.rs::relabelled_conflict_is_not_a_draft`,
  `relabelled_conflict_is_not_folded_by_a_command`).
- Before recording a file that holds a recorded conflict, Runes gives its
  markers the labels the channel draws now (`merge::relabel_markers`):
  Pijul's record takes a marker whose label it does not draw for a line
  of text (`edit_of_a_relabelled_conflict_records_no_marker_text`). When
  the channel now draws a block's sides in another order (recording an
  edit to one side gives it a newer change), a side of the file equal to
  a side drawn elsewhere moves there first: relabelled in place, the
  record read the swap as text moved across a separator and recorded a
  marker line as text, and the next record of that rune was refused (soak
  trial 0xa0d20740;
  `stale_side_order_after_editing_a_side_records_no_marker_line`).
- A file holding a complete marker block that the channel does not draw
  (markers left in a draft by a fold, or pasted) is refused by `commit`
  and every record: "… holds conflict markers that are not a conflict
  recorded in the store …"; the person removes the marker lines and
  records again. A `=======` setext underline outside a block is text.
- A temporary fold change (author `unrecorded draft`) on the channel is an
  error, checked after every fold (`save::drop_temporary`). The fuzzes
  fail a trial whose log holds such a change or a change inserting a
  marker line.
- Two replicas moving one rune to the same project make two alive names
  with the same path: that is not a name conflict, and the file is placed
  there.

**Order and crashes.** Every change and text is computed before anything
is written; the file is written next; the command's change is applied to
the channel last (crash points `save-after-changes`, `save-after-write`,
`save-after-apply`). A crash before the write changes nothing visible (an
orphan change file at most); a crash after it leaves the merged text as an
unrecorded edit, which the next commit records. Nothing is reverted
(`crash_between_write_and_record_loses_nothing`).

**Writers that take no lock.** An editor writes the file without Runes'
lock. Just before writing, the save compares the file with what it held
when the save began; if it changed (a person saved meanwhile), the new
text is folded as a draft made from the recorded state and the plan made
again (at most three times, then the command fails and writes nothing).
A command that writes the file first and records it next (no draft at the
start) records nothing for a file whose bytes changed since it wrote them:
it fails, the other writer's text stays as a draft, and nothing is
recorded under the wrong author
(`save_does_not_overwrite_a_draft_written_during_the_save`). The check
and the write are not one atomic step: an edit landing in the
microseconds between them is still lost (Not shown otherwise).

**What the command reports.** A plain save reports nothing new. Otherwise
the person sees `note:` lines on stderr (merged; draft kept, with the
command to record it) and, for each conflict left, `conflict:` followed by
the prompt of [Prose and other escalations](#prose-and-other-escalations).
The command exits 0: its edit was saved and nothing is lost. With `--json`,
the write result carries `merge`: `null` for a plain save, else
`{merged, draftKept, resolutions, conflicts: [{area, reason, prompt}]}`
(`area`: `frontmatter`, `comments`, `prose`, `newer-protocol`). The file
is listed with `conflict: "markers"` until it is resolved and committed.

Tests: `core/tests/save.rs`; `cli/tests/merge_on_save.rs`
(`edit_e_and_field_edits_merge`, `status_assignee_pair_has_one_winner`,
`both_comments_kept_in_ladder_order`,
`edit_e_conflicting_prose_keeps_both_sides`,
`json_reports_a_folded_draft_conflict`,
`agent_commit_never_takes_human_draft`, `comment_keeps_unrecorded_draft`,
`edit_against_a_rune_deleted_meanwhile`,
`edit_against_a_rune_moved_meanwhile`,
`draft_id_taken_meanwhile_is_refused`,
`concurrent_mixed_writers_lose_nothing`).

A never-recorded draft can already have references. If another replica brings
a recorded rune with its ID, both files remain and committing the draft refuses
with their paths and indexed referrers. Looking up or adding a reference to the
ambiguous ID refuses too. Assign the draft a fresh root ID and matching filename,
then explicitly reconcile references that meant it; references to the incoming
rune stay unchanged. `runes new --project <store>:<project> <title> --no-commit`
can allocate a fresh ID. Keep both versions until their identities and references
are reconciled. Runes does not automatically reassign either ID.

Commands that remove or move a file (`archive`, `delete`, `restore`,
`move`) follow the same draft rule: they record their own edit on the
recorded text and never record a draft that is not theirs; the draft is
folded on top. A moved rune's draft is folded at its new path (backed up
in the drafts directory first). Tests: `archive_keeps_unrecorded_draft`,
`delete_keeps_unrecorded_draft`, `restore_keeps_unrecorded_draft`,
`move_carries_unrecorded_draft`.

`runes edit` takes several ids: one change per rune, all recorded in one
transaction and one commit (`bulk_edit_one_transaction`). A rune holding a
draft is saved on its own, under the rule above.

### Incoming changes (rn-ghj)

`merge::apply_incoming(engine, lock, hashes)` applies changes from
elsewhere and updates the working copy. The exchange (rn-esd)
applies changes itself and calls `merge::after_apply(engine, lock,
applied)` once per batch inside `apply_received`, after the changes are on
the channel and before anything else is recorded; a second call on the same
batch folds drafts again. A crash between the two (crash point
`exchange-after-commit`) is finished by the next write lock (below).

- **Placement.** Files the changes touched are found from their hunks. A
  new or moved file is written at the path Pijul's tree gives its vertex,
  without a full output of the store; deletions remove the file. A file
  whose name is in conflict (two alive names) keeps the name it has on
  disk and is listed in `Incoming::unplaced`, but takes its new text there
  (a draft of it is folded there), so the next commit records nothing
  rather than the old text over the incoming edits (review H3,
  `unplaced_name_conflict_is_not_reverted_by_commit`). A new file whose
  name is in conflict is not written. `direct_placement_matches_full_output` checks
  the result against Pijul's own output for adds, moves, deletes and a new
  bucket directory.
- **Drafts.** A touched file whose disk text differs from what was recorded
  before the batch is a draft: it is folded onto the new recorded state as
  on save (the draft comment orders last; a prose overlap leaves markers in
  the draft only) and listed in `Incoming::folded`. A draft of a file the
  batch deletes is kept on disk, untracked, in `Incoming::orphaned`. A
  draft that is not UTF-8 text is never folded (the fold works on text): it
  stays byte for byte and is listed in `Incoming::unplaced` (review L8,
  `non_utf8_draft_is_kept_byte_for_byte`). Files the batch did not touch
  are not read or written.
- **Crashes.** Before applying, a marker (`.pijul-runes/runes-applying`) records
  the log position; every file write is planned into
  `.pijul-runes/runes-applying.plan` before any is made. The next write lock
  finishes or rolls back a batch a crash interrupted
  (`fold_kill9_leaves_draft_unrecorded`, `fold_is_atomic_on_error`).
  Each planned write and removal carries a fingerprint of what the file
  held when it was planned; carrying out the plan (now, or in the repair
  after a crash) writes or removes a file only if it still holds that, or
  already holds the planned bytes. A file edited since is kept as it is
  and listed in `Incoming::unplaced`
  (`repair_does_not_overwrite_a_file_edited_after_the_crash`); a move's
  old file is then kept too, and an untracked file at a move's new name is
  never overwritten. When a plan is done the marker goes first, then the
  plan, so a crash between them never plans the batch twice (crash point
  `incoming-between-finish`). A batch whose update fails on every try (an
  error that recurs) does not stop writes: the write lock prints a
  warning, keeps the marker, and lets the command go on; every later
  write lock retries it (review H4, `repair_error_does_not_wedge_the_store`).
  Until it succeeds, the files it touched may not show the changes.
- **Amended changes are refused.** A change that replaces earlier changes
  (Pijul's `replaces` chain) is not applied: rewriting history would let a
  replica drop a change another already merged on. A fixed change is a new
  change on top. `apply_incoming` leaves the amended change, and every
  change of the batch that depends on it, out of the batch, applies the
  rest, and lists what it left out with why (`Incoming::refused`; review
  M7, `amended_change_policy`; the replica fuzz attempts one every 12th
  op). The exchange applies the same policy, and removes the left-out
  change files (`exchange_leaves_an_amended_change_out_of_a_batch`); a
  pull reports them as `refused`.

Tests: `core/tests/incoming.rs`.

## The ladder

Where the rules pick a winner among concurrent changes:

1. a change that depends on another (directly or through the file's
   history) is later;
2. otherwise the later header timestamp;
3. otherwise the lower hash (base32 string order).

Clock skew is followed, not corrected: a replica with a fast clock wins
ties it should not. The order changes arrive in never matters.

Rule 1 needs a change to depend on what its author knew. Pijul's own
dependencies are only the changes owning the lines a hunk touches, so a
status edit recorded after a dep line moved would not depend on the move,
and the rules would treat the two as concurrent: a pull would reorder the
lines, or set the status/assignee pair back (e2e-migration H1). So every
change Runes records for a rune file (`runes commit`, merge on save, the
jj migration) also depends on the file's heads in the channel it is
recorded against: the changes touching the file that no other such change
depends on (`engine::depend_on_file_heads`). Changes recorded before this
rule lack those dependencies. Shown: `core/tests/reorder.rs`.

The file's history is every change in the channel touching the file,
topologically sorted by dependencies with the ladder breaking ties (Kahn's
algorithm), so adding a change no other depends on never reorders the rest.

## Resolution changes

Built with `pijul_core::change::Change` directly, never through record:

- author `runes` alone (name only, no email or key);
- message `runes: resolve fields v1` or `runes: resolve comments v1`;
- timestamp: for fields the latest change by a person touching the file
  (prose and comment changes included; review M6,
  `field_resolution_timestamp_is_the_latest_person_change_to_the_file`),
  for comments the latest change a join connects;
- `dependencies`: what the hunks need (`pijul_core::change::dependencies`);
- `extra_known`: every change touching the file that is not a dependency;
- both lists sorted by base32 hash and deduplicated (pijul-core lists them
  in local apply order otherwise, so replicas would differ);
- `metadata` empty, `unhashed` absent, every hunk's `Local` is the path the
  file was added at, line 0 (a later rename does not change the bytes).

The hash is then a function of the file's history alone.

### The canonical replay

Pijul draws a conflict by the order a replica applied its changes (rn-c3w),
so a resolution built from the replica's own drawing could differ between
replicas holding the same changes. Every resolution is therefore built,
verified and reported from one **canonical replay** (`core/src/merge/replay.rs`):

- **Inputs:** every change touching the file (its history), plus every
  change they depend on, transitively (directory, store and other changes).
  `rebuild` takes the resolution's `dependencies` and `extra_known`, which
  are that history at build time, plus the same closure.
- **Order:** a topological order of the inputs' dependency graph (each
  change after everything it depends on), and among the changes ready at
  each step the earliest by the ladder first: the earlier timestamp, and
  on equal timestamps the higher base32 hash (the ladder makes the lower
  hash the later). Kahn's algorithm, as for the file's history, which is
  this order restricted to the changes touching the file. No local log
  order and no hash-map order: the order is a function of the set of
  inputs. (Older first is also how replicas usually receive changes, so a
  replica's own drawing is usually the replay's and no replay is made.)
- **Where:** a scratch channel in the same transaction, never committed
  (dropped before the transaction commits). The changes are applied one by
  one in that order; the resolvers then read the file, its history and
  `pijul_core::change::dependencies` from that channel, and the resolution
  is built from that drawing, saved, applied and checked there, and then
  applied to the replica's channel.
- **When:** if the replica applied the file's changes in the canonical
  order already (their relative order in its log equals it), its own
  drawing is the replay's (changes that do not touch the file draw nothing
  in it) and the resolvers run on it directly. Otherwise the replica's
  drawing decides only whether there is work (a resolution to build or a
  conflict to escalate); a file the resolvers find nothing in costs no
  replay.

So the bytes and hash of a resolution depend only on the set of changes
the replica holds, and a replica that receives a resolution built
elsewhere finds nothing left to build. Shown: `core/tests/canonical.rs`
(every apply order of five concurrent comment, field and kind changes, a
resolution on top of an earlier one, after a person's prose resolution;
24 seeded orders of seven mixed changes; every replica verifies every
resolution; a receiving replica builds nothing and a second sync moves no
change). Before this rule the builder used the replica's own drawing and
`verify` replayed inputs in another order (rn-c3w "case 6", soak trial
0xc1a55165, which now converges). This changes how a resolution is
constructed, so possibly its bytes; nothing has shipped, so the protocol
keeps the number v1 (Decided).

A change counts as Runes' own (a resolution, or a store, project or bucket
change) only when its single author is exactly `{name = "runes"}` and its
message starts `runes: `. A person who calls themself `runes` is a person.

### Rebuild and verify

`merge::rebuild(engine, hash)` recomputes any `runes`-authored change from
what it declares: the store root (from its store id), a project or bucket
directory (from its name and date), or a resolution (by applying exactly
its `dependencies` and `extra_known`, with their dependencies, in the
canonical order to a scratch channel and running the resolver there).
`merge::verify` checks the result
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
  writer wins per key, by the same frontier rule. `archived` and `deleted`
  are two of them: a delete concurrent with a later unarchive ends
  `deleted #true`, `archived #false`, hidden like any deleted rune (review
  L1, `tombstone_vs_later_unarchive_keeps_deleted`; one pair would let the
  unarchive undo the delete, a choice left to the user).

The resolver writes the canonical block: `status`, `assignee`, `labels`,
`milestone`, `relations`, `dep`, `archived`, then other keys sorted. It
builds a resolution only when the frontmatter is in conflict, or when field
changes are concurrent and the merged text differs from the semantic
result. Clean concurrent edits that already give the right text build
nothing. "Concurrent" means two or more changes touching field lines,
people's or field resolutions', none of which depends on the others: a
resolution that depends on every field change before it settles them, so
a merged rune is not concurrent again until a new field change arrives
concurrently with it.

Construction (each rule Shown necessary by the WP0.5 spike): delete every
alive vertex of the field region and insert one vertex holding the block;
skip parent edges already deleted.

**The root line** (`<kind> "<id>" {`, review M4). rn-52k makes `kind` a
single value, last writer wins. When the root line is drawn inside a
conflict (two kind changes; a kind change or a move next to a field edit
on the following line, which Pijul draws as an order conflict), the root
line joins the region: the resolution deletes it with the field lines and
inserts one vertex holding the root line and the block, under the opening
fence. The id is never merged: every alive root line must carry the same
id, else the frontmatter escalates (a move against a kind change). The
kind is the latest by the ladder among the changes that set one (a change
"sets" the kind when the kinds of the root lines it inserts and deletes
differ; a move re-inserts the same kind and sets none). Then rn-52k tier
3: if the merged status has a substate that the merged kind does not
accept under the built-in states (`core/src/state.rs`; a store's own
configuration is not in the history, so every replica judges by the
built-in list alone), the frontmatter escalates. A field resolution with
no conflict on the root line keeps the earlier bytes exactly (the vertex
holds the block alone, under the root line). Tests:
`concurrent_kind_changes_last_writer_wins`,
`kind_change_and_adjacent_status_edit_merge`,
`kind_change_making_the_substate_invalid_escalates`,
`root_lines_with_different_ids_escalate` (`core/tests/merge.rs`),
`move_with_a_field_draft_merges_in_the_draft`
(`cli/tests/merge_on_save.rs`). On ordinary peers, `title` is the body's
`# ` heading and concurrent retitles remain a prose conflict; the opt-in
authority's pure-title rule is described below. As the CLI renames
the file to the title's slug, concurrent retitles also leave two alive
names, each replica keeping one, not always the same
(`cli/tests/divergence.rs::concurrent_title_changes_are_a_prose_conflict_not_last_writer_wins`).

Escalated: a conflict in the opening fence, a root line as above, or
anything that does not parse as fields. A resolution never deletes a line
the resolver does not read (a KDL bare identifier such as `priority high`,
a property, a `//` comment, a child block other than `relations`): when
such a line is alive in the frontmatter and a resolution would be built,
the frontmatter escalates instead; when the lines it does read already
equal the result, nothing is built and the line stays
(`field_resolution_escalates_unparsed_line`,
`unparsed_line_recorded_after_a_field_merge_survives`). That holds for
such a line a conflict draws after the closing brace too, as for field
lines there (before, it was left out: the resolution was built around it,
drew a conflict with it, failed its own check, and every pull and push of
the store errored; `cli/tests/sync_merge.rs::full_fuzz_unread_stray_line_escalates`).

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
conflict is described from the [canonical replay](#the-canonical-replay),
on a scratch channel that is never committed. The resolvers' reasons for
stopping are read from the replay alone, never from the replica's own
drawing (review L6). Replicas with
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
tombstoned file from disk is a local purge, never recorded. A move to another store
leaves a tombstone in the source store (`archived #true`, `deleted
#true`), never a recorded deletion (review M2,
`move_to_another_store_leaves_a_tombstone`); `runes commit` never records
a rune file's deletion either (rn-eg2).

So `runes commit` never records the deletion of a recorded rune's file
(e2e finding H3; Decided): a file removed by hand is written back from its
recorded text and reported (`runes delete <id>` makes the tombstone); a
purged tombstone is skipped and stays purged; a file renamed by hand to a
name that does not carry its id is not recorded as a move. A project-wide
commit (`--store`, `--project`, or none) also skips, and reports under
`skipped` (`{path, id, reason, restored}`; `note:` lines on stderr), a rune
file that does not parse or whose frontmatter is not valid KDL, a file whose
name says another id than it holds (a hand copy), and a path outside the
store allow-rule; `runes commit <id>` records what it names (apart from a
deletion) and fails, with the reason, when it records nothing.
`runes store doctor` reports the same states under `problems` and writes
removed runes back. Shown: `cli/tests/commit_screen.rs`.

## The mailmap

A separate rule of protocol v1 (e2e finding H1), for the store's
`.mailmap`, which is not a rune. Its lines are a set: order means nothing.
Each person's first name on a replica is an insert into the shared empty
file (its creating change has fixed bytes), so two people starting on two
replicas make an order conflict at the same place. The field and comment
resolvers never run on `.mailmap`; this one does
(`core/src/merge/mailmap.rs`), whenever the file is in a conflict or holds
the same line twice or two names for one email.

- **Canonical text:** every rendered line (each side of any conflict),
  blank lines dropped, each distinct line once, sorted by bytes, each ending
  in a newline.
- **One email, two names** (a mailmap line's commit email, lowercased): a
  real disagreement, settled as a single value, not escalated (Decided).
  Among the person changes that inserted one of the competing lines, the
  frontier (none depending on another) and then the ladder pick one; its
  line stays, the others go. A line no person inserted loses to one a
  person did; with none, the greatest line by bytes stays.
- **The change:** a resolution as in [Resolution changes](#resolution-changes),
  message `runes: resolve mailmap v1`, timestamp the latest person change
  touching the file. It deletes every rendered vertex but the file's own
  (parent edges already deleted are skipped) and inserts one vertex holding
  the canonical text, right under the file's inode vertex. `rebuild` and
  `verify` cover it like the other kinds.

Replicas that resolve independently build the same change; eager and lazy
resolving give the same bytes. Shown: `core/tests/mailmap.rs`
(`three_first_names_resolve_to_one_change_in_every_order`,
`same_line_twice_is_kept_once`,
`one_email_two_names_later_change_wins_in_every_order`),
`cli/tests/remotes.rs::first_display_names_merge_as_a_set`.

A conflict left in any file that is not a rune (a hand edit of a
`.kinds` template on two replicas) is reported as the file's, never as a
rune's: `File <path> has N conflict(s). It is not a rune...`, resolved by
editing it and running `runes commit --store <store>`
(`a_non_rune_conflict_prompt_names_the_file`).

## Authority resolutions (unreleased v1 draft, rn-rzf)

A store may have one authority: the replica that settles what clients
cannot settle deterministically (user decision 2026-11-13). A served store
is its authority when its engine directory (`.pijul-runes`) holds `runes-authority`
(`exchange::AUTHORITY_MARKER`), or when the embedding server builds its
`Server` `with_authority(true)`. It says so at `hello`, and after every
`put` it runs `merge::settle_as_authority` on every file the batch touched,
including clean merges that create dependency cycles or dangling references.
Its changes are authored `runes`, with kind `authority` (`runes: resolve
authority v1`), and are rebuilt and verified like the others; clients never build them
(`clients_never_build_authority_resolutions`). It runs only where the
field and comment resolvers built nothing, on the canonical replay.

Rules, per conflict, by the ladder (dependency, then time, then the lower
hash) unless said otherwise:

- **Prose.** Overlapping divergent edits from a common source remain a conflict,
  including delete-versus-edit. Both alternatives remain available, attributed
  to their recorded authors. Sequential edits incorporating prior changes and
  disjoint edits merge normally. This is the user-confirmed policy (2026-11-16),
  replacing the unreleased automatic prose-winner draft.
- **Title.** A pure title conflict uses the ladder. Every side must contain only
  one title at the beginning of the body; mixed title/body spans remain prose.
- **Comments.** Every comment side stays, in history order subject to causal
  constraints below. Duplicate section headings become separators. A comment
  deletion conflict is resurrected in place, preserving its vertex and author.
  Heading recognition uses the same exact level-2, outside-code-fence rules as
  `runes comment`, separately in every conflict branch. A mixed prose/comment
  span remains unresolved; no join crosses it and no prose prefix is discarded.
  A narrow exception preserves a single noncompeting prose prefix before first
  comments: the causal cutoff comes only from nonblank prose owners, never from
  a later separator or comment. Every human change outside that history must contain
  no deletions and only currently visible comment insertions. Only blank lines
  contiguous with the real heading in its original vertex count as separators;
  arbitrary prose whitespace is not ignored. Nested prefix conflicts or an
  exclusive earlier deletion fail this proof and remain reported.
- **Causal order across comment sides** takes precedence over grouping a side:
  a comment appended while a first-comment conflict awaits the hub may depend on
  both sides, although the renderer puts it inside only one. Kept vertices are
  topologically ordered by the graph's existing paths; among ready vertices the
  side/history order above breaks ties. Nested selections are flattened before
  any joins are emitted, so their planned orders cannot contradict each other.
  Joins connect consecutive vertices not already ordered by a retained graph path. This avoids joining a later append back to a
  comment it saw, while retaining content and original credit
  (`comments_appended_while_first_comments_await_the_hub`).
- **Nested comment conflicts** are flattened before ordering. The authority
  never rewrites comment content or attributes it to the resolver. Existing
  graph cycles are reported while retaining the original data.
- **Dependency cycles** (after the text is settled, across the runes the
  batch touched): every edge in a cycle is kept and listed in `Report::cycles`.
  This follows rn-52k's accepted escalation policy. The earlier unconfirmed
  authority draft deleted the later edge; that behavior was removed before release.
- **Dependencies.** Every change of the file's history is a dependency of
  the resolution, none merely known (`extra_known`): a deletion applied
  before a change it knew of turns that change's lines next to the
  deleted ones into a deletion conflict in some apply orders only
  (trials 0xa07504eb, 0xa0c00079).
- **Dangling references** (a `dep` on a tombstoned or missing rune) are
  kept and listed in `Report::dangling` and the push/sync reply. Explicit
  `<store>:<id>` references are outside this store and are never checked.
  Push/sync, including a no-op after a new server session, reports standing
  domain conflicts with exit 3; it never silently removes a
  reference to make the result valid. A graph-derived reverse-reference index
  finds untouched dependents when a target is removed or tombstoned; local drafts
  cannot hide a recorded edge. The same validation checks `milestone` links and
  the milestone-container parent implied by a rune's recorded path, reported as
  typed `missing_references` (`missingReferences` in CLI JSON). Validation reads
  changed recorded files and affected references, pending sources and reachable
  dependency edges; it does not scan the store on each push. Rows and checkpoint
  commit atomically in a rebuildable SQLite cache under the engine write lock.

The text a resolution deletes, by the change that wrote it, is its
*superseded* record (`merge::superseded`): read from the resolution alone,
so every replica holding it lists the same. `show --json` lists the
rune's records as `superseded: [{resolution, revision, text}]` (oldest
resolution first), and `log --json` gives each item the same key (empty
unless the item is an authority resolution).

Clients. `sync` with an authority remote pulls, pushes, and after a push pulls
again to receive resolutions. An accepted push that leaves prose conflicts
returns exit 3 with the remote's conflict prompts, including recorded authors,
when invoked as `push` alone too. Work is retained on the hub; a conflict is not
a rejected exchange. A pull alone may still show local conflicts as `pending`
until the hub has received them. No-op pushes retain standing conflict details.
Conflicted runes remain readable and editable. To resolve now, edit the file,
remove the conflict markers and record it; the convenient mine/theirs/edit
workflow is deferred to rn-tk5.

Coverage is in `core/tests/authority.rs` (concurrent versus causal/disjoint prose,
edit/delete, mixed title/body, fenced heading examples, pure titles, comment
ordering and original credit), `cli/tests/sync_merge.rs`
(`authority_later_push_preserves_prose_and_reports_recorded_authors`), and
`core/tests/exchange.rs::authority_prose_details_survive_wire_and_noop_sessions`.
The authority fuzz keeps editing while prose remains conflicted, then drains all
held deliveries and compares states, retained alternatives, conflict reports and
comment credit on replicas and fresh clones. While prose is unresolved, comparison
allows side order and marker labels to differ, but preserves content and nested
conflict structure; explicit native topology differences remain separately pinned
engine exceptions. The later-push regression checks literal byte equality and a
fresh clone after manual resolution. Comment escalation is a failure; prose conflicts
must be reported consistently and never excuse missing comments or credit.
Domain cycles and dangling targets are reported with reference edges preserved;
there is no domain resolution change to rebuild.

The authority signs nothing (its changes are rebuildable), uses draft protocol v1
and remains opt-in. Only one authority per store is supported. Large-store cold
rebuild cost of the derived domain cache remains separate from the prose policy.
The `sync.authority-noop` benchmark warms that cache before timing and retains the
existing no-op budgets: 14 ms at small, 50 ms at standard. Counted-work tests also
check that one target change reads one recorded file and visits its incoming
references, independent of unrelated store size. Previously recorded engine exceptions
remain limitations; earlier draft-policy soak results apply only to their exact
revisions, not automatically to this policy change.

## Versions

The message carries the protocol version. A replica never overrides a
resolution made by a newer version than it implements: it reports the file
as `NewerProtocol` and builds nothing there. `rebuild` refuses a version it
does not know.

## Duplicate ids

Two runes made concurrently with the same id are both kept; the
`Report::duplicate_ids` lists them. They are not renumbered.

## The convergence fuzzes

- `core/tests/replica_fuzz.rs` (the gate): engine replicas, recorded
  edits only, compared as rendered from the pristine. A trial is a
  function of its seed: `RUNES_FUZZ_SEED=<trial seed> RUNES_FUZZ_TRIALS=1`
  replays it with the same op log, outcome, change metadata and bytes
  (`trial_replays_identically`). The change hashes are the same too
  except in a trial where one rune was renamed on two replicas, where
  pijul-core's randomly seeded hash maps decide (rn-c3w case 5). A
  failure is known only under the predicates of `core/tests/fuzz_classify`
  (bugs 1–3, cases 4 and 7), each capped by
  `replica_fuzz.baseline.kdl`.
- `cli/tests/sync_merge.rs::seeded_sync_fuzz_full`: CLI replicas syncing
  through a hub with the real exchange (placement and the fold), drafts
  that edit the body and the frontmatter and stay drafts across commands
  and pulls, merge on save (`edit -e` with a sync while the editor is
  open), non-canonical frontmatter, tombstones, archives and moves. It
  checks after every operation that every line a person drafted is still
  in its file, and at the end that the files on disk are the same bytes on
  every replica and the hub, and that the index after catch-up equals a
  cold rebuild. Under the test guard, `RUNES_TEST_NOW` (epoch seconds)
  and `RUNES_TEST_RANDOM` (a seed) pin the clock and Runes' randomness
  (store ids, rune ids, temporary names); the fuzz pins both per machine,
  so a trial replays to the same change files. `RUNES_TEST_KEEP=1` keeps
  the test homes for inspection.

## Known limits

- **rn-c3w.** Three pijul-core bugs after a person records a prose
  resolution: it can come back with conflict markers, render differently
  by pull order, or come back as a cycle. The cycle can land in the
  comment section, where it is escalated, not resolved. The replica fuzz
  (`core/tests/replica_fuzz.rs`) counts them as known failures under a
  strict predicate and caps their rate; `known_c3w_*` tests pin each.
  Bug 3 also follows a person's record of an escalated frontmatter
  conflict (CLI fuzz 0xf6042): their working copy then matches no drawing
  of the recorded state, so the next pull folds it as a draft and leaves
  `draft (temporary)` markers in it while the recorded states agree.
  Pinned by `cli/tests/sync_merge.rs::full_fuzz_f6042_is_bug3_through_an_escalated_frontmatter_conflict`.
- **rn-c3w case 4.** Without any recorded resolution and without Runes:
  two concurrent deletes sharing a blank line, next to a rewrite and a
  comment, make Pijul mark an edge to a vertex the deleting change never
  saw as deleted, depending on apply order. The same changes then draw the
  deletion conflict differently (one replica shows an untouched comment
  inside it). The conflict is visible on every replica and reported
  identically (canonical replay); the bytes differ until a person resolves
  it. Pinned by `known_c3w_case4_prose_deletes_drawn_by_apply_order`.
- **rn-c3w case 5.** Recording an edit to a file under a name conflict
  is not deterministic: pijul-core 1.0.0-beta.26 outputs a name conflict
  under a name drawn from a randomly seeded `HashMap`, and lists the name
  edges of the recorded file in `HashMap` order (`record.rs`,
  `collect_moved_edges`), so the same edit in the same state gets other
  change bytes, and the store can render the edit under one name, under
  one name with the old text under the other, or as a `<name>.<hash>`
  copy. Pinned by `known_record_under_name_conflict_is_nondeterministic`.
- **rn-c3w case 6** is gone: it was Runes building a resolution from the
  replica's drawing and verifying it on another apply order. Since
  resolutions are built and verified on the canonical replay, its trial
  (0xc1a55165) converges, and a 1,600-trial soak showed no rebuild
  mismatch; the fuzz category and its baseline cap are removed.
- **rn-c3w case 7.** With no recorded prose resolution, replicas holding
  the same changes can draw a file differently, one with a deletion
  conflict around an untouched comment and the others clean; replaying
  each replica's own log in its order on a fresh store, with no resolver,
  reproduces each rendering, so apply order alone decides it. Pinned by
  `soak_unknowns_replay_as_classified` (trial 0x60a3018b; not minimized;
  0x80a20155, a deletion conflict around an untouched comment drawn in
  three of four apply orders with every Runes resolution dropped, is the
  same shape; the fuzz classifies it rn-c3w/2). The fuzz's person
  resolves such a conflict as prose.
- **Concurrent renames.** A rune renamed concurrently to two names is
  output under either name at random. Same id, same text, different path.
  Pinned by `known_concurrent_rename_name_is_nondeterministic`.
- **First comments made concurrently.** Two replicas each adding the
  first comment of a rune both insert the `## Comments` heading; that is a
  prose conflict, reported alike on every replica, not a comment merge.
  Pinned by `cli/tests/sync_merge.rs::first_comments_made_concurrently_conflict_on_the_heading`.
  An authority settles it (both comments stay).
- **Under an authority.** Case 4 still draws by apply order: the
  authority's canonical replay is clean, so it builds nothing, while a
  client holding the same changes draws the zombie (pinned by
  `core/tests/authority.rs::known_c3w_case4_still_draws_by_apply_order_through_the_hub`).
  That client sees the conflict after a whole sync (exit 3) and resolves
  it by hand, as without an authority. Case 7 still occurs (4 in a
  10,000-trial authority soak). Trial 0xa07504eb (1 in 10,000) came from
  the old rewrite construction: three changes (a person's prose deletion,
  two authority resolutions, the later rewriting the comment section and
  knowing the others only as `extra_known`) draw a deletion conflict
  around the comments in 3 of their 6 apply orders, not in the hub's;
  without the authority changes no order does. The hub, its clones and
  the replicas agreed; a replica that received the resolution before the
  person's change would have shown the comments in conflict. With
  resolution in place (no rewrite) the same trial passes. Case 7 also
  happens on the hub itself (`rn-c3w/7-hub`, about 9 in 10,000 trials):
  the people's changes alone, in the hub's apply order, draw a conflict
  the canonical replay does not, so the authority builds nothing and the
  hub and its clones show the conflict; a person resolves it. A comment
  section whose comments came back reordered or deleted concurrently (a
  cycle or deletion conflict there) is not always settled in place: the
  authority then escalates it, as the comment resolver does, rather than
  rewrite comments. Case 5 is not affected.
- **pijul-core is pinned** (`=1.0.0-beta.26`, `engine_version_pinned`). An
  upgrade re-measures the fuzz baseline.


### Cached incoming draft detection

Store-aware receivers may supply their configured index as read-only graph-hash
evidence. Each batch verifies one SQLite snapshot against the exact native
pre-batch checkpoint, store root, schema, file path and external inode identity.
Only the recorded-content hash is eligible; disk hashes and size/mtime flags never
certify recorded state. Every touched file is read and hashed again. Marker-like
bytes, missing or stale rows, unknown hashes and cache errors retain native
rendering. Cache discovery is optional and cannot change the receiver's access
or signature policy.

Exchange forwards its pre-batch evidence to the later fold plan, explicitly tied
to that log prefix. The plan checks current file bytes again and still recognizes
pre-batch, post-apply and post-resolution renderings. Crash repair has no in-memory
proof and uses the existing render path. Drafts, moves, deleted-file orphans and
conflict normalization keep the same behavior.

`fold.detect-1000` measures this actual detector on 1000 existing touched files
with a current index and ten equal-size/mtime drafts, including native identity
lookup, index snapshot, disk reads/hashes and the ten required native fallback
renders. Every run checks the exact draft set. `fold.detect-clean-1000` measures
the same phase with no drafts. Both retain the 50 ms cap; fixture mutation and
restoration occur outside timing. It excludes touched-set discovery, apply and fold
execution, which have their own workloads. The standard budget is the existing
50 ms rn-ghj target; it is not yet claimed passed on this source. Real equal-stat
drafts and stale reused sources are covered in `core/tests/draft_detection.rs`
and `cli/tests/sync_merge.rs`.
