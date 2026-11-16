# Local Pijul dependency

`pijul-core/` starts from the published `pijul-core` 1.0.0-beta.26 crate:

- Registry archive: `pijul-core-1.0.0-beta.26.crate`
- SHA-256: `97e3b7fbc1eb478b4a5ed74ec0200364d58df53d9fd2332c28579ed0d5dd28f1`
- Registry source: <https://crates.io/crates/pijul-core/1.0.0-beta.26>
- Upstream repository: <https://nest.pijul.com/pijul/pijul>
- Declared license: `GPL-2.0-or-later`, preserved in the published manifests.
  The archive contains no separate license file; this import does not resolve
  any broader licensing question.

The pristine import is a separate commit. The only subsequent upstream-source
changes are the four-line cursor fix in `src/diff/delete.rs`, one test module
registration, and its regression. `patches/pijul-core-kept-ranges.patch` is the
upstream-ready diff. From this repository root, apply it to a pristine import
with `git apply --directory=third_party/pijul-core
third_party/patches/pijul-core-kept-ranges.patch`.
It has not been submitted upstream. Local adoption is limited to this cursor
fix; other known engine failures remain tracked separately.

The fix keeps the diff cursor on a partially consumed vertex when another kept
range follows. The regression records a conflict resolution in both merge
orders, renders it repeatedly, and replays it into an opposite-order clone.
It changes recording behavior, not serialization or apply formats. Previously
incorrectly recorded changes are not repaired. Existing compatibility evidence
shows corrected new changes replay in the old engine and ordinary linear
change hashes remain unchanged; a main-branch soak precedes any upstream work.

`core/Cargo.toml` uses an exact version plus this relative path. This also makes
embedded consumers such as Runehub use the same source without a second root
`[patch]`. Build packages must include `third_party/`, the root lockfile and
these provenance files. **Do not publish a registry package assuming this fix
will remain active:** Cargo removes `path` on publication and resolves the
registry version. Publishing requires an upstream release containing the fix
or a separately reviewed distribution plan.

The root workspace excludes this dependency. The published archive's own test
module references four absent files: `squash`, `squash_conflicts`, `squash_fuzz`
and `text_roundtrip`. Those declarations remain untouched here. Workspace
checks test Runes' positive resolution regression against the patched runtime;
they do not claim to run the upstream suite. An isolated runner with exactly
those four declarations disabled previously passed the available 158 tests
(2 ignored; 10 ignored doctests). Reproducing that upstream-only check requires
an isolated copy, documenting those exclusions rather than inventing the
missing tests or modifying this dependency to hide them.

Use the repository's normal `cargo fmt` command. `cargo fmt --all` also
traverses path dependencies and fails on those unpublished test modules.
