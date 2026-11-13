# Runes Framing

## Vision

Runes is a developer-first work management system built on simple, file-and-VCS-native workflows. Low ceremony for personal and shared work alike, with high-signal collaboration when it matters.

## Guiding Principles

- **Reduce friction**: minimal required inputs, strong inference. Daily work happens with little thought about tooling.
- **Speed is a measured claim**: each command has a latency target at a stated store size, and a benchmark in the repo (`benches/`) fails when the target is missed. A command's cost grows with what it reads or changes, never with the size of the store or its history.
- **Convergence is a tested claim**: the same changes, applied in any order, give the same bytes for every part of a rune. A replica fuzz test in the test suite proves it and pins the engine version.
- **Merge rules are written down and versioned**: every rule Runes uses to combine concurrent edits is documented, and changing one is a protocol change.
- **Claims carry their evidence**: statements in docs and runes are labelled **Shown**, **Decided** or **Not shown**, and point to the test, benchmark or script in the repo that backs them.
- **Humans act on runes**: channels, sessions and engines are internal. People and agents create, edit, comment on and close runes; Runes decides how that is recorded.
- **Embrace developers**: built for the terminal, editors, and version control. Documents are readable, scriptable, portable artifacts on disk.
- **Simple mental models**: projects are folders, records are files, everything is searchable and scriptable.
- **Flexible**: accommodate many workflows, stay extensible. Teams define their layers without confusing the core.

Runes keeps issue history independent from code history while making it easy to link back when needed.

## Future Exploration

- Goal alignment and resource allocation
- Decision lifecycles (lightweight notes through RFC-like decisions)
- Estimation with forecasting and reliability signals
- Advanced insights and reporting

These ideas sit atop the low-friction, measured, flexible foundation.
