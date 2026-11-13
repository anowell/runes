//! Line diffs between two texts of one file, as typed hunks. Rendering lives
//! in the CLI.

use std::path::{Path, PathBuf};

/// One line of a hunk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DiffLine {
    Context(String),
    Removed(String),
    Added(String),
}

/// A unified-diff hunk: 1-based starts, line counts, and its lines.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiffHunk {
    pub old_start: usize,
    pub old_lines: usize,
    pub new_start: usize,
    pub new_lines: usize,
    pub lines: Vec<DiffLine>,
}

/// The difference between two texts of a file. `None` means the file does
/// not exist on that side.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileDiff {
    pub path: PathBuf,
    pub before: Option<String>,
    pub after: Option<String>,
    pub hunks: Vec<DiffHunk>,
}

impl FileDiff {
    pub fn new(path: &Path, before: Option<String>, after: Option<String>) -> Self {
        let hunks = hunks(
            before.as_deref().unwrap_or(""),
            after.as_deref().unwrap_or(""),
        );
        Self {
            path: path.to_path_buf(),
            before,
            after,
            hunks,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.hunks.is_empty() && self.before.is_some() == self.after.is_some()
    }
}

fn hunks(before: &str, after: &str) -> Vec<DiffHunk> {
    let diff = similar::TextDiff::from_lines(before, after);
    let mut out = Vec::new();
    for group in diff.grouped_ops(3) {
        let (Some(first), Some(last)) = (group.first(), group.last()) else {
            continue;
        };
        let old = first.old_range().start..last.old_range().end;
        let new = first.new_range().start..last.new_range().end;
        let mut lines = Vec::new();
        for op in &group {
            for change in diff.iter_changes(op) {
                let text = change.value().trim_end_matches('\n').to_string();
                lines.push(match change.tag() {
                    similar::ChangeTag::Equal => DiffLine::Context(text),
                    similar::ChangeTag::Delete => DiffLine::Removed(text),
                    similar::ChangeTag::Insert => DiffLine::Added(text),
                });
            }
        }
        out.push(DiffHunk {
            old_start: if old.is_empty() {
                old.start
            } else {
                old.start + 1
            },
            old_lines: old.len(),
            new_start: if new.is_empty() {
                new.start
            } else {
                new.start + 1
            },
            new_lines: new.len(),
            lines,
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hunks_carry_context_and_ranges() {
        let d = FileDiff::new(
            Path::new("a.md"),
            Some("a\nb\nc\n".into()),
            Some("a\nB\nc\n".into()),
        );
        assert_eq!(d.hunks.len(), 1);
        let h = &d.hunks[0];
        assert_eq!(
            (h.old_start, h.old_lines, h.new_start, h.new_lines),
            (1, 3, 1, 3)
        );
        assert_eq!(h.lines[1], DiffLine::Removed("b".into()));
        assert_eq!(h.lines[2], DiffLine::Added("B".into()));
    }

    #[test]
    fn equal_texts_have_no_hunks() {
        let d = FileDiff::new(Path::new("a.md"), Some("x\n".into()), Some("x\n".into()));
        assert!(d.is_empty());
    }
}
