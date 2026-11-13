//! The `list` / `search` table, fitted to the terminal (rn-eg2).
//!
//! A line never exceeds the width: the title takes what the other columns
//! leave, and is cut with `…`. Before the title drops below
//! [`TITLE_MIN`], wide label and assignee cells are cut, then (unless the
//! columns were picked with `--columns`) columns are dropped, labels first.
//! With no width (output is not a terminal and `RUNES_WIDTH` is unset)
//! nothing is cut.

use runes_core::{Error, Result};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Col {
    Id,
    Kind,
    Status,
    Assignee,
    Labels,
    Title,
    Updated,
    Created,
}

impl Col {
    pub const ALL: [Col; 8] = [
        Col::Id,
        Col::Kind,
        Col::Status,
        Col::Assignee,
        Col::Labels,
        Col::Title,
        Col::Updated,
        Col::Created,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Col::Id => "id",
            Col::Kind => "kind",
            Col::Status => "status",
            Col::Assignee => "assignee",
            Col::Labels => "labels",
            Col::Title => "title",
            Col::Updated => "updated",
            Col::Created => "created",
        }
    }
}

/// The default columns, in order (`labels` only shows when a row has one).
pub const DEFAULT: [Col; 7] = [
    Col::Updated,
    Col::Id,
    Col::Kind,
    Col::Status,
    Col::Assignee,
    Col::Labels,
    Col::Title,
];

/// Columns dropped to make room for the title, first to last.
const DROP_ORDER: [Col; 5] = [
    Col::Labels,
    Col::Created,
    Col::Updated,
    Col::Kind,
    Col::Assignee,
];

/// The title keeps at least this many cells while anything else can give.
pub const TITLE_MIN: usize = 24;
/// Label and assignee cells are cut to these widths before columns drop.
const LABELS_MIN: usize = 12;
const ASSIGNEE_MIN: usize = 14;
const SEP: usize = 2;

/// `--columns id,status,title`: names from [`Col::ALL`], each once.
pub fn parse_columns(spec: &str) -> Result<Vec<Col>> {
    let mut cols = Vec::new();
    for name in spec.split(',').map(str::trim) {
        let col = Col::ALL
            .iter()
            .copied()
            .find(|c| c.name() == name)
            .ok_or_else(|| {
                let known: Vec<&str> = Col::ALL.iter().map(|c| c.name()).collect();
                Error::new(format!(
                    "unknown column '{name}' (columns: {})",
                    known.join(", ")
                ))
            })?;
        if cols.contains(&col) {
            return Err(Error::new(format!("column '{name}' is listed twice")));
        }
        cols.push(col);
    }
    Ok(cols)
}

/// The width tables fit: `RUNES_WIDTH` when set (any output), else the
/// terminal's when stdout is one, else none.
pub fn output_width() -> Option<usize> {
    if let Some(width) = std::env::var("RUNES_WIDTH")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|w| *w > 0)
    {
        return Some(width);
    }
    terminal_size::terminal_size().map(|(w, _)| w.0 as usize)
}

/// Cut `s` to `max` cells, ending in `…` when cut.
pub fn truncate(s: &str, max: usize) -> String {
    if s.width() <= max {
        return s.to_string();
    }
    if max == 0 {
        return String::new();
    }
    let mut out = String::new();
    let mut width = 0;
    for c in s.chars() {
        let cw = c.width().unwrap_or(0);
        if width + cw > max - 1 {
            break;
        }
        out.push(c);
        width += cw;
    }
    out.push('…');
    out
}

fn pad(s: &str, width: usize) -> String {
    let fill = width.saturating_sub(s.width());
    format!("{s}{}", " ".repeat(fill))
}

/// The columns that stay and their widths, for cells `rows` (one string
/// per column of `cols`) at `width`. `explicit` columns are never dropped.
pub fn fit(
    cols: &[Col],
    rows: &[Vec<String>],
    width: Option<usize>,
    explicit: bool,
) -> Vec<(usize, usize)> {
    let natural = |i: usize| {
        rows.iter()
            .map(|r| r[i].width())
            .chain(std::iter::once(cols[i].name().len()))
            .max()
            .unwrap_or(0)
    };
    let total = |kept: &[(usize, usize)]| {
        kept.iter().map(|(_, w)| w).sum::<usize>() + SEP * kept.len().saturating_sub(1)
    };
    // (index into cols, width)
    let mut keep: Vec<usize> = (0..cols.len()).collect();
    let Some(width) = width else {
        return keep.into_iter().map(|i| (i, natural(i))).collect();
    };
    let shrink = |kept: &mut Vec<(usize, usize)>, col: Col, floor: usize| {
        let over = total(kept).saturating_sub(width);
        if let Some(entry) = kept.iter_mut().find(|(i, _)| cols[*i] == col) {
            entry.1 = entry.1.saturating_sub(over).max(floor.min(entry.1));
        }
    };
    let mut drops = DROP_ORDER.iter();
    let mut kept = loop {
        let mut kept: Vec<(usize, usize)> = keep.iter().map(|&i| (i, natural(i))).collect();
        // The title gives down to its minimum, then wide labels and
        // assignees are cut.
        shrink(&mut kept, Col::Title, TITLE_MIN);
        shrink(&mut kept, Col::Labels, LABELS_MIN);
        shrink(&mut kept, Col::Assignee, ASSIGNEE_MIN);
        if total(&kept) <= width || explicit {
            break kept;
        }
        // Then a column drops (never one the user picked), and the rest
        // are fitted again from their natural widths.
        match drops.next() {
            Some(col) => keep.retain(|&i| cols[i] != *col),
            None => break kept,
        }
    };
    // Whatever is still over comes out of the title, then the line is cut
    // where it is printed.
    shrink(&mut kept, Col::Title, 5);
    kept
}

/// Colors a cell already padded to its width: `(column, row, text)`.
pub type Style<'a> = &'a dyn Fn(Col, usize, &str) -> String;

/// Render the table: a header, a rule, then one line per row. `style`
/// colors a cell already padded to its width (`(column, row, text)`);
/// `None` prints plain text.
pub fn render(
    cols: &[Col],
    rows: &[Vec<String>],
    width: Option<usize>,
    explicit: bool,
    style: Option<Style>,
) -> Vec<String> {
    use std::borrow::Cow;
    let kept = fit(cols, rows, width, explicit);
    let last = kept.len().saturating_sub(1);
    let mut out = Vec::with_capacity(rows.len() + 2);
    let mut header = String::new();
    let mut rule = String::new();
    for (n, (i, w)) in kept.iter().enumerate() {
        if n > 0 {
            header.push_str("  ");
            rule.push_str("  ");
        }
        let name = truncate(cols[*i].name(), *w);
        header.push_str(&if n == last { name } else { pad(&name, *w) });
        rule.push_str(&"-".repeat(*w));
    }
    out.push(clip(&header, width));
    out.push(clip(&rule, width));
    for (r, row) in rows.iter().enumerate() {
        // Plain text decides the cut; color goes on afterwards.
        let mut plain = String::new();
        let mut styled = String::new();
        for (n, (i, w)) in kept.iter().enumerate() {
            if n > 0 {
                plain.push_str("  ");
                styled.push_str("  ");
            }
            // Without a width every cell already fits its column.
            let cell: Cow<str> = match width {
                Some(_) => Cow::Owned(truncate(&row[*i], *w)),
                None => Cow::Borrowed(&row[*i]),
            };
            let cell = if n == last {
                cell
            } else {
                Cow::Owned(pad(&cell, *w))
            };
            if let Some(style) = style {
                styled.push_str(&style(cols[*i], r, &cell));
            }
            plain.push_str(&cell);
        }
        let over = width.is_some_and(|w| plain.width() > w);
        out.push(if over || style.is_none() {
            clip(&plain, width)
        } else {
            styled
        });
    }
    out
}

fn clip(line: &str, width: Option<usize>) -> String {
    match width {
        Some(w) if line.width() > w => truncate(line, w),
        _ => line.trim_end().to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows() -> Vec<Vec<String>> {
        vec![
            vec![
                "Nov 12 22:04".into(),
                "proj-a3xk7".into(),
                "decision".into(),
                "wip:review [blocked]".into(),
                "someone.long@example.com".into(),
                "backend,urgent,cli".into(),
                "Fix the login bug that appears after the session expires overnight".into(),
            ],
            vec![
                "Nov 11 09:00".into(),
                "proj-b2fzz".into(),
                "task".into(),
                "todo".into(),
                "".into(),
                "".into(),
                "Short".into(),
            ],
        ]
    }

    fn plain(_: Col, _: usize, s: &str) -> String {
        s.to_string()
    }

    #[test]
    fn lines_fit_and_titles_stay_readable() {
        for width in [60, 80, 100, 120, 200] {
            let lines = render(&DEFAULT, &rows(), Some(width), false, Some(&plain));
            for line in &lines {
                assert!(line.width() <= width, "{width}: {line:?}");
            }
            let first = &lines[2];
            assert!(first.contains("proj-a3xk7"), "{width}: {first}");
            // The title keeps at least TITLE_MIN cells (its first words).
            assert!(first.contains("Fix the login bug that"), "{width}: {first}");
        }
        let wide = render(&DEFAULT, &rows(), Some(200), false, Some(&plain));
        assert!(wide[2].ends_with("overnight"), "{}", wide[2]);
    }

    #[test]
    fn no_width_means_no_cut() {
        let lines = render(&DEFAULT, &rows(), None, false, None);
        assert!(lines[2].ends_with("expires overnight"));
        assert!(!lines.iter().any(|l| l.contains('…')));
    }

    #[test]
    fn columns_parse_and_reject() {
        assert_eq!(
            parse_columns("id,title,created").unwrap(),
            vec![Col::Id, Col::Title, Col::Created]
        );
        assert!(parse_columns("id,nope")
            .unwrap_err()
            .to_string()
            .contains("unknown column 'nope'"));
        assert!(parse_columns("id,id").is_err());
    }

    #[test]
    fn explicit_columns_are_kept() {
        let cols = [Col::Id, Col::Assignee, Col::Labels, Col::Title];
        let cells: Vec<Vec<String>> = rows()
            .into_iter()
            .map(|r| vec![r[1].clone(), r[4].clone(), r[5].clone(), r[6].clone()])
            .collect();
        let lines = render(&cols, &cells, Some(60), true, Some(&plain));
        assert!(lines[0].starts_with("id"));
        assert!(lines[0].contains("labels"));
        for line in &lines {
            assert!(line.width() <= 60, "{line}");
        }
    }

    #[test]
    fn truncate_marks_the_cut() {
        assert_eq!(truncate("abcdef", 4), "abc…");
        assert_eq!(truncate("abc", 4), "abc");
        assert_eq!(truncate("界界界", 4), "界…");
    }
}
