//! The two text rewrites the migration makes.
//!
//! [`rewrite`] gives a rune a new id through the core reference rewrite
//! ([`crate::refs`]). [`set_archived`] turns a pre-bucket `_archive/`
//! location into the frontmatter flag (rn-6at).

/// A rune's own text with its id changed from `from` to `to`, by
/// [`crate::refs::reid_text`] (the reference rewrites live in one module,
/// rn-eg2). Text that is not UTF-8 is left as it is.
pub fn rewrite(text: &[u8], from: &str, to: &str) -> Vec<u8> {
    std::str::from_utf8(text)
        .ok()
        .and_then(|t| crate::refs::reid_text(t, from, to))
        .map_or_else(|| text.to_vec(), String::into_bytes)
}

/// The line the flag is written as (as `render_doc` writes it).
pub const ARCHIVED_LINE: &str = "  archived #true";

/// `text` with `archived #true` added as the last line of its frontmatter
/// node (before the line that closes it), unless the frontmatter already
/// has an `archived` line or has no node to add it to.
pub fn set_archived(text: &[u8]) -> Vec<u8> {
    let Ok(s) = std::str::from_utf8(text) else {
        return text.to_vec();
    };
    let mut offset = 0;
    let mut in_front = false;
    let mut close_at = None;
    for (n, line) in s.split_inclusive('\n').enumerate() {
        let bare = line.trim_end_matches(['\n', '\r']);
        if n == 0 {
            if bare != "---" {
                return text.to_vec();
            }
            in_front = true;
        } else if in_front {
            let trimmed = bare.trim();
            if trimmed == "---" {
                break;
            }
            if trimmed == "archived" || trimmed.starts_with("archived ") {
                return text.to_vec();
            }
            if trimmed == "}" {
                close_at = Some(offset);
            }
        }
        offset += line.len();
    }
    let Some(at) = close_at else {
        return text.to_vec();
    };
    let newline = if s.contains("\r\n") { "\r\n" } else { "\n" };
    let mut out = Vec::with_capacity(text.len() + ARCHIVED_LINE.len() + 2);
    out.extend_from_slice(&text[..at]);
    out.extend_from_slice(ARCHIVED_LINE.as_bytes());
    out.extend_from_slice(newline.as_bytes());
    out.extend_from_slice(&text[at..]);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rw(text: &str, from: &str, to: &str) -> String {
        String::from_utf8(rewrite(text.as_bytes(), from, to)).unwrap()
    }

    #[test]
    fn rewrite_renames_through_core_refs() {
        let doc = "---\ntask \"rn-abc\" {\n  dep \"rn-abcd\"\n}\n---\n\nI am rn-abc\n";
        assert_eq!(
            rw(doc, "rn-abc", "rn-xyzzy"),
            "---\ntask \"rn-xyzzy\" {\n  dep \"rn-abcd\"\n}\n---\n\nI am rn-xyzzy\n"
        );
        assert_eq!(rw("", "rn-abc", "rn-q"), "");
        assert_eq!(rewrite(b"\xff rn-abc", "rn-abc", "rn-q"), b"\xff rn-abc");
    }

    #[test]
    fn archived_goes_last_in_the_node() {
        let doc = "---\ntask \"rn-abc\" {\n  status \"todo\"\n}\n---\n\n# T\n}\n";
        let out = String::from_utf8(set_archived(doc.as_bytes())).unwrap();
        assert_eq!(
            out,
            "---\ntask \"rn-abc\" {\n  status \"todo\"\n  archived #true\n}\n---\n\n# T\n}\n"
        );
        // Already flagged, or nothing to flag: unchanged.
        assert_eq!(set_archived(out.as_bytes()), out.as_bytes());
        assert_eq!(set_archived(b"# no frontmatter\n"), b"# no frontmatter\n");
        let crlf = "---\r\ntask \"rn-a\" {\r\n}\r\n---\r\n";
        assert_eq!(
            String::from_utf8(set_archived(crlf.as_bytes())).unwrap(),
            "---\r\ntask \"rn-a\" {\r\n  archived #true\r\n}\r\n---\r\n"
        );
    }
}
