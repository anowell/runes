//! The two text rewrites the migration makes.
//!
//! [`rewrite`] is a minimal reference rewrite for runes given a new id (the
//! CLI's `refs::rewrite` of rn-eg2 is not in this build; unify with it when
//! both exist). [`set_archived`] turns a pre-bucket `_archive/` location
//! into the frontmatter flag (rn-6at).

/// Whether `b` can be part of an id (`<project>-<short>`).
fn id_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'-' || b == b'_'
}

/// `text` with every whole-token occurrence of the id `from` replaced by
/// `to`: an occurrence counts when the bytes around it cannot be part of an
/// id, so `rn-abc` is not found inside `rn-abcd` or `xrn-abc`.
pub fn rewrite(text: &[u8], from: &str, to: &str) -> Vec<u8> {
    let needle = from.as_bytes();
    if needle.is_empty() {
        return text.to_vec();
    }
    let mut out = Vec::with_capacity(text.len());
    let mut i = 0;
    while i < text.len() {
        if text[i..].starts_with(needle)
            && (i == 0 || !id_byte(text[i - 1]))
            && text.get(i + needle.len()).is_none_or(|b| !id_byte(*b))
        {
            out.extend_from_slice(to.as_bytes());
            i += needle.len();
        } else {
            out.push(text[i]);
            i += 1;
        }
    }
    out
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
    fn rewrite_whole_tokens_only() {
        assert_eq!(
            rw("dep \"rn-abc\"\n", "rn-abc", "rn-xyzzy"),
            "dep \"rn-xyzzy\"\n"
        );
        assert_eq!(
            rw("rn-abc, rn-abcd, xrn-abc", "rn-abc", "rn-q"),
            "rn-q, rn-abcd, xrn-abc"
        );
        assert_eq!(rw("see rn-abc.", "rn-abc", "rn-q"), "see rn-q.");
        assert_eq!(rw("rn-abc_x", "rn-abc", "rn-q"), "rn-abc_x");
        assert_eq!(
            rw("überrn-abc é rn-abc", "rn-abc", "rn-q"),
            "überrn-abc é rn-q"
        );
        assert_eq!(rw("", "rn-abc", "rn-q"), "");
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
