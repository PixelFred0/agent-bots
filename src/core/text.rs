//! Splitting text into messages that fit a platform's length limit.

/// Splits `text` into pieces of at most `limit` characters, preferring to break
/// at a newline, then at a space, and only then mid-word.
pub fn split_message(text: &str, limit: usize) -> Vec<String> {
    assert!(limit > 0);
    let mut chunks = Vec::new();
    let mut rest = text;
    loop {
        let Some((cut, _)) = rest.char_indices().nth(limit) else {
            if !rest.trim().is_empty() || chunks.is_empty() {
                chunks.push(rest.to_string());
            }
            return chunks;
        };
        let window = &rest[..cut];
        let (end, next) = match window.rfind('\n').or_else(|| window.rfind(' ')) {
            Some(i) if i > 0 => (i, i + 1),
            _ => (cut, cut),
        };
        chunks.push(rest[..end].to_string());
        rest = &rest[next..];
    }
}

/// Reserves the footer on the last chunk, including its separating newlines.
pub(crate) fn split_with_footer(text: &str, footer: &str, limit: usize) -> Vec<String> {
    let reserve = footer.chars().count() + 2;
    assert!(reserve < limit);
    let mut chunks = split_message(text, limit);
    let last = chunks.pop().unwrap_or_default();
    chunks.extend(split_message(&last, limit - reserve));
    chunks
        .last_mut()
        .unwrap()
        .push_str(&format!("\n\n{footer}"));
    chunks
}

#[cfg(test)]
mod tests {
    use super::*;
    /// A message length limit, as a chat platform has one.
    const MESSAGE_LIMIT: usize = 2000;

    #[test]
    fn short_message_is_one_chunk() {
        assert_eq!(split_message("hello", 2000), vec!["hello"]);
        assert_eq!(split_message("", 2000), vec![""]);
    }

    #[test]
    fn splits_at_newlines_then_spaces_then_hard() {
        assert_eq!(
            split_message("aaaa\nbbbb\ncc", 10),
            vec!["aaaa\nbbbb", "cc"]
        );
        assert_eq!(split_message("aaa bbb ccc", 8), vec!["aaa bbb", "ccc"]);
        assert_eq!(split_message("abcdefghij", 4), vec!["abcd", "efgh", "ij"]);
    }

    #[test]
    fn long_text_respects_limit_and_keeps_content() {
        let text = (0..800)
            .map(|i| format!("line {i} with ünïcödé ✓"))
            .collect::<Vec<_>>()
            .join("\n");
        let chunks = split_message(&text, MESSAGE_LIMIT);
        assert!(chunks.len() > 1);
        for chunk in &chunks {
            assert!(chunk.chars().count() <= MESSAGE_LIMIT);
        }
        assert_eq!(chunks.join("\n"), text);
    }

    #[test]
    fn splitting_reserves_footer_at_limit() {
        let footer = "-# claude `session-id` · 0:05";
        let capacity = MESSAGE_LIMIT - footer.chars().count() - 2;
        for length in [
            capacity,
            capacity + 1,
            MESSAGE_LIMIT,
            MESSAGE_LIMIT * 3 + capacity,
        ] {
            let body = "ü".repeat(length);
            let chunks = split_with_footer(&body, footer, MESSAGE_LIMIT);
            assert!(chunks.iter().all(|c| c.chars().count() <= MESSAGE_LIMIT));
            assert!(chunks.last().unwrap().ends_with(footer));
            let joined = chunks.concat();
            assert_eq!(joined.strip_suffix(&format!("\n\n{footer}")).unwrap(), body);
        }
    }
}
