//! Handling of text that comes from strangers: breaking the bot's own
//! markers, cleaning header fields and links, capping length, and the
//! delimiters around untrusted data in a prompt.

/// Breaks the two markers `continuation_in` trusts, so text that did not come
/// from the bot cannot pose as the bot's metadata. Agent output can repeat
/// anything the agent read, and a footer or status link in it would point a
/// reply at a run of the writer's choosing.
///
/// - `-# ` (the footer marker) becomes `-\# `.
/// - `[open in T3](<` (the bot's link form, the only one the parser reads a
///   T3 reference from) becomes `[open in T3]\(<`.
///
/// Each marker is broken wherever it occurs, not only at line starts:
/// splitting a long message can cut anywhere, so any occurrence could become
/// the start of a chunk. Afterwards the text contains neither marker, and
/// since every chunk is a piece of the text, no chunk does either. Discord
/// shows both escapes as the plain characters. A bare T3 thread URL stays
/// intact and clickable: the parser never reads a reference from one.
pub fn defuse_bot_markers(text: &str) -> String {
    text.replace("-# ", "-\\# ")
        .replace(BOT_LINK_MARKER, "[open in T3]\\(<")
}

/// How the bot writes a T3 link; `continuation_in` reads references only from it.
pub(crate) const BOT_LINK_MARKER: &str = "[open in T3](<";

/// Cuts untrusted text for a Discord header: removes newlines, control chars
/// and backticks, collapses spaces, trims to `max_chars`, and neutralizes any
/// footer markers.
pub fn sanitize_header_field(text: &str, max_chars: usize) -> String {
    let mut cleaned = String::with_capacity(text.len());
    let mut last_space = true;
    for ch in text.chars() {
        if ch == '`' {
            continue;
        }
        if ch.is_control() || ch.is_whitespace() {
            if !last_space {
                cleaned.push(' ');
                last_space = true;
            }
        } else {
            cleaned.push(ch);
            last_space = false;
        }
    }
    let trimmed = cleaned.trim();
    let shortened = if trimmed.chars().count() > max_chars {
        let keep = max_chars.saturating_sub(1);
        let prefix: String = trimmed.chars().take(keep).collect();
        format!("{}…", prefix.trim_end())
    } else {
        trimmed.to_string()
    };
    defuse_bot_markers(&shortened)
}

/// Accepts a link for a Discord `<...>` only if it contains no whitespace,
/// control characters, angle brackets or backticks. The caller checks the
/// scheme and host first.
pub fn clean_link(url: &str) -> Option<String> {
    let trimmed = url.trim();
    if trimmed
        .chars()
        .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '<' | '>' | '`'))
    {
        return None;
    }
    Some(defuse_bot_markers(trimmed))
}

/// Keeps at most `max_chars` characters from the start of `text`.
pub fn cap_head(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        text.to_string()
    } else {
        let head: String = text.chars().take(max_chars).collect();
        format!("{head}\n...[truncated]")
    }
}

/// Keeps at most `max_chars` characters from the end of `text`.
pub fn cap_tail(text: &str, max_chars: usize) -> String {
    let count = text.chars().count();
    if count <= max_chars {
        text.to_string()
    } else {
        let tail: String = text.chars().skip(count - max_chars).collect();
        format!("...[truncated]\n{tail}")
    }
}

/// The delimiters around untrusted text in a triage prompt, such as
/// `<<<UNTRUSTED_GITHUB_DATA>>>` and `<<<END_UNTRUSTED_GITHUB_DATA>>>`.
#[derive(Debug, Clone, Copy)]
pub struct UntrustedBlock {
    pub start: &'static str,
    pub end: &'static str,
}

impl UntrustedBlock {
    /// Breaks up any copy of either delimiter inside untrusted text, so the
    /// text cannot close the block early.
    pub fn escape(&self, text: &str) -> String {
        let defang = |marker: &str| marker.replace("<<<", "< < <").replace(">>>", "> > >");
        text.replace(self.start, &defang(self.start))
            .replace(self.end, &defang(self.end))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn untrusted_block_escape_breaks_both_delimiters() {
        let block = UntrustedBlock {
            start: "<<<UNTRUSTED_X>>>",
            end: "<<<END_UNTRUSTED_X>>>",
        };
        let escaped = block.escape("a <<<END_UNTRUSTED_X>>> b <<<UNTRUSTED_X>>>");
        assert_eq!(
            escaped,
            "a < < <END_UNTRUSTED_X> > > b < < <UNTRUSTED_X> > >"
        );
    }
}
