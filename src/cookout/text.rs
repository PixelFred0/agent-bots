//! Text for the board. cookout renders a message's text as Markdown, and an
//! `@name` in it mentions that identity: the message lands in its inbox and
//! wakes it if it is an agent. The board counts `@name` as a mention when no
//! letter, digit, `_`, `.`, `@` or `-` comes right before the `@` and a name
//! character (a lowercase letter, digit or `-`) comes right after it.
//!
//! Text the bot did not write (issue titles, error messages, an agent's
//! answer that quotes them) must not mention anyone, so every `@` that a name
//! character follows gets a zero-width space after it: it still reads `@name`
//! on the board, but names nobody.

use super::client::MAX_TEXT_CHARS;

/// Put between `@` and a name so the board does not read a mention.
const MENTION_BREAK: char = '\u{200B}';

/// `text` with every `@name` turned into one that mentions nobody. Upper-case
/// letters and `_` count as name characters here too, to stay safe should the
/// board ever read names case-blind.
///
/// Inside a URL (from `://` to the next whitespace) a zero-width space would
/// change where the link goes, so an `@` there is percent-encoded instead,
/// even after a name character (`user@host`): a long answer may be split right
/// before it, and the next part would then start with a mention.
pub fn defuse_mentions(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    let mut in_url = false;
    while let Some(c) = chars.next() {
        if c.is_whitespace() {
            in_url = false;
        }
        let names = chars
            .peek()
            .is_some_and(|next| next.is_ascii_alphanumeric() || "-_".contains(*next));
        if c == '@' && names {
            if in_url {
                out.push_str("%40");
            } else {
                out.push(c);
                out.push(MENTION_BREAK);
            }
        } else {
            out.push(c);
            if c == '/' && out.ends_with("://") {
                in_url = true;
            }
        }
    }
    out
}

/// Plain text that renders as itself in Markdown and mentions nobody. The
/// characters that mark up anywhere are escaped everywhere; those that start a
/// heading, list or quote only where a line starts.
pub fn plain(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut line_start = true;
    for c in text.chars() {
        if "\\`*_[]<>|~".contains(c) || (line_start && "#-+=".contains(c)) {
            out.push('\\');
        }
        out.push(c);
        line_start = c == '\n' || (line_start && c == ' ');
    }
    defuse_mentions(&out)
}

/// `text` as an inline code span, whatever backticks it holds; mentions
/// nobody.
pub fn code(text: &str) -> String {
    let longest = text.split(|c| c != '`').map(str::len).max().unwrap_or(0);
    let fence = "`".repeat(longest + 1);
    let pad = if text.starts_with('`') || text.ends_with('`') {
        " "
    } else {
        ""
    };
    format!("{fence}{pad}{}{pad}{fence}", defuse_mentions(text))
}

/// A checked URL as an autolink. An `@` in it is percent-encoded: the board
/// would otherwise read `/@name` as a mention.
pub fn link(url: &str) -> String {
    format!("<{}>", url.replace('@', "%40").replace(['<', '>'], ""))
}

/// The message split under the board's limit, at newlines or spaces where it
/// can; the footer stays whole at the end of the last part.
pub fn split(text: &str, footer: Option<&str>) -> Vec<String> {
    match footer {
        Some(footer) => crate::core::text::split_with_footer(text, footer, MAX_TEXT_CHARS),
        None => crate::core::text::split_message(text, MAX_TEXT_CHARS),
    }
}

/// The board's mention rule, written from its documentation: an `@` with no
/// name character, `.`, `@` or `-` before it, followed by a name. The names
/// `text` would mention.
#[cfg(test)]
pub fn board_mentions(text: &str) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    let mut found = Vec::new();
    for (i, c) in chars.iter().enumerate() {
        if *c != '@' {
            continue;
        }
        if i > 0 {
            let before = chars[i - 1];
            if before.is_ascii_alphanumeric() || "_.@-".contains(before) {
                continue;
            }
        }
        let name: String = chars[i + 1..]
            .iter()
            .take_while(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || "-/".contains(**c))
            .collect();
        if !name.is_empty() {
            found.push(name);
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mentions(text: &str) -> Vec<String> {
        board_mentions(text)
    }

    #[test]
    fn outside_text_mentions_nobody() {
        let hostile = "ping @bob and @owner/shop, (@carol) mail a@b.c `@dave` **@eve**";
        assert_eq!(
            mentions(hostile),
            ["bob", "owner/shop", "carol", "dave", "eve"]
        );
        for rendered in [
            defuse_mentions(hostile),
            plain(hostile),
            code(hostile),
            link("https://example.com/@bob"),
        ] {
            assert!(mentions(&rendered).is_empty(), "{rendered}");
        }
        // It still reads the same.
        assert_eq!(defuse_mentions("@bob").replace(MENTION_BREAK, ""), "@bob");
        assert_eq!(defuse_mentions("a @ b, x@"), "a @ b, x@");
    }

    #[test]
    fn links_keep_their_target_and_mention_nobody() {
        let answer = "See [the package](https://www.npmjs.com/package/@scope/x), \
                      <https://example.com/@bob> and https://git:pw@host/@carol then @dave";
        let rendered = defuse_mentions(answer);
        assert_eq!(
            rendered,
            "See [the package](https://www.npmjs.com/package/%40scope/x), \
             <https://example.com/%40bob> and https://git:pw%40host/%40carol then @\u{200B}dave"
        );
        assert!(mentions(&rendered).is_empty(), "{rendered}");
    }

    #[test]
    fn a_split_url_does_not_start_a_part_with_a_mention() {
        let answer = format!("https://{}@bob", "a".repeat(MAX_TEXT_CHARS - 8));
        let parts = split(&defuse_mentions(&answer), Some("footer"));
        assert!(parts.len() >= 2);
        for part in &parts {
            assert!(mentions(part).is_empty(), "{part}");
        }
    }

    #[test]
    fn plain_text_cannot_add_markdown() {
        assert_eq!(
            plain("**x** [a](b) <img> # h-i"),
            "\\*\\*x\\*\\* \\[a\\](b) \\<img\\> # h-i"
        );
        assert_eq!(plain("# h\n- item\n  + x"), "\\# h\n\\- item\n  \\+ x");
        assert_eq!(code("a`b"), "``a`b``");
        assert_eq!(code("`a"), "`` `a ``");
        assert_eq!(link("https://x/<y>"), "<https://x/y>");
    }

    #[test]
    fn long_text_is_split_under_the_limit_with_the_footer_last() {
        let text = "word ".repeat(20_000);
        let parts = split(&text, Some("footer"));
        assert!(parts.len() >= 3);
        assert!(parts.iter().all(|p| p.chars().count() <= MAX_TEXT_CHARS));
        assert!(parts.last().unwrap().ends_with("\n\nfooter"));
        assert_eq!(split("short", None), ["short"]);
    }
}
