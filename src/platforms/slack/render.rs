//! Text the bot posts: escaping, the status message, the footer and the
//! split answer.

use std::time::Duration;

use serde_json::{Value, json};

use crate::core::config::ExecutorKind;
use crate::core::conversation::{clock, one_line};
use crate::executors::Progress;

/// Answers are split below this many characters. Slack advises keeping
/// `text` to 4,000 characters and truncates at 40,000.
pub const MESSAGE_LIMIT: usize = 3_500;

/// The only T3 links the bot builds into a Slack link.
const T3_LINK_PREFIX: &str = "https://app.t3.codes/threads/";

/// Escapes Slack's control characters, so text the bot did not write cannot
/// mention anyone, link anywhere or start any `<...>` sequence.
pub fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// `<url|open in T3>` for a T3 thread link made only of plain URL
/// characters; anything else is left out.
fn t3_link(progress: &Progress) -> Option<String> {
    let link = progress.link.as_deref()?;
    let path = link.strip_prefix(T3_LINK_PREFIX)?;
    let plain = !path.is_empty()
        && path
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-._~:/%".contains(c));
    plain.then(|| format!("<{link}|open in T3>"))
}

/// The status message while a run is going (`outcome` None) and after.
pub fn render_status(
    executor: ExecutorKind,
    project: &str,
    elapsed: Duration,
    progress: &Progress,
    outcome: Option<bool>,
) -> String {
    let project = escape(project);
    let time = clock(elapsed);
    let mut text = match outcome {
        None if progress.waiting_for_input => format!(
            ":double_vertical_bar: `{executor}` in `{project}` is waiting for you: answer in T3 Code · {time}"
        ),
        None => format!(":hourglass_flowing_sand: `{executor}` is working in `{project}` · {time}"),
        Some(true) => {
            format!(":white_check_mark: `{executor}` finished in `{project}` after {time}")
        }
        Some(false) => format!(":x: `{executor}` failed in `{project}` after {time}"),
    };
    if let Some(link) = t3_link(progress) {
        text.push_str(&format!(" · {link}"));
    }
    if outcome.is_none()
        && let Some(latest) = progress
            .latest
            .as_deref()
            .map(one_line)
            .filter(|l| !l.is_empty())
    {
        text.push_str("\n> ");
        text.push_str(&escape(&latest));
    }
    text
}

/// The answer's last line: executor, duration and the T3 link.
pub fn render_footer(executor: ExecutorKind, elapsed: Duration, progress: &Progress) -> String {
    let mut footer = format!("`{executor}` · {}", clock(elapsed));
    if let Some(link) = t3_link(progress) {
        footer.push_str(&format!(" · {link}"));
    }
    footer
}

/// Splits already escaped text into pieces of at most `limit` characters,
/// at a newline, else a space, else mid-word but never inside an entity.
pub fn split_escaped(text: &str, limit: usize) -> Vec<String> {
    assert!(limit > 5);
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
            _ => {
                let end = match window.rfind('&') {
                    Some(amp) if amp > 0 && cut - amp < 5 && !window[amp..].contains(';') => amp,
                    _ => cut,
                };
                (end, end)
            }
        };
        chunks.push(rest[..end].to_string());
        rest = &rest[next..];
    }
}

/// The answer as the messages to post: escaped, split, the footer on the
/// last one.
pub fn answer_messages(answer: &str, footer: &str, limit: usize) -> Vec<String> {
    let reserve = footer.chars().count() + 2;
    assert!(reserve + 5 < limit);
    let mut chunks = split_escaped(&escape(answer), limit);
    let last = chunks.pop().unwrap_or_default();
    chunks.extend(split_escaped(&last, limit - reserve));
    chunks
        .last_mut()
        .expect("split returns at least one chunk")
        .push_str(&format!("\n\n{footer}"));
    chunks
}

/// The JSON body of `chat.postMessage` (with `thread_ts`) or `chat.update`
/// (with `ts`): names are not linked, nothing is parsed or unfurled.
pub fn message_body(channel: &str, text: &str, thread_ts: Option<&str>, ts: Option<&str>) -> Value {
    let mut body = json!({
        "channel": channel,
        "text": text,
        "link_names": false,
        "parse": "none",
        "unfurl_links": false,
        "unfurl_media": false,
    });
    if let Some(thread) = thread_ts {
        body["thread_ts"] = json!(thread);
    }
    if let Some(ts) = ts {
        body["ts"] = json!(ts);
    }
    body
}

#[cfg(test)]
#[path = "tests/render.rs"]
pub(super) mod tests;
