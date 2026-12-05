//! What a proactive source posts: [`Rich`] text with its outside parts
//! marked, and [`Message`], the same post rendered for each platform.

use std::path::{Path, PathBuf};

use crate::config::ExecutorKind;
use crate::conversation::project_name;
use crate::cookout::text as cookout_text;
use crate::core::untrusted;
use crate::executor::{Progress, RunOutput};
use crate::slack;
use crate::store::Conversation;

/// One piece of bot-written text. `Text`, `Bold` and `Code` may hold outside
/// text (already cut and cleaned for Discord by the caller); a link holds a
/// URL the caller checked (`untrusted::clean_link`).
#[derive(Debug, Clone, PartialEq, Eq)]
enum Part {
    Text(String),
    Bold(String),
    Code(String),
    Link(String),
}

/// Bot-written text with its outside parts marked, so each platform can
/// render it by its own rules: Discord as before, Slack escaped.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Rich(Vec<Part>);

impl Rich {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn text(mut self, text: impl Into<String>) -> Self {
        self.0.push(Part::Text(text.into()));
        self
    }
    pub fn bold(mut self, text: impl Into<String>) -> Self {
        self.0.push(Part::Bold(text.into()));
        self
    }
    pub fn code(mut self, text: impl Into<String>) -> Self {
        self.0.push(Part::Code(text.into()));
        self
    }
    /// A bare link: `<url>` on both platforms (no embed on Discord).
    pub fn link(mut self, url: impl Into<String>) -> Self {
        self.0.push(Part::Link(url.into()));
        self
    }
    pub fn append(mut self, other: Rich) -> Self {
        self.0.extend(other.0);
        self
    }

    pub fn discord(&self) -> String {
        self.0
            .iter()
            .map(|part| match part {
                Part::Text(text) => text.clone(),
                Part::Bold(text) => format!("**{text}**"),
                Part::Code(text) => format!("`{text}`"),
                Part::Link(url) => format!("<{url}>"),
            })
            .collect()
    }

    /// Slack's form: every text part escaped, links as `<url>` with the
    /// characters Slack reads inside a link made harmless.
    pub fn slack(&self) -> String {
        self.0
            .iter()
            .map(|part| match part {
                Part::Text(text) => slack::escape(text),
                Part::Bold(text) => format!("*{}*", slack::escape(text)),
                Part::Code(text) => format!("`{}`", slack::escape(text)),
                Part::Link(url) => format!("<{}>", slack_url(url)),
            })
            .collect()
    }

    /// cookout's form (Markdown): every text part shown as written, and no
    /// `@name` in it mentions anyone on the board.
    pub fn cookout(&self) -> String {
        self.0
            .iter()
            .map(|part| match part {
                Part::Text(text) => cookout_text::plain(text),
                Part::Bold(text) => format!("**{}**", cookout_text::plain(text)),
                Part::Code(text) => cookout_text::code(text),
                Part::Link(url) => cookout_text::link(url),
            })
            .collect()
    }
}

/// A URL inside Slack's `<...>`: `&` escaped, and `|`, `<`, `>` (which would
/// end the link or start a label) percent-encoded.
fn slack_url(url: &str) -> String {
    url.replace('&', "&amp;")
        .replace('|', "%7C")
        .replace('<', "%3C")
        .replace('>', "%3E")
}

/// A message a proactive source posts, rendered for each platform.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    /// One Discord message (`discord::post` splits it if needed).
    pub discord: String,
    /// The Slack messages, in order, each below Slack's limit.
    pub slack: Vec<String>,
    /// The cookout messages, in order, each below the board's limit: the
    /// first opens a thread, the rest are replies in it.
    pub cookout: Vec<String>,
    /// The run behind the message and its project. On Slack, posting makes it
    /// the channel's current conversation (Slack has no reply footer).
    pub run: Option<(Conversation, PathBuf)>,
}

impl Message {
    /// A notice without a run.
    pub fn notice(text: &Rich) -> Self {
        Self {
            discord: text.discord(),
            slack: slack::split_escaped(&text.slack(), slack::MESSAGE_LIMIT),
            cookout: cookout_text::split(&text.cookout(), None),
            run: None,
        }
    }
}

/// How one proactive run (scheduled check-in or external event) ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// Nothing needs the owner: post nothing.
    Silent,
    /// The message to post.
    Report(Message),
    /// The run failed; the message says how.
    Failed(Message),
}

/// Formats a proactive message (check-in or external event) for Discord with
/// its header, neutralized answer (or error) and continuation footer so a
/// Discord reply resumes the same run (`discord::continuation_in`).
pub fn format_proactive_message(
    header: &str,
    failed_header: &str,
    executor: ExecutorKind,
    link: Option<&str>,
    result: &anyhow::Result<RunOutput>,
) -> String {
    let link = link
        .map(|link| format!(" · [open in T3](<{link}>)"))
        .unwrap_or_default();
    match result {
        Ok(out) => {
            // The answer can repeat text the agent read; only the footer
            // added below may name the run.
            let reply = match out.reply.trim() {
                "" => "(the agent gave no answer)".to_string(),
                reply => untrusted::defuse_bot_markers(reply),
            };
            let footer = out
                .reference
                .as_deref()
                .map(|reference| format!("\n\n-# {executor} `{reference}`"))
                .unwrap_or_default();
            format!("{header}{link}\n{reply}{footer}")
        }
        Err(err) => format!(
            "{failed_header}{link}\n{}",
            untrusted::defuse_bot_markers(&err.to_string())
        ),
    }
}

/// The same message for Slack: the escaped header, the escaped answer (or
/// error) split below Slack's limit, and on an answer Slack's small last line
/// (executor, time, T3 link). No run reference is shown: the run is stored as
/// the channel's conversation instead.
pub fn format_proactive_slack(
    header: &Rich,
    failed_header: &Rich,
    executor: ExecutorKind,
    progress: &Progress,
    elapsed: std::time::Duration,
    result: &anyhow::Result<RunOutput>,
) -> Vec<String> {
    let (header, mut messages) = match result {
        Ok(out) => {
            let header = header.slack();
            let body = match out.reply.trim() {
                "" => "(the agent gave no answer)",
                reply => reply,
            };
            let footer = slack::render_footer(executor, elapsed, progress);
            let limit = slack::MESSAGE_LIMIT - header.chars().count() - 1;
            (header, slack::answer_messages(body, &footer, limit))
        }
        Err(err) => {
            let header = failed_header.slack();
            let limit = slack::MESSAGE_LIMIT - header.chars().count() - 1;
            let body = slack::escape(&err.to_string());
            (header, slack::split_escaped(&body, limit))
        }
    };
    messages[0] = format!("{header}\n{}", messages[0]);
    messages
}

/// The same message for cookout: the header, the answer (or error) with no
/// `@name` in it mentioning anyone, and on an answer the adapter's last line
/// (executor, project, time, T3 link), split below the board's limit. As on
/// Slack, the run is stored as the thread's conversation, not shown.
pub fn format_proactive_cookout(
    header: &Rich,
    failed_header: &Rich,
    executor: ExecutorKind,
    project: &Path,
    progress: &Progress,
    elapsed: std::time::Duration,
    result: &anyhow::Result<RunOutput>,
) -> Vec<String> {
    match result {
        Ok(out) => {
            // The agent writes Markdown; only its mentions are taken out,
            // since it may quote text it read.
            let body = match out.reply.trim() {
                "" => "(the agent gave no answer)".to_string(),
                reply => cookout_text::defuse_mentions(reply),
            };
            let footer =
                crate::cookout::render_footer(executor, &project_name(project), elapsed, progress);
            cookout_text::split(&format!("{}\n{body}", header.cookout()), Some(&footer))
        }
        Err(err) => cookout_text::split(
            &format!(
                "{}\n{}",
                failed_header.cookout(),
                cookout_text::plain(&err.to_string())
            ),
            None,
        ),
    }
}

#[cfg(test)]
#[path = "tests/message.rs"]
mod tests;
