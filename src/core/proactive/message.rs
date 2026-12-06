//! What a proactive source posts: [`Rich`] text with its outside parts
//! marked, and [`Message`], built once here and rendered by each platform
//! ([`super::ProactivePlatform::render`]).

use std::path::PathBuf;
use std::time::Duration;

use crate::core::config::ExecutorKind;
use crate::core::store::Conversation;
use crate::core::untrusted;
use crate::executors::{Progress, RunOutput};

/// One piece of bot-written text. `Text`, `Bold` and `Code` may hold outside
/// text (already cut and cleaned by the caller); a link holds a URL the
/// caller checked (`untrusted::clean_link`). Each platform escapes every
/// part by its own rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Part {
    Text(String),
    Bold(String),
    Code(String),
    Link(String),
}

/// Bot-written text with its outside parts marked, so each platform can
/// render it by its own rules.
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
    /// A bare link, shown as the URL itself.
    pub fn link(mut self, url: impl Into<String>) -> Self {
        self.0.push(Part::Link(url.into()));
        self
    }
    pub fn append(mut self, other: Rich) -> Self {
        self.0.extend(other.0);
        self
    }

    /// The parts, in order, for a platform to render.
    pub fn parts(&self) -> &[Part] {
        &self.0
    }

    /// The text as Markdown with nothing escaped (`**bold**`, `` `code` ``,
    /// `<url>`): what logs and dry runs print. Discord posts this form.
    pub fn markdown(&self) -> String {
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
}

/// A message a proactive source posts, built once and rendered by the
/// platform it goes to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    pub body: Body,
    /// The run behind the message and its project. On a platform without a
    /// reply footer, posting makes it the conversation of the post's thread.
    pub run: Option<(Conversation, PathBuf)>,
}

/// What a [`Message`] says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Body {
    /// A notice without a run.
    Notice(Rich),
    /// How a proactive run (check-in or external event) ended.
    Run(RunReport),
}

/// A proactive run's answer or failure, with what a platform may show
/// beside it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunReport {
    /// The first line of an answer.
    pub header: Rich,
    /// The first line of a failure.
    pub failed_header: Rich,
    pub executor: ExecutorKind,
    pub project: PathBuf,
    pub progress: Progress,
    pub elapsed: Duration,
    /// The agent's answer, or the run's error as text.
    pub result: Result<RunOutput, String>,
}

/// What a platform shows for an answer that is empty.
pub const NO_ANSWER: &str = "(the agent gave no answer)";

impl Message {
    /// A notice without a run.
    pub fn notice(text: &Rich) -> Self {
        Self {
            body: Body::Notice(text.clone()),
            run: None,
        }
    }

    /// The message as one Markdown text with every bot marker in outside
    /// text broken ([`untrusted::defuse_bot_markers`]) and without a run
    /// footer: what the log shows. Discord posts it with its footer.
    pub fn text(&self) -> String {
        let report = match &self.body {
            Body::Notice(text) => return text.markdown(),
            Body::Run(report) => report,
        };
        let link = report
            .progress
            .link
            .as_deref()
            .map(|link| format!(" · [open in T3](<{link}>)"))
            .unwrap_or_default();
        match &report.result {
            Ok(out) => {
                // The answer can repeat text the agent read; only a footer
                // the platform adds may name the run.
                let reply = match out.reply.trim() {
                    "" => NO_ANSWER.to_string(),
                    reply => untrusted::defuse_bot_markers(reply),
                };
                format!("{}{link}\n{reply}", report.header.markdown())
            }
            Err(err) => format!(
                "{}{link}\n{}",
                report.failed_header.markdown(),
                untrusted::defuse_bot_markers(err)
            ),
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
