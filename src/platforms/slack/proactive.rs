//! Slack's proactive side ([`SlackPosts`]): channels from
//! `[[slack.channels]]`, every outside part escaped, a split message
//! continuing in the first part's thread, and the run stored as that
//! thread's conversation (Slack has no reply footer).

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;

use super::render::{
    MESSAGE_LIMIT, answer_messages, escape, message_body, render_footer, split_escaped,
};
use super::{SlackApi, valid_ts};
use crate::core::config::{Config, Destination, ExecutorKind};
use crate::core::conversation::{Escaped, Platform};
use crate::core::followup::FollowUpMessage;
use crate::core::proactive::{
    Body, Message, NO_ANSWER, Part, PostContext, ProactivePlatform, Rich, RunReport, TargetRoute,
};
use crate::core::store::FollowUp;
use crate::executors::Progress;

impl Platform {
    pub const SLACK: Platform = Platform::new("slack", "Slack", true);
}

/// Posts on Slack over the Web API (paced), so posts go out while the
/// socket is down.
pub struct SlackPosts {
    /// Set when `[slack]` is configured.
    api: Option<Arc<dyn SlackApi>>,
}

impl SlackPosts {
    pub fn new(api: Option<Arc<dyn SlackApi>>) -> Self {
        Self { api }
    }

    fn api(&self) -> anyhow::Result<&Arc<dyn SlackApi>> {
        self.api.as_ref().context("[slack] is not set up")
    }
}

/// Slack's form of [`Rich`]: every text part escaped, links as `<url>` with
/// the characters Slack reads inside a link made harmless.
pub fn rich(text: &Rich) -> String {
    text.parts()
        .iter()
        .map(|part| match part {
            Part::Text(text) => escape(text),
            Part::Bold(text) => format!("*{}*", escape(text)),
            Part::Code(text) => format!("`{}`", escape(text)),
            Part::Link(url) => format!("<{}>", slack_url(url)),
        })
        .collect()
}

/// A URL inside Slack's `<...>`: `&` escaped, and `|`, `<`, `>` (which would
/// end the link or start a label) percent-encoded.
fn slack_url(url: &str) -> String {
    url.replace('&', "&amp;")
        .replace('|', "%7C")
        .replace('<', "%3C")
        .replace('>', "%3E")
}

/// A proactive message for Slack: the escaped header, the escaped answer
/// (or error) split below Slack's limit, and on an answer Slack's small last
/// line (executor, time, T3 link). No run reference is shown: the run is
/// stored as the thread's conversation instead.
pub fn render(message: &Message) -> Vec<String> {
    let report = match &message.body {
        Body::Notice(text) => return split_escaped(&rich(text), MESSAGE_LIMIT),
        Body::Run(report) => report,
    };
    let RunReport {
        header,
        failed_header,
        executor,
        progress,
        elapsed,
        result,
        ..
    } = report;
    let (header, mut messages) = match result {
        Ok(out) => {
            let header = rich(header);
            let body = match out.reply.trim() {
                "" => NO_ANSWER,
                reply => reply,
            };
            let footer = render_footer(*executor, *elapsed, progress);
            let limit = MESSAGE_LIMIT - header.chars().count() - 1;
            (header, answer_messages(body, &footer, limit))
        }
        Err(err) => {
            let header = rich(failed_header);
            let limit = MESSAGE_LIMIT - header.chars().count() - 1;
            (header, split_escaped(&escape(err), limit))
        }
    };
    messages[0] = format!("{header}\n{}", messages[0]);
    messages
}

/// A fired follow-up for Slack: the escaped header and answer split below
/// Slack's limit, and Slack's small last line with the follow-up part. No
/// run reference is shown; the run is the conversation's current run.
pub fn fired_message(
    project: &str,
    executor: ExecutorKind,
    progress: &Progress,
    elapsed: Duration,
    body: &str,
    part: Option<&str>,
) -> Vec<String> {
    let header = format!("⏰ Follow-up in `{}`", escape(project));
    let body = match body.trim() {
        "" => NO_ANSWER,
        body => body,
    };
    let footer = render_footer(executor, elapsed, progress);
    let footer = match part {
        Some(part) => format!("{footer} · {}", escape(part)),
        None => footer,
    };
    let limit = MESSAGE_LIMIT - header.chars().count() - 1;
    let mut messages = answer_messages(body, &footer, limit);
    messages[0] = format!("{header}\n{}", messages[0]);
    messages
}

/// The one short message for a follow-up run that failed.
pub fn failed_message(project: &str, error: &str) -> String {
    let flat = error.split_whitespace().collect::<Vec<_>>().join(" ");
    let short: String = flat.chars().take(300).collect();
    format!(
        "⚠️ Follow-up in `{}` failed\n{}",
        escape(project),
        escape(&short)
    )
}

/// Where a follow-up's messages go, from its conversation key alone:
/// `CHANNEL` for a channel conversation or `CHANNEL:THREAD_TS` for a thread
/// (`Mention::conversation_id`). Its row stores 0 for both channel ids,
/// which Slack's string ids do not fit.
fn follow_up_place(follow_up: &FollowUp) -> Option<(&str, Option<&str>)> {
    if follow_up.channel_id != 0 || follow_up.route_channel_id != 0 {
        return None;
    }
    let key = follow_up.conversation_id.as_str();
    let (channel, thread_ts) = match key.split_once(':') {
        Some((channel, thread)) => (channel, Some(thread)),
        None => (key, None),
    };
    let valid =
        crate::core::config::valid_slack_id(channel, "CG") && thread_ts.is_none_or(valid_ts);
    valid.then_some((channel, thread_ts))
}

impl ProactivePlatform for SlackPosts {
    const PLATFORM: Platform = Platform::SLACK;

    fn owns(&self, destination: &Destination) -> bool {
        matches!(destination, Destination::Slack(_))
    }

    async fn route(
        &self,
        cx: &PostContext<'_>,
        destination: &Destination,
    ) -> anyhow::Result<Option<TargetRoute>> {
        let Destination::Slack(id) = destination else {
            return Ok(None);
        };
        Ok(cx
            .config
            .slack
            .as_ref()
            .and_then(|slack| slack.route(id))
            .map(|route| Arc::new(route.clone()) as TargetRoute))
    }

    fn render(&self, message: &Message) -> Vec<String> {
        render(message)
    }

    /// Every part is tried (a lost middle part beats a lost end), and the
    /// run becomes the conversation of the thread under the first part, so
    /// the owner's next mention there continues it.
    async fn post(
        &self,
        cx: &PostContext<'_>,
        destination: &Destination,
        label: &str,
        message: &Message,
        parts: Vec<Escaped<Self>>,
    ) -> anyhow::Result<()> {
        let Destination::Slack(channel) = destination else {
            anyhow::bail!("{destination} is not on Slack");
        };
        let api = self.api()?;
        // The first post's timestamp names the thread under the message (a
        // split message continues in the first part's thread); every part
        // goes to the channel itself.
        let mut first_ts = None;
        let mut failed = None;
        for part in &parts {
            match api
                .post(message_body(channel, part.as_str(), None, None))
                .await
            {
                Ok(ts) if first_ts.is_none() => {
                    // Saved before the other parts are posted: a reply in
                    // the thread meanwhile continues the run. The channel's
                    // own conversation is left alone.
                    if valid_ts(&ts) {
                        cx.save_conversation(
                            Platform::SLACK,
                            format!("{channel}:{ts}"),
                            message,
                            label,
                        )
                        .await;
                    }
                    first_ts = Some(ts);
                }
                Ok(_) => {}
                Err(err) => failed = Some(err),
            }
        }
        failed.map_or(Ok(()), Err)
    }

    fn fires_follow_ups(&self, config: &Config) -> bool {
        config.slack.is_some()
    }

    fn follow_up_place(&self, follow_up: &FollowUp) -> bool {
        follow_up_place(follow_up).is_some()
    }

    async fn follow_up_route(
        &self,
        cx: &PostContext<'_>,
        follow_up: &FollowUp,
    ) -> anyhow::Result<Option<TargetRoute>> {
        let Some((channel, _)) = follow_up_place(follow_up) else {
            return Ok(None);
        };
        Ok(cx
            .config
            .slack
            .as_ref()
            .and_then(|slack| slack.route(channel))
            .map(|route| Arc::new(route.clone()) as TargetRoute))
    }

    fn render_follow_up(&self, fired: &FollowUpMessage) -> Vec<String> {
        match &fired.outcome {
            Ok(handled) => fired_message(
                &fired.project,
                fired.executor,
                &fired.progress,
                fired.elapsed,
                &handled.body,
                handled.part.as_deref(),
            ),
            Err(error) => vec![failed_message(&fired.project, error)],
        }
    }

    async fn post_follow_up(&self, follow_up: &FollowUp, label: &str, parts: Vec<Escaped<Self>>) {
        let Some((channel, thread_ts)) = follow_up_place(follow_up) else {
            return;
        };
        for part in &parts {
            let result = match &self.api {
                Some(api) => api
                    .post(message_body(channel, part.as_str(), thread_ts, None))
                    .await
                    .map(drop),
                None => Err(anyhow::anyhow!("[slack] is not set up")),
            };
            if let Err(err) = result {
                eprintln!("{label}: could not post: {err:#}");
            }
        }
    }
}

#[cfg(test)]
#[path = "tests/proactive.rs"]
mod tests;
