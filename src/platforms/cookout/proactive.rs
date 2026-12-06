//! cookout's proactive side ([`CookoutPosts`]): a channel on the board,
//! written by a configured agent. A message opens a thread and continues in
//! replies there, with no `@name` in it mentioning anyone, and the run is
//! stored as the thread's conversation. Follow-ups do not fire on cookout.

use std::sync::Arc;

use anyhow::Context as _;
use async_trait::async_trait;

use super::board::{Board, conversation_key};
use super::render::render_footer;
use super::text;
use crate::config::Destination;
use crate::conversation::{Escaped, Platform, project_name};
use crate::source::{
    Body, Message, NO_ANSWER, Part, PostContext, ProactivePlatform, Rich, RunReport, TargetRoute,
};

impl Platform {
    pub const COOKOUT: Platform = Platform::new("cookout", "cookout", false);
}

/// Posts on the cookout board through the agents' clients, shared with the
/// adapter.
pub struct CookoutPosts {
    /// Set when `[cookout]` is configured.
    board: Option<Arc<Board>>,
}

impl CookoutPosts {
    pub fn new(board: Option<Arc<Board>>) -> Self {
        Self { board }
    }
}

/// cookout's form of [`Rich`] (Markdown): every text part shown as written,
/// and no `@name` in it mentions anyone on the board.
pub fn rich(rich: &Rich) -> String {
    rich.parts()
        .iter()
        .map(|part| match part {
            Part::Text(t) => text::plain(t),
            Part::Bold(t) => format!("**{}**", text::plain(t)),
            Part::Code(t) => text::code(t),
            Part::Link(url) => text::link(url),
        })
        .collect()
}

/// A proactive message for cookout: the header, the answer (or error) with
/// no `@name` in it mentioning anyone, and on an answer the adapter's last
/// line (executor, project, time, T3 link), split below the board's limit.
/// The first part opens a thread, the rest are replies in it.
pub fn render(message: &Message) -> Vec<String> {
    let report = match &message.body {
        Body::Notice(notice) => return text::split(&rich(notice), None),
        Body::Run(report) => report,
    };
    let RunReport {
        header,
        failed_header,
        executor,
        project,
        progress,
        elapsed,
        result,
    } = report;
    match result {
        Ok(out) => {
            // The agent writes Markdown; only its mentions are taken out,
            // since it may quote text it read.
            let body = match out.reply.trim() {
                "" => NO_ANSWER.to_string(),
                reply => text::defuse_mentions(reply),
            };
            let footer = render_footer(*executor, &project_name(project), *elapsed, progress);
            text::split(&format!("{}\n{body}", rich(header)), Some(&footer))
        }
        Err(err) => text::split(
            &format!("{}\n{}", rich(failed_header), text::plain(err)),
            None,
        ),
    }
}

#[async_trait]
impl ProactivePlatform for CookoutPosts {
    const PLATFORM: Platform = Platform::COOKOUT;

    fn owns(&self, destination: &Destination) -> bool {
        matches!(destination, Destination::Cookout { .. })
    }

    async fn route(
        &self,
        cx: &PostContext<'_>,
        destination: &Destination,
    ) -> anyhow::Result<Option<TargetRoute>> {
        let Destination::Cookout { agent, .. } = destination else {
            return Ok(None);
        };
        Ok(cx
            .config
            .cookout
            .as_ref()
            .and_then(|cookout| cookout.agent(agent))
            .map(|route| Arc::new(route.clone()) as TargetRoute))
    }

    fn render(&self, message: &Message) -> Vec<String> {
        render(message)
    }

    /// The agent's key belongs to the agent it posts as.
    async fn check_identity(&self, destination: &Destination) -> anyhow::Result<()> {
        let Destination::Cookout { agent, .. } = destination else {
            return Ok(());
        };
        let board = self.board.as_ref().context("no [cookout] table")?;
        board.check_identity(agent).await
    }

    async fn post(
        &self,
        cx: &PostContext<'_>,
        destination: &Destination,
        label: &str,
        message: &Message,
        parts: Vec<Escaped<Self>>,
    ) -> anyhow::Result<()> {
        let Destination::Cookout { agent, channel } = destination else {
            anyhow::bail!("{destination} is not on cookout");
        };
        let board = self.board.as_ref().context("[cookout] is not set up")?;
        let (first, rest) = parts.split_first().context("the message has no text")?;
        // Posted once: a post that may have reached the board is never sent
        // again.
        let thread = board.post_thread(agent, channel, first.as_str()).await?;
        // Saved before the replies: a mention in the thread meanwhile
        // continues the run. A conversation already stored under the
        // adapter's key is kept.
        cx.save_conversation(
            Platform::COOKOUT,
            conversation_key(agent, thread),
            message,
            label,
        )
        .await;
        board
            .post_replies(agent, channel, thread, rest)
            .await
            .map_err(Into::into)
    }
}

#[cfg(test)]
#[path = "tests/proactive.rs"]
mod tests;
