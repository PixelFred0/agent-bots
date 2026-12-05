//! Event sources turn something from the outside world (a chat mention, a
//! clock, GitHub polling, later a webhook) into executor jobs, and report the
//! result back where it came from.
//!
//! Proactive sources (check-ins, GitHub and Sentry events, follow-ups) post to
//! a [`Target`]: a Discord channel from the config, a Discord channel that
//! registered itself, a Slack channel from the config, or a channel on the
//! cookout board, written by a configured agent. Their messages are built
//! once as [`Message`], rendered for each platform.
//!
//! `message` builds what they post, `target` resolves where it goes and
//! whether an event run may use it, and `runner` runs a job and posts the
//! result.

mod message;
mod runner;
mod target;

use std::sync::Arc;

use anyhow::Context;
use async_trait::async_trait;

use crate::config::{Config, ExecutorKind};
use crate::conversation::ConversationLocks;
use crate::cookout::board::Board;
use crate::discord::Http;
use crate::executor::{Executor, Executors};
use crate::slack::SlackApi;
use crate::store::Store;

pub use message::*;
pub use runner::*;
pub use target::*;

#[async_trait]
pub trait Source: Send {
    /// Short name for logs.
    fn name(&self) -> &'static str;

    /// Receives events until the source stops or fails. Each accepted event is
    /// handed to an executor and its outcome reported back to the origin.
    async fn run(self: Box<Self>) -> anyhow::Result<()>;
}

/// The agent answers with exactly this when nothing needs the owner; the bot
/// then posts nothing.
pub const SILENCE_SENTINEL: &str = "NOTHING_TO_REPORT";

/// Whether the agent's answer is the silence sentinel. Only an answer that is
/// nothing but the sentinel counts (code quotes, bold and a full stop around it
/// are forgiven); when in doubt the answer is posted.
pub fn is_silent(reply: &str) -> bool {
    reply
        .trim_matches(|c: char| c.is_whitespace() || "`*.\"'".contains(c))
        .eq(SILENCE_SENTINEL)
}

/// Shared posting clients, store and executor lookup for proactive sources
/// (schedules, GitHub and Sentry events, follow-ups).
pub struct ProactiveRunner {
    pub http: Http,
    /// Slack's Web API (paced); set when `[slack]` is configured.
    pub slack: Option<Arc<dyn SlackApi>>,
    /// The cookout agents' clients, shared with the adapter; set when
    /// `[cookout]` is configured.
    pub cookout: Option<Arc<Board>>,
    /// Registrations are read here; a Slack post stores its run here.
    pub store: Option<Arc<Store>>,
    /// The conversation locks shared with the chat adapters.
    pub locks: Arc<ConversationLocks>,
    pub config: Arc<Config>,
    pub executors: Arc<Executors>,
}

impl ProactiveRunner {
    pub fn new(token: &str, config: Arc<Config>, executors: Arc<Executors>) -> Self {
        Self {
            // Posting needs only the REST APIs, so proactive sources have
            // their own client and do not depend on a gateway or socket.
            http: Http::new(token),
            slack: None,
            cookout: None,
            store: None,
            locks: Arc::default(),
            config,
            executors,
        }
    }

    pub fn with_slack(mut self, api: Option<Arc<dyn SlackApi>>) -> Self {
        self.slack = api;
        self
    }

    pub fn with_cookout(mut self, board: Option<Arc<Board>>) -> Self {
        self.cookout = board;
        self
    }

    pub fn with_locks(mut self, locks: Arc<ConversationLocks>) -> Self {
        self.locks = locks;
        self
    }

    pub fn with_store(mut self, store: Arc<Store>) -> Self {
        self.store = Some(store);
        self
    }

    pub fn executor(&self, kind: ExecutorKind) -> anyhow::Result<&Arc<dyn Executor>> {
        self.executors
            .get(&kind)
            .with_context(|| format!("no `{kind}` executor is available"))
    }
}
