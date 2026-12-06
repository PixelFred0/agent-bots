//! Event sources turn something from the outside world (a chat mention, a
//! clock, GitHub polling, later a webhook) into executor jobs, and report the
//! result back where it came from.
//!
//! Proactive sources (check-ins, GitHub and Sentry events, follow-ups) post to
//! a [`Target`]: a destination from the config, resolved by the chat
//! platform that owns it ([`ProactivePlatform`]). Their messages are built
//! once as a platform-neutral [`Message`], and each platform renders and
//! posts it.
//!
//! `message` builds what they post, `platform` is what a chat platform
//! implements to post on its own, `target` resolves where it goes and
//! whether an event run may use it, and `runner` runs a job and posts the
//! result.

mod message;
mod platform;
mod runner;
mod target;

use std::sync::Arc;

use anyhow::Context;
use async_trait::async_trait;

use crate::core::config::{Config, ExecutorKind};
use crate::core::conversation::ConversationLocks;
use crate::core::store::Store;
use crate::executors::{Executor, Executors};

pub use message::*;
pub use platform::*;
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

/// The chat platforms' proactive sides, store and executor lookup for
/// proactive sources (schedules, GitHub and Sentry events, follow-ups).
pub struct ProactiveRunner {
    /// One per platform, each with its own posting client; the one that
    /// owns a destination posts there.
    pub platforms: Vec<Arc<dyn ProactivePosting>>,
    /// Registrations are read here; a post on a platform without a reply
    /// footer stores its run here.
    pub store: Option<Arc<Store>>,
    /// The conversation locks shared with the chat adapters.
    pub locks: Arc<ConversationLocks>,
    pub config: Arc<Config>,
    pub executors: Arc<Executors>,
}

impl ProactiveRunner {
    pub fn new(config: Arc<Config>, executors: Arc<Executors>) -> Self {
        Self {
            platforms: Vec::new(),
            store: None,
            locks: Arc::default(),
            config,
            executors,
        }
    }

    /// Adds a platform's proactive side, in place of one already added for
    /// the same platform.
    pub fn with_platform(mut self, platform: impl ProactivePosting + 'static) -> Self {
        self.platforms
            .retain(|known| known.platform() != platform.platform());
        self.platforms.push(Arc::new(platform));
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
