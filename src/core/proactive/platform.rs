//! What a chat platform implements to post on its own
//! ([`ProactivePlatform`]), and the object-safe face core keeps of it
//! ([`ProactivePosting`]) in [`super::ProactiveRunner`]'s registry.

use std::future::Future;
use std::sync::Arc;

use async_trait::async_trait;

use super::{Message, TargetRoute};
use crate::core::config::{Config, Destination};
use crate::core::conversation::{ConversationLocks, Escaped, Platform};
use crate::core::followup::FollowUpMessage;
use crate::core::store::{FollowUp, Store};

/// What a platform's proactive side may use: the config, the store (when
/// one is open, registrations and conversations are read and written
/// there) and the conversation locks shared with the chat adapters.
#[derive(Clone, Copy)]
pub struct PostContext<'a> {
    pub config: &'a Config,
    pub store: Option<&'a Arc<Store>>,
    pub locks: &'a Arc<ConversationLocks>,
}

impl PostContext<'_> {
    /// The store, when it is open.
    pub fn open_store(&self) -> Option<Arc<Store>> {
        self.store.filter(|store| store.is_open()).cloned()
    }

    /// Makes `message`'s run the conversation stored under `key` on
    /// `platform`, unless one is stored there already (a user's run that
    /// started there first). Taken under the conversation's lock; a failure
    /// is logged.
    pub async fn save_conversation(
        &self,
        platform: Platform,
        key: String,
        message: &Message,
        label: &str,
    ) {
        let (Some((run, project)), Some(store)) = (message.run.clone(), self.open_store()) else {
            return;
        };
        let lock = self.locks.for_conversation(platform, &key);
        let _guard = lock.lock().await;
        let saved = tokio::task::spawn_blocking(move || {
            store.insert_conversation_if_absent(platform.store_name(), &key, &run, &project)
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(|r| r);
        if let Err(err) = saved {
            eprintln!("{label}: could not save the thread's conversation: {err:#}");
        }
    }
}

/// One chat platform's proactive side (Discord, Slack, cookout): which
/// destinations are its own, the route each runs under, how a [`Message`]
/// looks there and how it is posted. It posts only [`Escaped`] text, made
/// from its own [`Self::render`] or [`Self::render_follow_up`]. Follow-ups
/// are off unless a platform implements the follow-up methods.
pub trait ProactivePlatform: Send + Sync + Sized + 'static {
    const PLATFORM: Platform;

    /// Whether `destination` is one of this platform's.
    fn owns(&self, destination: &Destination) -> bool;

    /// The route of this platform's `destination` as things stand: `None`
    /// when it is neither configured nor (where the platform has them)
    /// registered.
    fn route(
        &self,
        cx: &PostContext<'_>,
        destination: &Destination,
    ) -> impl Future<Output = anyhow::Result<Option<TargetRoute>>> + Send;

    /// The message as this platform's posts, in order, every part of it
    /// escaped as the platform needs.
    fn render(&self, message: &Message) -> Vec<String>;

    /// Posts the parts [`Self::render`] wrote for `message` to
    /// `destination`.
    fn post(
        &self,
        cx: &PostContext<'_>,
        destination: &Destination,
        label: &str,
        message: &Message,
        parts: Vec<Escaped<Self>>,
    ) -> impl Future<Output = anyhow::Result<()>> + Send;

    /// The run a reply to `text`, posted here, continues; `None` on a
    /// platform that reads no run from posted text. Tests use it to check
    /// that no outside text can name a run.
    #[cfg(test)]
    fn run_in(&self, _text: &str) -> Option<Option<(crate::core::config::ExecutorKind, String)>> {
        None
    }

    /// Checks, before a one-shot run (`--run-schedule`) that has no adapter
    /// running, that the bot may post to `destination` as whom it would.
    fn check_identity(
        &self,
        _destination: &Destination,
    ) -> impl Future<Output = anyhow::Result<()>> + Send {
        async { Ok(()) }
    }

    /// Whether this platform's stored follow-ups fire with this config.
    fn fires_follow_ups(&self, _config: &Config) -> bool {
        false
    }

    /// Refuses a follow-up whose conversation key cannot be this platform's
    /// at all, before its conversation is locked.
    fn check_follow_up_key(&self, _key: &str) -> anyhow::Result<()> {
        Ok(())
    }

    /// Whether the follow-up's row names a place this platform can post in
    /// (its conversation key and channel ids agree).
    fn follow_up_place(&self, _follow_up: &FollowUp) -> bool {
        false
    }

    /// The route the follow-up's conversation runs under now.
    fn follow_up_route(
        &self,
        _cx: &PostContext<'_>,
        _follow_up: &FollowUp,
    ) -> impl Future<Output = anyhow::Result<Option<TargetRoute>>> + Send {
        async { Ok(None) }
    }

    /// A fired follow-up as this platform's posts, in order.
    fn render_follow_up(&self, _fired: &FollowUpMessage) -> Vec<String> {
        Vec::new()
    }

    /// Posts the parts [`Self::render_follow_up`] wrote in the follow-up's
    /// conversation; each failure is logged and the rest are still tried.
    fn post_follow_up(
        &self,
        _follow_up: &FollowUp,
        _label: &str,
        _parts: Vec<Escaped<Self>>,
    ) -> impl Future<Output = ()> + Send {
        async {}
    }
}

/// [`ProactivePlatform`] as core holds it, for every platform. Posting
/// renders first: a platform is handed only its own escaped text.
#[async_trait]
pub trait ProactivePosting: Send + Sync {
    fn platform(&self) -> Platform;
    fn owns(&self, destination: &Destination) -> bool;
    async fn route(
        &self,
        cx: &PostContext<'_>,
        destination: &Destination,
    ) -> anyhow::Result<Option<TargetRoute>>;
    /// Renders `message` ([`ProactivePlatform::render`]) and posts it.
    async fn post_message(
        &self,
        cx: &PostContext<'_>,
        destination: &Destination,
        label: &str,
        message: &Message,
    ) -> anyhow::Result<()>;
    async fn check_identity(&self, destination: &Destination) -> anyhow::Result<()>;
    #[cfg(test)]
    fn render(&self, message: &Message) -> Vec<String>;
    #[cfg(test)]
    fn run_in(&self, text: &str) -> Option<Option<(crate::core::config::ExecutorKind, String)>>;
    fn fires_follow_ups(&self, config: &Config) -> bool;
    fn check_follow_up_key(&self, key: &str) -> anyhow::Result<()>;
    fn follow_up_place(&self, follow_up: &FollowUp) -> bool;
    async fn follow_up_route(
        &self,
        cx: &PostContext<'_>,
        follow_up: &FollowUp,
    ) -> anyhow::Result<Option<TargetRoute>>;
    /// Renders a fired follow-up ([`ProactivePlatform::render_follow_up`])
    /// and posts it.
    async fn post_fired(&self, follow_up: &FollowUp, label: &str, fired: &FollowUpMessage);
}

#[async_trait]
impl<P: ProactivePlatform> ProactivePosting for P {
    fn platform(&self) -> Platform {
        P::PLATFORM
    }
    fn owns(&self, destination: &Destination) -> bool {
        ProactivePlatform::owns(self, destination)
    }
    async fn route(
        &self,
        cx: &PostContext<'_>,
        destination: &Destination,
    ) -> anyhow::Result<Option<TargetRoute>> {
        ProactivePlatform::route(self, cx, destination).await
    }
    async fn post_message(
        &self,
        cx: &PostContext<'_>,
        destination: &Destination,
        label: &str,
        message: &Message,
    ) -> anyhow::Result<()> {
        let parts = Escaped::proactive(self, message);
        ProactivePlatform::post(self, cx, destination, label, message, parts).await
    }
    async fn check_identity(&self, destination: &Destination) -> anyhow::Result<()> {
        ProactivePlatform::check_identity(self, destination).await
    }
    #[cfg(test)]
    fn render(&self, message: &Message) -> Vec<String> {
        ProactivePlatform::render(self, message)
    }
    #[cfg(test)]
    fn run_in(&self, text: &str) -> Option<Option<(crate::core::config::ExecutorKind, String)>> {
        ProactivePlatform::run_in(self, text)
    }
    fn fires_follow_ups(&self, config: &Config) -> bool {
        ProactivePlatform::fires_follow_ups(self, config)
    }
    fn check_follow_up_key(&self, key: &str) -> anyhow::Result<()> {
        ProactivePlatform::check_follow_up_key(self, key)
    }
    fn follow_up_place(&self, follow_up: &FollowUp) -> bool {
        ProactivePlatform::follow_up_place(self, follow_up)
    }
    async fn follow_up_route(
        &self,
        cx: &PostContext<'_>,
        follow_up: &FollowUp,
    ) -> anyhow::Result<Option<TargetRoute>> {
        ProactivePlatform::follow_up_route(self, cx, follow_up).await
    }
    async fn post_fired(&self, follow_up: &FollowUp, label: &str, fired: &FollowUpMessage) {
        let parts = Escaped::follow_up(self, fired);
        ProactivePlatform::post_follow_up(self, follow_up, label, parts).await
    }
}
