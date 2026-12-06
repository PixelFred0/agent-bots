//! Proactive posting in tests: a runner with every platform's proactive
//! side (no clients unless a test adds one), and each platform's rendering
//! of a message or fired follow-up.

use std::sync::Arc;

use crate::core::config::Config;
use crate::core::followup::{Fired, Firing, FollowUpMessage};
use crate::core::proactive::{Message, ProactivePosting, ProactiveRunner};
use crate::core::store::FollowUp;
use crate::executors::Executors;
#[cfg(feature = "cookout")]
use crate::platforms::cookout::CookoutPosts;
#[cfg(feature = "discord")]
use crate::platforms::discord::DiscordPosts;
#[cfg(feature = "slack")]
use crate::platforms::slack::SlackPosts;

/// Every platform's proactive side (those this build has), none of them
/// able to post.
#[allow(clippy::vec_init_then_push)]
pub fn platforms() -> Vec<Arc<dyn ProactivePosting>> {
    #[allow(unused_mut)]
    let mut platforms: Vec<Arc<dyn ProactivePosting>> = Vec::new();
    #[cfg(feature = "discord")]
    platforms.push(Arc::new(DiscordPosts::new("unused")));
    #[cfg(feature = "slack")]
    platforms.push(Arc::new(SlackPosts::new(None)));
    #[cfg(feature = "cookout")]
    platforms.push(Arc::new(CookoutPosts::new(None)));
    platforms
}

/// A runner with Discord, Slack and cookout, none of them able to post
/// (add a platform with a client by `with_platform`).
pub fn runner(config: Arc<Config>, executors: Arc<Executors>) -> ProactiveRunner {
    let mut runner = ProactiveRunner::new(config, executors);
    runner.platforms = platforms();
    runner
}

#[cfg(feature = "discord")]
/// The message as Discord posts it.
pub fn discord(message: &Message) -> String {
    crate::platforms::discord::proactive::render(message)
}

#[cfg(feature = "slack")]
/// The message as Slack posts it.
pub fn slack(message: &Message) -> Vec<String> {
    crate::platforms::slack::proactive::render(message)
}

#[cfg(feature = "cookout")]
/// The message as cookout posts it.
pub fn cookout(message: &Message) -> Vec<String> {
    crate::platforms::cookout::proactive::render(message)
}

#[cfg(feature = "discord")]
/// Fires a Discord follow-up.
pub async fn fire_discord(firing: &Firing, row: FollowUp) -> anyhow::Result<Fired> {
    firing.fire_on(&DiscordPosts::new("unused"), row).await
}

#[cfg(feature = "slack")]
/// Fires a Slack follow-up.
pub async fn fire_slack(firing: &Firing, row: FollowUp) -> anyhow::Result<Fired> {
    firing.fire_on(&SlackPosts::new(None), row).await
}

#[cfg(feature = "discord")]
/// A fired follow-up as Discord posts it.
pub fn discord_fired(fired: &FollowUpMessage) -> Vec<String> {
    use crate::core::proactive::ProactivePlatform;
    DiscordPosts::new("unused").render_follow_up(fired)
}

#[cfg(feature = "slack")]
/// A fired follow-up as Slack posts it.
pub fn slack_fired(fired: &FollowUpMessage) -> Vec<String> {
    use crate::core::proactive::ProactivePlatform;
    SlackPosts::new(None).render_follow_up(fired)
}
