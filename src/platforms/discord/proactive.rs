//! Discord's proactive side ([`DiscordPosts`]): channels from
//! `[[discord.channels]]` or registered ones, messages in Discord's
//! Markdown with the run footer a reply continues
//! ([`super::continuation_in`]), and follow-ups in the conversation's
//! channel or thread.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use async_trait::async_trait;

use super::api::{Http, MESSAGE_LIMIT, post, post_texts};
use super::register;
use super::render::render_footer;
use crate::config::{ChannelRoute, Config, Destination, ExecutorKind};
use crate::conversation::{Escaped, Platform};
use crate::core::text::split_with_footer;
use crate::core::untrusted;
use crate::executor::Progress;
use crate::followup::{FollowUpMessage, footer_with};
use crate::source::{Body, Message, PostContext, ProactivePlatform, RunReport, TargetRoute};
use crate::store::{FollowUp, Registration};

impl Platform {
    pub const DISCORD: Platform = Platform::new("discord", "Discord", true);
}

/// Posts on Discord over REST only, so posts go out while the gateway is
/// down.
pub struct DiscordPosts {
    http: Http,
}

impl DiscordPosts {
    /// Without `[discord]` no destination is a Discord channel (the config
    /// load refuses one), so an empty token is never sent.
    pub fn new(token: &str) -> Self {
        Self {
            http: Http::new(token),
        }
    }
}

/// A channel's route now: from the config (which wins over a registration
/// for the same id), else a registration that still passes every check
/// (`register::load_routes`).
pub fn route_of(
    config: &Config,
    channel_id: u64,
    registrations: &[Registration],
) -> Option<ChannelRoute> {
    match config.discord.route(channel_id) {
        Some(route) => Some(route.clone()),
        None => {
            config.discord.auto_register.as_ref()?;
            register::load_routes(&config.discord, registrations)
                .into_iter()
                .find(|route| route.channel_id == channel_id)
        }
    }
}

/// A proactive message for Discord: the header, the neutralized answer (or
/// error) and, on an answer with a run, the continuation footer so a
/// Discord reply resumes the same run. One message; [`post`] splits it.
pub fn render(message: &Message) -> String {
    let footer = match &message.body {
        Body::Run(RunReport {
            executor,
            result: Ok(out),
            ..
        }) => out
            .reference
            .as_deref()
            .map(|reference| format!("\n\n-# {executor} `{reference}`"))
            .unwrap_or_default(),
        _ => String::new(),
    };
    format!("{}{footer}", message.text())
}

/// The message for a fired follow-up that has something to say: a header,
/// the neutralized answer and the run footer, so a reply continues the run.
pub fn fired_message(
    project: &str,
    executor: ExecutorKind,
    progress: &Progress,
    elapsed: Duration,
    reference: Option<&str>,
    body: &str,
    part: Option<&str>,
) -> Vec<String> {
    let link = t3_link(progress);
    let body = match body.trim() {
        "" => "(the agent gave no answer)".to_string(),
        body => untrusted::defuse_bot_markers(body),
    };
    let footer = footer_with(render_footer(executor, elapsed, progress, reference), part);
    split_with_footer(
        &format!("⏰ Follow-up in `{project}`{link}\n{body}"),
        &footer,
        MESSAGE_LIMIT,
    )
}

/// The one short message for a follow-up run that failed.
pub fn failed_message(project: &str, progress: &Progress, error: &str) -> String {
    let link = t3_link(progress);
    let flat = error.split_whitespace().collect::<Vec<_>>().join(" ");
    let short: String = flat.chars().take(300).collect();
    format!(
        "⚠️ Follow-up in `{project}` failed{link}\n{}",
        untrusted::defuse_bot_markers(&short)
    )
}

fn t3_link(progress: &Progress) -> String {
    progress
        .link
        .as_deref()
        .map(|link| format!(" · [open in T3](<{link}>)"))
        .unwrap_or_default()
}

/// The channel or thread a follow-up posts in: its conversation key, which
/// must equal the row's `channel_id`.
fn follow_up_channel(follow_up: &FollowUp) -> Option<u64> {
    let channel: u64 = follow_up.conversation_id.parse().ok()?;
    (channel == follow_up.channel_id).then_some(channel)
}

#[async_trait]
impl ProactivePlatform for DiscordPosts {
    const PLATFORM: Platform = Platform::DISCORD;

    fn owns(&self, destination: &Destination) -> bool {
        matches!(destination, Destination::Discord(_))
    }

    async fn route(
        &self,
        cx: &PostContext<'_>,
        destination: &Destination,
    ) -> anyhow::Result<Option<TargetRoute>> {
        let &Destination::Discord(id) = destination else {
            return Ok(None);
        };
        let config = cx.config;
        if let Some(route) = route_of(config, id, &[]) {
            return Ok(Some(Arc::new(route)));
        }
        // Without an open store there are no registrations (logged once).
        let Some(store) = cx
            .open_store()
            .filter(|_| config.discord.auto_register.is_some())
        else {
            return Ok(None);
        };
        let registrations: Vec<Registration> = tokio::task::spawn_blocking(move || {
            store.registrations(Platform::DISCORD.store_name())
        })
        .await??;
        Ok(route_of(config, id, &registrations).map(|route| Arc::new(route) as TargetRoute))
    }

    fn render(&self, message: &Message) -> Vec<String> {
        vec![render(message)]
    }

    #[cfg(test)]
    fn run_in(&self, text: &str) -> Option<Option<(ExecutorKind, String)>> {
        Some(super::continuation_in(text))
    }

    async fn post(
        &self,
        _cx: &PostContext<'_>,
        destination: &Destination,
        label: &str,
        _message: &Message,
        parts: Vec<Escaped<Self>>,
    ) -> anyhow::Result<()> {
        let &Destination::Discord(id) = destination else {
            anyhow::bail!("{destination} is not on Discord");
        };
        for part in &parts {
            post(&self.http, id, label, part).await?;
        }
        Ok(())
    }

    fn fires_follow_ups(&self, _config: &Config) -> bool {
        true
    }

    fn check_follow_up_key(&self, key: &str) -> anyhow::Result<()> {
        key.parse::<u64>()
            .map(drop)
            .context("conversation id is not a channel id")
    }

    fn follow_up_place(&self, follow_up: &FollowUp) -> bool {
        follow_up_channel(follow_up).is_some()
    }

    /// The route of the follow-up's channel as it is now: from the config,
    /// or a registration that still passes every check.
    async fn follow_up_route(
        &self,
        cx: &PostContext<'_>,
        follow_up: &FollowUp,
    ) -> anyhow::Result<Option<TargetRoute>> {
        let channel_id = follow_up.route_channel_id;
        if let Some(route) = cx.config.discord.route(channel_id) {
            return Ok(Some(Arc::new(route.clone())));
        }
        let Some(store) = cx.store.cloned() else {
            return Ok(None);
        };
        let stored: Vec<Registration> = tokio::task::spawn_blocking(move || {
            store.registrations(Platform::DISCORD.store_name())
        })
        .await??;
        Ok(register::load_routes(&cx.config.discord, &stored)
            .into_iter()
            .find(|route| route.channel_id == channel_id)
            .map(|route| Arc::new(route) as TargetRoute))
    }

    fn render_follow_up(&self, fired: &FollowUpMessage) -> Vec<String> {
        match &fired.outcome {
            Ok(handled) => fired_message(
                &fired.project,
                fired.executor,
                &fired.progress,
                fired.elapsed,
                fired.reference.as_deref(),
                &handled.body,
                handled.part.as_deref(),
            ),
            Err(error) => vec![failed_message(&fired.project, &fired.progress, error)],
        }
    }

    async fn post_follow_up(&self, follow_up: &FollowUp, label: &str, parts: Vec<Escaped<Self>>) {
        let Some(channel) = follow_up_channel(follow_up) else {
            return;
        };
        // A message posted into a forum opens a post; the rest follow there.
        for err in post_texts(&self.http, channel, label, &parts).await {
            eprintln!("{label}: could not post: {err:#}");
        }
    }
}

#[cfg(test)]
#[path = "tests/proactive.rs"]
mod tests;
