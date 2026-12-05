//! Firing one follow-up ([`Firing`]): under the conversation's lock, with its
//! row read again, and the messages it posts.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use tokio::sync::watch;

use super::{
    Action, Clock, DAY_SECS, Origin, PLATFORM, after_answer_on, blocking, footer_with, plan_on,
};
use crate::config::{ChannelRoute, Config, ExecutorKind};
use crate::conversation::{ConversationLocks, Platform, Route, project_name};
use crate::core::text::split_with_footer;
use crate::core::untrusted;
use crate::discord::{self, MESSAGE_LIMIT};
use crate::executor::{Executors, Progress};
use crate::register;
use crate::slack;
use crate::source::{Place, TargetRoute, is_silent};
use crate::store::{Conversation, FollowUp, Store, valid_reference};

/// What a follow-up on cookout says: they are not supported there yet.
const COOKOUT_NOT_SUPPORTED: &str = "Follow-ups are not supported for cookout yet.";

/// Where a follow-up's messages go, derived from its conversation key alone.
/// A Discord key is the channel or thread id (and must equal the row's
/// `channel_id`). A Slack key is `CHANNEL` for a channel conversation or
/// `CHANNEL:THREAD_TS` for a thread (`slack::Mention::conversation_id`); its
/// row stores 0 for both channel ids, which Slack's string ids do not fit.
pub fn place_of(platform: Platform, follow_up: &FollowUp) -> Option<Place> {
    let key = follow_up.conversation_id.as_str();
    match platform {
        Platform::Discord => {
            let channel: u64 = key.parse().ok()?;
            (channel == follow_up.channel_id).then_some(Place::Discord(channel))
        }
        Platform::Slack => {
            if follow_up.channel_id != 0 || follow_up.route_channel_id != 0 {
                return None;
            }
            let (channel, thread_ts) = match key.split_once(':') {
                Some((channel, thread)) => (channel, Some(thread)),
                None => (key, None),
            };
            let valid = crate::config::valid_slack_id(channel, "CG")
                && thread_ts.is_none_or(slack::valid_ts);
            valid.then(|| Place::Slack {
                channel: channel.to_string(),
                thread_ts: thread_ts.map(str::to_string),
            })
        }
        // Follow-ups are not supported for cookout yet.
        Platform::Cookout => None,
    }
}

/// The message for a fired follow-up that has something to say: a header, the
/// neutralized answer and the run footer, so a reply continues the run.
pub fn fired_message(
    project: &str,
    executor: ExecutorKind,
    progress: &Progress,
    elapsed: Duration,
    reference: Option<&str>,
    body: &str,
    part: Option<&str>,
) -> Vec<String> {
    let link = progress
        .link
        .as_deref()
        .map(|link| format!(" · [open in T3](<{link}>)"))
        .unwrap_or_default();
    let body = match body.trim() {
        "" => "(the agent gave no answer)".to_string(),
        body => untrusted::defuse_bot_markers(body),
    };
    let footer = footer_with(
        discord::render_footer(executor, elapsed, progress, reference),
        part,
    );
    split_with_footer(
        &format!("⏰ Follow-up in `{project}`{link}\n{body}"),
        &footer,
        MESSAGE_LIMIT,
    )
}

/// The one short message for a follow-up run that failed.
pub fn failed_message(project: &str, progress: &Progress, error: &str) -> String {
    let link = progress
        .link
        .as_deref()
        .map(|link| format!(" · [open in T3](<{link}>)"))
        .unwrap_or_default();
    let flat = error.split_whitespace().collect::<Vec<_>>().join(" ");
    let short: String = flat.chars().take(300).collect();
    format!(
        "⚠️ Follow-up in `{project}` failed{link}\n{}",
        untrusted::defuse_bot_markers(&short)
    )
}

/// [`fired_message`] for Slack: the escaped header and answer split below
/// Slack's limit, and Slack's small last line with the follow-up part. No run
/// reference is shown; the run is the conversation's current run.
pub fn fired_message_slack(
    project: &str,
    executor: ExecutorKind,
    progress: &Progress,
    elapsed: Duration,
    body: &str,
    part: Option<&str>,
) -> Vec<String> {
    let header = format!("⏰ Follow-up in `{}`", slack::escape(project));
    let body = match body.trim() {
        "" => "(the agent gave no answer)",
        body => body,
    };
    let footer = slack::render_footer(executor, elapsed, progress);
    let footer = match part {
        Some(part) => format!("{footer} · {}", slack::escape(part)),
        None => footer,
    };
    let limit = slack::MESSAGE_LIMIT - header.chars().count() - 1;
    let mut messages = slack::answer_messages(body, &footer, limit);
    messages[0] = format!("{header}\n{}", messages[0]);
    messages
}

/// [`failed_message`] for Slack.
pub fn failed_message_slack(project: &str, error: &str) -> String {
    let flat = error.split_whitespace().collect::<Vec<_>>().join(" ");
    let short: String = flat.chars().take(300).collect();
    format!(
        "⚠️ Follow-up in `{}` failed\n{}",
        slack::escape(project),
        slack::escape(&short)
    )
}

/// How firing one follow-up ended.
#[derive(Debug, PartialEq, Eq)]
pub enum Fired {
    /// Not due after all (quiet hours began while it waited for the lock).
    NotDue,
    /// Replaced or cleared while it waited; the reason goes to the log.
    Skipped(&'static str),
    /// Deleted without running.
    Dropped(String),
    /// The agent had nothing to report.
    Silent,
    /// Post these messages, in order.
    Post(Vec<String>),
    /// The run failed; post this one message.
    Failed(String),
}

/// Everything firing a follow-up needs.
pub struct Firing {
    pub config: Arc<Config>,
    pub store: Arc<Store>,
    pub locks: Arc<ConversationLocks>,
    pub executors: Arc<Executors>,
    pub clock: Clock,
}

impl Firing {
    /// The route of a channel as it is now: from the config, or a registration
    /// that still passes every check (`register::load_routes`).
    async fn current_route(&self, channel_id: u64) -> anyhow::Result<Option<ChannelRoute>> {
        if let Some(route) = self.config.discord.route(channel_id) {
            return Ok(Some(route.clone()));
        }
        let store = self.store.clone();
        let config = self.config.clone();
        blocking(move || {
            let stored = store.registrations(PLATFORM)?;
            Ok(register::load_routes(&config.discord, &stored)
                .into_iter()
                .find(|route| route.channel_id == channel_id))
        })
        .await
    }

    /// The route the conversation runs under now.
    async fn route_for(
        &self,
        follow_up: &FollowUp,
        place: &Place,
    ) -> anyhow::Result<Option<TargetRoute>> {
        Ok(match place {
            Place::Discord(_) => self
                .current_route(follow_up.route_channel_id)
                .await?
                .map(TargetRoute::Discord),
            Place::Slack { channel, .. } => self
                .config
                .slack
                .as_ref()
                .and_then(|slack| slack.route(channel))
                .cloned()
                .map(TargetRoute::Slack),
        })
    }

    /// Fires one Discord follow-up; see [`Firing::fire_on`].
    #[cfg(test)]
    pub async fn fire_one(&self, chosen: FollowUp) -> anyhow::Result<Fired> {
        self.fire_on(Platform::Discord, chosen).await
    }

    /// Fires one follow-up: takes the conversation's lock (so it never runs
    /// beside a user's run there), reads its row again, decides, and runs it.
    /// Posting is the caller's job; the messages are rendered for `platform`.
    pub async fn fire_on(&self, platform: Platform, chosen: FollowUp) -> anyhow::Result<Fired> {
        let name = platform.store_name();
        let conversation = chosen.conversation_id.clone();
        if platform == Platform::Discord {
            conversation
                .parse::<u64>()
                .context("conversation id is not a channel id")?;
        }
        let lock = self.locks.for_conversation(platform, &conversation);
        let _guard = lock.lock().await;
        // `@bot new` that the store could not write: the run it dropped must
        // not come back through its follow-up.
        if self.locks.is_forgotten(platform, &conversation) {
            let store = self.store.clone();
            let id = conversation.clone();
            if let Err(err) = blocking(move || store.clear_follow_up(name, &id)).await {
                eprintln!(
                    "follow-ups: could not clear the follow-up of reset conversation {conversation}: {err:#}"
                );
            }
            return Ok(Fired::Dropped("the conversation was reset".into()));
        }

        let store = self.store.clone();
        let id = conversation.clone();
        let current = blocking(move || store.follow_up(name, &id)).await?;
        if current.as_ref() != Some(&chosen) {
            return Ok(Fired::Skipped("replaced or cleared while waiting"));
        }
        let clear = || async {
            let store = self.store.clone();
            let id = conversation.clone();
            blocking(move || store.clear_follow_up(name, &id)).await
        };
        // The follow-up must belong to the conversation as it is now: the same
        // run, executor and project, posting in the conversation itself.
        let store = self.store.clone();
        let (id, project) = (conversation.clone(), chosen.project.clone());
        let stored = blocking(move || store.conversation(name, &id, &project)).await;
        let place = place_of(platform, &chosen);
        let matches = matches!(&stored, Ok(Some(run)) if *run == chosen.run);
        let Some(place) = place.filter(|_| matches) else {
            clear().await?;
            return Ok(Fired::Dropped(
                "it no longer matches the conversation's run or channel".into(),
            ));
        };
        let now = (self.clock.now)();
        let route = self.route_for(&chosen, &place).await?;
        let store = self.store.clone();
        let id = conversation.clone();
        let fired = blocking(move || store.fired_since(name, &id, now - DAY_SECS)).await?;
        let action = plan_on(
            &self.config,
            &chosen,
            route.as_ref().map(|route| route as &dyn Route),
            fired,
            now,
            &self.clock,
        );
        let job = match action {
            Action::Wait => return Ok(Fired::NotDue),
            Action::Drop(why) => {
                clear().await?;
                return Ok(Fired::Dropped(why));
            }
            Action::Fire(job) => job,
        };
        let kind = chosen.run.executor;
        let Some(executor) = self.executors.get(&kind).cloned() else {
            clear().await?;
            return Ok(Fired::Dropped(format!("no `{kind}` executor is available")));
        };
        let store = self.store.clone();
        let id = conversation.clone();
        blocking(move || store.mark_fired(name, &id, now)).await?;

        let project = project_name(&chosen.project);
        let (progress_tx, progress_rx) = watch::channel(Progress::default());
        let started = Instant::now();
        let result = executor.run(&job, &progress_tx).await;
        let progress = progress_rx.borrow().clone();
        let out = match result {
            Ok(out) => out,
            Err(err) => {
                let error = format!("{err:#}");
                return Ok(Fired::Failed(match platform {
                    Platform::Discord => failed_message(&project, &progress, &error),
                    Platform::Slack => failed_message_slack(&project, &error),
                    Platform::Cookout => COOKOUT_NOT_SUPPORTED.to_string(),
                }));
            }
        };
        let reference = out
            .reference
            .clone()
            .filter(|r| valid_reference(r))
            .unwrap_or_else(|| chosen.run.reference.clone());
        let run = Conversation {
            executor: kind,
            reference: reference.clone(),
        };
        let origin = Origin {
            conversation_id: conversation.clone(),
            channel_id: chosen.channel_id,
            route_channel_id: chosen.route_channel_id,
            executor: kind,
            reference: Some(reference.clone()),
            project: chosen.project.clone(),
        };
        let store = self.store.clone();
        let settings = self.config.follow_ups.clone();
        let answer = out.reply.clone();
        let later = (self.clock.now)();
        let handled = blocking(move || {
            // Remember the run first: storing another run drops the follow-up.
            if let Err(err) =
                store.set_conversation(name, &origin.conversation_id, &run, &origin.project)
            {
                eprintln!("follow-up: could not save the conversation: {err:#}");
            }
            Ok(after_answer_on(
                platform, &settings, &store, &origin, &answer, later,
            ))
        })
        .await?;
        if is_silent(&handled.body) {
            return Ok(Fired::Silent);
        }
        Ok(Fired::Post(match platform {
            Platform::Discord => fired_message(
                &project,
                kind,
                &progress,
                started.elapsed(),
                Some(&reference),
                &handled.body,
                handled.part.as_deref(),
            ),
            Platform::Slack => fired_message_slack(
                &project,
                kind,
                &progress,
                started.elapsed(),
                &handled.body,
                handled.part.as_deref(),
            ),
            Platform::Cookout => vec![COOKOUT_NOT_SUPPORTED.to_string()],
        }))
    }
}
