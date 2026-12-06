//! The gateway event handler: a message from an allowed user in a routed
//! channel becomes a turn, a run and a reply.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tokio::sync::watch;
use tokio::time::MissedTickBehavior;

use super::api::{
    Http, KIND_RETRY_EVERY, KindState, MESSAGE_LIMIT, edit, is_thread, remove_note, reply,
    retry_kinds, send_one,
};
use super::connection::Event;
use super::model::{ChannelType, GuildChannel, Message, Ready};
use super::register::{self, Facts, Outcome, Unregister};
use super::render::{render_footer, render_status};
use super::routing::{
    Routes, Sent, effective_registrations, is_ordinary, not_typed_here, replied_run, route_for,
    routed_task, strip_mention,
};
use crate::config::{ChannelKind, ChannelRoute, Config, ConversationMode};
use crate::conversation::project_name;
use crate::conversation::{
    self, Batches, Decision, Incoming, Platform, StatusNotes, Turn, TurnItem, TurnNotes,
    TurnPolicy, is_reset_for,
};
use crate::core::text::split_with_footer;
use crate::core::untrusted::defuse_bot_markers;
use crate::executor::{Executors, Job, Progress};
use crate::followup;
use crate::store::{Conversation, Store, valid_reference};

/// How often the status message may be edited while a run is going. Discord
/// allows about five edits per five seconds per channel.
const STATUS_EDIT_EVERY: Duration = Duration::from_secs(3);

/// Added to a registration notice when the channel takes plain messages but
/// the bot started without the Message Content intent (decided at startup).
pub const AFTER_RESTART_NOTE: &str = "Messages without a mention work here after the next restart of agent-bots; until then, mention me.";

/// The registration notice, with [`AFTER_RESTART_NOTE`] when it applies.
pub fn registration_notice(say: String, require_mention: bool, intent_on: bool) -> String {
    if require_mention || intent_on {
        say
    } else {
        format!("{say} {AFTER_RESTART_NOTE}")
    }
}

pub(super) struct Handler {
    /// Discord's REST API, for replies, status edits and lookups.
    pub(super) http: Arc<Http>,
    pub(super) config: Arc<Config>,
    pub(super) executors: Arc<Executors>,
    pub(super) store: Arc<Store>,
    pub(super) bot_id: OnceLock<u64>,
    /// The batches waiting under mention-free routes, and the conversation
    /// locks they wait for.
    pub(super) batches: Batches<TurnItem<Message>, Message>,
    pub(super) parents: Mutex<HashMap<u64, Option<u64>>>,
    /// Channels that registered themselves, loaded from the store at startup
    /// or, when it could not be opened then, once it opens.
    pub(super) registered: Mutex<Option<HashMap<u64, ChannelRoute>>>,
    /// Configured channels that are forums (unset `require_mention`), and
    /// those whose kind is not known yet.
    pub(super) kinds: Arc<KindState>,
    /// The lookup of unknown kinds starts once, on the first `ready`.
    pub(super) retrying: std::sync::Once,
    /// Whether any route may take messages without a mention (the Message
    /// Content intent was requested). Without, plain messages are dropped
    /// before any lookup.
    pub(super) mention_free: bool,
}

impl Handler {
    /// The registered channels; loads them first when the store has opened
    /// since. Empty while the store is not open.
    async fn registered(&self) -> HashMap<u64, ChannelRoute> {
        if let Some(loaded) = self.registered.lock().unwrap().as_ref() {
            return loaded.clone();
        }
        if !self.store.is_open() {
            return HashMap::new();
        }
        let (store, config) = (self.store.clone(), self.config.clone());
        let loaded = tokio::task::spawn_blocking(move || {
            let stored = store.registrations_with_mention(Platform::Discord.store_name())?;
            anyhow::Ok(effective_registrations(
                &config.discord,
                register::load_routes_with_mention(&config.discord, &stored),
            ))
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(|loaded| loaded);
        match loaded {
            Ok(loaded) => self
                .registered
                .lock()
                .unwrap()
                .get_or_insert(loaded)
                .clone(),
            Err(err) => {
                eprintln!("discord: could not load registered channels: {err:#}");
                HashMap::new()
            }
        }
    }

    /// The route for a message (a configured or registered channel, or the
    /// parent of a thread), and for a guild text channel or the forum of a
    /// post without a route what auto-registration needs.
    async fn lookup(&self, msg: &Message) -> Lookup {
        let channel = msg.channel_id;
        let registered = self.registered().await;
        let is_routed =
            |id: u64| self.config.discord.route(id).is_some() || registered.contains_key(&id);
        let routed = is_routed(channel);
        let cached = self.parents.lock().unwrap().get(&channel).copied();
        // A channel without a route, for auto-register.
        let mut unrouted = None;
        let parent = if routed {
            None
        } else if let Some(parent) = cached {
            parent
        } else {
            // One HTTP lookup; no gateway cache is kept.
            let Ok(found) = self.http.get_channel(channel).await else {
                return Lookup::default();
            };
            let found = found.guild();
            let is_thread = found.as_ref().is_some_and(|c| is_thread(c.kind));
            if is_thread {
                let parent = found.as_ref().and_then(|c| c.parent_id);
                self.parents.lock().unwrap().insert(channel, parent);
                parent
            } else {
                // Not cached: a channel's name or category can change.
                unrouted = found
                    .filter(|c| c.kind == ChannelType::Text)
                    .map(|c| Unrouted::of(&c));
                None
            }
        };
        // A post in a forum without a route: the forum may register itself.
        // Not cached: a channel's name or category can change.
        if let Some(forum) = parent.filter(|&id| !is_routed(id))
            && let Ok(found) = self.http.get_channel(forum).await
        {
            unrouted = found
                .guild()
                .filter(|c| c.kind == ChannelType::Forum)
                .map(|c| Unrouted::of(&c));
        }
        Lookup {
            registered,
            parent,
            unrouted,
        }
    }

    /// Changes the loaded registrations (none to change before they load).
    fn update_registered(&self, change: impl FnOnce(&mut HashMap<u64, ChannelRoute>)) {
        if let Some(registered) = self.registered.lock().unwrap().as_mut() {
            change(registered);
        }
    }

    /// Forgets the channel's run: `Ok(true)` when one was stored. When the
    /// store fails, the run is ignored for this process's lifetime.
    async fn clear(&self, channel: u64) -> anyhow::Result<bool> {
        if !self.store.is_open() {
            // Nothing to delete now; the run stored before stays ignored if
            // the store opens later.
            self.batches
                .locks()
                .forget(Platform::Discord, &channel.to_string());
            return Ok(false);
        }
        let store = self.store.clone();
        let result = tokio::task::spawn_blocking(move || {
            store.clear_conversation(Platform::Discord.store_name(), &channel.to_string())
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(|cleared| cleared);
        match &result {
            Ok(_) => self
                .batches
                .locks()
                .saved(Platform::Discord, &channel.to_string()),
            Err(err) => {
                eprintln!("discord: could not reset conversation {channel}: {err:#}");
                self.batches
                    .locks()
                    .forget(Platform::Discord, &channel.to_string());
            }
        }
        result
    }

    /// Saves the channel's run; returns whether it was saved. A failure is
    /// logged and does not stop the run (the answer says it was not saved).
    async fn remember(&self, channel: u64, run: Conversation, project: std::path::PathBuf) -> bool {
        if !self.store.is_open() {
            // The answer already says conversation memory is unavailable.
            return true;
        }
        let store = self.store.clone();
        let result = tokio::task::spawn_blocking(move || {
            store.set_conversation(
                Platform::Discord.store_name(),
                &channel.to_string(),
                &run,
                &project,
            )
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(|saved| saved);
        match result {
            Ok(()) => {
                self.batches
                    .locks()
                    .saved(Platform::Discord, &channel.to_string());
                true
            }
            Err(err) => {
                eprintln!("discord: could not save conversation {channel}: {err:#}");
                false
            }
        }
    }

    /// A channel without a route: maybe register it, maybe ask. Returns the
    /// route when the message should run as the first one of the channel.
    async fn unrouted(&self, msg: &Message, facts: Facts) -> Option<ChannelRoute> {
        if !self.store.is_open() {
            // Auto-registration is off until the store opens (logged once).
            return None;
        }
        // Loaded before a registration adds to them.
        self.registered().await;
        let store = self.store.clone();
        let config = self.config.clone();
        let outcome = tokio::task::spawn_blocking(move || {
            register::handle_unrouted(&facts, &config.discord, &store)
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(|outcome| outcome);
        match outcome {
            Ok(Outcome::Ignore) => None,
            Ok(Outcome::Say(text)) => {
                reply(&self.http, msg, &text).await;
                None
            }
            Ok(Outcome::Registered { route, say }) => {
                eprintln!(
                    "discord: registered channel {} for {}",
                    route.channel_id,
                    route.project.display()
                );
                let say =
                    registration_notice(say, route.resolved_needs_mention(), self.mention_free);
                self.update_registered(|registered| {
                    registered.insert(route.channel_id, route);
                });
                reply(&self.http, msg, &say).await;
                None
            }
            Ok(Outcome::Start { route, say }) => {
                eprintln!(
                    "discord: registered channel {} for {}",
                    route.channel_id,
                    route.project.display()
                );
                let say =
                    registration_notice(say, route.resolved_needs_mention(), self.mention_free);
                let added = route.clone();
                self.update_registered(|registered| {
                    registered.insert(added.channel_id, added);
                });
                reply(&self.http, msg, &say).await;
                Some(route)
            }
            Err(err) => {
                eprintln!(
                    "discord: auto-register failed in {}: {err:#}",
                    msg.channel_id
                );
                reply(
                    &self.http,
                    msg,
                    "Could not register this channel; see the bot's log.",
                )
                .await;
                None
            }
        }
    }

    async fn unregister(&self, msg: &Message, route_channel: u64) {
        let text = match register::unregister(&self.config.discord, route_channel) {
            Unregister::InConfig => {
                "This channel is set in the config file; remove its `[[discord.channels]]` block there.".to_string()
            }
            Unregister::Remove(id) => {
                let store = self.store.clone();
                match tokio::task::spawn_blocking(move || store.unregister_channel("discord", id))
                    .await
                    .map_err(anyhow::Error::from)
                    .and_then(|removed| removed)
                {
                    Ok(_) => {
                        self.update_registered(|registered| {
                            registered.remove(&id);
                        });
                        eprintln!("discord: unregistered channel {id}");
                        "Unregistered this channel. Mention me again to register it anew.".into()
                    }
                    Err(err) => format!("Could not unregister: {err}"),
                }
            }
        };
        reply(&self.http, msg, &text).await;
    }
}

/// The shared job builder, as a Discord conversation uses it.
pub(crate) fn job_for(
    config: &Config,
    route: &ChannelRoute,
    task: &str,
    continuation: Option<Conversation>,
) -> Job {
    conversation::job_for(config, route, task, continuation, Platform::Discord)
}

impl Handler {
    /// Handles one gateway event on its own task, so a long run never
    /// holds up the next message. The bot's id is set
    /// before that, so no message is read before it is known.
    pub(super) fn dispatch(self: Arc<Self>, event: Event) {
        match event {
            Event::Ready(ready) => {
                let _ = self.bot_id.set(ready.user.id);
                tokio::spawn(async move { self.ready(ready).await });
            }
            Event::Message(msg) => {
                tokio::spawn(async move { self.message(msg).await });
            }
        }
    }

    async fn ready(&self, ready: Ready) {
        self.retrying.call_once(|| {
            let (http, kinds, mention_free) =
                (self.http.clone(), self.kinds.clone(), self.mention_free);
            tokio::spawn(async move {
                retry_kinds(http.as_ref(), &kinds, mention_free, KIND_RETRY_EVERY).await;
            });
        });
        eprintln!(
            "discord: connected as {} ({}), watching {} configured and {} registered channel(s)",
            ready.user.username,
            ready.user.id,
            self.config.discord.channels.len(),
            self.registered().await.len()
        );
    }

    async fn message(&self, msg: Message) {
        let Some(bot_id) = self.bot_id.get().copied() else {
            return;
        };
        // Before anything else: text that a person did not type here.
        if not_typed_here(&msg) {
            return;
        }
        let mentions_bot = msg.mentions.iter().any(|user| user.id == bot_id);
        let incoming = Incoming::new(
            self.config
                .discord
                .allowed_user_ids
                .contains(&msg.author.id),
            msg.author.bot,
            is_ordinary(msg.kind),
            mentions_bot,
            &strip_mention(&msg.content, bot_id),
        );
        // Dropped here without a trace: the text is never logged or kept.
        if conversation::intake(incoming, Some(false)).is_err() {
            return;
        }
        if !mentions_bot && !self.mention_free {
            return;
        }
        // The route is looked up before the lock: a plain message counts
        // only under a mention-free route, and nothing (not even "not
        // queued") is posted in a channel without one.
        let found = self.lookup(&msg).await;
        let forums = self.kinds.forums();
        let routes = Routes {
            config: &self.config.discord,
            registered: &found.registered,
            forums: &forums,
        };
        let sent = Sent::of(&msg, mentions_bot, found.parent);
        if !mentions_bot
            && routed_task(
                &routes,
                incoming,
                sent.author_id,
                sent.channel_id,
                sent.parent_id,
            )
            .is_err()
        {
            return;
        }
        let early_route = route_for(&routes, sent);
        let channel = msg.channel_id;
        let task = strip_mention(&msg.content, bot_id);
        let Some(Turn {
            guard: _guard,
            msg,
            task,
            mentions_bot,
            single,
        }) = self
            .take_turn(msg, task, mentions_bot, early_route.as_ref())
            .await
        else {
            return;
        };
        // Looked up again on purpose: while this message waited, the run
        // ahead of it held the lock and may have registered or unregistered
        // the channel, and in a batch `msg` is the batch's last message. A
        // thread's parent channel is cached from the first lookup.
        let Lookup {
            registered,
            parent,
            unrouted,
        } = self.lookup(&msg).await;
        let forums = self.kinds.forums();
        let routes = Routes {
            config: &self.config.discord,
            registered: &registered,
            forums: &forums,
        };
        let routed = route_for(&routes, Sent::of(&msg, mentions_bot, parent));
        let route = match routed {
            Some(route) => {
                if conversation::is_unregister_for(&task, mentions_bot) {
                    self.unregister(&msg, route.channel_id).await;
                    return;
                }
                route
            }
            None => {
                let Some(unrouted) = unrouted else {
                    return;
                };
                let facts = Facts {
                    channel_id: unrouted.channel_id,
                    channel_name: Some(unrouted.name),
                    guild_id: Some(unrouted.guild_id),
                    category_id: unrouted.category_id,
                    forum: unrouted.kind == ChannelKind::Forum,
                    allowlisted: true,
                    author_is_bot: msg.author.bot,
                    mentions_bot,
                    text: task.clone(),
                };
                let Some(route) = self.unrouted(&msg, facts).await else {
                    return;
                };
                route
            }
        };
        let route = &route;
        if self.config.discord.route(route.channel_id).is_none() {
            // A registered folder is checked again before every run.
            let config = self.config.clone();
            let project = route.project.clone();
            let inside = tokio::task::spawn_blocking(move || {
                register::project_still_inside(&config.discord, &project)
            })
            .await
            .unwrap_or(false);
            if !inside {
                reply(
                    &self.http,
                    &msg,
                    &format!("Not started: {}.", register::GONE),
                )
                .await;
                return;
            }
        }
        let follow_up = match msg.referenced_message.as_deref().filter(|_| single) {
            Some(parent) if parent.author.id == bot_id && !is_reset_for(&task, mentions_bot) => {
                let content = if parent.content.is_empty() {
                    // The gateway may leave the quoted message's content out.
                    self.http
                        .get_message(msg.channel_id, parent.id)
                        .await
                        .map(|m| m.content)
                        .unwrap_or_default()
                } else {
                    parent.content.clone()
                };
                match replied_run(&content, route.conversation) {
                    Ok(Some(run)) => {
                        let (store, project) = (self.store.clone(), route.project.clone());
                        let checked = tokio::task::spawn_blocking(move || {
                            conversation::check_reply(&store, Platform::Discord, run, &project)
                        })
                        .await
                        .map_err(anyhow::Error::from)
                        .and_then(|checked| checked);
                        match checked {
                            Ok(Ok(run)) => Some(run),
                            Ok(Err(reason)) => {
                                reply(&self.http, &msg, reason).await;
                                return;
                            }
                            Err(err) => {
                                eprintln!("discord: could not check a replied-to run: {err:#}");
                                reply(&self.http, &msg, "Cannot check that run; see the bot's log. Send @bot new <task> to start fresh.").await;
                                return;
                            }
                        }
                    }
                    Ok(None) => None,
                    Err(reason) => {
                        reply(&self.http, &msg, reason).await;
                        return;
                    }
                }
            }
            _ => None,
        };

        // Reset must work even when the stored row is invalid.
        let reset = is_reset_for(&task, mentions_bot);
        let memory_off = !self.store.is_open();
        let store = self.store.clone();
        let stored = if reset
            || memory_off
            || follow_up.is_some()
            || route.conversation == ConversationMode::Fresh
            || self
                .batches
                .locks()
                .is_forgotten(Platform::Discord, &channel.to_string())
        {
            Ok(None)
        } else {
            let project = route.project.clone();
            tokio::task::spawn_blocking(move || {
                store.conversation(
                    Platform::Discord.store_name(),
                    &channel.to_string(),
                    &project,
                )
            })
            .await
            .unwrap()
        };
        let stored = match stored {
            Ok(stored) => stored,
            Err(err) => {
                reply(
                    &self.http,
                    &msg,
                    &format!("Cannot read conversation: {err}. Send @bot new <task>."),
                )
                .await;
                return;
            }
        };
        let decision = conversation::decide_message(
            route,
            &task,
            mentions_bot,
            follow_up.as_ref(),
            stored.as_ref(),
        );
        let (task, follow_up, clear) = match decision {
            Decision::Run {
                task,
                continuation,
                reset,
            } => (task, continuation, reset),
            Decision::Reset => {
                let text = match self.clear(channel).await {
                    Ok(_) => "Conversation forgotten. Mention me with a task to start a new run.",
                    Err(_) => conversation::FORGOTTEN_NOT_SAVED,
                };
                reply(&self.http, &msg, text).await;
                return;
            }
            Decision::Refuse(reason) => {
                reply(&self.http, &msg, reason).await;
                return;
            }
        };
        let mut notes = StatusNotes {
            memory_off,
            ..StatusNotes::default()
        };
        if clear {
            match self.clear(channel).await {
                Ok(existed) => notes.new_conversation = existed,
                Err(_) => {
                    notes.new_conversation = true;
                    notes.not_saved = true;
                }
            }
        }
        let kind = route.executor;

        let Some(executor) = self.executors.get(&kind).cloned() else {
            reply(
                &self.http,
                &msg,
                &format!("No `{}` executor is available.", kind),
            )
            .await;
            return;
        };

        // The reference the store holds for this channel; a write is needed
        // only when a run changes it (a reply that names another run does).
        let mut saved = stored
            .filter(|stored| follow_up.as_ref() == Some(stored))
            .map(|stored| stored.reference);
        let job = job_for(&self.config, route, &task, follow_up);
        if let Some(reference) = job.continue_from.clone()
            && saved.as_deref() != Some(reference.as_str())
        {
            let run = Conversation {
                executor: kind,
                reference: reference.clone(),
            };
            if self.remember(channel, run, route.project.clone()).await {
                saved = Some(reference);
            } else {
                notes.not_saved = true;
            }
        }
        let project_name = project_name(&job.project);

        eprintln!(
            "discord: user {} in channel {}: running {} in {}{}",
            msg.author.id,
            msg.channel_id,
            kind,
            job.project.display(),
            job.continue_from
                .as_deref()
                .map(|r| format!(" (follow-up to {r})"))
                .unwrap_or_default()
        );
        let started = Instant::now();
        let started_unix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or_default();
        let status_line = |progress: &Progress, outcome: Option<bool>| {
            render_status(
                kind,
                &project_name,
                started_unix,
                started.elapsed(),
                progress,
                outcome,
            )
        };

        let mut shown = status_line(&Progress::default(), None);
        let status = send_one(&self.http, &msg, &shown).await;
        let (progress_tx, mut progress_rx) = watch::channel(Progress::default());
        let _typing = self.http.start_typing(msg.channel_id);

        let run = executor.run(&job, &progress_tx);
        tokio::pin!(run);
        let mut tick = tokio::time::interval(STATUS_EDIT_EVERY);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let result = loop {
            tokio::select! {
                result = &mut run => break result,
                Ok(()) = progress_rx.changed() => {
                    // Saved as soon as the executor knows it, so a restart
                    // during the run does not lose the conversation.
                    let reference = progress_rx.borrow().reference.clone();
                    if let Some(reference) = reference.filter(|r| valid_reference(r))
                        && saved.as_deref() != Some(reference.as_str())
                    {
                        let run = Conversation { executor: kind, reference: reference.clone() };
                        if self.remember(channel, run, route.project.clone()).await {
                            saved = Some(reference);
                        } else {
                            notes.not_saved = true;
                        }
                    }
                }
                _ = tick.tick() => {
                    let text = status_line(&progress_rx.borrow(), None);
                    if text != shown {
                        edit(&self.http, status.as_ref(), &text).await;
                        shown = text;
                    }
                }
            }
        };
        let progress = progress_rx.borrow().clone();
        let elapsed = started.elapsed();
        if let Some(sent) = status.as_ref()
            && let Err(err) = self.http.delete_message(sent.channel_id, sent.id).await
        {
            eprintln!("discord: could not delete status: {err}");
            edit(
                &self.http,
                Some(sent),
                &status_line(&progress, Some(result.is_ok())),
            )
            .await;
        }

        let succeeded = result.is_ok();
        let (answer, reference) = match result {
            Ok(out) => {
                if let Some(reference) = out.reference.as_ref().filter(|r| valid_reference(r))
                    && saved.as_deref() != Some(reference.as_str())
                {
                    let run = Conversation {
                        executor: kind,
                        reference: reference.clone(),
                    };
                    if !self.remember(channel, run, route.project.clone()).await {
                        notes.not_saved = true;
                    }
                }
                (
                    if out.reply.trim().is_empty() {
                        "(the agent gave no answer)".into()
                    } else {
                        out.reply
                    },
                    out.reference.filter(|r| valid_reference(r)),
                )
            }
            Err(err) => {
                eprintln!("discord: run failed: {err:#}");
                (
                    format!(
                        "The run failed: {err}{}",
                        if job.continue_from.is_some() {
                            ". Send @bot new <task> to start a fresh run."
                        } else {
                            ""
                        }
                    ),
                    None,
                )
            }
        };
        let reference = reference.or_else(|| job.continue_from.clone());
        // A run a user's message started or continued may schedule a follow-up.
        let (answer, part) = if succeeded {
            let origin = followup::Origin {
                conversation_id: channel.to_string(),
                channel_id: channel,
                route_channel_id: route.channel_id,
                executor: kind,
                reference: reference.clone(),
                project: route.project.clone(),
            };
            let (settings, store, text) = (
                self.config.follow_ups.clone(),
                self.store.clone(),
                answer.clone(),
            );
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or_default();
            match tokio::task::spawn_blocking(move || {
                followup::after_answer(&settings, &store, &origin, &text, now)
            })
            .await
            {
                Ok(handled) if handled.body.trim().is_empty() => {
                    ("(the agent gave no answer)".to_string(), handled.part)
                }
                Ok(handled) => (handled.body, handled.part),
                Err(_) => (answer, None),
            }
        } else {
            (answer, None)
        };
        let answer = defuse_bot_markers(&answer);
        let footer = followup::footer_with(
            render_footer(kind, elapsed, &progress, reference.as_deref()) + &notes.suffix(),
            part.as_deref(),
        );
        // New replies notify; the last chunk owns the trusted continuation footer.
        for chunk in split_with_footer(&answer, &footer, MESSAGE_LIMIT) {
            send_one(&self.http, &msg, &chunk).await;
        }
    }
}

impl Handler {
    /// Waits for the conversation's turn (see [`conversation::take_turn`]):
    /// under a mention-free route messages batch, elsewhere each mention
    /// queues on its own. `None` when nothing more is to be done for this
    /// message.
    async fn take_turn(
        &self,
        msg: Message,
        task: String,
        mentions_bot: bool,
        route: Option<&ChannelRoute>,
    ) -> Option<Turn<Message>> {
        // Unbatched, the lock serializes registering a channel too, not
        // only its runs.
        let channel = msg.channel_id;
        conversation::take_turn(
            &self.batches,
            &DiscordNotes(&self.http),
            &channel.to_string(),
            TurnItem {
                msg,
                task,
                mentions_bot,
            },
            turn_policy(route),
        )
        .await
    }
}

/// Discord's notes for [`conversation::take_turn`].
struct DiscordNotes<'a>(&'a Http);

#[async_trait]
impl TurnNotes for DiscordNotes<'_> {
    const PLATFORM: Platform = Platform::Discord;
    type Message = Message;
    type Note = Message;

    async fn say(&self, at: &Message, text: &str) -> Option<Message> {
        send_one(self.0, at, text).await
    }

    async fn update(&self, _at: &Message, note: &Message, text: &str) {
        edit(self.0, Some(note), text).await
    }

    async fn remove(&self, _at: &Message, note: &Message) {
        remove_note(self.0, note).await
    }
}

/// How messages under this route wait for their turn. They are batched
/// while a run goes only under a mention-free route (mentions there
/// included). A message that found the queue full is told so, except in a
/// channel without a route.
fn turn_policy(route: Option<&ChannelRoute>) -> TurnPolicy {
    TurnPolicy {
        // Routes from `route_for` carry the resolved value.
        batching: route.is_some_and(|route| !route.resolved_needs_mention()),
        when_full: route.map(|_| conversation::QUEUE_FULL_NOTE),
    }
}

/// What [`Handler::lookup`] finds about a message's channel.
#[derive(Default)]
struct Lookup {
    registered: HashMap<u64, ChannelRoute>,
    /// The parent channel when the message is in a thread.
    parent: Option<u64>,
    /// A guild text channel, or the forum of a post, without a route.
    unrouted: Option<Unrouted>,
}

/// A channel without a route that may register itself.
struct Unrouted {
    channel_id: u64,
    name: String,
    guild_id: u64,
    category_id: Option<u64>,
    kind: ChannelKind,
}

impl Unrouted {
    fn of(channel: &GuildChannel) -> Self {
        Self {
            channel_id: channel.id,
            name: channel.name.clone(),
            guild_id: channel.guild_id,
            category_id: channel.parent_id,
            kind: if channel.kind == ChannelType::Forum {
                ChannelKind::Forum
            } else {
                ChannelKind::Text
            },
        }
    }
}

#[cfg(test)]
#[path = "tests/handler.rs"]
pub(super) mod tests;

/// Discord's notes while a message waits for its turn, through
/// [`Handler::take_turn`] against a fake Discord on loopback.
#[cfg(test)]
#[path = "tests/turn.rs"]
mod turn_tests;

/// The answer flow end to end, against a fake Discord on loopback.
#[cfg(test)]
#[path = "tests/answer.rs"]
mod answer_tests;
