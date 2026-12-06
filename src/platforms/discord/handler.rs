//! The gateway event handler: a message from an allowed user in a routed
//! channel becomes a turn, a run and a reply.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use async_trait::async_trait;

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
use crate::core::config::{ChannelKind, ChannelRoute, ExecutorKind};
use crate::core::conversation::{
    self, Admission, Conversations, Escaped, FooterView, Incoming, Platform, StatusView, Turn,
    TurnItem, TurnNotes, TurnPolicy, is_reset_for,
};
use crate::core::followup;
#[cfg(test)]
use crate::core::store::Conversation;
use crate::core::text::split_with_footer;
use crate::core::untrusted::defuse_bot_markers;
use crate::executors::Job;
use crate::platforms::ChatPlatform;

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

/// The gateway event handler: Discord's conversations, answered through the
/// shared flow ([`Conversations::answer_turn`]).
pub(super) type Handler = Conversations<Discord>;

/// Discord's side of the shared answer flow, and what the handler keeps
/// about the channels it routes.
pub(super) struct Discord {
    /// Discord's REST API, for replies, status edits and lookups.
    pub(super) http: Arc<Http>,
    pub(super) bot_id: OnceLock<u64>,
    /// The parent of each thread looked up so far.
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
        if let Some(loaded) = self.platform.registered.lock().unwrap().as_ref() {
            return loaded.clone();
        }
        if !self.store.is_open() {
            return HashMap::new();
        }
        let (store, config) = (self.store.clone(), self.config.clone());
        let loaded = tokio::task::spawn_blocking(move || {
            let stored = store.registrations_with_mention(Platform::DISCORD.store_name())?;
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
                .platform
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
        let cached = self.platform.parents.lock().unwrap().get(&channel).copied();
        // A channel without a route, for auto-register.
        let mut unrouted = None;
        let parent = if routed {
            None
        } else if let Some(parent) = cached {
            parent
        } else {
            // One HTTP lookup; no gateway cache is kept.
            let Ok(found) = self.platform.http.get_channel(channel).await else {
                return Lookup::default();
            };
            let found = found.guild();
            let is_thread = found.as_ref().is_some_and(|c| is_thread(c.kind));
            if is_thread {
                let parent = found.as_ref().and_then(|c| c.parent_id);
                self.platform
                    .parents
                    .lock()
                    .unwrap()
                    .insert(channel, parent);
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
            && let Ok(found) = self.platform.http.get_channel(forum).await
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
        if let Some(registered) = self.platform.registered.lock().unwrap().as_mut() {
            change(registered);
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
                reply(&self.platform.http, msg, &text).await;
                None
            }
            Ok(Outcome::Registered { route, say }) => {
                eprintln!(
                    "discord: registered channel {} for {}",
                    route.channel_id,
                    route.project.display()
                );
                let say = registration_notice(
                    say,
                    route.resolved_needs_mention(),
                    self.platform.mention_free,
                );
                self.update_registered(|registered| {
                    registered.insert(route.channel_id, route);
                });
                reply(&self.platform.http, msg, &say).await;
                None
            }
            Ok(Outcome::Start { route, say }) => {
                eprintln!(
                    "discord: registered channel {} for {}",
                    route.channel_id,
                    route.project.display()
                );
                let say = registration_notice(
                    say,
                    route.resolved_needs_mention(),
                    self.platform.mention_free,
                );
                let added = route.clone();
                self.update_registered(|registered| {
                    registered.insert(added.channel_id, added);
                });
                reply(&self.platform.http, msg, &say).await;
                Some(route)
            }
            Err(err) => {
                eprintln!(
                    "discord: auto-register failed in {}: {err:#}",
                    msg.channel_id
                );
                reply(
                    &self.platform.http,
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
        reply(&self.platform.http, msg, &text).await;
    }
}

/// The shared job builder, as a Discord conversation uses it.
#[cfg(test)]
pub(crate) fn job_for(
    config: &crate::core::config::Config,
    route: &ChannelRoute,
    task: &str,
    continuation: Option<Conversation>,
) -> Job {
    conversation::job_for(config, route, task, continuation, Platform::DISCORD)
}

impl Handler {
    /// Handles one gateway event on its own task, so a long run never
    /// holds up the next message. The bot's id is set
    /// before that, so no message is read before it is known.
    pub(super) fn dispatch(self: Arc<Self>, event: Event) {
        match event {
            Event::Ready(ready) => {
                let _ = self.platform.bot_id.set(ready.user.id);
                tokio::spawn(async move { self.ready(ready).await });
            }
            Event::Message(msg) => {
                tokio::spawn(async move { self.message(msg).await });
            }
        }
    }

    async fn ready(&self, ready: Ready) {
        let platform = &self.platform;
        platform.retrying.call_once(|| {
            let (http, kinds, mention_free) = (
                platform.http.clone(),
                platform.kinds.clone(),
                platform.mention_free,
            );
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
        let Some(bot_id) = self.platform.bot_id.get().copied() else {
            return;
        };
        let Some((item, early_route)) = accept(self, msg, bot_id).await else {
            return;
        };
        let channel = item.msg().channel_id;
        let Some(turn) = self.take_turn(item, early_route.as_ref()).await else {
            return;
        };
        let (msg, task, mentions_bot) = (turn.msg(), turn.task(), turn.mentions_bot());
        // Looked up again on purpose: while this message waited, the run
        // ahead of it held the lock and may have registered or unregistered
        // the channel, and in a batch `msg` is the batch's last message. A
        // thread's parent channel is cached from the first lookup.
        let Lookup {
            registered,
            parent,
            unrouted,
        } = self.lookup(msg).await;
        let forums = self.platform.kinds.forums();
        let routes = Routes {
            config: &self.config.discord,
            registered: &registered,
            forums: &forums,
        };
        let routed = route_for(&routes, Sent::of(msg, mentions_bot, parent));
        let route = match routed {
            Some(route) => {
                if conversation::is_unregister_for(task, mentions_bot) {
                    self.unregister(msg, route.channel_id).await;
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
                    text: task.to_string(),
                };
                let Some(route) = self.unrouted(msg, facts).await else {
                    return;
                };
                route
            }
        };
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
                    &self.platform.http,
                    msg,
                    &format!("Not started: {}.", register::GONE),
                )
                .await;
                return;
            }
        }
        let follow_up = match msg.referenced_message.as_deref().filter(|_| turn.single()) {
            Some(parent) if parent.author.id == bot_id && !is_reset_for(task, mentions_bot) => {
                let content = if parent.content.is_empty() {
                    // The gateway may leave the quoted message's content out.
                    self.platform
                        .http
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
                            conversation::check_reply(&store, Platform::DISCORD, run, &project)
                        })
                        .await
                        .map_err(anyhow::Error::from)
                        .and_then(|checked| checked);
                        match checked {
                            Ok(Ok(run)) => Some(run),
                            Ok(Err(reason)) => {
                                reply(&self.platform.http, msg, reason).await;
                                return;
                            }
                            Err(err) => {
                                eprintln!("discord: could not check a replied-to run: {err:#}");
                                reply(&self.platform.http, msg, "Cannot check that run; see the bot's log. Send @bot new <task> to start fresh.").await;
                                return;
                            }
                        }
                    }
                    Ok(None) => None,
                    Err(reason) => {
                        reply(&self.platform.http, msg, reason).await;
                        return;
                    }
                }
            }
            _ => None,
        };
        self.answer_turn(&channel.to_string(), turn, &route, follow_up)
            .await;
    }
}

impl Handler {
    /// Waits for the conversation's turn (see [`conversation::take_turn`]):
    /// under a mention-free route messages batch, elsewhere each mention
    /// queues on its own. `None` when nothing more is to be done for this
    /// message.
    async fn take_turn(
        &self,
        item: TurnItem<DiscordIntake>,
        route: Option<&ChannelRoute>,
    ) -> Option<Turn<Message>> {
        // Unbatched, the lock serializes registering a channel too, not
        // only its runs.
        let channel = item.msg().channel_id;
        conversation::take_turn(
            &self.batches,
            &self.platform,
            &channel.to_string(),
            item,
            turn_policy(route),
        )
        .await
    }
}

#[async_trait]
impl TurnNotes for Discord {
    const PLATFORM: Platform = Platform::DISCORD;
    type Message = Message;
    type Note = Message;
    type Intake = DiscordIntake;

    /// Bot-written notes go out as written: every post turns mentions off.
    fn escape(text: &str) -> String {
        text.to_string()
    }

    async fn say(&self, at: &Message, text: &Escaped<Self>) -> Option<Message> {
        send_one(&self.http, at, text.as_str()).await
    }

    async fn update(&self, _at: &Message, note: &Message, text: &Escaped<Self>) {
        edit(&self.http, Some(note), text.as_str()).await
    }

    async fn remove(&self, _at: &Message, note: &Message) {
        remove_note(&self.http, note).await
    }
}

#[async_trait]
impl ChatPlatform for Discord {
    type Route = ChannelRoute;

    /// Discord allows about five edits per five seconds per channel.
    const STATUS_EDIT_EVERY: Duration = Duration::from_secs(3);

    fn log_run(&self, at: &Message, executor: ExecutorKind, job: &Job) {
        eprintln!(
            "discord: user {} in channel {}: running {} in {}{}",
            at.author.id,
            at.channel_id,
            executor,
            job.project.display(),
            job.continue_from
                .as_deref()
                .map(|r| format!(" (follow-up to {r})"))
                .unwrap_or_default()
        );
    }

    fn status(&self, view: &StatusView<'_>) -> String {
        render_status(
            view.executor,
            view.project,
            view.started_at,
            view.elapsed,
            view.progress,
            view.outcome,
        )
    }

    async fn post_status(&self, at: &Message, status: &Escaped<Self>) -> Option<Message> {
        send_one(&self.http, at, status.as_str()).await
    }

    async fn edit_status(&self, _at: &Message, note: &Message, status: &Escaped<Self>) {
        edit(&self.http, Some(note), status.as_str()).await
    }

    async fn delete_status(&self, _at: &Message, note: &Message) -> bool {
        match self.http.delete_message(note.channel_id, note.id).await {
            Ok(()) => true,
            Err(err) => {
                eprintln!("discord: could not delete status: {err}");
                false
            }
        }
    }

    /// The answer with text posing as the bot's metadata defused, then cut
    /// to Discord's length limit; the last part owns the trusted footer
    /// that a reply's continuation is read from.
    fn answer_parts(&self, answer: &str, footer: &FooterView<'_>) -> Vec<String> {
        let line = followup::footer_with(
            render_footer(
                footer.executor,
                footer.elapsed,
                footer.progress,
                footer.reference,
            ) + &footer.notes.suffix(),
            footer.follow_up,
        );
        split_with_footer(&defuse_bot_markers(answer), &line, MESSAGE_LIMIT)
    }

    /// New replies notify.
    async fn post_answer(&self, at: &Message, parts: Vec<Escaped<Self>>) {
        for part in parts {
            send_one(&self.http, at, part.as_str()).await;
        }
    }

    fn typing(&self, at: &Message) -> Option<Box<dyn Send>> {
        Some(Box::new(self.http.start_typing(at.channel_id)))
    }

    fn follow_up_channels(&self, at: &Message, route: &ChannelRoute) -> (u64, u64) {
        (at.channel_id, route.channel_id)
    }
}

/// Discord's intake: the only module that can make [`DiscordIntake`], so
/// the only place a Discord message becomes a [`TurnItem`].
mod intake {
    use super::*;
    use crate::core::conversation::IntakeKey;

    /// Discord's intake key ([`IntakeKey`]); the private field keeps every
    /// other module from making one.
    pub struct DiscordIntake(());

    impl IntakeKey for DiscordIntake {
        type Message = Message;
    }

    /// Discord's intake: text a person did not type here, the shared
    /// [`conversation::intake`] rule (bots, allow-list, ordinary, notes),
    /// the mention rule and, for a plain message, its route
    /// ([`routed_task`]); then [`conversation::admit`]. Also returns the
    /// route found before the lock, for how the message waits.
    pub(super) async fn accept(
        handler: &Handler,
        msg: Message,
        bot_id: u64,
    ) -> Option<(TurnItem<DiscordIntake>, Option<ChannelRoute>)> {
        // Before anything else: text that a person did not type here.
        if not_typed_here(&msg) {
            return None;
        }
        let mentions_bot = msg.mentions.iter().any(|user| user.id == bot_id);
        let incoming = Incoming::new(
            handler
                .config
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
            return None;
        }
        if !mentions_bot && !handler.platform.mention_free {
            return None;
        }
        // The route is looked up before the lock: a plain message counts
        // only under a mention-free route, and nothing (not even "not
        // queued") is posted in a channel without one.
        let found = handler.lookup(&msg).await;
        let forums = handler.platform.kinds.forums();
        let routes = Routes {
            config: &handler.config.discord,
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
            return None;
        }
        let early_route = route_for(&routes, sent);
        let task = strip_mention(&msg.content, bot_id);
        // The gateway delivers a message once: a resumed session replays
        // only the events it missed.
        let facts = Admission {
            allowlisted: incoming.allowlisted,
            from_bot: incoming.from_bot,
            first_delivery: true,
        };
        let item = conversation::admit(DiscordIntake(()), facts, msg, task, mentions_bot)?;
        Some((item, early_route))
    }

    /// A message handed straight to the flow by a test, past intake.
    #[cfg(test)]
    pub(crate) fn admitted(
        msg: Message,
        task: &str,
        mentions_bot: bool,
    ) -> TurnItem<DiscordIntake> {
        conversation::admit(
            DiscordIntake(()),
            conversation::ADMITTED,
            msg,
            task.to_string(),
            mentions_bot,
        )
        .expect("every fact passes")
    }
}

#[cfg(test)]
pub(crate) use intake::admitted;
use intake::{DiscordIntake, accept};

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
