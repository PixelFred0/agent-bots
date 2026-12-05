//! Discord source: a gateway bot that turns a message from an allowed user in
//! a configured or registered channel into a job, and replies with the
//! agent's answer. A text channel (and its threads) needs an @mention; a
//! forum's posts do not, unless `require_mention` says otherwise. The kind of
//! each configured channel is asked of Discord before connecting (and again
//! later while unknown). Proactive posts (check-ins, watches, follow-ups) go
//! through [`post`], which opens a new post when the target is a forum.

// The Discord client's own parts, flat files beside this one, declared here
// so the crate root does not change.
#[path = "discord_gateway.rs"]
pub mod gateway;
#[path = "discord_model.rs"]
pub mod model;
#[path = "discord_rest.rs"]
pub mod rest;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tokio::sync::watch;
use tokio::time::MissedTickBehavior;

use crate::config::{
    ChannelKind, ChannelRoute, Config, ConversationMode, DiscordConfig, ExecutorKind,
};
use crate::conversation::{
    self, Batches, Decision, Incoming, Platform, StatusNotes, Turn, TurnItem, TurnNotes,
    TurnPolicy, clock, is_reset_for, one_line,
};
pub use crate::conversation::{ConversationLocks, project_name};
use crate::executor::{Executors, Job, Progress};
use crate::followup;
use crate::register::{self, Facts, Outcome, Unregister};
use crate::source::Source;
use crate::store::{Conversation, Store, valid_reference};
use gateway::{Event, Fatal, Gateway};
use model::{
    ChannelType, GatewayIntents, GuildChannel, Message, MessageFlags, MessageReferenceKind,
    MessageType, Ready,
};
pub use rest::Http;

/// Discord rejects messages longer than this many characters.
pub const MESSAGE_LIMIT: usize = 2000;

/// How often the status message may be edited while a run is going. Discord
/// allows about five edits per five seconds per channel.
const STATUS_EDIT_EVERY: Duration = Duration::from_secs(3);

/// `GUILD_MESSAGES` delivers message events; Discord fills in `content` for
/// messages that mention the bot without the privileged `MESSAGE_CONTENT`
/// intent. That intent is requested only when some route takes messages
/// without a mention: a configured channel (with `require_mention = false`,
/// or unset on a forum: `forums` holds the configured channels found to be
/// forums before connecting, [`configured_forums`]), `[discord.auto_register]`
/// (for new text-channel registrations) or a registration in effect
/// ([`effective_registrations`]) with `require_mention = false`. Decided at
/// startup. Without a forum route and without any `false`, nothing changes:
/// the intent stays off.
pub fn intents(
    config: &DiscordConfig,
    forums: &HashSet<u64>,
    stored_require_mention: &[bool],
) -> GatewayIntents {
    let base = GatewayIntents::GUILDS | GatewayIntents::GUILD_MESSAGES;
    let mention_free = config
        .channels
        .iter()
        .any(|route| !route.needs_mention(kind_in(forums, route.channel_id)))
        || config
            .auto_register
            .as_ref()
            .is_some_and(|auto| !auto.require_mention)
        || stored_require_mention.iter().any(|require| !require);
    if mention_free {
        base | GatewayIntents::MESSAGE_CONTENT
    } else {
        base
    }
}

/// The kind of a route's channel, from the configured forums.
fn kind_in(forums: &HashSet<u64>, channel_id: u64) -> ChannelKind {
    if forums.contains(&channel_id) {
        ChannelKind::Forum
    } else {
        ChannelKind::Text
    }
}

/// The configured channels that are forums, from each channel's kind:
/// `kinds` holds what Discord answered for the channels with an unset
/// `require_mention` (the only ones whose kind matters). A channel whose
/// kind could not be fetched counts as a text channel: it needs a mention.
pub fn configured_forums(
    config: &DiscordConfig,
    kinds: &HashMap<u64, ChannelKind>,
) -> HashSet<u64> {
    config
        .channels
        .iter()
        .filter(|route| route.require_mention.is_none())
        .filter(|route| kinds.get(&route.channel_id) == Some(&ChannelKind::Forum))
        .map(|route| route.channel_id)
        .collect()
}

/// The configured channels whose kind matters: those with an unset
/// `require_mention`.
fn kind_dependent(config: &DiscordConfig) -> Vec<u64> {
    config
        .channels
        .iter()
        .filter(|route| route.require_mention.is_none())
        .map(|route| route.channel_id)
        .collect()
}

/// How long one channel lookup may take, and all of them together, before
/// the gateway connects, on top of the REST client's own timeout.
const KIND_LOOKUP_TIMEOUT: Duration = Duration::from_secs(10);
const KIND_LOOKUPS_TIMEOUT: Duration = Duration::from_secs(30);

/// How often a channel whose kind is still unknown is looked up again.
const KIND_RETRY_EVERY: Duration = Duration::from_secs(5 * 60);

/// What Discord answers about one guild channel: its kind and parent (a
/// thread's channel, a channel's category).
#[derive(Debug, Clone, Copy)]
pub struct ChannelInfo {
    pub kind: ChannelType,
    pub parent: Option<u64>,
}

/// The Discord REST calls made outside the gateway: the kind lookup before
/// connecting and proactive posts. A seam, so tests need no Discord.
#[async_trait]
pub trait DiscordRest: Send + Sync {
    /// One guild channel; an error for anything else.
    async fn channel(&self, id: u64) -> anyhow::Result<ChannelInfo>;
    /// One message (within the length limit), with every ping disabled.
    async fn send(&self, channel: u64, text: String) -> anyhow::Result<()>;
    /// Opens a post in a forum with `text` as its first message (pings
    /// disabled); returns the post's id.
    async fn start_forum_post(
        &self,
        forum: u64,
        title: String,
        text: String,
    ) -> anyhow::Result<u64>;
}

#[async_trait]
impl DiscordRest for Http {
    async fn channel(&self, id: u64) -> anyhow::Result<ChannelInfo> {
        let channel = self
            .get_channel(id)
            .await?
            .guild()
            .ok_or_else(|| anyhow::anyhow!("not a guild channel"))?;
        Ok(ChannelInfo {
            kind: channel.kind,
            parent: channel.parent_id,
        })
    }

    async fn send(&self, channel: u64, text: String) -> anyhow::Result<()> {
        self.send_message(channel, &text, None).await?;
        Ok(())
    }

    async fn start_forum_post(
        &self,
        forum: u64,
        title: String,
        text: String,
    ) -> anyhow::Result<u64> {
        let post = self.create_forum_post(forum, &title, &text).await?;
        Ok(post.id)
    }
}

fn is_thread(kind: ChannelType) -> bool {
    matches!(
        kind,
        ChannelType::PublicThread | ChannelType::PrivateThread | ChannelType::NewsThread
    )
}

/// The kind of one channel for routing: a forum, and a post in a forum (a
/// thread whose parent is a forum), count as a forum; anything else as a
/// text channel. `Err` names why Discord gave no answer by `deadline`.
async fn kind_of(
    rest: &dyn DiscordRest,
    id: u64,
    per_call: Duration,
    deadline: tokio::time::Instant,
) -> Result<ChannelKind, String> {
    let ask = |id: u64| async move {
        let until = deadline.min(tokio::time::Instant::now() + per_call);
        match tokio::time::timeout_at(until, rest.channel(id)).await {
            Ok(Ok(info)) => Ok(info),
            Ok(Err(err)) => Err(format!("{err:#}")),
            Err(_) => Err("Discord did not answer in time".to_string()),
        }
    };
    let info = ask(id).await?;
    let forum = match (info.kind, info.parent) {
        (ChannelType::Forum, _) => true,
        (kind, Some(parent)) if is_thread(kind) => ask(parent).await?.kind == ChannelType::Forum,
        _ => false,
    };
    Ok(if forum {
        ChannelKind::Forum
    } else {
        ChannelKind::Text
    })
}

/// What a round of kind lookups found.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Kinds {
    pub known: HashMap<u64, ChannelKind>,
    /// Channels Discord did not answer for (an error or a timeout): they
    /// count as text channels until a later lookup succeeds.
    pub unknown: Vec<u64>,
}

/// Asks Discord for the kind of each channel in `ids`, each call bounded by
/// `per_call` and all of them by `total`. A failure leaves the channel
/// unknown (a text channel, mention needed) and is logged when `log` is set.
async fn fetch_kinds(
    rest: &dyn DiscordRest,
    ids: &[u64],
    per_call: Duration,
    total: Duration,
    log: bool,
) -> Kinds {
    let deadline = tokio::time::Instant::now() + total;
    let mut kinds = Kinds::default();
    for &id in ids {
        match kind_of(rest, id, per_call, deadline).await {
            Ok(kind) => {
                kinds.known.insert(id, kind);
            }
            Err(reason) => {
                if log {
                    eprintln!(
                        "discord: could not look up channel {id} (treated as a text channel, mention needed, until a later lookup succeeds): {reason}"
                    );
                }
                kinds.unknown.push(id);
            }
        }
    }
    kinds
}

/// Logged when a configured channel turns out to be a forum after the bot
/// connected without the Message Content intent.
pub fn forum_needs_restart(channel_id: u64) -> String {
    format!(
        "discord: channel {channel_id} is a forum: its posts take messages without a mention after the next restart of agent-bots; until then, mention the bot there."
    )
}

/// The configured forums, and the channels whose kind is still unknown,
/// shared with the task that looks those up again.
#[derive(Debug, Default)]
struct KindState {
    forums: Mutex<HashSet<u64>>,
    unknown: Mutex<Vec<u64>>,
}

impl KindState {
    fn forums(&self) -> HashSet<u64> {
        self.forums.lock().unwrap().clone()
    }

    fn unknown(&self) -> Vec<u64> {
        self.unknown.lock().unwrap().clone()
    }

    /// Takes in a later round of lookups; returns the lines to log.
    fn apply(&self, found: &Kinds, mention_free: bool) -> Vec<String> {
        let mut lines = Vec::new();
        self.unknown
            .lock()
            .unwrap()
            .retain(|id| !found.known.contains_key(id));
        for (&id, &kind) in &found.known {
            if kind == ChannelKind::Forum && self.forums.lock().unwrap().insert(id) {
                lines.push(if mention_free {
                    format!("discord: channel {id} is a forum: its posts need no mention")
                } else {
                    forum_needs_restart(id)
                });
            }
        }
        lines
    }
}

/// Looks up the channels whose kind is unknown again, every `every`, until
/// all are known. The Message Content intent cannot change without
/// reconnecting, so a forum found here without it asks for a restart.
async fn retry_kinds(
    rest: &dyn DiscordRest,
    state: &KindState,
    mention_free: bool,
    every: Duration,
) {
    loop {
        let ids = state.unknown();
        if ids.is_empty() {
            return;
        }
        let found = fetch_kinds(rest, &ids, KIND_LOOKUP_TIMEOUT, KIND_LOOKUPS_TIMEOUT, false).await;
        for line in state.apply(&found, mention_free) {
            eprintln!("{line}");
        }
        if state.unknown().is_empty() {
            return;
        }
        tokio::time::sleep(every).await;
    }
}

/// Messages that carry a person's id but were not typed by them in this
/// channel, ignored in every channel: a crosspost from a followed
/// announcement channel (`IS_CROSSPOST`), a webhook's or an application's
/// message, an interaction's response, and a forwarded message (a forward
/// reference or message snapshots).
pub fn not_typed_here(msg: &Message) -> bool {
    msg.flags
        .is_some_and(|flags| flags.contains(MessageFlags::IS_CROSSPOST))
        || msg.webhook_id.is_some()
        || msg.application_id.is_some()
        || msg.interaction_metadata.is_some()
        || msg.interaction.is_some()
        || msg
            .message_reference
            .as_ref()
            .is_some_and(|reference| reference.kind == MessageReferenceKind::Forward)
        || msg
            .message_snapshots
            .as_ref()
            .is_some_and(|snapshots| !snapshots.is_empty())
}

/// Only ordinary messages and replies can be tasks: joins, pins,
/// thread-created notices and other system messages never are.
pub fn is_ordinary(kind: MessageType) -> bool {
    matches!(kind, MessageType::Regular | MessageType::InlineReply)
}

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

/// The registered routes in effect: those that passed the checks
/// (`register::load_routes_with_mention`) and are not overridden by a channel
/// in the config.
pub fn effective_registrations(
    config: &DiscordConfig,
    routes: Vec<ChannelRoute>,
) -> HashMap<u64, ChannelRoute> {
    routes
        .into_iter()
        .filter(|route| config.route(route.channel_id).is_none())
        .map(|route| (route.channel_id, route))
        .collect()
}

/// Logged once when Discord refuses the Message Content intent.
pub const INTENT_REFUSED: &str = "discord: Discord refused the connection because the Message Content intent is not enabled for this application, which a forum channel or `require_mention = false` needs. Turn it on in the Discord Developer Portal: your application, Bot, Privileged Gateway Intents, Message Content Intent. Then restart agent-bots. Discord stays off until then; everything else keeps running.";

/// What to do when the gateway client stops: a refused privileged intent
/// (close code 4014) keeps the source parked (logged once, no retry) so the
/// rest of the daemon runs on; anything else (an invalid token, close code
/// 4004; the other fatal close codes) stops the source as before.
pub async fn after_client_stopped(result: Result<(), Fatal>) -> anyhow::Result<()> {
    match result {
        Err(Fatal::DisallowedIntents) => {
            eprintln!("{INTENT_REFUSED}");
            std::future::pending::<()>().await;
            Ok(())
        }
        other => Ok(other?),
    }
}

pub struct DiscordSource {
    token: String,
    config: Arc<Config>,
    executors: Arc<Executors>,
    store: Arc<Store>,
    locks: Arc<ConversationLocks>,
}

impl DiscordSource {
    pub fn new(
        token: String,
        config: Arc<Config>,
        executors: Arc<Executors>,
        store: Arc<Store>,
        locks: Arc<ConversationLocks>,
    ) -> Self {
        Self {
            token,
            config,
            executors,
            store,
            locks,
        }
    }
}

#[async_trait]
impl Source for DiscordSource {
    fn name(&self) -> &'static str {
        "discord"
    }

    async fn run(self: Box<Self>) -> anyhow::Result<()> {
        // Registrations in effect (valid, not overridden by the config)
        // without a mention need the intent too. Loaded here once, so the
        // handler starts with them. Without an open store only the config
        // counts, and the handler loads them once the store opens.
        let loaded = if self.store.is_open() {
            let (store, config) = (self.store.clone(), self.config.clone());
            tokio::task::spawn_blocking(move || {
                let stored = store.registrations_with_mention(Platform::Discord.store_name())?;
                anyhow::Ok(effective_registrations(
                    &config.discord,
                    register::load_routes_with_mention(&config.discord, &stored),
                ))
            })
            .await
            .map_err(anyhow::Error::from)
            .and_then(|loaded| loaded)
            .inspect_err(|err| eprintln!("discord: could not load registered channels: {err:#}"))
            .ok()
        } else {
            eprintln!(
                "discord: the state store is not open, so registered channels without a mention do not count toward the Message Content intent; restart agent-bots once the store opens"
            );
            None
        };
        let stored: Vec<bool> = loaded
            .iter()
            .flat_map(|routes| routes.values().map(|route| route.resolved_needs_mention()))
            .collect();
        let http = Arc::new(Http::new(&self.token));
        let kinds = fetch_kinds(
            http.as_ref(),
            &kind_dependent(&self.config.discord),
            KIND_LOOKUP_TIMEOUT,
            KIND_LOOKUPS_TIMEOUT,
            true,
        )
        .await;
        let forums = configured_forums(&self.config.discord, &kinds.known);
        let intents = intents(&self.config.discord, &forums, &stored);
        let handler = Arc::new(Handler {
            http: http.clone(),
            registered: Mutex::new(loaded),
            kinds: Arc::new(KindState {
                forums: Mutex::new(forums),
                unknown: Mutex::new(kinds.unknown),
            }),
            retrying: std::sync::Once::new(),
            mention_free: intents.contains(GatewayIntents::MESSAGE_CONTENT),
            config: self.config,
            executors: self.executors,
            bot_id: OnceLock::new(),
            store: self.store,
            batches: Batches::new(self.locks),
            parents: Mutex::new(HashMap::new()),
        });
        let gateway = Gateway::new(&self.token, intents, http);
        let on_event = move |event: Event| handler.clone().dispatch(event);
        after_client_stopped(gateway.run(&on_event).await).await
    }
}

struct Handler {
    /// Discord's REST API, for replies, status edits and lookups.
    http: Arc<Http>,
    config: Arc<Config>,
    executors: Arc<Executors>,
    store: Arc<Store>,
    bot_id: OnceLock<u64>,
    /// The batches waiting under mention-free routes, and the conversation
    /// locks they wait for.
    batches: Batches<TurnItem<Message>, Message>,
    parents: Mutex<HashMap<u64, Option<u64>>>,
    /// Channels that registered themselves, loaded from the store at startup
    /// or, when it could not be opened then, once it opens.
    registered: Mutex<Option<HashMap<u64, ChannelRoute>>>,
    /// Configured channels that are forums (unset `require_mention`), and
    /// those whose kind is not known yet.
    kinds: Arc<KindState>,
    /// The lookup of unknown kinds starts once, on the first `ready`.
    retrying: std::sync::Once,
    /// Whether any route may take messages without a mention (the Message
    /// Content intent was requested). Without, plain messages are dropped
    /// before any lookup.
    mention_free: bool,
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
    fn dispatch(self: Arc<Self>, event: Event) {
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

/// Removes a queued note once its run starts.
async fn remove_note(http: &Http, note: &Message) {
    conversation::remove_queued_note(
        Platform::Discord,
        http.delete_message(note.channel_id, note.id),
        || http.edit_message(note.channel_id, note.id, conversation::QUEUED_NOTE_STARTED),
    )
    .await;
}

/// Sends one reply (cut to the length limit) and returns it, for later edits.
async fn send_one(http: &Http, msg: &Message, text: &str) -> Option<Message> {
    let text: String = text.chars().take(MESSAGE_LIMIT).collect();
    match http.send_message(msg.channel_id, &text, Some(msg)).await {
        Ok(sent) => Some(sent),
        Err(err) => {
            eprintln!("discord: could not send reply in {}: {err}", msg.channel_id);
            None
        }
    }
}

/// Replaces the content of a message the bot sent. Failures are logged, not fatal.
async fn edit(http: &Http, sent: Option<&Message>, text: &str) {
    let Some(sent) = sent else { return };
    let text: String = text.chars().take(MESSAGE_LIMIT).collect();
    if let Err(err) = http.edit_message(sent.channel_id, sent.id, &text).await {
        eprintln!(
            "discord: could not update status in {}: {err}",
            sent.channel_id
        );
    }
}

/// Posts `text` as replies to `msg`. Failures are logged, not fatal.
async fn reply(http: &Http, msg: &Message, text: &str) {
    if let Err(err) = send_split(http, msg.channel_id, Some(msg), text).await {
        eprintln!(
            "discord: could not send reply in {}: {err:#}",
            msg.channel_id
        );
    }
}

/// Posts `text` in a channel without a message to answer: how a source that
/// starts the conversation itself (a scheduled check-in) reaches the owner.
/// It needs only the REST client, not the gateway connection. A forum takes
/// no messages, only posts: there the first part opens a new post titled
/// after `source` (say, the schedule's label) and the rest follow in it.
/// Returns where the text went (the new post in a forum), so further parts
/// of the same message can follow there.
pub async fn post(http: &Http, channel_id: u64, source: &str, text: &str) -> anyhow::Result<u64> {
    post_with(http, channel_id, source, text).await
}

/// Posts several already rendered messages, in order, as one
/// conversation: when the first opens a post in a forum, the rest follow in
/// that post. Returns each failure; the rest are still tried.
pub async fn post_texts(
    http: &Http,
    channel_id: u64,
    source: &str,
    texts: &[String],
) -> Vec<anyhow::Error> {
    post_texts_with(http, channel_id, source, texts).await
}

async fn post_texts_with(
    rest: &dyn DiscordRest,
    channel_id: u64,
    source: &str,
    texts: &[String],
) -> Vec<anyhow::Error> {
    let mut target = channel_id;
    let mut errors = Vec::new();
    for text in texts {
        match post_with(rest, target, source, text).await {
            Ok(went) => target = went,
            Err(err) => errors.push(err),
        }
    }
    errors
}

/// Discord's limit on a thread's name.
const POST_TITLE_LIMIT: usize = 100;

/// The title of a forum post opened by [`post`]: the source's label, cut to
/// Discord's limit, or "agent-bots" when empty.
pub fn post_title(source: &str) -> String {
    let title: String = one_line(source).chars().take(POST_TITLE_LIMIT).collect();
    let title = title.trim();
    if title.is_empty() {
        "agent-bots".to_string()
    } else {
        title.to_string()
    }
}

async fn post_with(
    rest: &dyn DiscordRest,
    channel_id: u64,
    source: &str,
    text: &str,
) -> anyhow::Result<u64> {
    post_with_timeout(rest, channel_id, source, text, KIND_LOOKUP_TIMEOUT).await
}

async fn post_with_timeout(
    rest: &dyn DiscordRest,
    channel_id: u64,
    source: &str,
    text: &str,
    lookup_timeout: Duration,
) -> anyhow::Result<u64> {
    let mut chunks = split_message(text, MESSAGE_LIMIT).into_iter();
    // A failed or stalled lookup posts as before: the send then says what
    // is wrong.
    let forum = tokio::time::timeout(lookup_timeout, rest.channel(channel_id))
        .await
        .is_ok_and(|info| info.is_ok_and(|info| info.kind == ChannelType::Forum));
    let target = match chunks.next() {
        Some(first) if forum => {
            rest.start_forum_post(channel_id, post_title(source), first)
                .await?
        }
        Some(first) => {
            rest.send(channel_id, first).await?;
            channel_id
        }
        None => return Ok(channel_id),
    };
    for chunk in chunks {
        rest.send(target, chunk).await?;
    }
    Ok(target)
}

/// Sends `text` split to Discord's length limit, with all pings disabled so
/// agent output cannot mention @everyone or users.
async fn send_split(
    http: &Http,
    channel_id: u64,
    in_reply_to: Option<&Message>,
    text: &str,
) -> anyhow::Result<()> {
    for chunk in split_message(text, MESSAGE_LIMIT) {
        http.send_message(channel_id, &chunk, in_reply_to).await?;
    }
    Ok(())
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

/// The whole decision whether a message is a task in a routed channel: the
/// intake rules ([`conversation::intake`]) and the route ([`route_for`]).
/// `Err` drops the message without a trace. A mention in a channel without
/// a route also ends here as `Err(NoMention)`; the handler then tries
/// auto-registration, which needs that mention.
pub fn routed_task(
    routes: &Routes,
    incoming: Incoming,
    author_id: u64,
    channel_id: u64,
    parent_id: Option<u64>,
) -> Result<ChannelRoute, conversation::Ignore> {
    conversation::intake(incoming, Some(false))?;
    let sent = Sent {
        author_id,
        author_is_bot: incoming.from_bot,
        channel_id,
        parent_id,
        mentions_bot: incoming.mentions_bot,
    };
    let route = route_for(routes, sent);
    conversation::intake(incoming, route.as_ref().map(|r| r.resolved_needs_mention()))?;
    route.ok_or(conversation::Ignore::NoMention)
}

/// The routes a message is matched against: the config, the registrations
/// in effect, and the configured channels found to be forums.
pub struct Routes<'a> {
    pub config: &'a DiscordConfig,
    pub registered: &'a HashMap<u64, ChannelRoute>,
    pub forums: &'a HashSet<u64>,
}

/// Who sent a message, where, and whether it mentions the bot.
#[derive(Debug, Clone, Copy)]
pub struct Sent {
    pub author_id: u64,
    pub author_is_bot: bool,
    pub channel_id: u64,
    /// The parent channel when the message is in a thread.
    pub parent_id: Option<u64>,
    pub mentions_bot: bool,
}

impl Sent {
    fn of(msg: &Message, mentions_bot: bool, parent_id: Option<u64>) -> Self {
        Self {
            author_id: msg.author.id,
            author_is_bot: msg.author.bot,
            channel_id: msg.channel_id,
            parent_id,
            mentions_bot,
        }
    }
}

/// The route to run for a message, or `None` to ignore it silently.
///
/// Acts only on human messages from an allowlisted user in a configured
/// channel (or a thread under one) that mention the bot, or that arrive
/// where the route needs no mention: `require_mention = false`, or unset on
/// a forum (in `forums`), whose posts are threads under it. An empty
/// allowlist allows nobody.
///
/// A channel in the config wins over a registration for the same id. The
/// returned route carries the resolved `require_mention` (always `Some`).
pub fn route_for(routes: &Routes, sent: Sent) -> Option<ChannelRoute> {
    if sent.author_is_bot || !routes.config.allowed_user_ids.contains(&sent.author_id) {
        return None;
    }
    let lookup = |id: u64| {
        routes
            .config
            .route(id)
            .or_else(|| routes.registered.get(&id))
    };
    let route = lookup(sent.channel_id).or_else(|| sent.parent_id.and_then(lookup))?;
    let needs_mention = route.needs_mention(kind_in(routes.forums, route.channel_id));
    (sent.mentions_bot || !needs_mention).then(|| ChannelRoute {
        require_mention: Some(needs_mention),
        ..route.clone()
    })
}

/// Removes every mention of the bot (`<@id>` and the older `<@!id>`) and trims.
pub fn strip_mention(content: &str, bot_id: u64) -> String {
    content
        .replace(&format!("<@{bot_id}>"), "")
        .replace(&format!("<@!{bot_id}>"), "")
        .trim()
        .to_string()
}

/// Splits `text` into pieces of at most `limit` characters, preferring to break
/// at a newline, then at a space, and only then mid-word.
pub fn split_message(text: &str, limit: usize) -> Vec<String> {
    assert!(limit > 0);
    let mut chunks = Vec::new();
    let mut rest = text;
    loop {
        let Some((cut, _)) = rest.char_indices().nth(limit) else {
            if !rest.trim().is_empty() || chunks.is_empty() {
                chunks.push(rest.to_string());
            }
            return chunks;
        };
        let window = &rest[..cut];
        let (end, next) = match window.rfind('\n').or_else(|| window.rfind(' ')) {
            Some(i) if i > 0 => (i, i + 1),
            _ => (cut, cut),
        };
        chunks.push(rest[..end].to_string());
        rest = &rest[next..];
    }
}

/// What a reply to one of the bot's messages continues: the run the message
/// names, else (a notice, a part of an answer without the footer) the
/// conversation's stored run in a continuing channel; a fresh channel has
/// nothing to fall back on.
pub fn replied_run(
    content: &str,
    mode: ConversationMode,
) -> Result<Option<Conversation>, &'static str> {
    match continuation_in(content) {
        Some((executor, reference)) => Ok(Some(Conversation {
            executor,
            reference,
        })),
        None if mode == ConversationMode::Continue => Ok(None),
        None => Err(
            "To continue a run, reply to my status message or to the end of my answer. To start something new, mention me.",
        ),
    }
}

/// The run a bot message belongs to: the `-# t3 \`id\`` / `-# claude \`id\``
/// footer at the end of an answer, or the T3 Code link in a status message.
pub fn continuation_in(text: &str) -> Option<(ExecutorKind, String)> {
    // Only the last line can be a footer. In particular, a footer without a
    // reference must not fall back to a forged reference/link in the answer.
    let last = text
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())?
        .trim();
    let found = if last.starts_with("-# ") {
        let head = last.split(" · ").next()?;
        [
            (ExecutorKind::T3, "-# t3 `"),
            (ExecutorKind::Claude, "-# claude `"),
        ]
        .into_iter()
        .find_map(|(kind, prefix)| {
            let id = head.strip_prefix(prefix)?.strip_suffix('`')?;
            Some((kind, id.to_string()))
        })?
    } else {
        // Legacy/running status messages are bot-rendered on their first line.
        let first = text.lines().next()?;
        if ![
            "⏳ `t3`",
            "⏸️ `t3`",
            "✅ `t3`",
            "❌ `t3`",
            "🔔 Check-in **",
            "⚠️ Check-in **",
            "⏰ Follow-up in `",
        ]
        .iter()
        .any(|prefix| first.starts_with(prefix))
        {
            return None;
        }
        // Require the complete bot-rendered link; a hard cut inside an id
        // must not turn its prefix into a different continuation reference.
        let link = first.split_once(BOT_LINK_MARKER)?.1.split_once(">)")?.0;
        (ExecutorKind::T3, reference_in_link(link)?)
    };
    // The id ends up as a command-line argument: never let it look like a flag.
    valid_reference(&found.1).then_some(found)
}

/// Breaks the two markers `continuation_in` trusts, so text that did not come
/// from the bot cannot pose as the bot's metadata. Agent output can repeat
/// anything the agent read, and a footer or status link in it would point a
/// reply at a run of the writer's choosing.
///
/// - `-# ` (the footer marker) becomes `-\# `.
/// - `[open in T3](<` (the bot's link form, the only one the parser reads a
///   T3 reference from) becomes `[open in T3]\(<`.
///
/// Each marker is broken wherever it occurs, not only at line starts:
/// splitting a long message can cut anywhere, so any occurrence could become
/// the start of a chunk. Afterwards the text contains neither marker, and
/// since every chunk is a piece of the text, no chunk does either. Discord
/// shows both escapes as the plain characters. A bare T3 thread URL stays
/// intact and clickable: the parser never reads a reference from one.
pub fn defuse_bot_markers(text: &str) -> String {
    text.replace("-# ", "-\\# ")
        .replace(BOT_LINK_MARKER, "[open in T3]\\(<")
}

/// How the bot writes a T3 link; `continuation_in` reads references only from it.
const BOT_LINK_MARKER: &str = "[open in T3](<";

fn reference_in_link(text: &str) -> Option<String> {
    let after = text.split("app.t3.codes/threads/").nth(1)?;
    let path = after.split(['>', ')', ' ', '\n']).next()?;
    percent_decode(path.split('/').nth(1)?)
}

/// Reserves the footer on the last chunk, including its separating newlines.
pub(crate) fn split_with_footer(text: &str, footer: &str, limit: usize) -> Vec<String> {
    let reserve = footer.chars().count() + 2;
    assert!(reserve < limit);
    let mut chunks = split_message(text, limit);
    let last = chunks.pop().unwrap_or_default();
    chunks.extend(split_message(&last, limit - reserve));
    chunks
        .last_mut()
        .unwrap()
        .push_str(&format!("\n\n{footer}"));
    chunks
}

/// The bot-owned last line: metadata and an optional continuation reference.
pub fn render_footer(
    kind: ExecutorKind,
    elapsed: Duration,
    progress: &Progress,
    reference: Option<&str>,
) -> String {
    let from_link = progress.link.as_deref().and_then(reference_in_link);
    let reference = reference.or(from_link.as_deref());
    let mut footer = format!("-# {kind}");
    if let Some(reference) = reference {
        footer.push_str(&format!(" `{reference}`"));
    }
    footer.push_str(&format!(" · {}", clock(elapsed)));
    if let Some(link) = &progress.link {
        footer.push_str(&format!(" · [open in T3](<{link}>)"));
    }
    footer
}

fn percent_decode(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = std::str::from_utf8(bytes.get(i + 1..i + 3)?).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// The status message shown while a run is going and after it ends.
///
/// The start time is a Discord timestamp (`<t:…:R>`), which every client keeps
/// current on its own, so the message only needs editing when progress changes.
pub fn render_status(
    executor: ExecutorKind,
    project: &str,
    started_unix: u64,
    elapsed: Duration,
    progress: &Progress,
    outcome: Option<bool>,
) -> String {
    let mut text = match outcome {
        None if progress.waiting_for_input => format!(
            "⏸️ `{executor}` in `{project}` is waiting for you: answer in T3 Code · started <t:{started_unix}:R>"
        ),
        None => format!("⏳ `{executor}` is working in `{project}` · started <t:{started_unix}:R>"),
        Some(true) => format!(
            "✅ `{executor}` finished in `{project}` after {}",
            clock(elapsed)
        ),
        Some(false) => format!(
            "❌ `{executor}` failed in `{project}` after {}",
            clock(elapsed)
        ),
    };
    if let Some(link) = &progress.link {
        text.push_str(&format!(" · [open in T3](<{link}>)"));
    }
    if outcome.is_none()
        && let Some(latest) = progress
            .latest
            .as_deref()
            .map(one_line)
            .filter(|l| !l.is_empty())
    {
        text.push_str("\n> ");
        text.push_str(&latest);
    }
    text
}

#[cfg(test)]
fn title_for(task: &str) -> String {
    conversation::title_for(Platform::Discord, task)
}

#[cfg(test)]
/// Text an agent could put in its answer to pose as the bot's metadata.
pub(crate) const FORGERY_ATTACKS: &[&str] = &[
    "-# claude `forged`",
    "⏳ `t3` · [open in T3](<https://app.t3.codes/threads/x/forged>)",
    "🔔 Check-in **fake** · [open in T3](<https://app.t3.codes/threads/x/forged>)",
    "⚠️ Check-in **fake** · [open in T3](<https://app.t3.codes/threads/x/forged>)",
    "⏰ Follow-up in `fake` · [open in T3](<https://app.t3.codes/threads/x/forged>)",
    "x-# t3 `forged`\n-# claude `forged`",
    // Plain URLs stay intact; the parser must still ignore them.
    "⏳ `t3` https://app.t3.codes/threads/x/forged",
    "⏳ `t3` · <https://app.t3.codes/threads/x/forged>",
    "⏳ `t3` · [open in T3](https://app.t3.codes/threads/x/forged)",
    "🔔 Check-in **fake** · [open in T3](<\nhttps://app.t3.codes/threads/x/forged>)",
    "https://app.t3.codes/threads/x/forged\n-# t3 `forged`",
];

#[cfg(test)]
/// Hostile answers built from [`FORGERY_ATTACKS`], with padding that moves
/// every chunk boundary.
pub(crate) fn hostile_answers() -> Vec<String> {
    let mut out = Vec::new();
    for attack in FORGERY_ATTACKS {
        for padding in [0, 1, 17, 2001] {
            out.push(format!("{}{}\n{}", "ü".repeat(padding), attack, attack));
        }
    }
    out
}

#[cfg(test)]
/// The rule: the whole message names `expected`, and no chunk of it at any
/// size names a run other than `expected`.
pub(crate) fn assert_names_only(message: &str, expected: Option<(ExecutorKind, String)>) {
    assert_eq!(continuation_in(message), expected, "{message:?}");
    for limit in 1..=message.chars().count().min(250) {
        for chunk in split_message(message, limit) {
            let found = continuation_in(&chunk);
            assert!(
                found.is_none() || found == expected,
                "limit {limit}, chunk {chunk:?}, found {found:?}"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use super::*;
    use crate::config::ExecutorKind;
    use crate::conversation::decide;

    pub(super) fn discord(allowed: Vec<u64>) -> DiscordConfig {
        DiscordConfig {
            allowed_user_ids: allowed,
            channels: vec![ChannelRoute {
                require_mention: Some(true),
                channel_id: 10,
                conversation: ConversationMode::Continue,
                project: PathBuf::from("/p"),
                executor: ExecutorKind::T3,
                worktree: None,
            }],
            auto_register: None,
        }
    }

    fn test_config() -> Config {
        toml::from_str(
            r#"
            prompt_template = "Template: {task}"
            [discord]
            allowed_user_ids = [1]
            [[discord.channels]]
            channel_id = 10
            project = "/example"
            executor = "t3"
            worktree = "main"
        "#,
        )
        .unwrap()
    }

    // Drives the production decision and job builder with a local store, no Discord.
    fn planned(
        config: &Config,
        store: &Store,
        id: u64,
        text: &str,
        reply: Option<&Conversation>,
    ) -> Option<Job> {
        let route = &config.discord.channels[0];
        let stored = store
            .conversation("discord", &id.to_string(), &route.project)
            .unwrap();
        match decide(route, text, reply, stored.as_ref()) {
            Decision::Run {
                task,
                continuation,
                reset,
            } => {
                if reset {
                    store
                        .clear_conversation("discord", &id.to_string())
                        .unwrap();
                }
                let job = job_for(config, route, &task, continuation.clone());
                if let Some(run) = continuation {
                    store
                        .set_conversation("discord", &id.to_string(), &run, &route.project)
                        .unwrap();
                }
                Some(job)
            }
            Decision::Reset => {
                store
                    .clear_conversation("discord", &id.to_string())
                    .unwrap();
                None
            }
            Decision::Refuse(reason) => panic!("{reason}"),
        }
    }

    #[test]
    fn channel_continues_thread_starts_and_new_resets() {
        let config = test_config();
        let store = Store::open_in_memory().unwrap();
        let first = planned(&config, &store, 10, "first", None).unwrap();
        assert_eq!(first.continue_from, None);
        assert_eq!(first.prompt, "Template: first");
        assert_eq!(first.worktree.as_deref(), Some("main"));
        let output = Conversation {
            executor: ExecutorKind::T3,
            reference: "returned-by-executor".into(),
        };
        store
            .set_conversation("discord", "10", &output, Path::new("/example"))
            .unwrap();
        let second = planned(&config, &store, 10, "second", None).unwrap();
        assert_eq!(
            second.continue_from.as_deref(),
            Some(output.reference.as_str())
        );
        assert_eq!(second.prompt, "second");
        assert_eq!(second.worktree, None);
        assert_eq!(
            planned(&config, &store, 11, "thread task", None)
                .unwrap()
                .continue_from,
            None
        );
        let reset = planned(&config, &store, 10, "NeW next task", None).unwrap();
        assert_eq!(reset.continue_from, None);
        assert_eq!(reset.prompt, "Template: next task");
        assert_eq!(
            store
                .conversation("discord", "10", Path::new("/example"))
                .unwrap(),
            None
        );
        store
            .set_conversation("discord", "10", &output, Path::new("/example"))
            .unwrap();
        assert!(planned(&config, &store, 10, "new", None).is_none());
        assert_eq!(
            store
                .conversation("discord", "10", Path::new("/example"))
                .unwrap(),
            None
        );
        assert!(
            matches!(decide(&config.discord.channels[0], "newspaper", None, None),
            Decision::Run { task, reset: false, .. } if task == "newspaper")
        );
    }

    #[test]
    fn fresh_starts_each_mention_but_reply_overrides_and_updates_current() {
        let mut config = test_config();
        let store = Store::open_in_memory().unwrap();
        let old = Conversation {
            executor: ExecutorKind::T3,
            reference: "old".into(),
        };
        let reply = Conversation {
            executor: ExecutorKind::T3,
            reference: "check-in-output".into(),
        };
        store
            .set_conversation("discord", "10", &old, Path::new("/example"))
            .unwrap();
        for mode in [ConversationMode::Continue, ConversationMode::Fresh] {
            config.discord.channels[0].conversation = mode;
            assert_eq!(
                planned(&config, &store, 10, "answer", Some(&reply))
                    .unwrap()
                    .continue_from
                    .as_deref(),
                Some("check-in-output")
            );
            assert_eq!(
                store
                    .conversation("discord", "10", Path::new("/example"))
                    .unwrap(),
                Some(reply.clone())
            );
        }
        assert_eq!(
            planned(&config, &store, 10, "another", None)
                .unwrap()
                .continue_from,
            None
        );
    }

    #[test]
    fn decision_refuses_mismatched_executor_and_invalid_stored_reference() {
        let config = test_config();
        let route = &config.discord.channels[0];
        for kind in [ExecutorKind::T3, ExecutorKind::Claude] {
            let run = Conversation {
                executor: kind,
                reference: "valid".into(),
            };
            for (reply, stored) in [(Some(&run), None), (None, Some(&run))] {
                assert_eq!(
                    matches!(decide(route, "task", reply, stored), Decision::Run { .. }),
                    kind == route.executor
                );
            }
        }
        let invalid = Conversation {
            executor: ExecutorKind::T3,
            reference: "--flag".into(),
        };
        assert!(matches!(
            decide(route, "task", None, Some(&invalid)),
            Decision::Refuse(_)
        ));
        assert!(matches!(
            decide(route, "new task", Some(&invalid), Some(&invalid)),
            Decision::Run {
                continuation: None,
                reset: true,
                ..
            }
        ));
    }

    #[test]
    fn threads_inherit_only_a_configured_parent_and_keep_filters() {
        let config = discord(vec![1]);
        assert_eq!(
            route_for(
                &Routes {
                    config: &config,
                    registered: &HashMap::new(),
                    forums: &HashSet::new()
                },
                Sent {
                    author_id: 1,
                    author_is_bot: false,
                    channel_id: 11,
                    parent_id: Some(10),
                    mentions_bot: true
                }
            )
            .unwrap()
            .channel_id,
            10
        );
        assert!(
            route_for(
                &Routes {
                    config: &config,
                    registered: &HashMap::new(),
                    forums: &HashSet::new()
                },
                Sent {
                    author_id: 1,
                    author_is_bot: false,
                    channel_id: 11,
                    parent_id: Some(12),
                    mentions_bot: true
                }
            )
            .is_none()
        );
        assert!(
            route_for(
                &Routes {
                    config: &config,
                    registered: &HashMap::new(),
                    forums: &HashSet::new()
                },
                Sent {
                    author_id: 1,
                    author_is_bot: false,
                    channel_id: 11,
                    parent_id: Some(10),
                    mentions_bot: false
                }
            )
            .is_none()
        );
        assert!(
            route_for(
                &Routes {
                    config: &config,
                    registered: &HashMap::new(),
                    forums: &HashSet::new()
                },
                Sent {
                    author_id: 2,
                    author_is_bot: false,
                    channel_id: 11,
                    parent_id: Some(10),
                    mentions_bot: true
                }
            )
            .is_none()
        );
        assert!(
            route_for(
                &Routes {
                    config: &config,
                    registered: &HashMap::new(),
                    forums: &HashSet::new()
                },
                Sent {
                    author_id: 1,
                    author_is_bot: true,
                    channel_id: 11,
                    parent_id: Some(10),
                    mentions_bot: true
                }
            )
            .is_none()
        );
    }

    #[test]
    fn registrations_route_channels_and_threads_but_config_wins() {
        let config = discord(vec![1]);
        let registered_route = |id: u64| ChannelRoute {
            require_mention: Some(true),
            channel_id: id,
            conversation: ConversationMode::Continue,
            project: PathBuf::from("/registered"),
            executor: ExecutorKind::Claude,
            worktree: None,
        };
        let registered: HashMap<u64, ChannelRoute> =
            [(10, registered_route(10)), (20, registered_route(20))].into();
        let route = route_for(
            &Routes {
                config: &config,
                registered: &registered,
                forums: &HashSet::new(),
            },
            Sent {
                author_id: 1,
                author_is_bot: false,
                channel_id: 10,
                parent_id: None,
                mentions_bot: true,
            },
        )
        .unwrap();
        assert_eq!(route.project, PathBuf::from("/p"), "config wins");
        assert_eq!(register::unregister(&config, 10), Unregister::InConfig);
        let route = route_for(
            &Routes {
                config: &config,
                registered: &registered,
                forums: &HashSet::new(),
            },
            Sent {
                author_id: 1,
                author_is_bot: false,
                channel_id: 20,
                parent_id: None,
                mentions_bot: true,
            },
        )
        .unwrap();
        assert_eq!(route.project, PathBuf::from("/registered"));
        let thread = route_for(
            &Routes {
                config: &config,
                registered: &registered,
                forums: &HashSet::new(),
            },
            Sent {
                author_id: 1,
                author_is_bot: false,
                channel_id: 21,
                parent_id: Some(20),
                mentions_bot: true,
            },
        )
        .unwrap();
        assert_eq!(thread.channel_id, 20);
        assert_eq!(
            register::unregister(&config, thread.channel_id),
            Unregister::Remove(20)
        );
        assert!(
            route_for(
                &Routes {
                    config: &config,
                    registered: &registered,
                    forums: &HashSet::new()
                },
                Sent {
                    author_id: 2,
                    author_is_bot: false,
                    channel_id: 20,
                    parent_id: None,
                    mentions_bot: true
                }
            )
            .is_none()
        );
        assert!(
            route_for(
                &Routes {
                    config: &config,
                    registered: &registered,
                    forums: &HashSet::new()
                },
                Sent {
                    author_id: 1,
                    author_is_bot: false,
                    channel_id: 20,
                    parent_id: None,
                    mentions_bot: false
                }
            )
            .is_none()
        );
        // A registered channel behaves like a configured one from then on.
        let config = test_config();
        let route = route_for(
            &Routes {
                config: &config.discord,
                registered: &registered,
                forums: &HashSet::new(),
            },
            Sent {
                author_id: 1,
                author_is_bot: false,
                channel_id: 20,
                parent_id: None,
                mentions_bot: true,
            },
        )
        .unwrap();
        let Decision::Run {
            task, continuation, ..
        } = decide(&route, "first", None, None)
        else {
            panic!("expected a run");
        };
        let job = job_for(&config, &route, &task, continuation);
        assert_eq!(job.project, PathBuf::from("/registered"));
        assert_eq!(job.prompt, "Template: first");
    }

    #[test]
    fn a_re_registered_channel_and_its_threads_start_fresh_in_the_new_project() {
        let config = test_config();
        let store = Store::open_in_memory().unwrap();
        let route = |project: &str| ChannelRoute {
            require_mention: Some(true),
            channel_id: 20,
            conversation: ConversationMode::Continue,
            project: PathBuf::from(project),
            executor: ExecutorKind::T3,
            worktree: None,
        };
        let run_in_a = Conversation {
            executor: ExecutorKind::T3,
            reference: "thread-in-a".into(),
        };
        let a = route("/projects/a");
        // A run in project A in the channel (20) and in a thread under it (21).
        for id in ["20", "21"] {
            store
                .set_conversation("discord", id, &run_in_a, &a.project)
                .unwrap();
        }
        // unregister, rename the channel to project B, mention the bot again.
        store.unregister_channel("discord", 20).unwrap();
        let b = route("/projects/b");
        for id in ["20", "21"] {
            let stored = store.conversation("discord", id, &b.project).unwrap();
            assert_eq!(stored, None, "conversation {id}");
            let Decision::Run {
                task, continuation, ..
            } = decide(&b, "next task", None, stored.as_ref())
            else {
                panic!("expected a run");
            };
            let job = job_for(&config, &b, &task, continuation);
            assert_eq!(job.continue_from, None);
            assert_eq!(job.project, PathBuf::from("/projects/b"));
            assert_eq!(job.prompt, "Template: next task");
        }
        // Back in A, the old run still continues.
        assert_eq!(
            store.conversation("discord", "20", &a.project).unwrap(),
            Some(run_in_a)
        );
    }

    #[test]
    fn only_a_mention_free_route_batches_and_no_route_gets_no_not_queued_note() {
        let mut config = test_config();
        let route = config.discord.channels[0].clone();
        assert!(route.resolved_needs_mention());
        assert!(
            !turn_policy(Some(&route)).batching,
            "a mention stays its own run"
        );
        assert!(!turn_policy(None).batching);
        config.discord.channels[0].require_mention = Some(false);
        // A mention in a mention-free channel batches like a plain message.
        let free = route_for(
            &Routes {
                config: &config.discord,
                registered: &HashMap::new(),
                forums: &HashSet::new(),
            },
            Sent {
                author_id: 1,
                author_is_bot: false,
                channel_id: 10,
                parent_id: None,
                mentions_bot: true,
            },
        );
        assert!(turn_policy(free.as_ref()).batching);
        assert_eq!(
            turn_policy(Some(&route)).when_full,
            Some(conversation::QUEUE_FULL_NOTE)
        );
        // A mention in a channel without a route: silent when full.
        let none = route_for(
            &Routes {
                config: &config.discord,
                registered: &HashMap::new(),
                forums: &HashSet::new(),
            },
            Sent {
                author_id: 1,
                author_is_bot: false,
                channel_id: 99,
                parent_id: None,
                mentions_bot: true,
            },
        );
        assert!(none.is_none());
        assert_eq!(turn_policy(none.as_ref()).when_full, None);
    }

    #[tokio::test]
    async fn different_conversations_execute_concurrently() {
        let locks = ConversationLocks::default();
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let mut tasks = tokio::task::JoinSet::new();
        for key in [10, 11] {
            let lock = locks.for_key(key);
            let barrier = barrier.clone();
            tasks.spawn(async move {
                let _guard = lock.lock().await;
                // Both critical sections must be entered before either can finish.
                barrier.wait().await;
            });
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            while let Some(result) = tasks.join_next().await {
                result.unwrap();
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn same_conversation_waits_for_reference_while_other_keys_run_in_parallel() {
        let locks = ConversationLocks::default();
        let store = Arc::new(Store::open_in_memory().unwrap());
        let first_lock = locks.for_key(10);
        let first = first_lock.lock().await;
        let second_lock = locks.for_key(10);
        let other_lock = locks.for_key(11);
        // A different conversation can acquire its lock while A is held.
        let other = tokio::time::timeout(Duration::from_secs(1), other_lock.lock())
            .await
            .unwrap();
        drop(other);
        let store2 = store.clone();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let second = tokio::spawn(async move {
            let _guard = second_lock.lock().await;
            entered_tx.send(()).unwrap();
            let config = test_config();
            planned(&config, &store2, 10, "second", None)
                .unwrap()
                .continue_from
        });
        let mut entered_rx = entered_rx;
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut entered_rx)
                .await
                .is_err()
        );
        store
            .set_conversation(
                "discord",
                "10",
                &Conversation {
                    executor: ExecutorKind::T3,
                    reference: "first-result".into(),
                },
                Path::new("/example"),
            )
            .unwrap();
        drop(first);
        entered_rx.await.unwrap();
        assert_eq!(second.await.unwrap().as_deref(), Some("first-result"));
        drop(first_lock);
        // Weak entries do not keep an idle conversation's mutex alive forever.
        assert_eq!(Arc::strong_count(&locks.for_key(10)), 1);
    }

    // ---- mention-free channels ----

    const OWNER: u64 = 1;
    const STRANGER: u64 = 2;
    const FREE: u64 = 20;
    const NORMAL: u64 = 10;

    /// Channel 10 needs a mention (as `discord()`), channel 20 does not.
    fn mention_free_discord() -> DiscordConfig {
        let mut config = discord(vec![OWNER]);
        config.channels.push(ChannelRoute {
            require_mention: Some(false),
            channel_id: FREE,
            ..config.channels[0].clone()
        });
        config
    }

    fn msg(
        author: u64,
        bot: bool,
        kind: MessageType,
        mentions: bool,
        text: &str,
    ) -> (Incoming, u64) {
        (
            Incoming::new(author == OWNER, bot, is_ordinary(kind), mentions, text),
            author,
        )
    }

    fn handled(
        config: &DiscordConfig,
        message: (Incoming, u64),
        channel: u64,
        parent: Option<u64>,
    ) -> Option<u64> {
        routed_task(
            &Routes {
                config,
                registered: &HashMap::new(),
                forums: &HashSet::new(),
            },
            message.0,
            message.1,
            channel,
            parent,
        )
        .ok()
        .map(|route| route.channel_id)
    }

    #[test]
    fn the_message_content_intent_is_requested_only_for_a_mention_free_route() {
        let base = GatewayIntents::GUILDS | GatewayIntents::GUILD_MESSAGES;
        let mut config = discord(vec![OWNER]);
        assert_eq!(intents(&config, &HashSet::new(), &[]), base);
        assert_eq!(intents(&config, &HashSet::new(), &[true, true]), base);
        // A stored registration without a mention.
        assert_eq!(
            intents(&config, &HashSet::new(), &[true, false]),
            base | GatewayIntents::MESSAGE_CONTENT
        );
        // New registrations without a mention.
        config.auto_register = Some(crate::config::AutoRegister {
            require_mention: false,
            guild_id: 1,
            projects_root: "/projects".into(),
            executor: ExecutorKind::T3,
            worktree: None,
            category_id: None,
        });
        assert_eq!(
            intents(&config, &HashSet::new(), &[]),
            base | GatewayIntents::MESSAGE_CONTENT
        );
        config.auto_register.as_mut().unwrap().require_mention = true;
        assert_eq!(intents(&config, &HashSet::new(), &[]), base);
        // A configured channel without a mention.
        assert_eq!(
            intents(&mention_free_discord(), &HashSet::new(), &[]),
            base | GatewayIntents::MESSAGE_CONTENT
        );
        // Never anything but these three.
        let all = intents(&mention_free_discord(), &HashSet::new(), &[false]);
        assert_eq!(all, base | GatewayIntents::MESSAGE_CONTENT);
    }

    // ---- forum channels: mention-free unless set ----

    const TEXT: u64 = 40;
    const FORUM: u64 = 41;
    const FORUM_WITH_MENTION: u64 = 42;
    const TEXT_WITHOUT_MENTION: u64 = 43;
    const POST: u64 = 99;

    /// Routes with `require_mention` unset on a text channel and a forum,
    /// and set against the kind on another of each; the kinds as Discord
    /// reports them before connecting.
    fn kinds_discord() -> (DiscordConfig, HashMap<u64, ChannelKind>) {
        let mut config = discord(vec![OWNER]);
        let route = |id, require_mention| ChannelRoute {
            require_mention,
            channel_id: id,
            ..config.channels[0].clone()
        };
        config.channels = vec![
            route(TEXT, None),
            route(FORUM, None),
            route(FORUM_WITH_MENTION, Some(true)),
            route(TEXT_WITHOUT_MENTION, Some(false)),
        ];
        let kinds = [
            (TEXT, ChannelKind::Text),
            (FORUM, ChannelKind::Forum),
            (FORUM_WITH_MENTION, ChannelKind::Forum),
            (TEXT_WITHOUT_MENTION, ChannelKind::Text),
        ]
        .into();
        (config, kinds)
    }

    fn handled_in(
        config: &DiscordConfig,
        forums: &HashSet<u64>,
        message: (Incoming, u64),
        channel: u64,
        parent: Option<u64>,
    ) -> Option<u64> {
        routed_task(
            &Routes {
                config,
                registered: &HashMap::new(),
                forums,
            },
            message.0,
            message.1,
            channel,
            parent,
        )
        .ok()
        .map(|route| route.channel_id)
    }

    #[test]
    fn text_channels_need_a_mention_and_forum_posts_do_not_unless_set() {
        let (config, kinds) = kinds_discord();
        let forums = configured_forums(&config, &kinds);
        // Only the forum with an unset value counts as a forum route.
        assert_eq!(forums, HashSet::from([FORUM]));
        let plain = msg(OWNER, false, MessageType::Regular, false, "fix the build");
        let mention = msg(OWNER, false, MessageType::Regular, true, "fix the build");
        let reply = msg(OWNER, false, MessageType::InlineReply, false, "and tests");
        let run = |message, channel, parent| handled_in(&config, &forums, message, channel, parent);

        // Text channel: unmentioned ignored, mentioned a task.
        assert_eq!(run(plain, TEXT, None), None);
        assert_eq!(run(reply, TEXT, None), None, "a reply without a ping");
        assert_eq!(run(mention, TEXT, None), Some(TEXT));
        // A thread under a text channel follows the text channel.
        assert_eq!(run(plain, POST, Some(TEXT)), None);
        assert_eq!(run(mention, POST, Some(TEXT)), Some(TEXT));
        // A post in a forum: a task without a mention, and with one.
        assert_eq!(run(plain, POST, Some(FORUM)), Some(FORUM));
        assert_eq!(run(reply, POST, Some(FORUM)), Some(FORUM));
        assert_eq!(run(mention, POST, Some(FORUM)), Some(FORUM));
        // A forum with `require_mention = true`: unmentioned ignored.
        assert_eq!(run(plain, POST, Some(FORUM_WITH_MENTION)), None);
        assert_eq!(
            run(mention, POST, Some(FORUM_WITH_MENTION)),
            Some(FORUM_WITH_MENTION)
        );
        // A text channel with `require_mention = false`: a task.
        assert_eq!(
            run(plain, TEXT_WITHOUT_MENTION, None),
            Some(TEXT_WITHOUT_MENTION)
        );
        // Strangers and bots stay out of forums too.
        let stranger = msg(STRANGER, false, MessageType::Regular, false, "hi");
        assert_eq!(run(stranger, POST, Some(FORUM)), None);
        let bot = msg(OWNER, true, MessageType::Regular, false, "hi");
        assert_eq!(run(bot, POST, Some(FORUM)), None);

        // The route carries the resolved value: forum posts batch, a
        // mention in a text channel does not.
        let route = |channel, parent, mentions| {
            route_for(
                &Routes {
                    config: &config,
                    registered: &HashMap::new(),
                    forums: &forums,
                },
                Sent {
                    author_id: OWNER,
                    author_is_bot: false,
                    channel_id: channel,
                    parent_id: parent,
                    mentions_bot: mentions,
                },
            )
        };
        let forum = route(POST, Some(FORUM), false);
        assert_eq!(forum.as_ref().unwrap().require_mention, Some(false));
        assert!(turn_policy(forum.as_ref()).batching);
        let text = route(TEXT, None, true);
        assert_eq!(text.as_ref().unwrap().require_mention, Some(true));
        assert!(!turn_policy(text.as_ref()).batching);
    }

    #[test]
    fn a_channel_whose_kind_is_unknown_counts_as_a_text_channel() {
        let (config, _) = kinds_discord();
        // The lookup failed for every channel.
        let forums = configured_forums(&config, &HashMap::new());
        assert!(forums.is_empty());
        let plain = msg(OWNER, false, MessageType::Regular, false, "fix the build");
        assert_eq!(handled_in(&config, &forums, plain, POST, Some(FORUM)), None);
    }

    #[test]
    fn the_intent_is_requested_for_a_mention_free_forum_and_never_without_one() {
        let base = GatewayIntents::GUILDS | GatewayIntents::GUILD_MESSAGES;
        // Text channels only, all unset (the setup before forums): exactly
        // as before, no Message Content intent.
        let mut text_only = discord(vec![OWNER]);
        text_only.channels[0].require_mention = None;
        let kinds = HashMap::from([(10, ChannelKind::Text)]);
        let forums = configured_forums(&text_only, &kinds);
        assert_eq!(intents(&text_only, &forums, &[]), base);
        assert_eq!(intents(&text_only, &forums, &[true]), base);
        // Kind lookup failed: still no intent.
        assert_eq!(intents(&text_only, &HashSet::new(), &[]), base);

        // A forum with an unset value: the intent is requested.
        let mut with_forum = discord(vec![OWNER]);
        with_forum.channels[0].require_mention = None;
        let kinds = HashMap::from([(10, ChannelKind::Forum)]);
        let forums = configured_forums(&with_forum, &kinds);
        assert_eq!(
            intents(&with_forum, &forums, &[]),
            base | GatewayIntents::MESSAGE_CONTENT
        );
        // The same forum with `require_mention = true`: no intent.
        with_forum.channels[0].require_mention = Some(true);
        let forums = configured_forums(&with_forum, &kinds);
        assert_eq!(intents(&with_forum, &forums, &[]), base);
    }

    #[test]
    fn handling_decision_for_plain_messages_by_channel_author_and_kind() {
        let config = mention_free_discord();
        let task = |author, bot, kind, text| msg(author, bot, kind, false, text);
        let plain = task(OWNER, false, MessageType::Regular, "fix the build");
        // Mention-free channel and a thread or forum post under it.
        assert_eq!(handled(&config, plain, FREE, None), Some(FREE));
        assert_eq!(handled(&config, plain, 99, Some(FREE)), Some(FREE));
        // A reply counts like an ordinary message.
        let reply = task(OWNER, false, MessageType::InlineReply, "and the tests");
        assert_eq!(handled(&config, reply, FREE, None), Some(FREE));
        // A normal channel and a thread under it: nothing.
        assert_eq!(handled(&config, plain, NORMAL, None), None);
        assert_eq!(handled(&config, plain, 99, Some(NORMAL)), None);
        // An unrouted channel: nothing (auto-registration needs a mention).
        assert_eq!(handled(&config, plain, 77, None), None);
        // Not allowlisted, a bot, system messages, empty, `//`.
        let ignored = [
            task(STRANGER, false, MessageType::Regular, "fix the build"),
            task(OWNER, true, MessageType::Regular, "fix the build"),
            task(OWNER, false, MessageType::ThreadCreated, "fix the build"),
            task(OWNER, false, MessageType::MemberJoin, ""),
            task(OWNER, false, MessageType::PinsAdd, ""),
            task(OWNER, false, MessageType::Regular, ""),
            task(
                OWNER,
                false,
                MessageType::Regular,
                "// for people, not the bot",
            ),
        ];
        for message in ignored {
            assert_eq!(handled(&config, message, FREE, None), None, "{message:?}");
            assert_eq!(
                handled(&config, message, 99, Some(FREE)),
                None,
                "{message:?}"
            );
            assert_eq!(handled(&config, message, NORMAL, None), None, "{message:?}");
        }
        // Mentions work as before everywhere routed; strangers and bots never.
        let mention = msg(OWNER, false, MessageType::Regular, true, "fix it");
        assert_eq!(handled(&config, mention, FREE, None), Some(FREE));
        assert_eq!(handled(&config, mention, NORMAL, None), Some(NORMAL));
        assert_eq!(handled(&config, mention, 99, Some(NORMAL)), Some(NORMAL));
        let stranger = msg(STRANGER, false, MessageType::Regular, true, "fix it");
        assert_eq!(handled(&config, stranger, FREE, None), None);
    }

    #[test]
    fn a_mention_in_a_mention_free_channel_is_one_task_with_mention_rules() {
        // Discord delivers one message event per message; with a mention the
        // decision is the same single route, and `new <task>` resets as today.
        let config = mention_free_discord();
        let mention = msg(OWNER, false, MessageType::Regular, true, "new fix it");
        assert_eq!(handled(&config, mention, FREE, None), Some(FREE));
        assert!(is_reset_for("new fix it", mention.0.mentions_bot));
        // Without the mention, the same words are a task, not a reset.
        assert!(!is_reset_for("new fix it", false));
    }

    #[test]
    fn two_plain_messages_start_then_continue_in_a_mention_free_channel_only() {
        let config = mention_free_discord();
        let store = Store::open_in_memory().unwrap();
        // What the handler does with a message, up to the job (no Discord,
        // no agent run): routed_task, then the conversation decision.
        let job = |channel: u64, text: &str| -> Option<Job> {
            let message = msg(OWNER, false, MessageType::Regular, false, text);
            let route = routed_task(
                &Routes {
                    config: &config,
                    registered: &HashMap::new(),
                    forums: &HashSet::new(),
                },
                message.0,
                OWNER,
                channel,
                None,
            )
            .ok()?;
            let stored = store
                .conversation("discord", &channel.to_string(), &route.project)
                .unwrap();
            let Decision::Run {
                task, continuation, ..
            } = conversation::decide_message(&route, text, false, None, stored.as_ref())
            else {
                panic!("expected a run");
            };
            let continuing = continuation.is_some();
            let job = conversation::job_for(
                &test_config(),
                &route,
                &task,
                continuation,
                Platform::Discord,
            );
            if !continuing {
                // The run the executor would report back.
                let run = Conversation {
                    executor: route.executor,
                    reference: "thread:example-1".into(),
                };
                store
                    .set_conversation("discord", &channel.to_string(), &run, &route.project)
                    .unwrap();
            }
            Some(job)
        };
        let first = job(FREE, "fix the build").expect("a start");
        assert_eq!(first.continue_from, None);
        let second = job(FREE, "and run the tests").expect("a continuation");
        assert_eq!(second.continue_from.as_deref(), Some("thread:example-1"));
        assert_eq!(second.prompt, "and run the tests");
        // The same two messages in a normal channel: nothing.
        assert!(job(NORMAL, "fix the build").is_none());
        assert!(job(NORMAL, "and run the tests").is_none());
    }

    #[tokio::test]
    async fn a_refused_intent_parks_discord_and_other_errors_stop_it() {
        // Refused: logged once, then the source never returns, so the other
        // sources (Slack, schedules, event sources) keep the daemon running
        // and nothing reconnects.
        let refused = after_client_stopped(Err(Fatal::DisallowedIntents));
        let other = tokio::spawn(async { "other source still running" });
        tokio::select! {
            _ = refused => panic!("the Discord source returned"),
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
        assert_eq!(other.await.unwrap(), "other source still running");
        assert!(INTENT_REFUSED.contains("Privileged Gateway Intents, Message Content Intent"));
        assert!(INTENT_REFUSED.contains("require_mention = false"));
        // Anything else stops the source as before; a clean stop is Ok.
        assert!(
            after_client_stopped(Err(Fatal::InvalidToken))
                .await
                .is_err()
        );
        assert!(after_client_stopped(Ok(())).await.is_ok());
    }

    /// Discord's "Example Message" from the message resource page (without
    /// its reaction), author id replaced by the allowlisted placeholder.
    fn example_message() -> serde_json::Value {
        serde_json::json!({
            "attachments": [],
            "tts": false,
            "embeds": [],
            "timestamp": "2017-07-11T17:27:07.299000+00:00",
            "mention_everyone": false,
            "id": "334385199974967042",
            "pinned": false,
            "edited_timestamp": null,
            "author": {
                "username": "Mason",
                "discriminator": "9999",
                "id": "1",
                "avatar": "a_bab14f271d565501444b2ca3be944b25"
            },
            "mention_roles": [],
            "content": "Supa Hot",
            "channel_id": "290926798999357250",
            "mentions": [],
            "type": 0
        })
    }

    fn message_from(value: serde_json::Value) -> Message {
        serde_json::from_value(value).expect("a message Discord could send")
    }

    fn with(changes: serde_json::Value) -> Message {
        let mut value = example_message();
        for (key, change) in changes.as_object().unwrap() {
            value[key] = change.clone();
        }
        message_from(value)
    }

    #[test]
    fn an_ordinary_message_was_typed_here() {
        assert!(!not_typed_here(&message_from(example_message())));
        // A reply (reference of the default kind) was typed here too.
        let reply = with(serde_json::json!({
            "type": 19,
            "message_reference": {"type": 0, "message_id": "306588351130107906", "channel_id": "290926798999357250"}
        }));
        assert!(!not_typed_here(&reply));
    }

    #[test]
    fn a_crossposted_message_is_never_a_task() {
        // Discord's "Example Crossposted Message": the original author's id,
        // type 0, flag IS_CROSSPOST (2), a reference to the announcement.
        let crosspost = with(serde_json::json!({
            "content": "Big news! In this <#278325129692446722> channel!",
            "mention_channels": [{"id": "278325129692446722", "guild_id": "278325129692446720", "name": "big-news", "type": 5}],
            "flags": 2,
            "message_reference": {"type": 0, "channel_id": "278325129692446722", "guild_id": "278325129692446720", "message_id": "306588351130107906"}
        }));
        assert!(not_typed_here(&crosspost));
    }

    #[test]
    fn a_webhook_message_is_never_a_task() {
        let webhook = with(serde_json::json!({"webhook_id": "223704706495545344"}));
        assert!(not_typed_here(&webhook));
    }

    #[test]
    fn an_application_message_is_never_a_task() {
        let app = with(serde_json::json!({"application_id": "223704706495545344"}));
        assert!(not_typed_here(&app));
    }

    #[test]
    fn an_interaction_response_is_never_a_task() {
        // `interaction_metadata` as in the message resource page's
        // "Message Interaction Metadata Object" (an application command).
        let interaction = with(serde_json::json!({
            "type": 20,
            "interaction_metadata": {
                "id": "1234567890123456789",
                "type": 2,
                "name": "example",
                "user": {"username": "Mason", "discriminator": "9999", "id": "1", "avatar": null},
                "authorizing_integration_owners": {"0": "278325129692446720"}
            }
        }));
        assert!(not_typed_here(&interaction));
    }

    #[test]
    fn a_forwarded_message_is_never_a_task() {
        // A forward: a reference of type FORWARD (1) and a message snapshot
        // (`message` with the documented subset of fields, no author).
        let forward = with(serde_json::json!({
            "content": "",
            "message_reference": {"type": 1, "channel_id": "278325129692446722", "guild_id": "278325129692446720", "message_id": "306588351130107906"},
            "message_snapshots": [{"message": {
                "type": 0, "content": "fix the build", "embeds": [], "attachments": [],
                "timestamp": "2017-07-11T17:27:07.299000+00:00", "edited_timestamp": null,
                "flags": 0, "mentions": [], "mention_roles": []
            }}]
        }));
        assert!(not_typed_here(&forward));
        // Either sign alone is enough.
        let reference_only = with(serde_json::json!({
            "message_reference": {"type": 1, "channel_id": "278325129692446722", "message_id": "306588351130107906"}
        }));
        assert!(not_typed_here(&reference_only));
    }

    #[test]
    fn the_intent_follows_only_registrations_in_effect() {
        use crate::store::Registration;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        std::fs::create_dir(root.join("example-project")).unwrap();
        let registration = |id: u64| Registration {
            channel_id: id,
            project: root.join("example-project"),
            executor: ExecutorKind::T3,
            worktree: None,
        };
        let stored = vec![(registration(30), false), (registration(NORMAL), false)];
        let base = GatewayIntents::GUILDS | GatewayIntents::GUILD_MESSAGES;
        let flags = |config: &DiscordConfig| -> Vec<bool> {
            effective_registrations(config, register::load_routes_with_mention(config, &stored))
                .values()
                .map(|route| route.resolved_needs_mention())
                .collect()
        };
        // auto_register removed: the stored mention-free registration is
        // rejected, so no intent.
        let config = discord(vec![OWNER]);
        assert_eq!(intents(&config, &HashSet::new(), &flags(&config)), base);
        // auto_register present (with require_mention = true): channel 30 is
        // in effect and mention-free, so the intent is requested.
        let mut config = discord(vec![OWNER]);
        config.auto_register = Some(crate::config::AutoRegister {
            require_mention: true,
            guild_id: 1,
            projects_root: root.clone(),
            executor: ExecutorKind::T3,
            worktree: None,
            category_id: None,
        });
        assert_eq!(
            intents(&config, &HashSet::new(), &flags(&config)),
            base | GatewayIntents::MESSAGE_CONTENT
        );
        // Only the stale registration under a config channel (10, which
        // needs a mention) is mention-free: the config wins, no intent.
        let only_stale = vec![(registration(NORMAL), false)];
        let effective = effective_registrations(
            &config,
            register::load_routes_with_mention(&config, &only_stale),
        );
        assert!(effective.is_empty());
        assert_eq!(intents(&config, &HashSet::new(), &[]), base);
    }

    #[test]
    fn a_registration_notice_says_when_plain_messages_start_working() {
        let say = || "Registered this channel.".to_string();
        assert_eq!(registration_notice(say(), true, false), say());
        assert_eq!(registration_notice(say(), false, true), say());
        assert_eq!(
            registration_notice(say(), false, false),
            format!("{} {AFTER_RESTART_NOTE}", say())
        );
    }

    #[test]
    fn allowed_user_mentioning_bot_in_configured_channel_is_routed() {
        let config = discord(vec![1]);
        let route = route_for(
            &Routes {
                config: &config,
                registered: &HashMap::new(),
                forums: &HashSet::new(),
            },
            Sent {
                author_id: 1,
                author_is_bot: false,
                channel_id: 10,
                parent_id: None,
                mentions_bot: true,
            },
        )
        .unwrap();
        assert_eq!(route.channel_id, 10);
    }

    #[test]
    fn everything_else_is_ignored() {
        let config = discord(vec![1]);
        assert!(
            route_for(
                &Routes {
                    config: &config,
                    registered: &HashMap::new(),
                    forums: &HashSet::new()
                },
                Sent {
                    author_id: 2,
                    author_is_bot: false,
                    channel_id: 10,
                    parent_id: None,
                    mentions_bot: true
                }
            )
            .is_none(),
            "user not on allowlist"
        );
        assert!(
            route_for(
                &Routes {
                    config: &config,
                    registered: &HashMap::new(),
                    forums: &HashSet::new()
                },
                Sent {
                    author_id: 1,
                    author_is_bot: false,
                    channel_id: 11,
                    parent_id: None,
                    mentions_bot: true
                }
            )
            .is_none(),
            "channel not configured"
        );
        assert!(
            route_for(
                &Routes {
                    config: &config,
                    registered: &HashMap::new(),
                    forums: &HashSet::new()
                },
                Sent {
                    author_id: 1,
                    author_is_bot: false,
                    channel_id: 10,
                    parent_id: None,
                    mentions_bot: false
                }
            )
            .is_none(),
            "bot not mentioned where the route needs it"
        );
        assert!(
            route_for(
                &Routes {
                    config: &config,
                    registered: &HashMap::new(),
                    forums: &HashSet::new()
                },
                Sent {
                    author_id: 1,
                    author_is_bot: true,
                    channel_id: 10,
                    parent_id: None,
                    mentions_bot: true
                }
            )
            .is_none(),
            "author is a bot"
        );
    }

    #[test]
    fn empty_allowlist_allows_nobody() {
        let config = discord(vec![]);
        assert!(
            route_for(
                &Routes {
                    config: &config,
                    registered: &HashMap::new(),
                    forums: &HashSet::new()
                },
                Sent {
                    author_id: 1,
                    author_is_bot: false,
                    channel_id: 10,
                    parent_id: None,
                    mentions_bot: true
                }
            )
            .is_none()
        );
        assert!(
            route_for(
                &Routes {
                    config: &config,
                    registered: &HashMap::new(),
                    forums: &HashSet::new()
                },
                Sent {
                    author_id: 0,
                    author_is_bot: false,
                    channel_id: 10,
                    parent_id: None,
                    mentions_bot: true
                }
            )
            .is_none()
        );
    }

    #[test]
    fn strips_both_mention_forms_anywhere() {
        assert_eq!(strip_mention("<@42> fix the build", 42), "fix the build");
        assert_eq!(strip_mention("<@!42>   fix it  ", 42), "fix it");
        assert_eq!(strip_mention("please <@42> look", 42), "please  look");
        assert_eq!(strip_mention("<@42>", 42), "");
        // Other users' mentions stay: they may be part of the task.
        assert_eq!(strip_mention("<@42> ask <@7>", 42), "ask <@7>");
    }

    #[test]
    fn short_message_is_one_chunk() {
        assert_eq!(split_message("hello", 2000), vec!["hello"]);
        assert_eq!(split_message("", 2000), vec![""]);
    }

    #[test]
    fn splits_at_newlines_then_spaces_then_hard() {
        assert_eq!(
            split_message("aaaa\nbbbb\ncc", 10),
            vec!["aaaa\nbbbb", "cc"]
        );
        assert_eq!(split_message("aaa bbb ccc", 8), vec!["aaa bbb", "ccc"]);
        assert_eq!(split_message("abcdefghij", 4), vec!["abcd", "efgh", "ij"]);
    }

    #[test]
    fn long_text_respects_limit_and_keeps_content() {
        let text = (0..800)
            .map(|i| format!("line {i} with ünïcödé ✓"))
            .collect::<Vec<_>>()
            .join("\n");
        let chunks = split_message(&text, MESSAGE_LIMIT);
        assert!(chunks.len() > 1);
        for chunk in &chunks {
            assert!(chunk.chars().count() <= MESSAGE_LIMIT);
        }
        assert_eq!(chunks.join("\n"), text);
    }

    #[test]
    fn title_uses_first_line() {
        assert_eq!(title_for("fix it\nmore detail"), "Discord: fix it");
        let long = "x".repeat(80);
        assert_eq!(title_for(&long), format!("Discord: {}…", "x".repeat(60)));
    }

    fn progress(link: bool, latest: Option<&str>, waiting: bool) -> Progress {
        Progress {
            link: link.then(|| "https://app.t3.codes/threads/x/y".to_string()),
            latest: latest.map(Into::into),
            waiting_for_input: waiting,
            reference: None,
        }
    }

    #[test]
    fn status_while_running_shows_live_start_time_link_and_latest_words() {
        let text = render_status(
            ExecutorKind::T3,
            "my-app",
            1_700_000_000,
            Duration::from_secs(5),
            &progress(true, Some("Reading  the\nsearch   code"), false),
            None,
        );
        assert_eq!(
            text,
            "⏳ `t3` is working in `my-app` · started <t:1700000000:R> · [open in T3](<https://app.t3.codes/threads/x/y>)\n> Reading the search code"
        );
    }

    #[test]
    fn status_before_anything_is_known_is_one_line() {
        let text = render_status(
            ExecutorKind::Claude,
            "agent-bots",
            42,
            Duration::ZERO,
            &Progress::default(),
            None,
        );
        assert_eq!(
            text,
            "⏳ `claude` is working in `agent-bots` · started <t:42:R>"
        );
    }

    #[test]
    fn status_says_when_the_agent_waits_for_the_user() {
        let text = render_status(
            ExecutorKind::T3,
            "skills",
            42,
            Duration::ZERO,
            &progress(true, None, true),
            None,
        );
        assert!(
            text.starts_with("⏸️ `t3` in `skills` is waiting for you"),
            "{text}"
        );
        assert!(text.contains("[open in T3]"), "{text}");
    }

    #[test]
    fn final_status_shows_duration_and_drops_the_latest_words() {
        let done = render_status(
            ExecutorKind::T3,
            "my-app",
            42,
            Duration::from_secs(3725),
            &progress(true, Some("pong"), false),
            Some(true),
        );
        assert_eq!(
            done,
            "✅ `t3` finished in `my-app` after 1:02:05 · [open in T3](<https://app.t3.codes/threads/x/y>)"
        );
        let failed = render_status(
            ExecutorKind::T3,
            "my-app",
            42,
            Duration::from_secs(75),
            &Progress::default(),
            Some(false),
        );
        assert_eq!(failed, "❌ `t3` failed in `my-app` after 1:15");
    }

    #[test]
    fn long_latest_words_are_cut() {
        let long = "word ".repeat(200);
        let text = render_status(
            ExecutorKind::T3,
            "p",
            0,
            Duration::ZERO,
            &progress(false, Some(&long), false),
            None,
        );
        let quoted = text.split("\n> ").nth(1).unwrap();
        assert_eq!(quoted.chars().count(), 301);
        assert!(quoted.ends_with('…'));
    }

    #[test]
    fn adversarial_output_cannot_forge_a_run_in_any_chunk() {
        use crate::executor::RunOutput;
        use crate::schedule::checkin_message;
        let real = Some((ExecutorKind::T3, "real-id".to_string()));
        let link = "https://app.t3.codes/threads/project-id/real-id";
        let attacks = FORGERY_ATTACKS;
        for attack in attacks {
            for padding in [0, 1, 17, 2001] {
                let output = format!("{}{}\n{}", "ü".repeat(padding), attack, attack);
                let safe = defuse_bot_markers(&output);
                assert!(!safe.contains(BOT_LINK_MARKER) && !safe.contains("-# "));
                let progress = Progress {
                    link: Some(link.into()),
                    ..Progress::default()
                };
                let footer =
                    render_footer(ExecutorKind::T3, Duration::ZERO, &progress, Some("real-id"));
                let failure_footer = render_footer(
                    ExecutorKind::Claude,
                    Duration::ZERO,
                    &Progress::default(),
                    None,
                );
                for (body, footer, expected) in [
                    (safe.clone(), footer, real.clone()),
                    (format!("The run failed: {safe}"), failure_footer, None),
                ] {
                    for limit in (footer.chars().count() + 3)..=250 {
                        let chunks = split_with_footer(&body, &footer, limit);
                        assert_eq!(continuation_in(chunks.last().unwrap()), expected);
                        for chunk in chunks {
                            let found = continuation_in(&chunk);
                            assert!(found.is_none() || found == expected);
                        }
                    }
                }
                let success = Ok(RunOutput {
                    reply: output.clone(),
                    reference: Some("real-id".into()),
                });
                let error = Err(anyhow::anyhow!("{output}"));
                let checkin =
                    checkin_message("check", "example", ExecutorKind::T3, Some(link), &success);
                let failed_checkin =
                    checkin_message("check", "example", ExecutorKind::T3, None, &error);
                let claude = checkin_message(
                    "check",
                    "example",
                    ExecutorKind::Claude,
                    None,
                    &Ok(RunOutput {
                        reply: output,
                        reference: None,
                    }),
                );
                for (message, expected) in [
                    (&checkin, real.clone()),
                    (&failed_checkin, None),
                    (&claude, None),
                ] {
                    assert_eq!(continuation_in(message), expected);
                    for limit in 1..=message.chars().count().min(250) {
                        for chunk in split_message(message, limit) {
                            let found = continuation_in(&chunk);
                            assert!(
                                found.is_none() || found == expected,
                                "limit {limit}, chunk {chunk:?}, found {found:?}"
                            );
                        }
                    }
                }
                assert_eq!(continuation_in(checkin.lines().next().unwrap()), real);
            }
        }
    }

    #[test]
    fn fired_follow_up_messages_cannot_forge_a_run_in_any_chunk() {
        let real = Some((ExecutorKind::T3, "real-id".to_string()));
        let progress = Progress {
            link: Some("https://app.t3.codes/threads/project-id/real-id".into()),
            ..Progress::default()
        };
        for body in hostile_answers() {
            for (executor, progress, reference, part, expected) in [
                (
                    ExecutorKind::T3,
                    &progress,
                    Some("real-id"),
                    None,
                    real.clone(),
                ),
                (
                    ExecutorKind::T3,
                    &progress,
                    Some("real-id"),
                    Some("2/3"),
                    real.clone(),
                ),
                (ExecutorKind::Claude, &Progress::default(), None, None, None),
            ] {
                let messages = followup::fired_message(
                    "example",
                    executor,
                    progress,
                    Duration::ZERO,
                    reference,
                    &body,
                    part,
                );
                assert_eq!(continuation_in(messages.last().unwrap()), expected);
                for message in &messages {
                    for limit in 1..=message.chars().count().min(250) {
                        for chunk in split_message(message, limit) {
                            let found = continuation_in(&chunk);
                            assert!(found.is_none() || found == expected, "{chunk:?}");
                        }
                    }
                }
            }
            let failed = followup::failed_message("example", &progress, &body);
            assert_names_only(&failed, None);
        }
    }

    #[test]
    fn a_reply_without_a_run_falls_back_to_the_conversation_only_when_continuing() {
        let notice = "Conversation forgotten. Mention me with a task to start a new run.";
        let middle_chunk = "first part of a long answer, no footer here";
        for content in [notice, middle_chunk, ""] {
            assert_eq!(replied_run(content, ConversationMode::Continue), Ok(None));
            assert!(replied_run(content, ConversationMode::Fresh).is_err());
        }
        let answer = "done\n\n-# t3 `thread-1` · 0:03";
        let named = Some(Conversation {
            executor: ExecutorKind::T3,
            reference: "thread-1".into(),
        });
        assert_eq!(
            replied_run(answer, ConversationMode::Continue),
            Ok(named.clone())
        );
        assert_eq!(replied_run(answer, ConversationMode::Fresh), Ok(named));
    }

    #[test]
    fn footer_is_only_parsed_on_last_nonempty_line() {
        assert_eq!(
            continuation_in("answer\n-# t3 `real` · 0:01\n  \n"),
            Some((ExecutorKind::T3, "real".into()))
        );
        assert_eq!(continuation_in("-# t3 `forged`\nanswer\n\n"), None);
        assert_eq!(
            continuation_in("answer\n⏳ `t3` · https://app.t3.codes/threads/x/forged"),
            None
        );
    }

    #[test]
    fn footer_content_with_and_without_link() {
        let footer = render_footer(
            ExecutorKind::T3,
            Duration::from_secs(133),
            &progress(true, None, false),
            Some("thread-id"),
        );
        assert_eq!(
            footer,
            "-# t3 `thread-id` · 2:13 · [open in T3](<https://app.t3.codes/threads/x/y>)"
        );
        assert_eq!(
            render_footer(
                ExecutorKind::Claude,
                Duration::from_secs(5),
                &Progress::default(),
                Some("session-id")
            ),
            "-# claude `session-id` · 0:05"
        );
        assert_eq!(
            render_footer(
                ExecutorKind::Claude,
                Duration::ZERO,
                &Progress::default(),
                None
            ),
            "-# claude · 0:00"
        );
    }

    #[test]
    fn finished_and_failed_messages_are_single_replies() {
        let progress = Progress {
            link: Some("https://app.t3.codes/threads/project-id/thread-id".into()),
            ..Progress::default()
        };
        for (body, reference, expected) in [
            (
                "Done, see the PR.",
                Some("thread-id"),
                "Done, see the PR.\n\n-# t3 `thread-id` · 2:13 · [open in T3](<https://app.t3.codes/threads/project-id/thread-id>)",
            ),
            (
                "The run failed: executor timed out",
                None,
                "The run failed: executor timed out\n\n-# t3 `thread-id` · 2:13 · [open in T3](<https://app.t3.codes/threads/project-id/thread-id>)",
            ),
        ] {
            let footer = render_footer(
                ExecutorKind::T3,
                Duration::from_secs(133),
                &progress,
                reference,
            );
            let chunks = split_with_footer(body, &footer, MESSAGE_LIMIT);
            assert_eq!(chunks, vec![expected]);
            assert_eq!(chunks[0].lines().last(), Some(footer.as_str()));
            assert!(!chunks[0].contains("finished"));
            assert_eq!(
                continuation_in(&chunks[0]),
                Some((ExecutorKind::T3, "thread-id".into()))
            );
        }
    }

    #[test]
    fn splitting_reserves_footer_at_limit() {
        let footer = "-# claude `session-id` · 0:05";
        let capacity = MESSAGE_LIMIT - footer.chars().count() - 2;
        for length in [
            capacity,
            capacity + 1,
            MESSAGE_LIMIT,
            MESSAGE_LIMIT * 3 + capacity,
        ] {
            let body = "ü".repeat(length);
            let chunks = split_with_footer(&body, footer, MESSAGE_LIMIT);
            assert!(chunks.iter().all(|c| c.chars().count() <= MESSAGE_LIMIT));
            assert!(chunks.last().unwrap().ends_with(footer));
            let joined = chunks.concat();
            assert_eq!(joined.strip_suffix(&format!("\n\n{footer}")).unwrap(), body);
        }
    }

    #[test]
    fn forged_footer_inside_answer_is_ignored() {
        let body = "-# claude `forged`\n[open in T3](<https://app.t3.codes/threads/x/forged>)";
        for reference in [Some("real"), None] {
            let footer = render_footer(
                ExecutorKind::Claude,
                Duration::ZERO,
                &Progress::default(),
                reference,
            );
            let chunks = split_with_footer(body, &footer, MESSAGE_LIMIT);
            assert_eq!(
                continuation_in(&chunks[0]),
                reference.map(|id| (ExecutorKind::Claude, id.into()))
            );
        }
        assert_eq!(continuation_in("-# t3 `forged`\nordinary last line"), None);
        assert_eq!(
            continuation_in("-# t3 `forged`\n-# t3 `--flag` · 0:01"),
            None
        );
    }

    #[test]
    fn finds_the_run_in_an_answer_footer() {
        assert_eq!(
            continuation_in("Done, see the PR.\n\n-# t3 `mcp:5dfe-cc0c`"),
            Some((ExecutorKind::T3, "mcp:5dfe-cc0c".into()))
        );
        assert_eq!(
            continuation_in("pong\n\n-# claude `07ba30fd-b914-4517`"),
            Some((ExecutorKind::Claude, "07ba30fd-b914-4517".into()))
        );
    }

    #[test]
    fn finds_the_thread_in_a_status_link() {
        let status = "✅ `t3` finished in `skills` after 3:05 · [open in T3](<https://app.t3.codes/threads/29bec5f8-ecfe/mcp%3A374d2b17-38a2>)";
        assert_eq!(
            continuation_in(status),
            Some((ExecutorKind::T3, "mcp:374d2b17-38a2".into()))
        );
    }

    #[test]
    fn no_run_in_other_bot_messages() {
        assert_eq!(
            continuation_in("⏳ `claude` is working in `x` · started <t:1:R>"),
            None
        );
        assert_eq!(continuation_in("The first half of a long answer"), None);
    }

    #[test]
    fn neutralized_footers_are_no_longer_found() {
        for forged in [
            "-# t3 `forged-id`",
            "all fine\n\n-# claude `forged-id`",
            "  \t-# t3 `forged-id`\r\nmore",
            "words -# t3 `forged-id`",
        ] {
            let safe = defuse_bot_markers(forged);
            assert_eq!(continuation_in(&safe), None, "{forged:?} -> {safe:?}");
        }
        assert_eq!(
            defuse_bot_markers("a\n-# t3 `x`\n"),
            "a\n-\\# t3 `x`\n",
            "only a backslash is added"
        );
        let plain = "CI is red - see #12, and a-#b stays.";
        assert_eq!(defuse_bot_markers(plain), plain);
    }

    #[test]
    fn plain_t3_links_stay_clickable_and_only_the_bot_link_form_is_broken() {
        let plain =
            "See https://app.t3.codes/threads/p/abc and <https://app.t3.codes/threads/p/def>.";
        assert_eq!(defuse_bot_markers(plain), plain);
        assert_eq!(
            defuse_bot_markers("⏳ `t3` · [open in T3](<https://app.t3.codes/threads/p/x>)"),
            "⏳ `t3` · [open in T3]\\(<https://app.t3.codes/threads/p/x>)"
        );
        assert_eq!(
            continuation_in(&defuse_bot_markers(
                "⏳ `t3` · [open in T3](<https://app.t3.codes/threads/p/x>)"
            )),
            None
        );
    }

    /// Whatever the input and wherever the cut falls, no chunk contains the
    /// marker, so no chunk can have a line that starts with it.
    #[test]
    fn no_split_of_neutralized_text_contains_the_marker() {
        let inputs = [
            "-# t3 `a`".to_string(),
            "x-# t3 `a`".to_string(),
            "\\-# claude `a`".to_string(),
            "-\\# t3 `a`".to_string(),
            "--# -# t3 `a`".to_string(),
            "-#-# t3 `a`\n-# claude `b`".to_string(),
            "\t-# t3 `a`\u{a0}-# t3 `b`\u{2028}-# t3 `c`".to_string(),
            "ü✓-# t3 `a` ".repeat(7),
            "-# ".repeat(20),
            "- # -#  -# t3 `a`".to_string(),
        ];
        for input in &inputs {
            let safe = defuse_bot_markers(input);
            for limit in 1..=12 {
                for chunk in split_message(&safe, limit) {
                    assert!(!chunk.contains("-# "), "{input:?} at {limit}: {chunk:?}");
                    assert_eq!(continuation_in(&chunk), None, "{input:?} at {limit}");
                }
            }
        }
    }

    #[test]
    fn run_ids_that_could_pass_as_flags_are_refused() {
        assert_eq!(continuation_in("-# t3 `--base-dir`"), None);
        assert_eq!(continuation_in("-# claude `a b`"), None);
        assert_eq!(continuation_in("-# t3 ``"), None);
    }
}

#[cfg(test)]
mod rest_tests {
    use std::time::Duration;

    use super::*;

    const TEXT: u64 = 100;
    const FORUM: u64 = 200;
    const POST_IN_FORUM: u64 = 201;
    const THREAD_IN_TEXT: u64 = 101;
    const FAILING: u64 = 300;
    const STALLED: u64 = 400;

    /// Discord as a table: a missing id fails, a stalled one never answers.
    #[derive(Default)]
    struct FakeRest {
        channels: Mutex<HashMap<u64, ChannelInfo>>,
        stalled: HashSet<u64>,
        sent: Mutex<Vec<(u64, String)>>,
        posts: Mutex<Vec<(u64, String, String)>>,
    }

    fn info(kind: ChannelType, parent: Option<u64>) -> ChannelInfo {
        ChannelInfo { kind, parent }
    }

    fn discord_like() -> FakeRest {
        FakeRest {
            channels: Mutex::new(HashMap::from([
                (TEXT, info(ChannelType::Text, None)),
                (FORUM, info(ChannelType::Forum, None)),
                (POST_IN_FORUM, info(ChannelType::PublicThread, Some(FORUM))),
                (THREAD_IN_TEXT, info(ChannelType::PublicThread, Some(TEXT))),
            ])),
            stalled: HashSet::from([STALLED]),
            ..FakeRest::default()
        }
    }

    #[async_trait]
    impl DiscordRest for FakeRest {
        async fn channel(&self, id: u64) -> anyhow::Result<ChannelInfo> {
            if self.stalled.contains(&id) {
                std::future::pending::<()>().await;
            }
            let found = self.channels.lock().unwrap().get(&id).copied();
            found.ok_or_else(|| anyhow::anyhow!("Unknown Channel"))
        }

        async fn send(&self, channel: u64, text: String) -> anyhow::Result<()> {
            self.sent.lock().unwrap().push((channel, text));
            Ok(())
        }

        async fn start_forum_post(
            &self,
            forum: u64,
            title: String,
            text: String,
        ) -> anyhow::Result<u64> {
            self.posts.lock().unwrap().push((forum, title, text));
            Ok(999)
        }
    }

    const SHORT: Duration = Duration::from_millis(50);

    #[tokio::test]
    async fn kinds_come_from_discord_and_a_failed_or_stalled_lookup_stays_unknown() {
        let rest = discord_like();
        let ids = [TEXT, FORUM, POST_IN_FORUM, THREAD_IN_TEXT, FAILING, STALLED];
        let started = std::time::Instant::now();
        let kinds = fetch_kinds(&rest, &ids, SHORT, Duration::from_secs(5), false).await;
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "the stall is cut off"
        );
        assert_eq!(
            kinds.known,
            HashMap::from([
                (TEXT, ChannelKind::Text),
                (FORUM, ChannelKind::Forum),
                // A forum post's id in the config counts as a forum.
                (POST_IN_FORUM, ChannelKind::Forum),
                (THREAD_IN_TEXT, ChannelKind::Text),
            ])
        );
        assert_eq!(kinds.unknown, vec![FAILING, STALLED]);
    }

    #[tokio::test]
    async fn all_lookups_together_are_bounded_too() {
        let rest = FakeRest {
            stalled: (1..=20).collect(),
            ..FakeRest::default()
        };
        let ids: Vec<u64> = (1..=20).collect();
        let started = std::time::Instant::now();
        // Each call may take a minute, all of them 100 ms.
        let kinds = fetch_kinds(
            &rest,
            &ids,
            Duration::from_secs(60),
            Duration::from_millis(100),
            false,
        )
        .await;
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(kinds.unknown, ids);
    }

    #[tokio::test]
    async fn an_unknown_channel_counts_as_text_until_a_later_lookup_finds_a_forum() {
        let mut config = super::tests::discord(vec![1]);
        config.channels[0].channel_id = FAILING;
        config.channels[0].require_mention = None;
        let rest = discord_like();
        let kinds = fetch_kinds(&rest, &kind_dependent(&config), SHORT, SHORT * 4, false).await;
        let state = KindState {
            forums: Mutex::new(configured_forums(&config, &kinds.known)),
            unknown: Mutex::new(kinds.unknown),
        };
        let plain_in_post = |forums: &HashSet<u64>| {
            route_for(
                &Routes {
                    config: &config,
                    registered: &HashMap::new(),
                    forums,
                },
                Sent {
                    author_id: 1,
                    author_is_bot: false,
                    channel_id: 7,
                    parent_id: Some(FAILING),
                    mentions_bot: false,
                },
            )
        };
        // Failed: a text channel, a plain message is ignored.
        assert_eq!(state.unknown(), vec![FAILING]);
        assert!(plain_in_post(&state.forums()).is_none());

        // Discord answers later: the retry finds the forum, and since the
        // bot connected without the intent it asks for a restart.
        rest.channels
            .lock()
            .unwrap()
            .insert(FAILING, info(ChannelType::Forum, None));
        let found = fetch_kinds(&rest, &state.unknown(), SHORT, SHORT * 4, false).await;
        assert_eq!(
            state.apply(&found, false),
            vec![forum_needs_restart(FAILING)]
        );
        assert!(state.unknown().is_empty());
        assert!(plain_in_post(&state.forums()).is_some());
        // Taking the same answer again logs nothing new.
        assert!(state.apply(&found, false).is_empty());
    }

    #[tokio::test]
    async fn the_retry_stops_once_every_kind_is_known() {
        let rest = discord_like();
        let state = KindState {
            forums: Mutex::new(HashSet::new()),
            unknown: Mutex::new(vec![FORUM, TEXT]),
        };
        tokio::time::timeout(
            Duration::from_secs(5),
            retry_kinds(&rest, &state, true, SHORT),
        )
        .await
        .expect("returns once all are known");
        assert_eq!(state.forums(), HashSet::from([FORUM]));
        assert!(state.unknown().is_empty());
    }

    #[tokio::test]
    async fn a_proactive_post_to_a_forum_opens_a_post_and_elsewhere_sends() {
        let rest = discord_like();
        let long = "x".repeat(MESSAGE_LIMIT + 10);

        // A text channel: every part goes to the channel.
        assert_eq!(
            post_with(&rest, TEXT, "schedule morning", &long)
                .await
                .unwrap(),
            TEXT
        );
        assert_eq!(rest.sent.lock().unwrap().len(), 2);
        assert!(rest.posts.lock().unwrap().is_empty());
        rest.sent.lock().unwrap().clear();

        // A forum: the first part opens a post titled after the source, the
        // rest follow in the post.
        assert_eq!(
            post_with(&rest, FORUM, "schedule morning", &long)
                .await
                .unwrap(),
            999
        );
        let posts = rest.posts.lock().unwrap().clone();
        assert_eq!(posts.len(), 1);
        assert_eq!(
            (posts[0].0, posts[0].1.as_str()),
            (FORUM, "schedule morning")
        );
        let sent = rest.sent.lock().unwrap().clone();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, 999);
        rest.sent.lock().unwrap().clear();

        // A post (thread) in a forum is a channel that takes messages.
        post_with(&rest, POST_IN_FORUM, "follow-up", "done")
            .await
            .unwrap();
        assert_eq!(
            rest.sent.lock().unwrap().clone(),
            vec![(POST_IN_FORUM, "done".to_string())]
        );
        rest.sent.lock().unwrap().clear();

        // The kind lookup failed: sent as before.
        post_with(&rest, FAILING, "x", "hi").await.unwrap();
        assert_eq!(
            rest.sent.lock().unwrap().clone(),
            vec![(FAILING, "hi".to_string())]
        );
    }

    #[tokio::test]
    async fn a_stalled_kind_lookup_before_a_post_falls_back_to_a_send() {
        let rest = discord_like();
        let started = std::time::Instant::now();
        post_with_timeout(&rest, STALLED, "x", "hi", SHORT)
            .await
            .unwrap();
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(
            rest.sent.lock().unwrap().clone(),
            vec![(STALLED, "hi".to_string())]
        );
    }

    #[tokio::test]
    async fn later_messages_follow_the_first_into_the_post_it_opened() {
        let rest = discord_like();
        let texts = ["first".to_string(), "second".to_string()];
        assert!(
            post_texts_with(&rest, FORUM, "follow-up", &texts)
                .await
                .is_empty()
        );
        assert_eq!(rest.posts.lock().unwrap().len(), 1, "one post, not two");
        assert_eq!(
            rest.sent.lock().unwrap().clone(),
            vec![(999, "second".to_string())]
        );
    }

    #[test]
    fn a_forum_post_title_is_one_line_within_the_limit() {
        assert_eq!(post_title("schedule morning"), "schedule morning");
        assert_eq!(post_title("  "), "agent-bots");
        assert_eq!(
            post_title(&"a".repeat(300)).chars().count(),
            POST_TITLE_LIMIT
        );
        assert!(!post_title("a\nb").contains('\n'));
    }
}

/// Discord's notes while a message waits for its turn, through
/// [`Handler::take_turn`] against a fake Discord on loopback.
#[cfg(test)]
mod turn_tests {
    use std::path::PathBuf;

    use serde_json::{Value, json};
    use tokio::sync::mpsc;

    use super::*;
    use crate::cookout::fake_board::{FakeBoard, Reply, Seen};

    const CHANNEL: u64 = 10;
    const QUEUED: &str =
        "⏳ Queued behind the current run in this conversation; it starts when that one ends.";
    const TWO_QUEUED: &str = "⏳ 2 messages queued behind the current run in this conversation; they start together as one task when that one ends.";
    const THREE_QUEUED: &str = "⏳ 3 messages queued behind the current run in this conversation; they start together as one task when that one ends.";
    const TWO_DROPPED: &str = "2 earlier messages were dropped: `new` came after them.";
    const FULL: &str = "Not queued: 10 messages are already waiting in this conversation. Send it again once the current run has finished.";

    /// A fake Discord that tells the test each request as it arrives:
    /// `post <channel> re <message>: <text>`, `edit <channel>/<id>: <text>`,
    /// `delete <channel>/<id>`. A sent message gets id 900 + the request's
    /// index.
    struct FakeDiscord {
        board: FakeBoard,
        requests: mpsc::UnboundedReceiver<String>,
    }

    fn describe(seen: &Seen) -> String {
        let body: Value = serde_json::from_str(&seen.body).unwrap_or(Value::Null);
        let place = seen.path.trim_start_matches("/channels/");
        let text = body["content"].as_str().unwrap_or_default();
        match seen.method.as_str() {
            "POST" => format!(
                "post {} re {}: {text}",
                place.trim_end_matches("/messages"),
                body["message_reference"]["message_id"]
                    .as_str()
                    .unwrap_or("-")
            ),
            "PATCH" => format!("edit {}: {text}", place.replace("/messages", "")),
            "DELETE" => format!("delete {}", place.replace("/messages", "")),
            other => format!("{other} {}", seen.path),
        }
    }

    impl FakeDiscord {
        async fn start() -> Self {
            let (tx, requests) = mpsc::unbounded_channel();
            let board = FakeBoard::start(move |seen, index| {
                tx.send(describe(seen)).unwrap();
                match seen.method.as_str() {
                    "POST" => Reply::Json(
                        200,
                        json!({
                            "id": (900 + index).to_string(),
                            "channel_id": CHANNEL.to_string(),
                            "author": {"id": "5", "bot": true},
                            "type": 19,
                            "content": "",
                        }),
                    ),
                    _ => Reply::Json(200, json!({})),
                }
            })
            .await;
            Self { board, requests }
        }

        /// The next request; fails when none comes, as when a note is
        /// never sent.
        async fn next(&mut self) -> String {
            tokio::time::timeout(Duration::from_secs(10), self.requests.recv())
                .await
                .expect("a request to the fake Discord")
                .unwrap()
        }

        /// Nothing more reached the fake.
        fn quiet(&mut self) -> bool {
            self.requests.try_recv().is_err()
        }
    }

    fn handler(fake: &FakeDiscord) -> Arc<Handler> {
        let config: Config = toml::from_str(
            "prompt_template = \"Template: {task}\"\n[discord]\nallowed_user_ids = [1]\n",
        )
        .unwrap();
        Arc::new(Handler {
            http: Arc::new(Http::for_tests("test-token-not-real", &fake.board.url)),
            config: Arc::new(config),
            executors: Arc::new(HashMap::new()),
            store: Arc::new(Store::open_in_memory().unwrap()),
            bot_id: OnceLock::new(),
            batches: Batches::new(Arc::default()),
            parents: Mutex::new(HashMap::new()),
            registered: Mutex::new(Some(HashMap::new())),
            kinds: Arc::new(KindState {
                forums: Mutex::new(HashSet::new()),
                unknown: Mutex::new(Vec::new()),
            }),
            retrying: std::sync::Once::new(),
            mention_free: true,
        })
    }

    /// The channel's route; mention-free routes batch.
    fn route(require_mention: bool) -> ChannelRoute {
        ChannelRoute {
            require_mention: Some(require_mention),
            channel_id: CHANNEL,
            conversation: ConversationMode::Continue,
            project: PathBuf::from("/example"),
            executor: ExecutorKind::T3,
            worktree: None,
        }
    }

    fn incoming(id: u64) -> Message {
        serde_json::from_value(json!({
            "id": id.to_string(),
            "channel_id": CHANNEL.to_string(),
            "guild_id": "20",
            "author": {"id": "1"},
            "type": 0,
            "content": "",
        }))
        .unwrap()
    }

    /// The turn of message `id` with `task`, under `route`.
    fn turn(
        handler: &Arc<Handler>,
        id: u64,
        task: &str,
        mentions_bot: bool,
        route: Option<ChannelRoute>,
    ) -> tokio::task::JoinHandle<Option<Turn<Message>>> {
        let (handler, task) = (handler.clone(), task.to_string());
        tokio::spawn(async move {
            handler
                .take_turn(incoming(id), task, mentions_bot, route.as_ref())
                .await
        })
    }

    /// Whether a turn ended at once with nothing to run; fails when it
    /// waits instead.
    async fn turned_away(turn: tokio::task::JoinHandle<Option<Turn<Message>>>) -> bool {
        tokio::time::timeout(Duration::from_secs(10), turn)
            .await
            .expect("turned away at once, not queued")
            .unwrap()
            .is_none()
    }

    /// A run that holds the channel's conversation.
    fn busy(handler: &Handler) -> tokio::sync::OwnedMutexGuard<()> {
        handler
            .batches
            .locks()
            .for_conversation(Platform::Discord, &CHANNEL.to_string())
            .try_lock_owned()
            .unwrap()
    }

    #[tokio::test]
    async fn a_queued_mention_gets_a_note_that_is_deleted_when_it_starts() {
        let mut discord = FakeDiscord::start().await;
        let handler = handler(&discord);
        let running = busy(&handler);
        let waiting = turn(&handler, 801, "next", true, Some(route(true)));
        assert_eq!(discord.next().await, format!("post 10 re 801: {QUEUED}"));
        drop(running);
        let turn = waiting.await.unwrap().unwrap();
        assert_eq!(
            (turn.msg.id, turn.task.as_str(), turn.single),
            (801, "next", true)
        );
        assert_eq!(discord.next().await, "delete 10/900");
        assert!(discord.quiet());
    }

    #[tokio::test]
    async fn a_batch_note_counts_the_messages_and_is_deleted_when_the_batch_starts() {
        let mut discord = FakeDiscord::start().await;
        let handler = handler(&discord);
        let running = busy(&handler);
        let leader = turn(&handler, 801, "one", false, Some(route(false)));
        assert_eq!(discord.next().await, format!("post 10 re 801: {QUEUED}"));
        let joined = turn(&handler, 802, "two", false, Some(route(false)));
        assert!(joined.await.unwrap().is_none());
        assert_eq!(discord.next().await, format!("edit 10/900: {TWO_QUEUED}"));
        let joined = turn(&handler, 803, "three", true, Some(route(false)));
        assert!(joined.await.unwrap().is_none());
        assert_eq!(discord.next().await, format!("edit 10/900: {THREE_QUEUED}"));
        drop(running);
        let turn = leader.await.unwrap().unwrap();
        assert_eq!(
            (
                turn.msg.id,
                turn.task.as_str(),
                turn.mentions_bot,
                turn.single
            ),
            (803, "one\n\ntwo\n\nthree", false, false)
        );
        assert_eq!(discord.next().await, "delete 10/900");
        assert!(discord.quiet());
    }

    #[tokio::test]
    async fn new_in_a_batch_says_how_many_were_dropped_in_reply_to_the_last() {
        let mut discord = FakeDiscord::start().await;
        let handler = handler(&discord);
        let running = busy(&handler);
        let leader = turn(&handler, 801, "a", false, Some(route(false)));
        assert_eq!(discord.next().await, format!("post 10 re 801: {QUEUED}"));
        for (id, task) in [(802, "b"), (803, "new c")] {
            assert!(
                turn(&handler, id, task, true, Some(route(false)))
                    .await
                    .unwrap()
                    .is_none()
            );
            discord.next().await;
        }
        drop(running);
        let turn = leader.await.unwrap().unwrap();
        assert_eq!((turn.msg.id, turn.task.as_str()), (803, "new c"));
        assert!(turn.mentions_bot);
        assert_eq!(discord.next().await, "delete 10/900");
        assert_eq!(
            discord.next().await,
            format!("post 10 re 803: {TWO_DROPPED}")
        );
        assert!(discord.quiet());
    }

    /// The batched path takes its reply from the route
    /// ([`turn_policy`]); a batching route is there, so it is exactly
    /// the full-queue note.
    #[tokio::test]
    async fn a_full_batch_is_answered_with_exactly_the_full_queue_note() {
        let mut discord = FakeDiscord::start().await;
        let handler = handler(&discord);
        let running = busy(&handler);
        let leader = turn(&handler, 801, "m", false, Some(route(false)));
        assert_eq!(discord.next().await, format!("post 10 re 801: {QUEUED}"));
        for id in 802..801 + conversation::MAX_WAITING as u64 {
            assert!(
                turn(&handler, id, "m", false, Some(route(false)))
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(discord.next().await.starts_with("edit 10/900: ⏳"));
        }
        assert!(turned_away(turn(&handler, 811, "late", false, Some(route(false)))).await);
        assert_eq!(discord.next().await, format!("post 10 re 811: {FULL}"));
        assert!(discord.quiet());
        drop(running);
        let turn = leader.await.unwrap().unwrap();
        assert_eq!(turn.task.matches('m').count(), conversation::MAX_WAITING);
        assert!(!turn.task.contains("late"));
    }

    /// Unbatched, a full queue is answered under a route and nothing is
    /// said in a channel without one.
    #[tokio::test]
    async fn a_full_queue_is_answered_with_the_full_queue_note_only_under_a_route() {
        let mut discord = FakeDiscord::start().await;
        let handler = handler(&discord);
        let running = busy(&handler);
        let waiting: Vec<_> = (0..conversation::MAX_WAITING as u64)
            .map(|n| turn(&handler, 801 + n, "w", true, Some(route(true))))
            .collect();
        for _ in 0..conversation::MAX_WAITING {
            assert!(discord.next().await.ends_with(QUEUED));
        }
        assert!(turned_away(turn(&handler, 811, "told", true, Some(route(true)))).await);
        assert_eq!(discord.next().await, format!("post 10 re 811: {FULL}"));
        assert!(turned_away(turn(&handler, 812, "silent", true, None)).await);
        assert!(discord.quiet(), "nothing said without a route");
        drop(running);
        for waiter in waiting {
            assert!(waiter.await.unwrap().is_some());
        }
        for _ in 0..conversation::MAX_WAITING {
            assert!(discord.next().await.starts_with("delete 10/"));
        }
        assert!(discord.quiet());
    }
}
