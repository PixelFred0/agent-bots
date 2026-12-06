//! Which messages are tasks: the intents asked for, the route a message
//! takes, and the run a reply continues (from bot-rendered text only).

use std::collections::{HashMap, HashSet};

use super::model::{GatewayIntents, Message, MessageFlags, MessageReferenceKind, MessageType};
use super::render::reference_in_link;
use crate::core::config::{
    ChannelKind, ChannelRoute, ConversationMode, DiscordConfig, ExecutorKind,
};
use crate::core::conversation::{self, Incoming};
use crate::core::store::{Conversation, valid_reference};
use crate::core::untrusted::BOT_LINK_MARKER;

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
    pub(super) fn of(msg: &Message, mentions_bot: bool, parent_id: Option<u64>) -> Self {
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
