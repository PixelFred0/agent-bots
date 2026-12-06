//! Discord's REST API, the few calls the bot makes, over the shared reqwest
//! client settings (`crate::core::http`): HTTPS only, no redirects, a timeout, a
//! capped body, errors that name the route but never a header or the token.
//!
//! The base URL is fixed to Discord's API; only tests can point a client
//! elsewhere ([`Http::for_tests`]), so the bot token goes to Discord alone.
//!
//! Rate limits follow <https://discord.com/developers/docs/topics/rate-limits>:
//! a route whose `X-RateLimit-Remaining` reached 0 waits for
//! `X-RateLimit-Reset-After` before its next request; a 429 waits for
//! `retry_after` (the whole client when `global` is set) and is tried again
//! a few times, however long Discord asks (its own example is 64.57 s), up
//! to [`MAX_RATE_LIMIT_WAIT`] for an absurd value, which fails the call
//! instead. Other errors are never retried: invalid requests (401, 403, 429)
//! count toward Discord's limit on invalid requests per IP address
//! ("Invalid Request Limit aka Cloudflare bans").
//!
//! Beside the client: [`DiscordRest`], the seam the channel-kind lookups
//! and proactive posts go through, and the helpers that send and edit
//! replies with every ping disabled.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use async_trait::async_trait;
use reqwest::{Method, StatusCode};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::time::Instant;

use super::model::{Channel, ChannelType, Message};
use super::proactive::DiscordPosts;
use crate::core::config::{ChannelKind, DiscordConfig};
use crate::core::conversation::{self, Escaped, Platform, one_line};
use crate::core::http;
use crate::core::text::split_message;

/// Discord's API, version 10 (the current one,
/// <https://discord.com/developers/docs/reference#api-versioning>).
const API: &str = "https://discord.com/api/v10";

/// How long one request may take.
const TIMEOUT: Duration = Duration::from_secs(30);

/// The largest response body read; a message is a few kilobytes.
const MAX_BODY: usize = 1 << 20;

/// The longest the client waits for a rate limit before failing the call:
/// only a nonsensical `retry_after` is refused, a real one is waited out.
pub const MAX_RATE_LIMIT_WAIT: Duration = Duration::from_secs(15 * 60);

/// Rate-limit waits at least this long are logged.
const LOG_WAITS_FROM: Duration = Duration::from_secs(1);

/// How often one call is sent at most (the first try and retries after 429).
const MAX_TRIES: u32 = 3;

/// How often the typing indicator is renewed while a run goes on; it lasts
/// about ten seconds after each call
/// (<https://discord.com/developers/docs/resources/channel#trigger-typing-indicator>).
const TYPING_EVERY: Duration = Duration::from_secs(7);

/// Discord asks for `DiscordBot ($url, $versionNumber)`
/// (<https://discord.com/developers/docs/reference#user-agent>).
const USER_AGENT: &str = concat!("DiscordBot (agent-bots, ", env!("CARGO_PKG_VERSION"), ")");

/// A response Discord answered with a status other than success.
#[derive(Debug)]
pub struct HttpError {
    pub status: u16,
    what: String,
}

impl std::fmt::Display for HttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.what)
    }
}

impl std::error::Error for HttpError {}

/// What `GET /gateway/bot` answers
/// (<https://discord.com/developers/docs/events/gateway#get-gateway-bot>).
#[derive(Debug, Clone, Deserialize)]
pub struct GatewayBot {
    pub url: String,
    pub session_start_limit: SessionStartLimit,
}

#[derive(Debug, Clone, Copy, Deserialize)]
pub struct SessionStartLimit {
    pub remaining: u64,
    /// Milliseconds until `remaining` is reset.
    pub reset_after: u64,
}

#[derive(Default)]
struct Limits {
    global_until: Option<Instant>,
    /// When each route may be called again, after its bucket ran out.
    routes: HashMap<String, Instant>,
}

/// The REST client. Its `Debug` leaves the token out.
pub struct Http {
    token: String,
    base: String,
    /// `None` when the client could not be built; every call then fails.
    client: Option<reqwest::Client>,
    limits: Mutex<Limits>,
    /// How much of each rate-limit wait is actually slept: 1 except in
    /// tests, which shrink Discord's seconds to milliseconds.
    time_scale: f64,
}

impl std::fmt::Debug for Http {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Http").field("base", &self.base).finish()
    }
}

/// The body that sends `content` with every ping disabled (no `@everyone`,
/// user or role mention notifies, nor the author of a replied-to message),
/// as a reply to `reply_to` when given.
pub fn message_body(content: &str, reply_to: Option<&Message>) -> Value {
    let mut body = json!({
        "content": content,
        "allowed_mentions": {"parse": [], "users": [], "roles": []},
    });
    if let Some(msg) = reply_to {
        let mut reference = json!({
            "type": 0,
            "message_id": msg.id.to_string(),
            "channel_id": msg.channel_id.to_string(),
        });
        if let Some(guild) = msg.guild_id {
            reference["guild_id"] = json!(guild.to_string());
        }
        body["message_reference"] = reference;
    }
    body
}

impl Http {
    pub fn new(token: &str) -> Self {
        let client = http::client(TIMEOUT, http::Redirects::None)
            .inspect_err(|err| eprintln!("discord: {err:#}"))
            .ok();
        Self::with(token, API.to_string(), client)
    }

    /// A client for a fake Discord on loopback. Test builds only: nothing a
    /// config file or the environment sets can move the token elsewhere.
    #[cfg(test)]
    pub fn for_tests(token: &str, base: &str) -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .unwrap();
        Self::with(token, base.to_string(), Some(client))
    }

    fn with(token: &str, base: String, client: Option<reqwest::Client>) -> Self {
        Self {
            token: token.to_string(),
            base,
            client,
            limits: Mutex::default(),
            time_scale: 1.0,
        }
    }

    /// Sleeps `scale` of every rate-limit wait. Test builds only.
    #[cfg(test)]
    fn with_time_scale(mut self, scale: f64) -> Self {
        self.time_scale = scale;
        self
    }

    pub async fn get_channel(&self, id: u64) -> anyhow::Result<Channel> {
        let path = format!("/channels/{id}");
        self.json(Method::GET, &path, &path, None).await
    }

    pub async fn get_message(&self, channel: u64, id: u64) -> anyhow::Result<Message> {
        self.json(
            Method::GET,
            &format!("/channels/{channel}/messages/{id}"),
            &format!("/channels/{channel}/messages/:id"),
            None,
        )
        .await
    }

    /// Sends `content` (already within the length limit) with every ping
    /// disabled, as a reply to `reply_to` when given.
    pub async fn send_message(
        &self,
        channel: u64,
        content: &str,
        reply_to: Option<&Message>,
    ) -> anyhow::Result<Message> {
        let path = format!("/channels/{channel}/messages");
        self.json(
            Method::POST,
            &path,
            &path,
            Some(message_body(content, reply_to)),
        )
        .await
    }

    /// Replaces a message's content, every ping disabled.
    pub async fn edit_message(&self, channel: u64, id: u64, content: &str) -> anyhow::Result<()> {
        self.call(
            Method::PATCH,
            &format!("/channels/{channel}/messages/{id}"),
            &format!("/channels/{channel}/messages/:id"),
            Some(message_body(content, None)),
        )
        .await
        .map(drop)
    }

    pub async fn delete_message(&self, channel: u64, id: u64) -> anyhow::Result<()> {
        self.call(
            Method::DELETE,
            &format!("/channels/{channel}/messages/{id}"),
            &format!("/channels/{channel}/messages/:id"),
            None,
        )
        .await
        .map(drop)
    }

    pub async fn broadcast_typing(&self, channel: u64) -> anyhow::Result<()> {
        let path = format!("/channels/{channel}/typing");
        self.call(Method::POST, &path, &path, None).await.map(drop)
    }

    /// Opens a post in a forum with `content` as its first message (pings
    /// disabled); returns the post (a thread).
    pub async fn create_forum_post(
        &self,
        forum: u64,
        title: &str,
        content: &str,
    ) -> anyhow::Result<Channel> {
        let path = format!("/channels/{forum}/threads");
        let body = json!({"name": title, "message": message_body(content, None)});
        self.json(Method::POST, &path, &path, Some(body)).await
    }

    pub async fn gateway_bot(&self) -> anyhow::Result<GatewayBot> {
        self.json(Method::GET, "/gateway/bot", "/gateway/bot", None)
            .await
    }

    /// Shows "typing" in `channel` until the returned guard is dropped. The
    /// first failure ends it.
    pub fn start_typing(self: &Arc<Self>, channel: u64) -> Typing {
        let http = self.clone();
        Typing(tokio::spawn(async move {
            while http.broadcast_typing(channel).await.is_ok() {
                tokio::time::sleep(TYPING_EVERY).await;
            }
        }))
    }

    async fn json<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        route: &str,
        body: Option<Value>,
    ) -> anyhow::Result<T> {
        let what = format!("{method} {route}");
        let text = self.call(method, path, route, body).await?;
        serde_json::from_str(&text).with_context(|| format!("{what}: unexpected response"))
    }

    /// One call with the rate limits applied; the response body on success.
    /// `route` names the rate limit (the path with minor ids left out) and
    /// is what errors show.
    async fn call(
        &self,
        method: Method,
        path: &str,
        route: &str,
        body: Option<Value>,
    ) -> anyhow::Result<String> {
        let key = format!("{method} {route}");
        let Some(client) = &self.client else {
            anyhow::bail!("{key}: the HTTP client could not be built");
        };
        let url = format!("{}{path}", self.base);
        for attempt in 1..=MAX_TRIES {
            self.wait_turn(&key).await?;
            let mut request = client
                .request(method.clone(), &url)
                .header("authorization", format!("Bot {}", self.token))
                .header("user-agent", USER_AGENT);
            if let Some(body) = &body {
                request = request
                    .header("content-type", "application/json")
                    .body(body.to_string());
            }
            let response = request
                .send()
                .await
                .map_err(|err| http::describe(method.as_str(), route, &err))?;
            let status = response.status();
            let headers = response.headers().clone();
            let text = http::read_capped(response, MAX_BODY, method.as_str(), route).await?;
            self.note_bucket(&key, &headers);
            if status == StatusCode::TOO_MANY_REQUESTS {
                let (wait, global) = retry_after(&headers, &text);
                self.block(&key, wait, global);
                if attempt < MAX_TRIES && wait <= MAX_RATE_LIMIT_WAIT {
                    if wait >= LOG_WAITS_FROM {
                        eprintln!(
                            "discord: {key}: rate limited{}, waiting {:.1}s",
                            if global { " (global)" } else { "" },
                            wait.as_secs_f64()
                        );
                    }
                    continue;
                }
                return Err(HttpError {
                    status: status.as_u16(),
                    what: format!("{key}: rate limited for {:.1}s", wait.as_secs_f64()),
                }
                .into());
            }
            if !status.is_success() {
                return Err(HttpError {
                    status: status.as_u16(),
                    what: format!("{key}: HTTP {}{}", status.as_u16(), discord_message(&text)),
                }
                .into());
            }
            return Ok(text);
        }
        unreachable!("the last try returns")
    }

    /// Waits until the route and the whole client may send again; fails
    /// when that is further away than [`MAX_RATE_LIMIT_WAIT`]. Both limits
    /// are read again after every sleep: another call may have hit a
    /// global limit meanwhile.
    async fn wait_turn(&self, key: &str) -> anyhow::Result<()> {
        loop {
            let until = {
                let limits = self.limits.lock().unwrap();
                limits
                    .global_until
                    .into_iter()
                    .chain(limits.routes.get(key).copied())
                    .max()
            };
            let Some(until) = until.filter(|&until| until > Instant::now()) else {
                return Ok(());
            };
            let wait = until.saturating_duration_since(Instant::now());
            if wait > MAX_RATE_LIMIT_WAIT.mul_f64(self.time_scale) {
                anyhow::bail!(
                    "{key}: rate limited for {:.0}s",
                    wait.as_secs_f64() / self.time_scale
                );
            }
            tokio::time::sleep_until(until).await;
        }
    }

    /// A route whose bucket ran out waits for its reset.
    fn note_bucket(&self, key: &str, headers: &reqwest::header::HeaderMap) {
        let number =
            |name: &str| -> Option<f64> { headers.get(name)?.to_str().ok()?.trim().parse().ok() };
        if number("x-ratelimit-remaining") == Some(0.0)
            && let Some(reset) = number("x-ratelimit-reset-after")
        {
            self.block(key, seconds(reset), false);
        }
    }

    fn block(&self, key: &str, wait: Duration, global: bool) {
        let now = Instant::now();
        let until = now + wait.mul_f64(self.time_scale);
        let mut limits = self.limits.lock().unwrap();
        if global {
            limits.global_until = Some(limits.global_until.map_or(until, |at| at.max(until)));
        } else {
            // Expired entries go, so the map holds only routes still blocked.
            limits.routes.retain(|_, at| *at > now);
            let at = limits.routes.entry(key.to_string()).or_insert(until);
            *at = (*at).max(until);
        }
    }
}

/// Seconds as a duration; nonsense (negative, not finite, more than a day)
/// counts as a day, so it fails the call instead of spinning or panicking.
fn seconds(value: f64) -> Duration {
    if value.is_finite() && value >= 0.0 {
        Duration::from_secs_f64(value.min(86_400.0))
    } else {
        Duration::from_secs(86_400)
    }
}

/// How long a 429 asks to wait, and whether the whole client is limited:
/// the body's `retry_after` and `global`, else the `Retry-After` and
/// `X-RateLimit-Global` headers, else one second.
fn retry_after(headers: &reqwest::header::HeaderMap, body: &str) -> (Duration, bool) {
    #[derive(Deserialize)]
    struct Limited {
        retry_after: Option<f64>,
        #[serde(default)]
        global: bool,
    }
    let parsed = serde_json::from_str::<Limited>(body).ok();
    let header = headers
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<f64>().ok());
    let wait = parsed
        .as_ref()
        .and_then(|l| l.retry_after)
        .or(header)
        .map_or(Duration::from_secs(1), seconds);
    let global = parsed.is_some_and(|l| l.global) || headers.contains_key("x-ratelimit-global");
    (wait, global)
}

/// Discord's own explanation from an error body (`message`), on one line
/// and short; empty when there is none.
fn discord_message(body: &str) -> String {
    #[derive(Deserialize)]
    struct Error {
        message: String,
    }
    serde_json::from_str::<Error>(body)
        .map(|err| {
            let line: String = crate::core::conversation::one_line(&err.message)
                .chars()
                .take(200)
                .collect();
            format!(" ({line})")
        })
        .unwrap_or_default()
}

/// Keeps the typing indicator on; dropping it stops it.
pub struct Typing(tokio::task::JoinHandle<()>);

impl Drop for Typing {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Discord rejects messages longer than this many characters.
pub const MESSAGE_LIMIT: usize = 2000;

/// The configured channels whose kind matters: those with an unset
/// `require_mention`.
pub(super) fn kind_dependent(config: &DiscordConfig) -> Vec<u64> {
    config
        .channels
        .iter()
        .filter(|route| route.require_mention.is_none())
        .map(|route| route.channel_id)
        .collect()
}

/// How long one channel lookup may take, and all of them together, before
/// the gateway connects, on top of the REST client's own timeout.
pub(super) const KIND_LOOKUP_TIMEOUT: Duration = Duration::from_secs(10);
pub(super) const KIND_LOOKUPS_TIMEOUT: Duration = Duration::from_secs(30);

/// How often a channel whose kind is still unknown is looked up again.
pub(super) const KIND_RETRY_EVERY: Duration = Duration::from_secs(5 * 60);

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

pub(super) fn is_thread(kind: ChannelType) -> bool {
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
pub(super) async fn fetch_kinds(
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
pub(super) struct KindState {
    pub(super) forums: Mutex<HashSet<u64>>,
    pub(super) unknown: Mutex<Vec<u64>>,
}

impl KindState {
    pub(super) fn forums(&self) -> HashSet<u64> {
        self.forums.lock().unwrap().clone()
    }

    pub(super) fn unknown(&self) -> Vec<u64> {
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
pub(super) async fn retry_kinds(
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

/// Removes a queued note once its run starts.
pub(super) async fn remove_note(http: &Http, note: &Message) {
    conversation::remove_queued_note(
        Platform::DISCORD,
        http.delete_message(note.channel_id, note.id),
        || http.edit_message(note.channel_id, note.id, conversation::QUEUED_NOTE_STARTED),
    )
    .await;
}

/// Sends one reply (cut to the length limit) and returns it, for later edits.
pub(super) async fn send_one(http: &Http, msg: &Message, text: &str) -> Option<Message> {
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
pub(super) async fn edit(http: &Http, sent: Option<&Message>, text: &str) {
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
pub(super) async fn reply(http: &Http, msg: &Message, text: &str) {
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
pub async fn post(
    http: &Http,
    channel_id: u64,
    source: &str,
    text: &Escaped<DiscordPosts>,
) -> anyhow::Result<u64> {
    post_with(http, channel_id, source, text.as_str()).await
}

/// Posts several already rendered messages, in order, as one
/// conversation: when the first opens a post in a forum, the rest follow in
/// that post. Returns each failure; the rest are still tried.
pub async fn post_texts(
    http: &Http,
    channel_id: u64,
    source: &str,
    texts: &[Escaped<DiscordPosts>],
) -> Vec<anyhow::Error> {
    post_texts_with(http, channel_id, source, texts).await
}

async fn post_texts_with<T: AsRef<str> + Sync>(
    rest: &dyn DiscordRest,
    channel_id: u64,
    source: &str,
    texts: &[T],
) -> Vec<anyhow::Error> {
    let mut target = channel_id;
    let mut errors = Vec::new();
    for text in texts {
        match post_with(rest, target, source, text.as_ref()).await {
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

#[cfg(test)]
#[path = "tests/api.rs"]
mod tests;

#[cfg(test)]
#[path = "tests/posts.rs"]
mod rest_tests;
