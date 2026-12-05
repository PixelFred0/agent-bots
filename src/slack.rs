//! Slack source over Socket Mode: the bot opens an outbound WebSocket, Slack
//! sends events through it, and an app mention from an allowed user in a
//! configured channel starts or continues a run, as on Discord.
//!
//! Shapes and rules come from Slack's documentation (docs.slack.dev):
//! "Using Socket Mode" (hello, envelopes, acknowledgement by `envelope_id`,
//! `disconnect` with `refresh_requested`), the `apps.connections.open`,
//! `auth.test`, `chat.postMessage`, `chat.update` and `chat.delete` method
//! pages, the `app_mention` event page, the `message`, `message.channels` and
//! `message.groups` event pages (plain messages in channels with
//! `require_mention = false`), and "Formatting message text" (escaping `&`,
//! `<` and `>`).
//!
//! The pure parts come first (tokens, socket messages, event filtering,
//! escaping, splitting, status and final text); then the socket loop behind
//! [`Connector`] and [`MentionHandler`], so tests can stand in for Slack on
//! 127.0.0.1; then the Web API client and the run handling.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, bail};
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Url;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::MissedTickBehavior;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use crate::config::{Config, ConversationMode, ExecutorKind, SlackChannel, SlackConfig};
use crate::conversation::{
    self, Batches, ConversationLocks, Decision, Platform, StatusNotes, Turn, TurnItem, TurnNotes,
    TurnPolicy, clock, decide_message, is_reset_for, one_line, project_name,
};
use crate::executor::{self, Executors, Progress};
use crate::followup;
use crate::http;
use crate::source::Source;
use crate::store::{Conversation, Store, valid_reference};

/// Answers are split below this many characters. Slack advises keeping
/// `text` to 4,000 characters and truncates at 40,000.
pub const MESSAGE_LIMIT: usize = 3_500;

/// How often the status message may be edited. `chat.update` is a Tier 3
/// method (about 50 calls a minute); this keeps one run near 10.
const STATUS_EDIT_EVERY: Duration = Duration::from_secs(6);

/// Every Web API call goes here and nowhere else.
const API_BASE: &str = "https://slack.com/api/";
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;

/// How many event ids are remembered to drop Slack's redeliveries.
const SEEN_EVENTS: usize = 2_000;

const BACKOFF_BASE: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(60);

/// The only T3 links the bot builds into a Slack link.
const T3_LINK_PREFIX: &str = "https://app.t3.codes/threads/";

// ---------------------------------------------------------------------------
// Tokens
// ---------------------------------------------------------------------------

/// The two tokens, held only here and in the client; no `Debug`.
pub struct Tokens {
    pub app: String,
    pub bot: String,
}

/// Both tokens from the environment, through `lookup` so tests need not
/// touch the process environment. The error names the variables only.
pub fn tokens_from_env(lookup: impl Fn(&str) -> Option<String>) -> anyhow::Result<Tokens> {
    let get = |var: &str| {
        lookup(var)
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };
    match (
        get(executor::SLACK_APP_TOKEN_VAR),
        get(executor::SLACK_BOT_TOKEN_VAR),
    ) {
        (Some(app), Some(bot)) => Ok(Tokens { app, bot }),
        _ => bail!(
            "[slack] is configured but {} and {} are not both set; export the app-level token \
             and the bot token in them (they are never read from the config file)",
            executor::SLACK_APP_TOKEN_VAR,
            executor::SLACK_BOT_TOKEN_VAR
        ),
    }
}

// ---------------------------------------------------------------------------
// Socket messages
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum SocketMessage {
    Hello,
    /// Slack will close the socket (`refresh_requested`, `warning`, ...).
    Disconnect,
    Envelope {
        envelope_id: String,
        kind: String,
        payload: Value,
    },
    Other,
}

#[derive(Deserialize)]
struct RawSocketMessage {
    #[serde(rename = "type")]
    kind: Option<String>,
    envelope_id: Option<String>,
    payload: Option<Value>,
}

pub fn parse_socket_message(text: &str) -> anyhow::Result<SocketMessage> {
    let raw: RawSocketMessage = serde_json::from_str(text).context("not a socket message")?;
    if let Some(envelope_id) = raw.envelope_id {
        return Ok(SocketMessage::Envelope {
            envelope_id,
            kind: raw.kind.unwrap_or_default(),
            payload: raw.payload.unwrap_or(Value::Null),
        });
    }
    Ok(match raw.kind.as_deref() {
        Some("hello") => SocketMessage::Hello,
        Some("disconnect") => SocketMessage::Disconnect,
        _ => SocketMessage::Other,
    })
}

/// The acknowledgement Slack expects for an envelope.
pub fn ack(envelope_id: &str) -> String {
    json!({ "envelope_id": envelope_id }).to_string()
}

// ---------------------------------------------------------------------------
// Events
// ---------------------------------------------------------------------------

/// An app mention the bot acts on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mention {
    pub event_id: String,
    pub channel: String,
    pub user: String,
    /// The task: the text without the bot's mention, entities decoded.
    pub task: String,
    pub ts: String,
    /// Set when the mention was posted inside a thread.
    pub thread_ts: Option<String>,
    /// False for a plain `message` event in a channel with
    /// `require_mention = false`: there command words need the whole message.
    pub mentions_bot: bool,
}

impl Mention {
    /// The store key: the channel, or the channel and thread for a thread.
    /// The message's identity across event types: an `app_mention` and the
    /// `message` event for the same message share it.
    pub fn message_key(&self) -> String {
        format!("{}@{}", self.channel, self.ts)
    }

    pub fn conversation_id(&self) -> String {
        match &self.thread_ts {
            Some(thread) => format!("{}:{thread}", self.channel),
            None => self.channel.clone(),
        }
    }
}

/// Why an event was not acted on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ignored {
    NotAnEvent,
    NotAnAppMention,
    Subtype,
    FromABot,
    FromAnApp,
    Edited,
    WrongTeam,
    NotAllowlisted,
    UnconfiguredChannel,
    Malformed,
    /// An `app_mention` in a channel with `require_mention = false`: the
    /// message event for the same message is acted on instead.
    MentionFreeChannel,
    /// A plain `message` event that is not a task (see
    /// [`conversation::intake`]). Silent: carries no text, is not logged.
    Plain(conversation::Ignore),
}

#[derive(Deserialize)]
struct Callback {
    #[serde(rename = "type")]
    kind: Option<String>,
    team_id: Option<String>,
    event_id: Option<String>,
    event: Option<RawEvent>,
}

#[derive(Deserialize)]
struct RawEvent {
    #[serde(rename = "type")]
    kind: Option<String>,
    subtype: Option<String>,
    bot_id: Option<String>,
    bot_profile: Option<Value>,
    app_id: Option<String>,
    edited: Option<Value>,
    user: Option<String>,
    text: Option<String>,
    ts: Option<String>,
    channel: Option<String>,
    thread_ts: Option<String>,
    /// The files of a `file_share` message; only counted, never read.
    files: Option<Vec<Value>>,
}

/// Whether a `message` event's subtype makes it an ordinary message from a
/// person: none; `file_share` (a message with a file or screenshot
/// attached); or `thread_broadcast` (a thread reply also sent to the
/// channel; it carries the reply's `user`, `text` and `thread_ts`), which is
/// a message in its thread. Every other subtype is not.
fn ordinary_subtype(event: &RawEvent) -> bool {
    match event.subtype.as_deref() {
        None | Some("file_share") => true,
        Some("thread_broadcast") => event.thread_ts.is_some(),
        Some(_) => false,
    }
}

/// The line appended to a task that came with attached files: the bot does
/// not download or read them, so the agent can ask for what it needs.
pub fn files_note(count: usize) -> String {
    let files = if count == 1 { "file was" } else { "files were" };
    format!(
        "({count} {files} attached to this message; the bot cannot see attached files, so ask if you need their content.)"
    )
}

/// A Slack message timestamp: digits, a dot, digits.
pub(crate) fn valid_ts(ts: &str) -> bool {
    ts.split_once('.').is_some_and(|(a, b)| {
        !a.is_empty()
            && !b.is_empty()
            && a.len() + b.len() <= 30
            && a.chars().chain(b.chars()).all(|c| c.is_ascii_digit())
    })
}

/// The mention in an envelope, or why it is ignored. Only `events_api`
/// envelopes carrying an `app_mention` from a human on the allowlist, in a
/// configured channel (and the configured workspace, when one is set) pass.
pub fn mention_from(
    kind: &str,
    payload: &Value,
    config: &SlackConfig,
    bot_user: &str,
) -> Result<Mention, Ignored> {
    if kind != "events_api" {
        return Err(Ignored::NotAnEvent);
    }
    let callback = Callback::deserialize(payload).map_err(|_| Ignored::Malformed)?;
    if callback.kind.as_deref() != Some("event_callback") {
        return Err(Ignored::NotAnEvent);
    }
    let event = callback.event.ok_or(Ignored::Malformed)?;
    let plain = match event.kind.as_deref() {
        Some("app_mention") => false,
        Some("message") => true,
        _ => return Err(Ignored::NotAnAppMention),
    };
    if plain {
        return plain_message(callback.team_id, callback.event_id, event, config, bot_user);
    }
    // A mention-free channel acts on message events only: the same message,
    // mention included, also arrives as one, so the two never need pairing
    // up (not even across a restart).
    if event
        .channel
        .as_deref()
        .and_then(|channel| config.route(channel))
        .is_some_and(|route| !route.require_mention)
    {
        return Err(Ignored::MentionFreeChannel);
    }
    if event.subtype.is_some() {
        return Err(Ignored::Subtype);
    }
    // Slack marks messages posted by an app or bot with `bot_id` and
    // `bot_profile`; `app_id` appears on messages an app posted, also on a
    // user's behalf. None is on a message a person typed.
    if event.bot_id.is_some() || event.bot_profile.is_some() {
        return Err(Ignored::FromABot);
    }
    if event.app_id.is_some() {
        return Err(Ignored::FromAnApp);
    }
    if event.edited.is_some() {
        return Err(Ignored::Edited);
    }
    if let Some(team) = &config.team_id
        && callback.team_id.as_deref() != Some(team.as_str())
    {
        return Err(Ignored::WrongTeam);
    }
    let user = event.user.ok_or(Ignored::Malformed)?;
    if user == bot_user {
        return Err(Ignored::FromABot);
    }
    if !config.allowed_user_ids.contains(&user) {
        return Err(Ignored::NotAllowlisted);
    }
    let channel = event.channel.ok_or(Ignored::Malformed)?;
    if config.route(&channel).is_none() {
        return Err(Ignored::UnconfiguredChannel);
    }
    let (Some(event_id), Some(ts), Some(text)) = (callback.event_id, event.ts, event.text) else {
        return Err(Ignored::Malformed);
    };
    let task = task_text(&text, bot_user);
    // A `//` note stays a note when it mentions the bot, here too.
    if conversation::Incoming::new(true, false, true, true, &task).note {
        return Err(Ignored::Plain(conversation::Ignore::Note));
    }
    if !valid_ts(&ts) || event.thread_ts.as_deref().is_some_and(|t| !valid_ts(t)) {
        return Err(Ignored::Malformed);
    }
    Ok(Mention {
        event_id,
        channel,
        user,
        task,
        ts,
        thread_ts: event.thread_ts,
        mentions_bot: true,
    })
}

/// A `message` event (`message.channels`, `message.groups`): a task only in a
/// configured channel with `require_mention = false` (where it is the only
/// event acted on, mention or not), from an allowlisted
/// person, with no subtype or one of the two that mark a person's message
/// ([`ordinary_subtype`]; joins, edits, deletions and bot messages carry
/// others), not from a bot or an app, not edited, with text
/// that is not empty and does not start with `//`. Anything else is dropped
/// here, its text with it.
fn plain_message(
    team_id: Option<String>,
    event_id: Option<String>,
    event: RawEvent,
    config: &SlackConfig,
    bot_user: &str,
) -> Result<Mention, Ignored> {
    use conversation::{Incoming, intake};
    if let Some(team) = &config.team_id
        && team_id.as_deref() != Some(team.as_str())
    {
        return Err(Ignored::WrongTeam);
    }
    let ordinary = ordinary_subtype(&event) && event.edited.is_none();
    let channel = event.channel.ok_or(Ignored::Malformed)?;
    let Some(route) = config.route(&channel) else {
        return Err(Ignored::UnconfiguredChannel);
    };
    // Where a mention is needed, `app_mention` is the only event acted on.
    if route.require_mention {
        return Err(Ignored::Plain(conversation::Ignore::NoMention));
    }
    let text = event.text.unwrap_or_default();
    let mentions_bot = text.contains(&format!("<@{bot_user}"));
    let task = task_text(&text, bot_user);
    let user = event.user.unwrap_or_default();
    let from_bot = event.bot_id.is_some()
        || event.bot_profile.is_some()
        || event.app_id.is_some()
        || user == bot_user;
    let incoming = Incoming::new(
        config.allowed_user_ids.contains(&user),
        from_bot,
        ordinary,
        mentions_bot,
        &task,
    );
    intake(incoming, Some(route.require_mention)).map_err(Ignored::Plain)?;
    let attached = event.files.as_ref().map_or(0, Vec::len);
    // Counted whether or not the event says `file_share`: Slack's
    // `file_share` page says that subtype is no longer served, while the
    // `message` page still lists it; a `files` array is what counts.
    let task = if attached > 0 {
        format!("{task}\n\n{}", files_note(attached))
    } else {
        task
    };
    let (Some(event_id), Some(ts)) = (event_id, event.ts) else {
        return Err(Ignored::Malformed);
    };
    if !valid_ts(&ts) || event.thread_ts.as_deref().is_some_and(|t| !valid_ts(t)) {
        return Err(Ignored::Malformed);
    }
    Ok(Mention {
        event_id,
        channel,
        user,
        task,
        ts,
        thread_ts: event.thread_ts,
        mentions_bot,
    })
}

/// The text without the bot's mention (`<@ID>` or `<@ID|name>`), with
/// Slack's three entities decoded, trimmed.
pub fn task_text(text: &str, bot_user: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    let open = format!("<@{bot_user}");
    while let Some(i) = rest.find(&open) {
        let after = &rest[i + open.len()..];
        let end = match after.chars().next() {
            Some('>') => Some(1),
            Some('|') => after.find('>').map(|j| j + 1),
            _ => None,
        };
        match end {
            Some(end) => {
                out.push_str(&rest[..i]);
                rest = &after[end..];
            }
            None => {
                out.push_str(&rest[..i + open.len()]);
                rest = after;
            }
        }
    }
    out.push_str(rest);
    out.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&")
        .trim()
        .to_string()
}

/// Whether a message is new: neither its event id nor its channel and ts
/// were seen. Records both.
pub fn first_delivery(seen: &mut SeenEvents, mention: &Mention) -> bool {
    let new_event = seen.first_time(&mention.event_id);
    let new_message = seen.first_time(&mention.message_key());
    new_event && new_message
}

/// Event ids already acted on, oldest dropped first.
#[derive(Default)]
pub struct SeenEvents {
    set: HashSet<String>,
    order: VecDeque<String>,
}

impl SeenEvents {
    /// True the first time an id is seen.
    pub fn first_time(&mut self, id: &str) -> bool {
        if self.set.contains(id) {
            return false;
        }
        if self.order.len() >= SEEN_EVENTS
            && let Some(old) = self.order.pop_front()
        {
            self.set.remove(&old);
        }
        self.set.insert(id.to_string());
        self.order.push_back(id.to_string());
        true
    }
}

// ---------------------------------------------------------------------------
// Text the bot posts
// ---------------------------------------------------------------------------

/// Escapes Slack's control characters, so text the bot did not write cannot
/// mention anyone, link anywhere or start any `<...>` sequence.
pub fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// `<url|open in T3>` for a T3 thread link made only of plain URL
/// characters; anything else is left out.
fn t3_link(progress: &Progress) -> Option<String> {
    let link = progress.link.as_deref()?;
    let path = link.strip_prefix(T3_LINK_PREFIX)?;
    let plain = !path.is_empty()
        && path
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-._~:/%".contains(c));
    plain.then(|| format!("<{link}|open in T3>"))
}

/// The status message while a run is going (`outcome` None) and after.
pub fn render_status(
    executor: ExecutorKind,
    project: &str,
    elapsed: Duration,
    progress: &Progress,
    outcome: Option<bool>,
) -> String {
    let project = escape(project);
    let time = clock(elapsed);
    let mut text = match outcome {
        None if progress.waiting_for_input => format!(
            ":double_vertical_bar: `{executor}` in `{project}` is waiting for you: answer in T3 Code · {time}"
        ),
        None => format!(":hourglass_flowing_sand: `{executor}` is working in `{project}` · {time}"),
        Some(true) => {
            format!(":white_check_mark: `{executor}` finished in `{project}` after {time}")
        }
        Some(false) => format!(":x: `{executor}` failed in `{project}` after {time}"),
    };
    if let Some(link) = t3_link(progress) {
        text.push_str(&format!(" · {link}"));
    }
    if outcome.is_none()
        && let Some(latest) = progress
            .latest
            .as_deref()
            .map(one_line)
            .filter(|l| !l.is_empty())
    {
        text.push_str("\n> ");
        text.push_str(&escape(&latest));
    }
    text
}

/// The answer's last line: executor, duration and the T3 link.
pub fn render_footer(executor: ExecutorKind, elapsed: Duration, progress: &Progress) -> String {
    let mut footer = format!("`{executor}` · {}", clock(elapsed));
    if let Some(link) = t3_link(progress) {
        footer.push_str(&format!(" · {link}"));
    }
    footer
}

/// Splits already escaped text into pieces of at most `limit` characters,
/// at a newline, else a space, else mid-word but never inside an entity.
pub fn split_escaped(text: &str, limit: usize) -> Vec<String> {
    assert!(limit > 5);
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
            _ => {
                let end = match window.rfind('&') {
                    Some(amp) if amp > 0 && cut - amp < 5 && !window[amp..].contains(';') => amp,
                    _ => cut,
                };
                (end, end)
            }
        };
        chunks.push(rest[..end].to_string());
        rest = &rest[next..];
    }
}

/// The answer as the messages to post: escaped, split, the footer on the
/// last one.
pub fn answer_messages(answer: &str, footer: &str, limit: usize) -> Vec<String> {
    let reserve = footer.chars().count() + 2;
    assert!(reserve + 5 < limit);
    let mut chunks = split_escaped(&escape(answer), limit);
    let last = chunks.pop().unwrap_or_default();
    chunks.extend(split_escaped(&last, limit - reserve));
    chunks
        .last_mut()
        .expect("split returns at least one chunk")
        .push_str(&format!("\n\n{footer}"));
    chunks
}

/// The JSON body of `chat.postMessage` (with `thread_ts`) or `chat.update`
/// (with `ts`): names are not linked, nothing is parsed or unfurled.
pub fn message_body(channel: &str, text: &str, thread_ts: Option<&str>, ts: Option<&str>) -> Value {
    let mut body = json!({
        "channel": channel,
        "text": text,
        "link_names": false,
        "parse": "none",
        "unfurl_links": false,
        "unfurl_media": false,
    });
    if let Some(thread) = thread_ts {
        body["thread_ts"] = json!(thread);
    }
    if let Some(ts) = ts {
        body["ts"] = json!(ts);
    }
    body
}

// ---------------------------------------------------------------------------
// Web API
// ---------------------------------------------------------------------------

/// The Slack calls the bot makes.
#[async_trait]
pub trait SlackApi: Send + Sync {
    /// `apps.connections.open`: a fresh Socket Mode URL.
    async fn open_connection(&self) -> anyhow::Result<String>;
    /// `auth.test`: the bot's own user id.
    async fn bot_user_id(&self) -> anyhow::Result<String>;
    /// `chat.postMessage`; returns the message's `ts`.
    async fn post(&self, body: Value) -> anyhow::Result<String>;
    /// `chat.update`.
    async fn update(&self, body: Value) -> anyhow::Result<()>;
    /// `chat.delete`.
    async fn delete(&self, channel: &str, ts: &str) -> anyhow::Result<()>;
}

/// Slack answered HTTP 429; wait `retry_after` before calling again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLimited {
    pub method: String,
    pub retry_after: Duration,
}

impl std::fmt::Display for RateLimited {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} rate limited; retry after {}s",
            self.method,
            self.retry_after.as_secs()
        )
    }
}

impl std::error::Error for RateLimited {}

/// The wait Slack asked for, when `err` is a rate limit.
pub fn retry_after(err: &anyhow::Error) -> Option<Duration> {
    err.downcast_ref::<RateLimited>().map(|r| r.retry_after)
}

/// Used when a 429 carries no readable `Retry-After`.
const DEFAULT_RETRY_AFTER: Duration = Duration::from_secs(5);

/// The real client. Errors name the method and Slack's error code only.
pub struct WebApi {
    client: reqwest::Client,
    tokens: Tokens,
}

impl WebApi {
    pub fn new(tokens: Tokens) -> anyhow::Result<Self> {
        Ok(Self {
            client: http::client(HTTP_TIMEOUT, http::Redirects::None)?,
            tokens,
        })
    }

    async fn call(&self, method: &str, app_token: bool, body: &Value) -> anyhow::Result<Value> {
        let url = format!("{API_BASE}{method}");
        let path = format!("/api/{method}");
        let token = if app_token {
            &self.tokens.app
        } else {
            &self.tokens.bot
        };
        let response = self
            .client
            .post(url)
            .bearer_auth(token)
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/json; charset=utf-8",
            )
            .body(body.to_string())
            .send()
            .await
            .map_err(|err| http::describe("POST", &path, &err))?;
        let status = response.status().as_u16();
        if status == 429 {
            let retry_after = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.trim().parse::<u64>().ok())
                .map(Duration::from_secs)
                .unwrap_or(DEFAULT_RETRY_AFTER);
            return Err(RateLimited {
                method: method.to_string(),
                retry_after,
            }
            .into());
        }
        let text = http::read_capped(response, MAX_RESPONSE_BYTES, "POST", &path).await?;
        if status != 200 {
            bail!("POST {path} returned HTTP {status}");
        }
        api_result(method, &text)
    }
}

/// Slack's `{"ok": ...}` envelope; an error code is passed on only when it
/// looks like one (lowercase words), never as free text.
pub fn api_result(method: &str, text: &str) -> anyhow::Result<Value> {
    let value: Value =
        serde_json::from_str(text).map_err(|_| anyhow::anyhow!("{method}: unreadable response"))?;
    if value["ok"].as_bool() == Some(true) {
        return Ok(value);
    }
    let code = value["error"]
        .as_str()
        .filter(|c| c.len() <= 60 && c.chars().all(|c| c.is_ascii_lowercase() || c == '_'))
        .unwrap_or("unknown_error");
    bail!("{method} failed: {code}")
}

#[async_trait]
impl SlackApi for WebApi {
    async fn open_connection(&self) -> anyhow::Result<String> {
        let value = self.call("apps.connections.open", true, &json!({})).await?;
        value["url"]
            .as_str()
            .map(str::to_string)
            .context("apps.connections.open: no url")
    }

    async fn bot_user_id(&self) -> anyhow::Result<String> {
        let value = self.call("auth.test", false, &json!({})).await?;
        value["user_id"]
            .as_str()
            .map(str::to_string)
            .context("auth.test: no user_id")
    }

    async fn post(&self, body: Value) -> anyhow::Result<String> {
        let value = self.call("chat.postMessage", false, &body).await?;
        value["ts"]
            .as_str()
            .filter(|ts| valid_ts(ts))
            .map(str::to_string)
            .context("chat.postMessage: no ts")
    }

    async fn update(&self, body: Value) -> anyhow::Result<()> {
        self.call("chat.update", false, &body).await.map(drop)
    }

    async fn delete(&self, channel: &str, ts: &str) -> anyhow::Result<()> {
        self.call(
            "chat.delete",
            false,
            &json!({ "channel": channel, "ts": ts }),
        )
        .await
        .map(drop)
    }
}

/// Slack allows about one message a second per channel.
const CHANNEL_INTERVAL: Duration = Duration::from_secs(1);
/// A rate-limited call is tried at most this often ...
const MAX_ATTEMPTS: u32 = 4;
/// ... and waits at most this long in all.
const MAX_RETRY_WAIT: Duration = Duration::from_secs(90);

/// Time, so tests can run the pacing without sleeping.
#[async_trait]
pub trait Clock: Send + Sync {
    fn now(&self) -> Duration;
    async fn sleep(&self, duration: Duration);
}

pub struct TokioClock(Instant);

impl Default for TokioClock {
    fn default() -> Self {
        Self(Instant::now())
    }
}

#[async_trait]
impl Clock for TokioClock {
    fn now(&self) -> Duration {
        self.0.elapsed()
    }
    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }
}

/// Posts, updates and deletes paced per channel (threads and status edits
/// share their channel's pace), and a rate-limited call retried after the
/// `Retry-After` Slack gave, a bounded number of times.
pub struct Paced {
    inner: Arc<dyn SlackApi>,
    clock: Arc<dyn Clock>,
    /// Per channel: the earliest time the next call may go out.
    next: Mutex<std::collections::HashMap<String, Duration>>,
}

impl Paced {
    pub fn new(inner: Arc<dyn SlackApi>, clock: Arc<dyn Clock>) -> Self {
        Self {
            inner,
            clock,
            next: Mutex::new(Default::default()),
        }
    }

    /// Reserves the channel's next slot at least `gap` from now and waits for it.
    async fn wait_turn(&self, channel: &str, gap: Duration) {
        let now = self.clock.now();
        let slot = {
            let mut next = self.next.lock().unwrap();
            let earliest = next.get(channel).copied().unwrap_or_default();
            let slot = earliest.max(now + gap);
            next.insert(channel.to_string(), slot + CHANNEL_INTERVAL);
            slot
        };
        if slot > now {
            self.clock.sleep(slot - now).await;
        }
    }

    async fn paced<T, F, Fut>(&self, channel: &str, call: F) -> anyhow::Result<T>
    where
        F: Fn() -> Fut + Send + Sync,
        Fut: std::future::Future<Output = anyhow::Result<T>> + Send,
        T: Send,
    {
        let mut waited = Duration::ZERO;
        let mut gap = Duration::ZERO;
        let mut attempt = 1;
        loop {
            self.wait_turn(channel, gap).await;
            match call().await {
                Err(err) if attempt < MAX_ATTEMPTS => {
                    let Some(wait) = retry_after(&err) else {
                        return Err(err);
                    };
                    if waited.saturating_add(wait) > MAX_RETRY_WAIT {
                        return Err(err);
                    }
                    eprintln!("slack: {err}");
                    waited = waited.saturating_add(wait);
                    gap = wait;
                    attempt += 1;
                }
                result => return result,
            }
        }
    }
}

#[async_trait]
impl SlackApi for Paced {
    async fn open_connection(&self) -> anyhow::Result<String> {
        self.inner.open_connection().await
    }
    async fn bot_user_id(&self) -> anyhow::Result<String> {
        self.inner.bot_user_id().await
    }
    async fn post(&self, body: Value) -> anyhow::Result<String> {
        let channel = body["channel"].as_str().unwrap_or_default().to_string();
        self.paced(&channel, || self.inner.post(body.clone())).await
    }
    async fn update(&self, body: Value) -> anyhow::Result<()> {
        let channel = body["channel"].as_str().unwrap_or_default().to_string();
        self.paced(&channel, || self.inner.update(body.clone()))
            .await
    }
    async fn delete(&self, channel: &str, ts: &str) -> anyhow::Result<()> {
        self.paced(channel, || self.inner.delete(channel, ts)).await
    }
}

// ---------------------------------------------------------------------------
// Socket Mode loop
// ---------------------------------------------------------------------------

pub type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Accepts only `wss://` on `slack.com` or a subdomain, without credentials.
/// The error never repeats the URL: it carries a connection ticket.
pub fn check_socket_url(text: &str) -> anyhow::Result<Url> {
    let refused =
        || anyhow::anyhow!("refused a Socket Mode URL that is not wss:// on a Slack host");
    let url = Url::parse(text).map_err(|_| refused())?;
    let host = url.host_str().unwrap_or_default();
    let slack_host = host == "slack.com" || host.ends_with(".slack.com");
    if url.scheme() != "wss"
        || !slack_host
        || !url.username().is_empty()
        || url.password().is_some()
        || url.port().is_some_and(|p| p != 443)
    {
        return Err(refused());
    }
    Ok(url)
}

/// Opens the WebSocket to a checked URL.
#[async_trait]
pub trait Connector: Send + Sync {
    async fn connect(&self, url: &Url) -> anyhow::Result<WsStream>;
}

pub struct TlsConnector;

#[async_trait]
impl Connector for TlsConnector {
    async fn connect(&self, url: &Url) -> anyhow::Result<WsStream> {
        let (stream, _) = tokio_tungstenite::connect_async(url.as_str())
            .await
            // tungstenite's message can repeat the URL and its ticket.
            .map_err(|_| anyhow::anyhow!("could not open the Slack socket"))?;
        Ok(stream)
    }
}

/// Does the work for one mention; called on its own task, after the ack.
#[async_trait]
pub trait MentionHandler: Send + Sync + 'static {
    async fn handle(&self, mention: Mention);
}

/// How a socket session ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SessionEnd {
    /// Slack asked for a new connection.
    Refresh,
    /// Closed or failed; `hello` tells whether it had been working, and
    /// `retry_after` is a wait Slack asked for.
    Lost {
        hello: bool,
        retry_after: Option<Duration>,
    },
}

/// The wait before reconnect attempt `attempt` (1 = first after a loss):
/// doubling from `base`, capped at `max`, plus up to half again as jitter
/// (`jitter` in 0..1), never more than `max` in all.
pub fn backoff(attempt: u32, base: Duration, max: Duration, jitter: f64) -> Duration {
    let doubled = base.saturating_mul(1u32 << attempt.saturating_sub(1).min(16));
    let delay = doubled.min(max);
    (delay + delay.mul_f64(jitter.clamp(0.0, 1.0) / 2.0)).min(max)
}

/// The wait before the next connection: none after a refresh, else the
/// backoff, but never shorter than a `Retry-After` from Slack (capped at
/// [`MAX_RETRY_WAIT`]).
fn reconnect_delay(
    end: SessionEnd,
    failures: &mut u32,
    base: Duration,
    max: Duration,
    jitter: f64,
) -> Duration {
    match end {
        SessionEnd::Refresh => {
            *failures = 0;
            Duration::ZERO
        }
        SessionEnd::Lost { hello, retry_after } => {
            *failures = if hello { 1 } else { failures.saturating_add(1) };
            let delay = backoff(*failures, base, max, jitter);
            retry_after.map_or(delay, |wait| delay.max(wait.min(MAX_RETRY_WAIT)))
        }
    }
}

fn jitter() -> f64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| f64::from(d.subsec_nanos()) / 1e9)
        .unwrap_or(0.5)
}

pub struct SocketMode {
    pub api: Arc<dyn SlackApi>,
    pub connector: Arc<dyn Connector>,
    pub config: Arc<SlackConfig>,
    pub bot_user: String,
    pub handler: Arc<dyn MentionHandler>,
    pub seen: Mutex<SeenEvents>,
    pub backoff_base: Duration,
    pub backoff_max: Duration,
}

impl SocketMode {
    /// Connects, serves and reconnects for as long as the bot runs.
    pub async fn run(&self) -> anyhow::Result<()> {
        let mut failures = 0u32;
        loop {
            let end = match self.connect().await {
                Ok(ws) => self.session(ws).await,
                Err(err) => {
                    eprintln!("slack: {err:#}");
                    SessionEnd::Lost {
                        hello: false,
                        retry_after: retry_after(&err),
                    }
                }
            };
            let delay = reconnect_delay(
                end,
                &mut failures,
                self.backoff_base,
                self.backoff_max,
                jitter(),
            );
            if !delay.is_zero() {
                eprintln!("slack: reconnecting in {}s", delay.as_secs());
            }
            tokio::time::sleep(delay).await;
        }
    }

    async fn connect(&self) -> anyhow::Result<WsStream> {
        let url = self.api.open_connection().await?;
        let url = check_socket_url(&url)?;
        self.connector.connect(&url).await
    }

    async fn session(&self, mut ws: WsStream) -> SessionEnd {
        let mut hello = false;
        loop {
            let text = match ws.next().await {
                Some(Ok(WsMessage::Text(text))) => text,
                Some(Ok(WsMessage::Close(_))) | Some(Err(_)) | None => {
                    eprintln!("slack: socket closed");
                    return SessionEnd::Lost {
                        hello,
                        retry_after: None,
                    };
                }
                // Pings are answered by tungstenite on the next read.
                Some(Ok(_)) => continue,
            };
            match parse_socket_message(&text) {
                Ok(SocketMessage::Hello) => {
                    hello = true;
                    eprintln!("slack: connected");
                }
                Ok(SocketMessage::Disconnect) => {
                    eprintln!("slack: Slack asked for a new connection");
                    let _ = ws.close(None).await;
                    return SessionEnd::Refresh;
                }
                Ok(SocketMessage::Envelope {
                    envelope_id,
                    kind,
                    payload,
                }) => {
                    // Acknowledge first: Slack wants it within seconds, a run
                    // takes minutes.
                    if ws.send(WsMessage::Text(ack(&envelope_id))).await.is_err() {
                        return SessionEnd::Lost {
                            hello,
                            retry_after: None,
                        };
                    }
                    self.dispatch(&kind, &payload);
                }
                Ok(SocketMessage::Other) => {}
                Err(_) => eprintln!("slack: unreadable socket message"),
            }
        }
    }

    fn dispatch(&self, kind: &str, payload: &Value) {
        match mention_from(kind, payload, &self.config, &self.bot_user) {
            Ok(mention) => {
                // Slack's own redeliveries: by event id, and by channel and ts.
                if !first_delivery(&mut self.seen.lock().unwrap(), &mention) {
                    eprintln!("slack: event delivered again, ignored");
                    return;
                }
                let handler = self.handler.clone();
                tokio::spawn(async move { handler.handle(mention).await });
            }
            Err(Ignored::NotAllowlisted) => eprintln!("slack: mention from a user not allowed"),
            Err(Ignored::WrongTeam) => eprintln!("slack: event from another workspace ignored"),
            Err(_) => {}
        }
    }
}

// ---------------------------------------------------------------------------
// Runs
// ---------------------------------------------------------------------------

/// Turns a mention into a run and posts what happens.
pub struct SlackBot {
    pub config: Arc<Config>,
    pub executors: Arc<Executors>,
    pub store: Arc<Store>,
    pub api: Arc<dyn SlackApi>,
    /// The batches waiting in mention-free channels, and the conversation
    /// locks they wait for.
    pub batches: Batches<TurnItem<Mention>, String>,
}

const PLATFORM: Platform = Platform::Slack;

/// Slack's notes for [`conversation::take_turn`]. Every text is escaped,
/// the queued note included (through the trait's `say_queued`).
struct SlackNotes<'a>(&'a SlackBot);

#[async_trait]
impl TurnNotes for SlackNotes<'_> {
    const PLATFORM: Platform = PLATFORM;
    type Message = Mention;
    type Note = String;

    async fn say(&self, at: &Mention, text: &str) -> Option<String> {
        self.0.say(at, &escape(text)).await
    }

    async fn update(&self, at: &Mention, ts: &String, text: &str) {
        self.0.update(at, ts, &escape(text)).await
    }

    async fn remove(&self, at: &Mention, ts: &String) {
        self.0.remove_note(at, ts).await
    }
}

impl SlackBot {
    /// The conversation locks, shared with the other adapters and the
    /// follow-up source.
    fn locks(&self) -> &Arc<ConversationLocks> {
        self.batches.locks()
    }

    /// Posts bot-written text (already safe) in the mention's place.
    async fn say(&self, mention: &Mention, text: &str) -> Option<String> {
        let body = message_body(&mention.channel, text, mention.thread_ts.as_deref(), None);
        match self.api.post(body).await {
            Ok(ts) => Some(ts),
            Err(err) => {
                eprintln!("slack: could not post in {}: {err:#}", mention.channel);
                None
            }
        }
    }

    async fn update(&self, mention: &Mention, ts: &str, text: &str) {
        let body = message_body(&mention.channel, text, None, Some(ts));
        if let Err(err) = self.api.update(body).await {
            eprintln!(
                "slack: could not update status in {}: {err:#}",
                mention.channel
            );
        }
    }

    /// Waits for the conversation's turn (see [`conversation::take_turn`]):
    /// a mention-free channel batches, elsewhere each mention queues on its
    /// own. `None` when there is nothing more to do for this message.
    async fn take_turn(
        &self,
        route: &SlackChannel,
        id: &str,
        mention: Mention,
    ) -> Option<Turn<Mention>> {
        let item = TurnItem {
            task: mention.task.clone(),
            mentions_bot: mention.mentions_bot,
            msg: mention,
        };
        conversation::take_turn(
            &self.batches,
            &SlackNotes(self),
            id,
            item,
            TurnPolicy {
                batching: !route.require_mention,
                when_full: Some(conversation::QUEUE_FULL_NOTE),
            },
        )
        .await
    }

    /// Removes a queued note once its run starts (see
    /// [`conversation::remove_queued_note`]).
    async fn remove_note(&self, mention: &Mention, ts: &str) {
        conversation::remove_queued_note(
            PLATFORM,
            self.api.delete(&mention.channel, ts),
            || async {
                let body = message_body(
                    &mention.channel,
                    conversation::QUEUED_NOTE_STARTED,
                    None,
                    Some(ts),
                );
                self.api.update(body).await
            },
        )
        .await;
    }

    async fn store_call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Store) -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || f(&store)).await?
    }

    /// Saves the conversation's run; returns whether it was saved. A failure
    /// is logged and does not stop the run (the answer says it was not saved).
    async fn remember(&self, id: &str, run: Conversation, route: &SlackChannel) -> bool {
        if !self.store.is_open() {
            // The answer already says conversation memory is unavailable.
            return true;
        }
        let (key, project) = (id.to_string(), route.project.clone());
        match self
            .store_call(move |store| {
                store.set_conversation(PLATFORM.store_name(), &key, &run, &project)
            })
            .await
        {
            Ok(()) => {
                self.locks().saved(PLATFORM, id);
                true
            }
            Err(err) => {
                eprintln!("slack: could not save conversation {id}: {err:#}");
                false
            }
        }
    }

    /// Forgets the conversation's run: `Ok(true)` when one was stored. When
    /// the store fails, the run is ignored for this process's lifetime.
    async fn clear(&self, id: &str) -> anyhow::Result<bool> {
        if !self.store.is_open() {
            // Nothing to delete now; the run stored before stays ignored if
            // the store opens later.
            self.locks().forget(PLATFORM, id);
            return Ok(false);
        }
        let key = id.to_string();
        let result = self
            .store_call(move |store| store.clear_conversation(PLATFORM.store_name(), &key))
            .await;
        match &result {
            Ok(_) => self.locks().saved(PLATFORM, id),
            Err(err) => {
                eprintln!("slack: could not reset conversation {id}: {err:#}");
                self.locks().forget(PLATFORM, id);
            }
        }
        result
    }
}

#[async_trait]
impl MentionHandler for SlackBot {
    async fn handle(&self, mention: Mention) {
        let Some(route) = self
            .config
            .slack
            .as_ref()
            .and_then(|slack| slack.route(&mention.channel))
            .cloned()
        else {
            return;
        };
        let id = mention.conversation_id();
        let Some(Turn {
            guard: _guard,
            msg: mention,
            task,
            mentions_bot,
            ..
        }) = self.take_turn(&route, &id, mention).await
        else {
            return;
        };

        // Reset must work even when the stored row is invalid.
        let memory_off = !self.store.is_open();
        let stored = if is_reset_for(&task, mentions_bot)
            || memory_off
            || route.conversation == ConversationMode::Fresh
            || self.locks().is_forgotten(PLATFORM, &id)
        {
            Ok(None)
        } else {
            let (id, project) = (id.clone(), route.project.clone());
            self.store_call(move |store| store.conversation(PLATFORM.store_name(), &id, &project))
                .await
        };
        let stored = match stored {
            Ok(stored) => stored,
            Err(err) => {
                let text = format!(
                    "Cannot read conversation: {}. Send @bot new <task>.",
                    escape(&err.to_string())
                );
                self.say(&mention, &escape_bot_hint(&text)).await;
                return;
            }
        };
        let (task, continuation, reset) =
            match decide_message(&route, &task, mentions_bot, None, stored.as_ref()) {
                Decision::Run {
                    task,
                    continuation,
                    reset,
                } => (task, continuation, reset),
                Decision::Reset => {
                    let text = match self.clear(&id).await {
                        Ok(_) => {
                            "Conversation forgotten. Mention me with a task to start a new run."
                        }
                        Err(_) => conversation::FORGOTTEN_NOT_SAVED,
                    };
                    self.say(&mention, &escape(text)).await;
                    return;
                }
                Decision::Refuse(reason) => {
                    self.say(&mention, &escape(reason)).await;
                    return;
                }
            };
        let mut notes = StatusNotes {
            memory_off,
            ..StatusNotes::default()
        };
        if reset {
            match self.clear(&id).await {
                Ok(existed) => notes.new_conversation = existed,
                Err(_) => {
                    notes.new_conversation = true;
                    notes.not_saved = true;
                }
            }
        }
        let kind = route.executor;
        let Some(executor) = self.executors.get(&kind).cloned() else {
            self.say(&mention, &format!("No `{kind}` executor is available."))
                .await;
            return;
        };
        // The reference the store holds for this conversation; a write is
        // needed only when a run changes it.
        let mut saved = stored
            .filter(|stored| continuation.as_ref() == Some(stored))
            .map(|stored| stored.reference);
        let mut job = conversation::job_for(&self.config, &route, &task, continuation, PLATFORM);
        // Follow-ups work in Slack conversations too: a new run learns the
        // directive (unless the shared code already added the paragraph).
        if job.continue_from.is_none()
            && self.config.follow_ups.enabled
            && !PLATFORM.supports_follow_ups()
        {
            job.prompt = format!(
                "{}\n\n{}",
                job.prompt,
                followup::prompt_paragraph(&self.config.follow_ups)
            );
        }
        eprintln!(
            "slack: user {} in channel {}: running {kind} in {}{}",
            mention.user,
            mention.channel,
            job.project.display(),
            if job.continue_from.is_some() {
                " (continuing)"
            } else {
                ""
            }
        );

        let project = project_name(&job.project);
        let started = Instant::now();
        let status_text = |progress: &Progress, outcome| {
            render_status(kind, &project, started.elapsed(), progress, outcome)
        };
        let mut shown = status_text(&Progress::default(), None);
        let status = self.say(&mention, &shown).await;
        let (progress_tx, mut progress_rx) = watch::channel(Progress::default());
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
                        if self.remember(&id, run, &route).await {
                            saved = Some(reference);
                        } else {
                            notes.not_saved = true;
                        }
                    }
                }
                _ = tick.tick() => {
                    let text = status_text(&progress_rx.borrow(), None);
                    if text != shown && let Some(ts) = &status {
                        self.update(&mention, ts, &text).await;
                        shown = text;
                    }
                }
            }
        };
        let progress = progress_rx.borrow().clone();
        let elapsed = started.elapsed();
        if let Some(ts) = &status
            && let Err(err) = self.api.delete(&mention.channel, ts).await
        {
            eprintln!("slack: could not delete status: {err:#}");
            let text = render_status(kind, &project, elapsed, &progress, Some(result.is_ok()));
            self.update(&mention, ts, &text).await;
        }

        let mut reference = job.continue_from.clone();
        let mut part: Option<String> = None;
        let answer = match result {
            Ok(out) => {
                if let Some(new) = out.reference.filter(|r| valid_reference(r)) {
                    reference = Some(new.clone());
                }
                if let Some(new) = reference.clone()
                    && saved.as_deref() != Some(new.as_str())
                {
                    let run = Conversation {
                        executor: kind,
                        reference: new,
                    };
                    if !self.remember(&id, run, &route).await {
                        notes.not_saved = true;
                    }
                }
                // A directive on the last line is stripped and stored, and
                // the small last line says so.
                let origin = followup::Origin {
                    conversation_id: id.clone(),
                    channel_id: 0,
                    route_channel_id: 0,
                    executor: kind,
                    reference,
                    project: route.project.clone(),
                };
                let settings = self.config.follow_ups.clone();
                let reply = out.reply;
                let now = chrono::Utc::now().timestamp();
                let handled = self
                    .store_call(move |store| {
                        Ok(followup::after_answer_on(
                            PLATFORM, &settings, store, &origin, &reply, now,
                        ))
                    })
                    .await;
                let reply = match handled {
                    Ok(handled) => {
                        part = handled.part;
                        handled.body
                    }
                    Err(err) => {
                        eprintln!("slack: follow-up handling failed: {err:#}");
                        String::new()
                    }
                };
                if reply.trim().is_empty() {
                    "(the agent gave no answer)".to_string()
                } else {
                    reply
                }
            }
            Err(err) => {
                eprintln!("slack: run failed: {err:#}");
                format!(
                    "The run failed: {err}{}",
                    if job.continue_from.is_some() {
                        ". Send @bot new <task> to start a fresh run."
                    } else {
                        ""
                    }
                )
            }
        };
        let mut footer = render_footer(kind, elapsed, &progress) + &notes.suffix();
        if let Some(part) = part {
            footer.push_str(&format!(" · {}", escape(&part)));
        }
        let messages = answer_messages(&answer, &footer, MESSAGE_LIMIT);
        let count = messages.len();
        for (i, message) in messages.iter().enumerate() {
            if self.say(&mention, message).await.is_none() {
                // The rest is still tried: a lost middle part beats a lost end.
                eprintln!(
                    "slack: part {} of {count} of the answer in {} was lost",
                    i + 1,
                    mention.channel
                );
            }
        }
    }
}

/// Bot-written hints mention `<task>`; escaping keeps them literal.
fn escape_bot_hint(text: &str) -> String {
    text.replace("<task>", "&lt;task&gt;")
}

// ---------------------------------------------------------------------------
// Source
// ---------------------------------------------------------------------------

pub struct SlackSource {
    config: Arc<Config>,
    executors: Arc<Executors>,
    store: Arc<Store>,
    locks: Arc<ConversationLocks>,
    api: Arc<WebApi>,
    /// The same paced client proactive posts use, so both share the pace.
    paced: Arc<dyn SlackApi>,
}

impl SlackSource {
    pub fn new(
        api: Arc<WebApi>,
        paced: Arc<dyn SlackApi>,
        config: Arc<Config>,
        executors: Arc<Executors>,
        store: Arc<Store>,
        locks: Arc<ConversationLocks>,
    ) -> Self {
        Self {
            config,
            executors,
            store,
            locks,
            api,
            paced,
        }
    }
}

/// The Web API client and its paced wrapper, for the socket and for every
/// post (mentions and proactive messages alike).
pub fn web_api(tokens: Tokens) -> anyhow::Result<(Arc<WebApi>, Arc<dyn SlackApi>)> {
    let api = Arc::new(WebApi::new(tokens)?);
    let paced: Arc<dyn SlackApi> =
        Arc::new(Paced::new(api.clone(), Arc::new(TokioClock::default())));
    Ok((api, paced))
}

#[async_trait]
impl Source for SlackSource {
    fn name(&self) -> &'static str {
        "slack"
    }

    async fn run(self: Box<Self>) -> anyhow::Result<()> {
        let slack = Arc::new(
            self.config
                .slack
                .as_ref()
                .context("no [slack] table")?
                .clone(),
        );
        let bot_user = self.api.bot_user_id().await?;
        eprintln!(
            "slack: watching {} channel(s) as {bot_user}",
            slack.channels.len()
        );
        let bot = SlackBot {
            config: self.config.clone(),
            executors: self.executors,
            store: self.store,
            batches: Batches::new(self.locks),
            api: self.paced,
        };
        SocketMode {
            api: self.api,
            connector: Arc::new(TlsConnector),
            config: slack,
            bot_user,
            handler: Arc::new(bot),
            seen: Mutex::new(SeenEvents::default()),
            backoff_base: BACKOFF_BASE,
            backoff_max: BACKOFF_MAX,
        }
        .run()
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::net::TcpListener;
    use tokio::sync::Notify;

    use super::*;
    use crate::conversation::{
        FORGOTTEN_NOT_SAVED, MEMORY_OFF_NOTE, NEW_CONVERSATION_NOTE, NOT_SAVED_NOTE, QUEUED_NOTE,
    };
    use crate::executor::{Executor, Job, ProgressSender, RunOutput};

    const BOT: &str = "U0EXAMPLEBOT";
    const USER: &str = "U0EXAMPLE01";
    const CHANNEL: &str = "C0EXAMPLE01";
    const TEAM: &str = "T0EXAMPLE01";
    /// A URL shaped like the one `apps.connections.open` returns.
    const SOCKET_URL: &str =
        "wss://wss-primary.slack.com/link/?ticket=example-ticket&app_id=A0EXAMPLE";
    const HOSTILE: &str = "<!channel> <!here> <!everyone> <@U0EXAMPLE02> <#C0EXAMPLE02> \
        <https://evil.example|https://slack.com> <!subteam^S0EXAMPLE> <!date^1^{date}|x> &lt;b&gt; > <";

    fn slack_config(team: Option<&str>, conversation: ConversationMode) -> SlackConfig {
        SlackConfig {
            allowed_user_ids: vec![USER.into()],
            team_id: team.map(Into::into),
            channels: vec![SlackChannel {
                require_mention: true,
                channel_id: CHANNEL.into(),
                conversation,
                project: "/example".into(),
                executor: ExecutorKind::T3,
                worktree: Some("main".into()),
            }],
        }
    }

    /// An `events_api` envelope around the `app_mention` example from Slack's
    /// `app_mention` event page, with ids replaced by placeholders.
    fn envelope(envelope_id: &str, event_id: &str, event: Value) -> Value {
        json!({
            "envelope_id": envelope_id,
            "type": "events_api",
            "accepts_response_payload": false,
            "retry_attempt": 0,
            "retry_reason": "",
            "payload": {
                "token": "XXYYZZ",
                "team_id": TEAM,
                "api_app_id": "A0EXAMPLE01",
                "event": event,
                "type": "event_callback",
                "event_id": event_id,
                "event_time": 1515449522
            }
        })
    }

    fn mention_event(text: &str, ts: &str) -> Value {
        json!({
            "type": "app_mention",
            "user": USER,
            "text": format!("<@{BOT}> {text}"),
            "ts": ts,
            "channel": CHANNEL,
            "event_ts": ts
        })
    }

    fn filter(envelope: &Value, config: &SlackConfig) -> Result<Mention, Ignored> {
        let SocketMessage::Envelope { kind, payload, .. } =
            parse_socket_message(&envelope.to_string()).unwrap()
        else {
            panic!("not an envelope");
        };
        mention_from(&kind, &payload, config, BOT)
    }

    #[test]
    fn tokens_come_from_both_variables_and_errors_name_only_the_variables() {
        let env = |app: Option<&str>, bot: Option<&str>| {
            let (app, bot) = (app.map(String::from), bot.map(String::from));
            move |var: &str| match var {
                "SLACK_APP_TOKEN" => app.clone(),
                "SLACK_BOT_TOKEN" => bot.clone(),
                _ => None,
            }
        };
        let tokens = tokens_from_env(env(Some("xapp-secret"), Some("xoxb-secret"))).unwrap();
        assert_eq!(
            (tokens.app.as_str(), tokens.bot.as_str()),
            ("xapp-secret", "xoxb-secret")
        );
        for (app, bot) in [
            (None, Some("xoxb-secret")),
            (Some("xapp-secret"), None),
            (Some("  "), Some("xoxb-secret")),
            (None, None),
        ] {
            let err = tokens_from_env(env(app, bot)).err().unwrap().to_string();
            assert!(
                err.contains("SLACK_APP_TOKEN") && err.contains("SLACK_BOT_TOKEN"),
                "{err}"
            );
            assert!(!err.contains("secret"), "{err}");
        }
    }

    #[test]
    fn socket_messages_from_the_socket_mode_page() {
        let hello = r#"{"type":"hello","num_connections":1,"debug_info":{"host":"applink-1"},"connection_info":{"app_id":"A0EXAMPLE01"}}"#;
        assert_eq!(parse_socket_message(hello).unwrap(), SocketMessage::Hello);
        let refresh = r#"{"type":"disconnect","reason":"refresh_requested","debug_info":{"host":"wss-111.slack.com"}}"#;
        assert_eq!(
            parse_socket_message(refresh).unwrap(),
            SocketMessage::Disconnect
        );
        let warning =
            r#"{"type":"disconnect","reason":"warning","debug_info":{"host":"wss-111.slack.com"}}"#;
        assert_eq!(
            parse_socket_message(warning).unwrap(),
            SocketMessage::Disconnect
        );
        let text = envelope(
            "env-1",
            "Ev0EXAMPLE1",
            mention_event("hi", "1515449522.000016"),
        );
        assert!(matches!(
            parse_socket_message(&text.to_string()).unwrap(),
            SocketMessage::Envelope { envelope_id, kind, .. } if envelope_id == "env-1" && kind == "events_api"
        ));
        assert!(parse_socket_message("not json").is_err());
        assert_eq!(ack("env-1"), r#"{"envelope_id":"env-1"}"#);
    }

    // ---- mention-free channels ----

    const FREE: &str = "C0EXAMPLE02";
    const PRIVATE_FREE: &str = "G0EXAMPLE03";

    /// CHANNEL needs a mention; FREE (public) and PRIVATE_FREE do not.
    fn mention_free_config() -> SlackConfig {
        let mut config = slack_config(Some(TEAM), ConversationMode::Continue);
        let base = config.channels[0].clone();
        for id in [FREE, PRIVATE_FREE] {
            config.channels.push(SlackChannel {
                channel_id: id.into(),
                require_mention: false,
                ..base.clone()
            });
        }
        config
    }

    /// A `message` event shaped like the examples on Slack's
    /// `message.channels` (`channel_type` "channel") and `message.groups`
    /// (`channel_type` "group") event pages, ids replaced by placeholders.
    fn message_event(channel: &str, text: &str, ts: &str) -> Value {
        json!({
            "type": "message",
            "channel": channel,
            "user": USER,
            "text": text,
            "ts": ts,
            "event_ts": ts,
            "channel_type": if channel.starts_with('G') { "group" } else { "channel" }
        })
    }

    fn message_with(channel: &str, key: &str, value: Value) -> Value {
        let mut event = message_event(channel, "fix the build", "1700000001.000100");
        event[key] = value;
        envelope("E1", "Ev1", event)
    }

    #[test]
    fn plain_message_events_pass_only_in_mention_free_channels() {
        let config = mention_free_config();
        for channel in [FREE, PRIVATE_FREE] {
            let event = message_event(channel, "fix the build", "1700000001.000100");
            let mention = filter(&envelope("E1", "Ev1", event), &config).unwrap();
            assert_eq!(mention.channel, channel);
            assert_eq!(mention.task, "fix the build");
            assert!(!mention.mentions_bot);
            assert_eq!(mention.thread_ts, None);
        }
        // A reply in a thread of a mention-free channel continues that thread.
        let in_thread = message_with(FREE, "thread_ts", json!("1700000000.000001"));
        let mention = filter(&in_thread, &config).unwrap();
        assert_eq!(
            mention.conversation_id(),
            format!("{FREE}:1700000000.000001")
        );
        // The same message in a channel that needs a mention, or one with no
        // route: dropped.
        let event = message_event(CHANNEL, "fix the build", "1700000001.000100");
        assert_eq!(
            filter(&envelope("E1", "Ev1", event), &config),
            Err(Ignored::Plain(conversation::Ignore::NoMention))
        );
        let event = message_event("C0EXAMPLE09", "fix the build", "1700000001.000100");
        assert_eq!(
            filter(&envelope("E1", "Ev1", event), &config),
            Err(Ignored::UnconfiguredChannel)
        );
    }

    #[test]
    fn plain_message_events_drop_bots_apps_edits_subtypes_strangers_empty_and_notes() {
        use conversation::Ignore;
        let config = mention_free_config();
        let cases = [
            ("bot_id", json!("B0EXAMPLE01"), Ignore::FromABot),
            (
                "bot_profile",
                json!({"id": "B0EXAMPLE01"}),
                Ignore::FromABot,
            ),
            ("app_id", json!("A0EXAMPLE01"), Ignore::FromABot),
            ("user", json!(BOT), Ignore::FromABot),
            ("user", json!("U0STRANGER1"), Ignore::NotAllowlisted),
            ("subtype", json!("channel_join"), Ignore::NotOrdinary),
            ("subtype", json!("bot_message"), Ignore::NotOrdinary),
            ("subtype", json!("message_changed"), Ignore::NotOrdinary),
            ("subtype", json!("message_deleted"), Ignore::NotOrdinary),
            ("subtype", json!("me_message"), Ignore::NotOrdinary),
            ("subtype", json!("file_comment"), Ignore::NotOrdinary),
            // A broadcast without the thread it belongs to is not one.
            ("subtype", json!("thread_broadcast"), Ignore::NotOrdinary),
            (
                "edited",
                json!({"user": USER, "ts": "1700000002.000100"}),
                Ignore::NotOrdinary,
            ),
            ("text", json!(""), Ignore::Empty),
            ("text", json!("// a note for people"), Ignore::Note),
        ];
        for (key, value, why) in cases {
            assert_eq!(
                filter(&message_with(FREE, key, value.clone()), &config),
                Err(Ignored::Plain(why)),
                "{key} = {value}"
            );
        }
        // A missing text counts as empty, not malformed.
        let mut event = message_event(FREE, "x", "1700000001.000100");
        event.as_object_mut().unwrap().remove("text");
        assert_eq!(
            filter(&envelope("E1", "Ev1", event), &config),
            Err(Ignored::Plain(Ignore::Empty))
        );
        // Another workspace.
        let other = mention_free_config();
        let mut wrong = message_with(FREE, "text", json!("hi"));
        wrong["payload"]["team_id"] = json!("T0EXAMPLE09");
        assert_eq!(filter(&wrong, &other), Err(Ignored::WrongTeam));
    }

    /// Shaped like the example on Slack's `file_share` message subtype page
    /// (docs.slack.dev/reference/events/message/file_share), in a channel
    /// instead of a DM; ids and names replaced by placeholders.
    fn file_share_event(text: &str) -> Value {
        json!({
            "type": "message",
            "subtype": "file_share",
            "text": text,
            "files": [{
                "id": "F0EXAMPLE01",
                "name": "screenshot.png",
                "mimetype": "image/png",
                "filetype": "png",
                "user": USER,
                "url_private": "https://files.slack.com/files-pri/T0EXAMPLE01-F0EXAMPLE01/screenshot.png"
            }],
            "upload": true,
            "user": USER,
            "display_as_bot": false,
            "ts": "1700000001.000200",
            "event_ts": "1700000001.000200",
            "channel": FREE,
            "channel_type": "channel"
        })
    }

    #[test]
    fn a_message_with_a_file_is_a_task_that_says_the_file_cannot_be_seen() {
        let config = mention_free_config();
        let mention = filter(
            &envelope("E1", "Ev1", file_share_event("why does this crash?")),
            &config,
        )
        .unwrap();
        assert_eq!(
            mention.task,
            format!("why does this crash?\n\n{}", files_note(1))
        );
        assert!(files_note(1).contains("cannot see"));
        assert!(files_note(3).starts_with("(3 files"));
        // A file and no text: ignored like an empty message.
        assert_eq!(
            filter(&envelope("E1", "Ev1", file_share_event("")), &config),
            Err(Ignored::Plain(conversation::Ignore::Empty))
        );
        // Shared by an app or a bot: still refused.
        for (key, value) in [
            ("bot_id", json!("B0EXAMPLE01")),
            ("bot_profile", json!({"id": "B0EXAMPLE01"})),
            ("app_id", json!("A0EXAMPLE01")),
        ] {
            let mut event = file_share_event("look");
            event[key] = value;
            assert_eq!(
                filter(&envelope("E1", "Ev1", event), &config),
                Err(Ignored::Plain(conversation::Ignore::FromABot)),
                "{key}"
            );
        }
        // In a channel that needs a mention, still only `app_mention` counts.
        let mut event = file_share_event("look");
        event["channel"] = json!(CHANNEL);
        assert_eq!(
            filter(&envelope("E1", "Ev1", event), &config),
            Err(Ignored::Plain(conversation::Ignore::NoMention))
        );
    }

    /// Shaped like the example on Slack's `thread_broadcast` message subtype
    /// page (docs.slack.dev/reference/events/message/thread_broadcast).
    #[test]
    fn a_thread_reply_also_sent_to_the_channel_is_a_message_in_its_thread_once() {
        let config = mention_free_config();
        let event = json!({
            "type": "message",
            "subtype": "thread_broadcast",
            "text": "broadcasting this reply",
            "user": USER,
            "ts": "1700000001.000300",
            "thread_ts": "1700000000.000100",
            "root": {"text": "the thread", "user": USER, "ts": "1700000000.000100"},
            "channel": FREE,
            "event_ts": "1700000001.000300",
            "channel_type": "channel"
        });
        let mention = filter(&envelope("E1", "Ev1", event), &config).unwrap();
        assert_eq!(mention.task, "broadcasting this reply");
        assert_eq!(mention.thread_ts.as_deref(), Some("1700000000.000100"));
        assert_eq!(
            mention.conversation_id(),
            format!("{FREE}:1700000000.000100")
        );
        // Delivered again (a retry, or under another event id): handled once.
        let mut seen = SeenEvents::default();
        assert!(first_delivery(&mut seen, &mention));
        let again = Mention {
            event_id: "Ev2".into(),
            ..mention.clone()
        };
        assert!(!first_delivery(&mut seen, &again));
    }

    #[test]
    fn a_note_in_an_app_mention_is_a_note_where_a_mention_is_required() {
        let config = slack_config(Some(TEAM), ConversationMode::Continue);
        let note = envelope("E1", "Ev1", mention_event("// only for people", "1.1"));
        assert_eq!(
            filter(&note, &config),
            Err(Ignored::Plain(conversation::Ignore::Note))
        );
        let task = envelope("E1", "Ev1", mention_event("fix it", "1.1"));
        assert!(filter(&task, &config).is_ok());
    }

    #[test]
    fn a_files_array_without_a_subtype_is_counted_too() {
        let config = mention_free_config();
        let mut event = file_share_event("what is this?");
        event.as_object_mut().unwrap().remove("subtype");
        let mention = filter(&envelope("E1", "Ev1", event), &config).unwrap();
        assert_eq!(mention.task, format!("what is this?\n\n{}", files_note(1)));
        let mut empty = file_share_event("");
        empty.as_object_mut().unwrap().remove("subtype");
        assert_eq!(
            filter(&envelope("E1", "Ev1", empty), &config),
            Err(Ignored::Plain(conversation::Ignore::Empty))
        );
    }

    #[test]
    fn a_note_that_mentions_the_bot_is_still_a_note_on_slack() {
        let config = mention_free_config();
        let event = message_with(FREE, "text", json!(format!("// <@{BOT}> see this, people")));
        assert_eq!(
            filter(&event, &config),
            Err(Ignored::Plain(conversation::Ignore::Note))
        );
    }

    #[test]
    fn the_ignore_path_returns_no_text_on_slack() {
        let config = mention_free_config();
        let secret = "s3cret-text-not-for-the-bot";
        for (channel, key, value) in [
            ("C0EXAMPLE09", "user", json!(USER)),
            (CHANNEL, "user", json!(USER)),
            (FREE, "user", json!("U0STRANGER1")),
            (FREE, "bot_id", json!("B0EXAMPLE01")),
            (FREE, "subtype", json!("channel_join")),
        ] {
            let mut event = message_event(channel, &format!("// {secret}"), "1700000001.000100");
            event[key] = value;
            let result = filter(&envelope("E1", "Ev1", event), &config);
            assert!(result.is_err());
            assert!(!format!("{result:?}").contains("s3cret"), "{result:?}");
        }
    }

    #[test]
    fn a_mention_in_a_mention_free_channel_is_handled_once() {
        let config = mention_free_config();
        let ts = "1700000001.000100";
        let text = format!("<@{BOT}> new fix the build");
        // Slack sends both an `app_mention` and a `message` for it. Only the
        // message event is acted on, so no pairing is needed: a restart
        // between the two (an empty seen set) still gives one run.
        let mut app_mention = mention_event("new fix the build", ts);
        app_mention["channel"] = json!(FREE);
        assert_eq!(
            filter(&envelope("E1", "Ev1", app_mention), &config),
            Err(Ignored::MentionFreeChannel)
        );
        let message = filter(
            &envelope("E2", "Ev2", message_event(FREE, &text, ts)),
            &config,
        )
        .unwrap();
        assert!(message.mentions_bot);
        assert_eq!(message.task, "new fix the build");
        // The mention's command words apply: `new <task>` resets.
        assert!(is_reset_for(&message.task, message.mentions_bot));
        // An empty mention is a mention: it gets the usual refusal later.
        let empty = filter(
            &envelope("E3", "Ev3", message_event(FREE, &format!("<@{BOT}>"), ts)),
            &config,
        )
        .unwrap();
        assert!(empty.mentions_bot && empty.task.is_empty());

        // A channel that needs a mention: as on main, only `app_mention`.
        let mention = filter(&envelope("E4", "Ev4", mention_event("fix it", ts)), &config).unwrap();
        assert_eq!(mention.channel, CHANNEL);
        assert_eq!(
            filter(
                &envelope("E5", "Ev5", message_event(CHANNEL, &text, ts)),
                &config
            ),
            Err(Ignored::Plain(conversation::Ignore::NoMention))
        );

        // Slack's own redeliveries are still dropped, by event id and by
        // channel and ts.
        let mut seen = SeenEvents::default();
        assert!(first_delivery(&mut seen, &message));
        assert!(!first_delivery(&mut seen, &message));
        let mut again = message.clone();
        again.event_id = "Ev9".into();
        assert!(!first_delivery(&mut seen, &again));
    }

    #[test]
    fn only_allowlisted_human_mentions_in_configured_channels_pass() {
        let config = slack_config(Some(TEAM), ConversationMode::Continue);
        let good = mention_event("fix &lt;it&gt; &amp; more", "1515449522.000016");
        let mention = filter(&envelope("e", "Ev1", good.clone()), &config).unwrap();
        assert_eq!(mention.task, "fix <it> & more");
        assert_eq!(mention.conversation_id(), CHANNEL);
        assert_eq!(mention.thread_ts, None);

        let with = |key: &str, value: Value| {
            let mut event = good.clone();
            event[key] = value;
            filter(&envelope("e", "Ev1", event), &config)
        };
        assert_eq!(
            with("user", json!("U0EXAMPLE02")).err(),
            Some(Ignored::NotAllowlisted)
        );
        assert_eq!(with("user", json!(BOT)).err(), Some(Ignored::FromABot));
        assert_eq!(
            with("bot_id", json!("B0EXAMPLE01")).err(),
            Some(Ignored::FromABot)
        );
        // Posted by an app or workflow, even with an allowlisted `user`.
        assert_eq!(
            with(
                "bot_profile",
                json!({"id": "B0EXAMPLE01", "app_id": "A0EXAMPLE02"})
            )
            .err(),
            Some(Ignored::FromABot)
        );
        assert_eq!(
            with("app_id", json!("A0EXAMPLE02")).err(),
            Some(Ignored::FromAnApp)
        );
        assert_eq!(
            with("subtype", json!("bot_message")).err(),
            Some(Ignored::Subtype)
        );
        assert_eq!(
            with("subtype", json!("message_changed")).err(),
            Some(Ignored::Subtype)
        );
        assert_eq!(
            with("edited", json!({"user": USER, "ts": "1.2"})).err(),
            Some(Ignored::Edited)
        );
        assert_eq!(
            with("channel", json!("C0EXAMPLE02")).err(),
            Some(Ignored::UnconfiguredChannel)
        );
        // A plain message where the channel needs a mention.
        assert_eq!(
            with("type", json!("message")).err(),
            Some(Ignored::Plain(conversation::Ignore::NoMention))
        );
        assert_eq!(
            with("type", json!("reaction_added")).err(),
            Some(Ignored::NotAnAppMention)
        );
        assert_eq!(with("ts", json!("1; rm")).err(), Some(Ignored::Malformed));
        assert_eq!(
            with("thread_ts", json!("../x")).err(),
            Some(Ignored::Malformed)
        );

        let thread = with("thread_ts", json!("1515449000.000001")).unwrap();
        assert_eq!(
            thread.conversation_id(),
            format!("{CHANNEL}:1515449000.000001")
        );

        let mut other_team = envelope("e", "Ev1", good.clone());
        other_team["payload"]["team_id"] = json!("T0EXAMPLE02");
        assert_eq!(filter(&other_team, &config).err(), Some(Ignored::WrongTeam));
        // Without team_id in the config, any workspace's event passes.
        let any_team = slack_config(None, ConversationMode::Continue);
        assert!(filter(&other_team, &any_team).is_ok());

        let mut interactive = envelope("e", "Ev1", good);
        interactive["type"] = json!("interactive");
        assert_eq!(
            filter(&interactive, &config).err(),
            Some(Ignored::NotAnEvent)
        );
    }

    #[test]
    fn the_bot_mention_is_stripped_in_both_forms_and_others_stay() {
        assert_eq!(task_text(&format!("<@{BOT}> fix"), BOT), "fix");
        assert_eq!(task_text(&format!("<@{BOT}|bot> fix <@{BOT}>"), BOT), "fix");
        assert_eq!(
            task_text(&format!("ask <@U0EXAMPLE02> <@{BOT}>"), BOT),
            "ask <@U0EXAMPLE02>"
        );
        assert_eq!(
            task_text(&format!("<@{BOT}X> hi"), BOT),
            format!("<@{BOT}X> hi")
        );
    }

    #[test]
    fn seen_events_are_bounded_and_drop_the_oldest() {
        let mut seen = SeenEvents::default();
        assert!(seen.first_time("a"));
        assert!(!seen.first_time("a"));
        for i in 0..SEEN_EVENTS {
            seen.first_time(&i.to_string());
        }
        assert!(seen.set.len() <= SEEN_EVENTS);
        assert!(seen.first_time("a"), "the oldest id was forgotten");
    }

    #[test]
    fn socket_urls_must_be_wss_on_a_slack_host() {
        assert!(check_socket_url(SOCKET_URL).is_ok());
        for bad in [
            "ws://wss-primary.slack.com/link/?ticket=example-ticket",
            "https://wss-primary.slack.com/link/?ticket=example-ticket",
            "wss://evil.example/link/?ticket=example-ticket",
            "wss://slack.com.evil.example/?ticket=example-ticket",
            "wss://evilslack.com/?ticket=example-ticket",
            "wss://user:pw@wss-primary.slack.com/?ticket=example-ticket",
            "wss://wss-primary.slack.com:8443/?ticket=example-ticket",
            "ws://127.0.0.1:9/?ticket=example-ticket",
            "not a url example-ticket",
        ] {
            let err = check_socket_url(bad).err().unwrap().to_string();
            assert!(!err.contains("example-ticket"), "{err}");
        }
    }

    #[test]
    fn api_errors_carry_a_code_but_no_free_text() {
        assert!(api_result("chat.update", r#"{"ok":true,"ts":"1.2"}"#).is_ok());
        let err = api_result("chat.update", r#"{"ok":false,"error":"message_not_found"}"#)
            .unwrap_err()
            .to_string();
        assert_eq!(err, "chat.update failed: message_not_found");
        let err = api_result(
            "auth.test",
            r#"{"ok":false,"error":"token xoxb-secret <!channel>"}"#,
        )
        .unwrap_err()
        .to_string();
        assert_eq!(err, "auth.test failed: unknown_error");
        assert!(
            api_result("auth.test", "<html>xoxb-secret</html>")
                .unwrap_err()
                .to_string()
                .contains("unreadable")
        );
    }

    #[test]
    fn backoff_doubles_with_jitter_and_is_capped() {
        let (base, max) = (Duration::from_secs(1), Duration::from_secs(60));
        assert_eq!(backoff(1, base, max, 0.0), Duration::from_secs(1));
        assert_eq!(backoff(3, base, max, 0.0), Duration::from_secs(4));
        assert_eq!(backoff(3, base, max, 1.0), Duration::from_secs(6));
        for attempt in [7, 20, u32::MAX] {
            assert_eq!(backoff(attempt, base, max, 1.0), max);
        }
    }

    fn hostile_progress(link: &str) -> Progress {
        Progress {
            link: Some(link.into()),
            latest: Some(HOSTILE.into()),
            waiting_for_input: false,
            reference: None,
        }
    }

    const OUR_LINK: &str = "https://app.t3.codes/threads/project-id/mcp%3Athread-1";

    /// What Slack would parse: the posted JSON with the bot's own link removed.
    fn without_our_link(body: &Value) -> String {
        body.to_string()
            .replace(&format!("<{OUR_LINK}|open in T3>"), "")
    }

    #[test]
    fn hostile_text_in_every_outside_field_posts_no_unescaped_angle_bracket() {
        for link in [
            OUR_LINK,
            "https://app.t3.codes/threads/x|<!channel>",
            "https://app.t3.codes/threads/x>|<!here",
            "https://evil.example/threads/x",
        ] {
            let progress = hostile_progress(link);
            let mut texts = vec![
                render_status(ExecutorKind::T3, HOSTILE, Duration::ZERO, &progress, None),
                render_status(
                    ExecutorKind::T3,
                    HOSTILE,
                    Duration::ZERO,
                    &progress,
                    Some(false),
                ),
            ];
            let footer = render_footer(ExecutorKind::T3, Duration::ZERO, &progress);
            texts.extend(answer_messages(
                &HOSTILE.repeat(300),
                &footer,
                MESSAGE_LIMIT,
            ));
            texts.extend(answer_messages(
                &format!("The run failed: {HOSTILE}"),
                &footer,
                MESSAGE_LIMIT,
            ));
            for text in &texts {
                for body in [
                    message_body(CHANNEL, text, Some("1.2"), None),
                    message_body(CHANNEL, text, None, Some("1.2")),
                ] {
                    assert!(!without_our_link(&body).contains('<'), "{body}");
                    assert_eq!(body["link_names"], json!(false));
                    assert_eq!(body["parse"], json!("none"));
                }
            }
            let ours = texts.iter().any(|t| t.contains("|open in T3>"));
            assert_eq!(ours, link == OUR_LINK, "{link}");
        }
        assert_eq!(escape("a & <b> &amp;"), "a &amp; &lt;b&gt; &amp;amp;");
    }

    #[test]
    fn splitting_stays_below_the_limit_and_never_cuts_an_entity() {
        let text = escape(&"<&>x".repeat(4000));
        for limit in [6, 7, 9, 100, MESSAGE_LIMIT] {
            let chunks = split_escaped(&text, limit);
            assert_eq!(chunks.concat(), text);
            for chunk in &chunks {
                assert!(chunk.chars().count() <= limit);
                let unescaped = chunk
                    .replace("&amp;", "")
                    .replace("&lt;", "")
                    .replace("&gt;", "");
                assert!(!unescaped.contains('&'), "cut entity in {chunk:?}");
            }
        }
        let lines = (0..2000)
            .map(|i| format!("line {i} ünï"))
            .collect::<Vec<_>>()
            .join("\n");
        let footer = render_footer(
            ExecutorKind::Claude,
            Duration::from_secs(75),
            &Progress::default(),
        );
        assert_eq!(footer, "`claude` · 1:15");
        let messages = answer_messages(&lines, &footer, MESSAGE_LIMIT);
        assert!(messages.len() > 1);
        assert!(messages.iter().all(|m| m.chars().count() <= MESSAGE_LIMIT));
        assert!(messages.last().unwrap().ends_with(&format!("\n\n{footer}")));
        assert!(!messages[0].contains(&footer));
        assert_eq!(
            answer_messages("short", &footer, MESSAGE_LIMIT),
            vec![format!("short\n\n{footer}")]
        );
    }

    #[test]
    fn status_text_running_waiting_and_final() {
        let progress = Progress {
            link: Some(OUR_LINK.into()),
            latest: Some("Reading  the\ncode".into()),
            waiting_for_input: false,
            reference: None,
        };
        assert_eq!(
            render_status(
                ExecutorKind::T3,
                "my-app",
                Duration::from_secs(65),
                &progress,
                None
            ),
            format!(
                ":hourglass_flowing_sand: `t3` is working in `my-app` · 1:05 · <{OUR_LINK}|open in T3>\n> Reading the code"
            )
        );
        let waiting = Progress {
            waiting_for_input: true,
            ..progress.clone()
        };
        assert!(
            render_status(ExecutorKind::T3, "p", Duration::ZERO, &waiting, None)
                .contains("is waiting for you")
        );
        assert_eq!(
            render_status(
                ExecutorKind::T3,
                "my-app",
                Duration::from_secs(3725),
                &progress,
                Some(true)
            ),
            format!(
                ":white_check_mark: `t3` finished in `my-app` after 1:02:05 · <{OUR_LINK}|open in T3>"
            )
        );
        assert_eq!(
            render_status(
                ExecutorKind::Claude,
                "p",
                Duration::from_secs(1),
                &Progress::default(),
                Some(false)
            ),
            ":x: `claude` failed in `p` after 0:01"
        );
    }

    // -----------------------------------------------------------------------
    // Socket Mode against a WebSocket server on 127.0.0.1
    // -----------------------------------------------------------------------

    #[derive(Default)]
    struct FakeApi {
        url: Mutex<String>,
        opened: AtomicUsize,
        posts: Mutex<Vec<Value>>,
        updates: Mutex<Vec<Value>>,
        deletes: Mutex<Vec<String>>,
        /// Post attempts (accepted or not), with the fake clock's time.
        attempts: Mutex<Vec<(Duration, String)>>,
        clock: Mutex<Option<Arc<FakeClock>>>,
        /// Reject the post attempt with this index (0-based) with a 429.
        limit_attempt: Mutex<Option<(usize, Duration)>>,
        fail_delete: std::sync::atomic::AtomicBool,
    }

    /// Time that moves only when someone sleeps.
    #[derive(Default)]
    struct FakeClock {
        now: Mutex<Duration>,
        sleeps: Mutex<Vec<Duration>>,
    }

    #[async_trait]
    impl Clock for FakeClock {
        fn now(&self) -> Duration {
            *self.now.lock().unwrap()
        }
        async fn sleep(&self, duration: Duration) {
            *self.now.lock().unwrap() += duration;
            self.sleeps.lock().unwrap().push(duration);
        }
    }

    impl FakeApi {
        fn new(url: &str) -> Arc<Self> {
            let api = Self::default();
            *api.url.lock().unwrap() = url.into();
            Arc::new(api)
        }
    }

    #[async_trait]
    impl SlackApi for FakeApi {
        async fn open_connection(&self) -> anyhow::Result<String> {
            self.opened.fetch_add(1, Ordering::SeqCst);
            Ok(self.url.lock().unwrap().clone())
        }
        async fn bot_user_id(&self) -> anyhow::Result<String> {
            Ok(BOT.into())
        }
        async fn post(&self, body: Value) -> anyhow::Result<String> {
            let now = self
                .clock
                .lock()
                .unwrap()
                .as_ref()
                .map(|c| c.now())
                .unwrap_or_default();
            let index = {
                let mut attempts = self.attempts.lock().unwrap();
                attempts.push((now, body["text"].as_str().unwrap_or_default().to_string()));
                attempts.len() - 1
            };
            if let Some((limited, wait)) = *self.limit_attempt.lock().unwrap()
                && limited == index
            {
                return Err(RateLimited {
                    method: "chat.postMessage".into(),
                    retry_after: wait,
                }
                .into());
            }
            let mut posts = self.posts.lock().unwrap();
            posts.push(body);
            Ok(format!("1700000000.{:06}", posts.len()))
        }
        async fn update(&self, body: Value) -> anyhow::Result<()> {
            self.updates.lock().unwrap().push(body);
            Ok(())
        }
        async fn delete(&self, _channel: &str, ts: &str) -> anyhow::Result<()> {
            if self.fail_delete.load(Ordering::SeqCst) {
                anyhow::bail!("chat.delete failed: cant_delete_message");
            }
            self.deletes.lock().unwrap().push(ts.into());
            Ok(())
        }
    }

    /// Stands in for the TLS connector: whatever checked Slack URL it gets,
    /// it connects to the test's server on 127.0.0.1.
    struct LocalConnector {
        addr: std::net::SocketAddr,
        connects: AtomicUsize,
    }

    #[async_trait]
    impl Connector for LocalConnector {
        async fn connect(&self, url: &Url) -> anyhow::Result<WsStream> {
            assert_eq!(url.scheme(), "wss");
            self.connects.fetch_add(1, Ordering::SeqCst);
            let (ws, _) = tokio_tungstenite::connect_async(format!("ws://{}/", self.addr)).await?;
            Ok(ws)
        }
    }

    type ServerWs = WebSocketStream<TcpStream>;

    async fn accept(listener: &TcpListener) -> ServerWs {
        let (stream, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
            .await
            .expect("the bot connects")
            .unwrap();
        tokio_tungstenite::accept_async(stream).await.unwrap()
    }

    async fn send(ws: &mut ServerWs, value: Value) {
        ws.send(WsMessage::Text(value.to_string())).await.unwrap();
    }

    async fn next_text(ws: &mut ServerWs) -> String {
        loop {
            match tokio::time::timeout(Duration::from_secs(5), ws.next())
                .await
                .expect("a message")
            {
                Some(Ok(WsMessage::Text(text))) => return text,
                Some(Ok(_)) => continue,
                other => panic!("socket ended: {other:?}"),
            }
        }
    }

    async fn eventually(what: &str, check: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !check() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn start(
        api: Arc<FakeApi>,
        handler: Arc<dyn MentionHandler>,
    ) -> (
        TcpListener,
        Arc<LocalConnector>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let connector = Arc::new(LocalConnector {
            addr: listener.local_addr().unwrap(),
            connects: AtomicUsize::new(0),
        });
        let socket = SocketMode {
            api,
            connector: connector.clone(),
            config: Arc::new(slack_config(Some(TEAM), ConversationMode::Continue)),
            bot_user: BOT.into(),
            handler,
            seen: Mutex::new(SeenEvents::default()),
            backoff_base: Duration::from_millis(10),
            backoff_max: Duration::from_millis(50),
        };
        let task = tokio::spawn(async move {
            let _ = socket.run().await;
        });
        (listener, connector, task)
    }

    /// Holds every mention until released, and counts them.
    #[derive(Default)]
    struct BlockingHandler {
        release: Notify,
        started: AtomicUsize,
        finished: AtomicUsize,
    }

    #[async_trait]
    impl MentionHandler for BlockingHandler {
        async fn handle(&self, _mention: Mention) {
            self.started.fetch_add(1, Ordering::SeqCst);
            self.release.notified().await;
            self.finished.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn envelopes_are_acknowledged_before_the_work_and_acted_on_once() {
        let api = FakeApi::new(SOCKET_URL);
        let handler = Arc::new(BlockingHandler::default());
        let (listener, _connector, task) = start(api, handler.clone()).await;
        let mut ws = accept(&listener).await;
        send(&mut ws, json!({"type": "hello", "num_connections": 1})).await;

        let event = mention_event("first", "1515449522.000016");
        send(&mut ws, envelope("env-1", "Ev0EXAMPLE1", event.clone())).await;
        assert_eq!(next_text(&mut ws).await, ack("env-1"));
        eventually("the handler to start", || {
            handler.started.load(Ordering::SeqCst) == 1
        })
        .await;
        assert_eq!(
            handler.finished.load(Ordering::SeqCst),
            0,
            "acked while the work runs"
        );

        // Slack redelivers the same event in a new envelope: acked, not acted on.
        send(&mut ws, envelope("env-2", "Ev0EXAMPLE1", event)).await;
        assert_eq!(next_text(&mut ws).await, ack("env-2"));
        // Ignored events are acknowledged too.
        let mut stranger = mention_event("x", "1515449523.000016");
        stranger["user"] = json!("U0EXAMPLE02");
        send(&mut ws, envelope("env-3", "Ev0EXAMPLE3", stranger)).await;
        assert_eq!(next_text(&mut ws).await, ack("env-3"));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(handler.started.load(Ordering::SeqCst), 1);

        handler.release.notify_waiters();
        eventually("the handler to finish", || {
            handler.finished.load(Ordering::SeqCst) == 1
        })
        .await;
        task.abort();
    }

    #[tokio::test]
    async fn a_disconnect_or_a_closed_socket_leads_to_a_new_connection() {
        let api = FakeApi::new(SOCKET_URL);
        let handler = Arc::new(BlockingHandler::default());
        let (listener, connector, task) = start(api.clone(), handler.clone()).await;
        let mut first = accept(&listener).await;
        send(&mut first, json!({"type": "hello"})).await;
        send(
            &mut first,
            json!({"type": "disconnect", "reason": "refresh_requested", "debug_info": {"host": "wss-111.slack.com"}}),
        )
        .await;
        let mut second = accept(&listener).await;
        send(&mut second, json!({"type": "hello"})).await;
        // The new connection works.
        send(
            &mut second,
            envelope("env-9", "Ev0EXAMPLE9", mention_event("hi", "1.2")),
        )
        .await;
        assert_eq!(next_text(&mut second).await, ack("env-9"));
        // A socket that just closes is replaced too, after a backoff.
        drop(second);
        let _third = accept(&listener).await;
        assert_eq!(connector.connects.load(Ordering::SeqCst), 3);
        assert_eq!(
            api.opened.load(Ordering::SeqCst),
            3,
            "a fresh URL each time"
        );
        handler.release.notify_waiters();
        task.abort();
    }

    #[tokio::test]
    async fn a_socket_url_off_slack_or_without_tls_is_never_connected() {
        for url in [
            "ws://127.0.0.1:9/link/?ticket=example-ticket",
            "wss://evil.example/link/?ticket=example-ticket",
        ] {
            let api = FakeApi::new(url);
            let (_listener, connector, task) =
                start(api.clone(), Arc::new(BlockingHandler::default())).await;
            eventually("a few attempts", || api.opened.load(Ordering::SeqCst) >= 3).await;
            assert_eq!(connector.connects.load(Ordering::SeqCst), 0, "{url}");
            task.abort();
        }
    }

    /// Answers every job with hostile text and a new reference.
    #[derive(Default)]
    struct FakeExecutor {
        jobs: Mutex<Vec<Job>>,
    }

    #[async_trait]
    impl Executor for FakeExecutor {
        async fn run(&self, job: &Job, progress: &ProgressSender) -> anyhow::Result<RunOutput> {
            let n = {
                let mut jobs = self.jobs.lock().unwrap();
                jobs.push(job.clone());
                jobs.len()
            };
            progress.send_replace(Progress {
                link: Some(OUR_LINK.into()),
                latest: Some(HOSTILE.into()),
                waiting_for_input: false,
                reference: None,
            });
            Ok(RunOutput {
                reply: format!("answer {n} {HOSTILE}"),
                reference: Some(format!("ref-{n}")),
            })
        }
    }

    fn bot_config(conversation: ConversationMode) -> Config {
        let mut config: Config = toml::from_str(
            r#"
            prompt_template = "Template: {task}"
            [discord]
            [follow_ups]
            enabled = true
        "#,
        )
        .unwrap();
        config.slack = Some(slack_config(Some(TEAM), conversation));
        config
    }

    #[tokio::test]
    async fn mentions_start_then_continue_the_channel_run_and_threads_are_their_own() {
        let executor = Arc::new(FakeExecutor::default());
        let executors: Executors =
            HashMap::from([(ExecutorKind::T3, executor.clone() as Arc<dyn Executor>)]);
        let api = FakeApi::new(SOCKET_URL);
        let store = Arc::new(Store::open_in_memory().unwrap());
        let bot = Arc::new(SlackBot {
            config: Arc::new(bot_config(ConversationMode::Continue)),
            executors: Arc::new(executors),
            store: store.clone(),
            batches: Batches::new(Arc::new(ConversationLocks::default())),
            api: api.clone(),
        });
        let (listener, _connector, task) = start(api.clone(), bot).await;
        let mut ws = accept(&listener).await;
        send(&mut ws, json!({"type": "hello"})).await;

        let answers = || {
            api.posts
                .lock()
                .unwrap()
                .iter()
                .filter(|p| p["text"].as_str().unwrap().contains("answer "))
                .count()
        };
        let mut mention = async |envelope_id: &str, event_id: &str, event: Value, done: usize| {
            send(&mut ws, envelope(envelope_id, event_id, event)).await;
            assert_eq!(next_text(&mut ws).await, ack(envelope_id));
            eventually("the answer", || answers() == done).await;
        };

        mention(
            "env-1",
            "Ev1",
            mention_event("first task", "1700000001.000001"),
            1,
        )
        .await;
        mention(
            "env-2",
            "Ev2",
            mention_event("second", "1700000002.000001"),
            2,
        )
        .await;
        // Redelivered: no third job.
        mention(
            "env-3",
            "Ev2",
            mention_event("second", "1700000002.000001"),
            2,
        )
        .await;
        let mut in_thread = mention_event("thread task", "1700000003.000001");
        in_thread["thread_ts"] = json!("1700000001.000001");
        mention("env-4", "Ev4", in_thread, 3).await;
        mention(
            "env-5",
            "Ev5",
            mention_event("NEW start over", "1700000004.000001"),
            4,
        )
        .await;

        let jobs = executor.jobs.lock().unwrap().clone();
        assert_eq!(jobs.len(), 4);
        assert_eq!(jobs[0].continue_from, None);
        assert!(jobs[0].prompt.starts_with("Template: first task"));
        assert!(
            jobs[0].prompt.contains("FOLLOW_UP_IN"),
            "follow-ups work on Slack too"
        );
        assert_eq!(jobs[0].worktree.as_deref(), Some("main"));
        assert_eq!(jobs[0].title, "Slack: first task");
        assert_eq!(jobs[1].continue_from.as_deref(), Some("ref-1"));
        assert_eq!(jobs[1].prompt, "second");
        assert_eq!(
            jobs[2].continue_from, None,
            "a thread is its own conversation"
        );
        assert_eq!(jobs[3].continue_from, None, "new resets");
        assert!(jobs[3].prompt.starts_with("Template: start over\n\n"));
        let stored = |id: &str| {
            store
                .conversation("slack", id, std::path::Path::new("/example"))
                .unwrap()
                .map(|c| c.reference)
        };
        assert_eq!(stored(CHANNEL).as_deref(), Some("ref-4"));
        assert_eq!(
            stored(&format!("{CHANNEL}:1700000001.000001")).as_deref(),
            Some("ref-3")
        );

        let posts = api.posts.lock().unwrap().clone();
        for post in &posts {
            assert!(!without_our_link(post).contains('<'), "{post}");
            assert_eq!(post["link_names"], json!(false));
        }
        // The thread's status and answer went into the thread; the rest not.
        let threaded: Vec<_> = posts
            .iter()
            .filter(|p| p.get("thread_ts").is_some())
            .collect();
        assert_eq!(threaded.len(), 2);
        assert!(
            threaded
                .iter()
                .all(|p| p["thread_ts"] == json!("1700000001.000001"))
        );
        // Every status message was deleted; the answer ends with the footer.
        assert_eq!(api.deletes.lock().unwrap().len(), 4);
        let first_answer = posts[1]["text"].as_str().unwrap();
        assert!(
            first_answer.starts_with("answer 1 &lt;!channel&gt;"),
            "{first_answer}"
        );
        assert!(first_answer.ends_with(&format!("`t3` · 0:00 · <{OUR_LINK}|open in T3>")));
        task.abort();
    }

    #[tokio::test]
    async fn fresh_channels_start_a_new_run_for_every_mention() {
        let executor = Arc::new(FakeExecutor::default());
        let executors: Executors =
            HashMap::from([(ExecutorKind::T3, executor.clone() as Arc<dyn Executor>)]);
        let api = FakeApi::new(SOCKET_URL);
        let bot = SlackBot {
            config: Arc::new(bot_config(ConversationMode::Fresh)),
            executors: Arc::new(executors),
            store: Arc::new(Store::open_in_memory().unwrap()),
            batches: Batches::new(Arc::new(ConversationLocks::default())),
            api,
        };
        let config = slack_config(Some(TEAM), ConversationMode::Fresh);
        for (i, ts) in ["1.1", "1.2"].iter().enumerate() {
            let mention = filter(
                &envelope("e", &format!("Ev{i}"), mention_event("task", ts)),
                &config,
            )
            .unwrap();
            bot.handle(mention).await;
        }
        let jobs = executor.jobs.lock().unwrap();
        assert!(jobs.iter().all(|job| job.continue_from.is_none()));
    }

    #[tokio::test]
    async fn a_stored_run_from_another_project_or_invalid_is_not_continued() {
        let executor = Arc::new(FakeExecutor::default());
        let executors: Executors =
            HashMap::from([(ExecutorKind::T3, executor.clone() as Arc<dyn Executor>)]);
        let api = FakeApi::new(SOCKET_URL);
        let store = Arc::new(Store::open_in_memory().unwrap());
        let run = |reference: &str| Conversation {
            executor: ExecutorKind::T3,
            reference: reference.into(),
        };
        store
            .set_conversation(
                "slack",
                CHANNEL,
                &run("elsewhere"),
                std::path::Path::new("/other"),
            )
            .unwrap();
        let bot = SlackBot {
            config: Arc::new(bot_config(ConversationMode::Continue)),
            executors: Arc::new(executors),
            store: store.clone(),
            batches: Batches::new(Arc::new(ConversationLocks::default())),
            api: api.clone(),
        };
        let config = slack_config(Some(TEAM), ConversationMode::Continue);
        let mention = |ts: &str, text: &str| {
            filter(&envelope("e", ts, mention_event(text, ts)), &config).unwrap()
        };
        bot.handle(mention("1.1", "task")).await;
        assert_eq!(executor.jobs.lock().unwrap()[0].continue_from, None);
        // A planted flag-like reference is refused, not run.
        store.raw_execute(
            "UPDATE conversations SET reference = ?1 WHERE platform = 'slack'",
            "--flag",
        );
        bot.handle(mention("1.2", "task")).await;
        assert_eq!(executor.jobs.lock().unwrap().len(), 1);
        let last = api.posts.lock().unwrap().last().unwrap()["text"].clone();
        assert!(
            last.as_str()
                .unwrap()
                .contains("Send @bot new &lt;task&gt;"),
            "{last}"
        );
        // ... and `new` still resets it.
        bot.handle(mention("1.3", "new task")).await;
        assert_eq!(executor.jobs.lock().unwrap()[1].continue_from, None);
    }

    #[tokio::test]
    async fn a_rate_limited_middle_chunk_waits_as_told_and_every_chunk_posts_in_order() {
        let api = FakeApi::new(SOCKET_URL);
        let clock = Arc::new(FakeClock::default());
        *api.clock.lock().unwrap() = Some(clock.clone());
        *api.limit_attempt.lock().unwrap() = Some((1, Duration::from_secs(7)));
        let paced = Paced::new(api.clone(), clock.clone());
        let footer = render_footer(ExecutorKind::T3, Duration::ZERO, &Progress::default());
        let messages = answer_messages(&"word ".repeat(2000), &footer, MESSAGE_LIMIT);
        assert_eq!(messages.len(), 3);
        for message in &messages {
            paced
                .post(message_body(CHANNEL, message, None, None))
                .await
                .unwrap();
        }
        // A thread of the same channel shares its pace; another channel does not.
        paced
            .post(message_body(CHANNEL, "thread", Some("1.2"), None))
            .await
            .unwrap();
        let before = clock.now();
        paced
            .post(message_body("C0EXAMPLE02", "other", None, None))
            .await
            .unwrap();
        assert_eq!(clock.now(), before, "another channel does not wait");

        let attempts = api.attempts.lock().unwrap().clone();
        let times: Vec<u64> = attempts.iter().map(|(t, _)| t.as_secs()).collect();
        // 0: first chunk; 1: second, rejected; 8: second again after 7s; 9: third; 10: thread.
        assert_eq!(times, [0, 1, 8, 9, 10, 10]);
        assert_eq!(attempts[1].1, attempts[2].1);
        let posted: Vec<String> = api
            .posts
            .lock()
            .unwrap()
            .iter()
            .map(|p| p["text"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(posted[..3], messages[..]);
        assert!(posted[2].ends_with(&footer));
    }

    #[tokio::test]
    async fn a_call_still_rate_limited_after_the_bounded_retries_fails() {
        struct AlwaysLimited;
        #[async_trait]
        impl SlackApi for AlwaysLimited {
            async fn open_connection(&self) -> anyhow::Result<String> {
                unreachable!()
            }
            async fn bot_user_id(&self) -> anyhow::Result<String> {
                unreachable!()
            }
            async fn post(&self, _body: Value) -> anyhow::Result<String> {
                Err(RateLimited {
                    method: "chat.postMessage".into(),
                    retry_after: Duration::from_secs(20),
                }
                .into())
            }
            async fn update(&self, _body: Value) -> anyhow::Result<()> {
                Err(RateLimited {
                    method: "chat.update".into(),
                    retry_after: Duration::from_secs(120),
                }
                .into())
            }
            async fn delete(&self, _c: &str, _t: &str) -> anyhow::Result<()> {
                Ok(())
            }
        }
        let clock = Arc::new(FakeClock::default());
        let paced = Paced::new(Arc::new(AlwaysLimited), clock.clone());
        let err = paced
            .post(message_body(CHANNEL, "x", None, None))
            .await
            .unwrap_err();
        assert!(retry_after(&err).is_some());
        assert!(clock.now() <= MAX_RETRY_WAIT, "waited {:?}", clock.now());
        assert_eq!(
            clock
                .sleeps
                .lock()
                .unwrap()
                .iter()
                .filter(|d| d.as_secs() == 20)
                .count(),
            3
        );
        // A single wait beyond the cap is not waited at all.
        let start = clock.now();
        assert!(
            paced
                .update(message_body(CHANNEL, "x", None, Some("1.2")))
                .await
                .is_err()
        );
        assert!(clock.now() - start <= CHANNEL_INTERVAL);
    }

    #[tokio::test]
    async fn a_huge_retry_after_following_an_earlier_retry_fails_without_overflow() {
        #[derive(Default)]
        struct ThenHuge(std::sync::atomic::AtomicUsize);
        #[async_trait]
        impl SlackApi for ThenHuge {
            async fn open_connection(&self) -> anyhow::Result<String> {
                unreachable!()
            }
            async fn bot_user_id(&self) -> anyhow::Result<String> {
                unreachable!()
            }
            async fn post(&self, _body: Value) -> anyhow::Result<String> {
                let first = self.0.fetch_add(1, Ordering::SeqCst) == 0;
                Err(RateLimited {
                    method: "chat.postMessage".into(),
                    retry_after: if first {
                        Duration::from_secs(1)
                    } else {
                        Duration::MAX
                    },
                }
                .into())
            }
            async fn update(&self, _body: Value) -> anyhow::Result<()> {
                unreachable!()
            }
            async fn delete(&self, _c: &str, _t: &str) -> anyhow::Result<()> {
                unreachable!()
            }
        }
        let clock = Arc::new(FakeClock::default());
        let api = Arc::new(ThenHuge::default());
        let paced = Paced::new(api.clone(), clock.clone());
        let err = paced
            .post(message_body(CHANNEL, "x", None, None))
            .await
            .unwrap_err();
        assert_eq!(retry_after(&err), Some(Duration::MAX));
        assert_eq!(api.0.load(Ordering::SeqCst), 2);
        assert!(clock.now() <= MAX_RETRY_WAIT);
    }

    #[test]
    fn reconnecting_honours_retry_after_from_slack() {
        let (base, max) = (Duration::from_secs(1), Duration::from_secs(60));
        let mut failures = 0;
        let lost = |retry_after| SessionEnd::Lost {
            hello: false,
            retry_after,
        };
        assert_eq!(
            reconnect_delay(lost(None), &mut failures, base, max, 0.0),
            base
        );
        assert_eq!(
            reconnect_delay(
                lost(Some(Duration::from_secs(30))),
                &mut failures,
                base,
                max,
                0.0
            ),
            Duration::from_secs(30)
        );
        assert_eq!(
            reconnect_delay(
                lost(Some(Duration::from_secs(3600))),
                &mut failures,
                base,
                max,
                0.0
            ),
            MAX_RETRY_WAIT
        );
        assert_eq!(
            reconnect_delay(SessionEnd::Refresh, &mut failures, base, max, 0.0),
            Duration::ZERO
        );
        assert_eq!(failures, 0);
    }

    fn bot_with(api: Arc<FakeApi>, executor: Arc<dyn Executor>) -> SlackBot {
        SlackBot {
            config: Arc::new(bot_config(ConversationMode::Continue)),
            executors: Arc::new(HashMap::from([(ExecutorKind::T3, executor)])),
            store: Arc::new(Store::open_in_memory().unwrap()),
            batches: Batches::new(Arc::new(ConversationLocks::default())),
            api,
        }
    }

    #[tokio::test]
    async fn a_status_that_cannot_be_deleted_shows_its_final_state_and_the_answer_still_posts() {
        let api = FakeApi::new(SOCKET_URL);
        api.fail_delete.store(true, Ordering::SeqCst);
        let bot = bot_with(api.clone(), Arc::new(FakeExecutor::default()));
        let config = slack_config(Some(TEAM), ConversationMode::Continue);
        let mention = filter(&envelope("e", "Ev1", mention_event("task", "1.1")), &config).unwrap();
        bot.handle(mention).await;
        let updates = api.updates.lock().unwrap().clone();
        let last = updates.last().expect("a final status edit");
        assert_eq!(last["ts"], json!("1700000000.000001"));
        assert!(
            last["text"]
                .as_str()
                .unwrap()
                .starts_with(":white_check_mark: `t3` finished"),
            "{last}"
        );
        let posts = api.posts.lock().unwrap();
        assert_eq!(posts.len(), 2);
        assert!(posts[1]["text"].as_str().unwrap().starts_with("answer 1"));
    }

    /// Reports its reference at once, continues the run it is given (a new
    /// run gets `ref-<n>`), and with `hold_first` keeps the first run going
    /// until `release`. Logs when each run starts and ends.
    #[derive(Default)]
    struct GateExecutor {
        hold_first: bool,
        jobs: Mutex<Vec<Job>>,
        events: Mutex<Vec<String>>,
        started: Notify,
        release: Notify,
    }

    #[async_trait]
    impl Executor for GateExecutor {
        async fn run(&self, job: &Job, progress: &ProgressSender) -> anyhow::Result<RunOutput> {
            let n = {
                let mut jobs = self.jobs.lock().unwrap();
                jobs.push(job.clone());
                jobs.len()
            };
            let reference = job.continue_from.clone().unwrap_or(format!("ref-{n}"));
            self.events.lock().unwrap().push(format!("start {n}"));
            progress.send_replace(Progress {
                reference: Some(reference.clone()),
                ..Progress::default()
            });
            self.started.notify_one();
            if self.hold_first && n == 1 {
                self.release.notified().await;
            }
            self.events.lock().unwrap().push(format!("end {n}"));
            Ok(RunOutput {
                reply: format!("answer {n}"),
                reference: Some(reference),
            })
        }
    }

    /// A mention in the test channel.
    fn at(text: &str, ts: &str) -> Mention {
        let config = slack_config(Some(TEAM), ConversationMode::Continue);
        filter(
            &envelope("e", &format!("Ev{ts}"), mention_event(text, ts)),
            &config,
        )
        .unwrap()
    }

    /// Lets other tasks and the blocking pool run until `check` holds; never
    /// sleeps.
    async fn until(what: &str, check: impl Fn() -> bool) {
        for _ in 0..1_000_000 {
            if check() {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("never happened: {what}");
    }

    fn texts(api: &FakeApi) -> Vec<String> {
        api.posts
            .lock()
            .unwrap()
            .iter()
            .map(|p| p["text"].as_str().unwrap().to_string())
            .collect()
    }

    fn stored_reference(bot: &SlackBot) -> Option<String> {
        bot.store
            .conversation("slack", CHANNEL, std::path::Path::new("/example"))
            .unwrap()
            .map(|c| c.reference)
    }

    /// The queued note goes through the same escaping as every other note:
    /// its bytes are posted unchanged, and a note text with Slack's control
    /// characters is escaped on that path.
    #[tokio::test]
    async fn the_queued_note_is_escaped_like_every_other_note() {
        let api = FakeApi::new(SOCKET_URL);
        let bot = bot_with(api.clone(), Arc::new(GateExecutor::default()));
        let notes = SlackNotes(&bot);
        let mention = at("next", "1.1");
        notes.say_queued(&mention).await.unwrap();
        notes.say(&mention, "a & <b> > c").await.unwrap();
        assert_eq!(texts(&api), [QUEUED_NOTE, "a &amp; &lt;b&gt; &gt; c"]);
    }

    #[tokio::test]
    async fn a_second_message_is_told_it_is_queued_and_runs_after_the_first() {
        let api = FakeApi::new(SOCKET_URL);
        let executor = Arc::new(GateExecutor {
            hold_first: true,
            ..GateExecutor::default()
        });
        let bot = Arc::new(bot_with(api.clone(), executor.clone()));
        let first = tokio::spawn({
            let bot = bot.clone();
            async move { bot.handle(at("first", "1.1")).await }
        });
        executor.started.notified().await;
        // Saved while the run is still going: a restart now keeps it.
        until("the early save", || {
            stored_reference(&bot).as_deref() == Some("ref-1")
        })
        .await;

        let second = tokio::spawn({
            let bot = bot.clone();
            async move { bot.handle(at("second", "1.2")).await }
        });
        until("the queued note", || {
            texts(&api).iter().any(|t| t == QUEUED_NOTE)
        })
        .await;
        assert_eq!(*executor.events.lock().unwrap(), ["start 1"]);
        let note = texts(&api).iter().position(|t| t == QUEUED_NOTE).unwrap();
        println!("queued note: {}", texts(&api)[note]);

        executor.release.notify_one();
        first.await.unwrap();
        second.await.unwrap();
        assert_eq!(
            *executor.events.lock().unwrap(),
            ["start 1", "end 1", "start 2", "end 2"]
        );
        assert_eq!(
            executor.jobs.lock().unwrap()[1].continue_from.as_deref(),
            Some("ref-1")
        );
        // The note went away when the second run started.
        let note_ts = format!("1700000000.{:06}", note + 1);
        assert!(api.deletes.lock().unwrap().contains(&note_ts));
    }

    /// A plain message in the mention-free channel, optionally in a thread.
    fn free(text: &str, ts: &str, thread: Option<&str>) -> Mention {
        let mut event = message_event(FREE, text, ts);
        if let Some(thread) = thread {
            event["thread_ts"] = json!(thread);
        }
        filter(
            &envelope("e", &format!("Ev{ts}"), event),
            &mention_free_config(),
        )
        .unwrap()
    }

    fn free_bot(api: Arc<FakeApi>, executor: Arc<dyn Executor>) -> SlackBot {
        let mut bot = bot_with(api, executor);
        let mut config = bot_config(ConversationMode::Continue);
        config.slack = Some(mention_free_config());
        bot.config = Arc::new(config);
        bot
    }

    /// In a mention-free channel (and in a thread there), three messages
    /// that arrive during a run get one queued note that counts to three and
    /// become one follow-on run with the three texts in order; a mention in
    /// the batch is batched like the rest.
    #[tokio::test]
    async fn messages_during_a_run_in_a_mention_free_channel_become_one_run() {
        for thread in [None, Some("1700000000.000900")] {
            let api = FakeApi::new(SOCKET_URL);
            let executor = Arc::new(GateExecutor {
                hold_first: true,
                ..GateExecutor::default()
            });
            let bot = Arc::new(free_bot(api.clone(), executor.clone()));
            let first = tokio::spawn({
                let bot = bot.clone();
                async move { bot.handle(free("first", "1.1", thread)).await }
            });
            executor.started.notified().await;
            let leader = tokio::spawn({
                let bot = bot.clone();
                async move { bot.handle(free("one", "1.2", thread)).await }
            });
            until("the queued note", || {
                texts(&api).iter().any(|t| t == QUEUED_NOTE)
            })
            .await;
            bot.handle(free("two", "1.3", thread)).await;
            bot.handle(free(&format!("<@{BOT}> three"), "1.4", thread))
                .await;
            let updates = api.updates.lock().unwrap().clone();
            let counts: Vec<&str> = updates
                .iter()
                .map(|u| u["text"].as_str().unwrap())
                .collect();
            assert_eq!(
                counts,
                [
                    "⏳ 2 messages queued behind the current run in this conversation; they start together as one task when that one ends.",
                    "⏳ 3 messages queued behind the current run in this conversation; they start together as one task when that one ends.",
                ]
            );
            // Each edit goes to the note's channel, which the message it is
            // attached to decides.
            for update in &updates {
                assert_eq!(update["channel"], json!(FREE), "{update}");
            }
            assert_eq!(
                texts(&api).iter().filter(|t| t.starts_with('⏳')).count(),
                1,
                "one note for the batch"
            );
            executor.release.notify_one();
            first.await.unwrap();
            leader.await.unwrap();
            let jobs = executor.jobs.lock().unwrap().clone();
            assert_eq!(jobs.len(), 2, "exactly one follow-on run");
            assert_eq!(jobs[1].prompt, "one\n\ntwo\n\nthree");
            assert_eq!(jobs[1].continue_from.as_deref(), Some("ref-1"));
            // The note went when the batch started; the answers stay in
            // the thread.
            let note = texts(&api).iter().position(|t| t == QUEUED_NOTE).unwrap();
            assert!(
                api.deletes
                    .lock()
                    .unwrap()
                    .contains(&format!("1700000000.{:06}", note + 1))
            );
            for post in api.posts.lock().unwrap().iter() {
                assert_eq!(post.get("thread_ts").and_then(Value::as_str), thread);
            }
        }
    }

    #[tokio::test]
    async fn new_in_a_slack_batch_drops_what_came_before_with_one_notice() {
        let api = FakeApi::new(SOCKET_URL);
        let executor = Arc::new(GateExecutor {
            hold_first: true,
            ..GateExecutor::default()
        });
        let bot = Arc::new(free_bot(api.clone(), executor.clone()));
        let first = tokio::spawn({
            let bot = bot.clone();
            async move { bot.handle(free("first", "1.1", None)).await }
        });
        executor.started.notified().await;
        let leader = tokio::spawn({
            let bot = bot.clone();
            async move { bot.handle(free("old idea", "1.2", None)).await }
        });
        until("the queued note", || {
            texts(&api).iter().any(|t| t == QUEUED_NOTE)
        })
        .await;
        bot.handle(free("new", "1.3", None)).await;
        bot.handle(free("fresh task", "1.4", None)).await;
        executor.release.notify_one();
        first.await.unwrap();
        leader.await.unwrap();
        let jobs = executor.jobs.lock().unwrap().clone();
        assert_eq!(jobs.len(), 2);
        assert_eq!(jobs[1].continue_from, None, "a fresh conversation");
        assert!(jobs[1].prompt.starts_with("Template: fresh task"));
        assert!(!jobs[1].prompt.contains("old idea"));
        let notices: Vec<_> = texts(&api)
            .into_iter()
            .filter(|t| t == "1 earlier message was dropped: `new` came after it.")
            .collect();
        assert_eq!(notices.len(), 1);
    }

    /// In a mention-free channel the eleventh message that arrives during a
    /// run is told the queue is full, in its place, and is not run.
    #[tokio::test]
    async fn a_full_batch_in_a_mention_free_channel_is_answered_with_the_full_queue_note() {
        let api = FakeApi::new(SOCKET_URL);
        let executor = Arc::new(GateExecutor {
            hold_first: true,
            ..GateExecutor::default()
        });
        let bot = Arc::new(free_bot(api.clone(), executor.clone()));
        let first = tokio::spawn({
            let bot = bot.clone();
            async move { bot.handle(free("first", "1.1", None)).await }
        });
        executor.started.notified().await;
        let leader = tokio::spawn({
            let bot = bot.clone();
            async move { bot.handle(free("m0", "2.0", None)).await }
        });
        until("the queued note", || {
            texts(&api).iter().any(|t| t == QUEUED_NOTE)
        })
        .await;
        for n in 1..conversation::MAX_WAITING {
            bot.handle(free(&format!("m{n}"), &format!("2.{n}"), None))
                .await;
        }
        let posts_before = texts(&api).len();
        bot.handle(free("late", "3.0", None)).await;
        let posts = api.posts.lock().unwrap().clone();
        assert_eq!(posts.len(), posts_before + 1);
        let told = posts.last().unwrap();
        assert_eq!(
            told["text"],
            json!(
                "Not queued: 10 messages are already waiting in this conversation. Send it again once the current run has finished."
            )
        );
        assert_eq!(told["channel"], json!(FREE));
        executor.release.notify_one();
        first.await.unwrap();
        leader.await.unwrap();
        let jobs = executor.jobs.lock().unwrap().clone();
        assert_eq!(jobs.len(), 2);
        assert!(jobs[1].prompt.contains("m9"));
        assert!(!jobs[1].prompt.contains("late"));
    }

    #[tokio::test]
    async fn a_queued_note_that_cannot_be_deleted_shows_that_its_run_started() {
        let api = FakeApi::new(SOCKET_URL);
        api.fail_delete.store(true, Ordering::SeqCst);
        let executor = Arc::new(GateExecutor {
            hold_first: true,
            ..GateExecutor::default()
        });
        let bot = Arc::new(bot_with(api.clone(), executor.clone()));
        let first = tokio::spawn({
            let bot = bot.clone();
            async move { bot.handle(at("first", "1.1")).await }
        });
        executor.started.notified().await;
        let second = tokio::spawn({
            let bot = bot.clone();
            async move { bot.handle(at("second", "1.2")).await }
        });
        until("the queued note", || {
            texts(&api).iter().any(|t| t == QUEUED_NOTE)
        })
        .await;
        let note = texts(&api).iter().position(|t| t == QUEUED_NOTE).unwrap();
        executor.release.notify_one();
        first.await.unwrap();
        second.await.unwrap();
        let note_ts = format!("1700000000.{:06}", note + 1);
        let updates = api.updates.lock().unwrap().clone();
        assert!(
            updates.iter().any(|u| u["ts"] == json!(note_ts)
                && u["text"] == json!(conversation::QUEUED_NOTE_STARTED)),
            "{updates:?}"
        );
    }

    #[tokio::test]
    async fn new_says_a_new_conversation_started_only_when_context_was_dropped() {
        let api = FakeApi::new(SOCKET_URL);
        let executor = Arc::new(GateExecutor::default());
        let bot = bot_with(api.clone(), executor.clone());
        bot.handle(at("first", "1.1")).await;
        bot.handle(at("New tests fail in CI", "1.2")).await;
        let jobs = executor.jobs.lock().unwrap().clone();
        assert_eq!(jobs[1].continue_from, None);
        assert!(jobs[1].prompt.starts_with("Template: tests fail in CI\n"));
        let answer = texts(&api).last().unwrap().clone();
        println!("answer after `new`: {answer}");
        assert!(
            answer.ends_with(" · started a new conversation"),
            "{answer}"
        );
        // Nothing stored: nothing dropped, nothing said.
        bot.store.clear_conversation("slack", CHANNEL).unwrap();
        bot.handle(at("new start", "1.3")).await;
        let answer = texts(&api).last().unwrap().clone();
        assert!(!answer.contains(NEW_CONVERSATION_NOTE), "{answer}");
    }

    #[tokio::test]
    async fn a_store_that_cannot_write_does_not_stop_runs_or_reset() {
        let api = FakeApi::new(SOCKET_URL);
        let executor = Arc::new(GateExecutor::default());
        let bot = bot_with(api.clone(), executor.clone());
        bot.handle(at("first", "1.1")).await;
        assert_eq!(stored_reference(&bot).as_deref(), Some("ref-1"));
        bot.store.raw_batch(
            "CREATE TRIGGER no_insert BEFORE INSERT ON conversations BEGIN SELECT RAISE(ABORT, 'disk full'); END;
             CREATE TRIGGER no_update BEFORE UPDATE ON conversations BEGIN SELECT RAISE(ABORT, 'disk full'); END;
             CREATE TRIGGER no_delete BEFORE DELETE ON conversations BEGIN SELECT RAISE(ABORT, 'disk full'); END;",
        );

        // The same run continues: nothing to write, no warning.
        bot.handle(at("second", "1.2")).await;
        assert_eq!(
            executor.jobs.lock().unwrap()[1].continue_from.as_deref(),
            Some("ref-1")
        );
        let answer = texts(&api).last().unwrap().clone();
        assert!(answer.starts_with("answer 2"), "{answer}");
        assert!(!answer.contains(NOT_SAVED_NOTE), "{answer}");

        // `new` alone: the row stays, but this process forgets it.
        bot.handle(at("new", "1.3")).await;
        assert_eq!(texts(&api).last().unwrap(), FORGOTTEN_NOT_SAVED);
        assert_eq!(stored_reference(&bot).as_deref(), Some("ref-1"));
        bot.handle(at("third", "1.4")).await;
        assert_eq!(executor.jobs.lock().unwrap()[2].continue_from, None);
        let answer = texts(&api).last().unwrap().clone();
        println!("answer when the store cannot save: {answer}");
        assert!(answer.starts_with("answer 3"), "{answer}");
        assert!(
            answer.ends_with(" · ⚠️ could not save this conversation"),
            "{answer}"
        );

        // `new <task>` with a failing delete still starts fresh, and says so.
        bot.handle(at("new fourth", "1.5")).await;
        assert_eq!(executor.jobs.lock().unwrap()[3].continue_from, None);
        let answer = texts(&api).last().unwrap().clone();
        assert!(
            answer.ends_with(" · started a new conversation · ⚠️ could not save this conversation"),
            "{answer}"
        );
        assert!(bot.locks().is_forgotten(PLATFORM, CHANNEL));

        // The disk has room again: a reset that is saved drops the marker.
        bot.store
            .raw_batch("DROP TRIGGER no_insert; DROP TRIGGER no_update; DROP TRIGGER no_delete;");
        bot.handle(at("new", "1.6")).await;
        assert_eq!(stored_reference(&bot), None);
        assert!(!bot.locks().is_forgotten(PLATFORM, CHANNEL));
    }

    /// Waits for `release` before answering.
    #[derive(Default)]
    struct SlowExecutor {
        release: Notify,
        started: AtomicUsize,
    }

    #[async_trait]
    impl Executor for SlowExecutor {
        async fn run(&self, _job: &Job, _progress: &ProgressSender) -> anyhow::Result<RunOutput> {
            self.started.fetch_add(1, Ordering::SeqCst);
            self.release.notified().await;
            Ok(RunOutput {
                reply: "late answer".into(),
                reference: Some("ref-slow".into()),
            })
        }
    }

    #[tokio::test]
    async fn a_socket_that_drops_during_a_run_does_not_lose_the_answer() {
        let api = FakeApi::new(SOCKET_URL);
        let executor = Arc::new(SlowExecutor::default());
        let bot = Arc::new(bot_with(api.clone(), executor.clone()));
        let (listener, connector, task) = start(api.clone(), bot).await;
        let mut ws = accept(&listener).await;
        send(&mut ws, json!({"type": "hello"})).await;
        send(
            &mut ws,
            envelope("env-1", "Ev1", mention_event("task", "1.1")),
        )
        .await;
        assert_eq!(next_text(&mut ws).await, ack("env-1"));
        eventually("the run to start", || {
            executor.started.load(Ordering::SeqCst) == 1
        })
        .await;
        drop(ws);
        let _again = accept(&listener).await;
        assert_eq!(connector.connects.load(Ordering::SeqCst), 2);
        executor.release.notify_waiters();
        eventually("the answer", || {
            api.posts
                .lock()
                .unwrap()
                .iter()
                .any(|p| p["text"].as_str().unwrap().starts_with("late answer"))
        })
        .await;
        task.abort();
    }

    // -----------------------------------------------------------------------
    // Proactive messages and follow-ups on Slack
    // -----------------------------------------------------------------------

    /// Answers in order; every run gets reference `ref-N` and our T3 link.
    #[derive(Default)]
    struct Answers {
        replies: Mutex<std::collections::VecDeque<String>>,
        jobs: Mutex<Vec<Job>>,
    }

    impl Answers {
        fn new(replies: &[&str]) -> Arc<Self> {
            let answers = Self::default();
            answers
                .replies
                .lock()
                .unwrap()
                .extend(replies.iter().map(|r| r.to_string()));
            Arc::new(answers)
        }
    }

    #[async_trait]
    impl Executor for Answers {
        async fn run(&self, job: &Job, progress: &ProgressSender) -> anyhow::Result<RunOutput> {
            let n = {
                let mut jobs = self.jobs.lock().unwrap();
                jobs.push(job.clone());
                jobs.len()
            };
            progress.send_modify(|p| p.link = Some(OUR_LINK.into()));
            Ok(RunOutput {
                reply: self.replies.lock().unwrap().pop_front().unwrap_or_default(),
                reference: Some(format!("ref-{n}")),
            })
        }
    }

    fn slack_mention(task: &str, thread_ts: Option<&str>) -> Mention {
        Mention {
            event_id: "Ev9".into(),
            channel: CHANNEL.into(),
            user: USER.into(),
            task: task.into(),
            ts: "1700000009.000001".into(),
            thread_ts: thread_ts.map(Into::into),
            mentions_bot: true,
        }
    }

    fn proactive(
        config: Arc<Config>,
        executor: Arc<dyn Executor>,
        api: Arc<dyn SlackApi>,
        store: Arc<Store>,
    ) -> Arc<crate::source::ProactiveRunner> {
        let executors: Executors = HashMap::from([(ExecutorKind::T3, executor)]);
        Arc::new(
            crate::source::ProactiveRunner::new("unused", config, Arc::new(executors))
                .with_slack(Some(api))
                .with_store(store),
        )
    }

    fn schedule_into_channel(config: &mut Config, name: &str) {
        config.schedules.push(
            toml::from_str(&format!(
                "name = \"{name}\"\nslack_channel_id = \"{CHANNEL}\"\nat = \"08:00\"\nprompt = \"look\""
            ))
            .unwrap(),
        );
    }

    #[tokio::test]
    async fn a_slack_schedule_posts_once_and_a_mention_in_its_thread_continues_it() {
        let mut config = bot_config(ConversationMode::Continue);
        schedule_into_channel(&mut config, "check");
        let config = Arc::new(config);
        let executor = Answers::new(&[
            "Started.\nFOLLOW_UP_IN: 2h | look again",
            "CI is red on main.",
            "It is green again.",
            "Back to my own work.",
        ]);
        let api = FakeApi::new(SOCKET_URL);
        let store = Arc::new(Store::open_in_memory().unwrap());
        let executors: Executors =
            HashMap::from([(ExecutorKind::T3, executor.clone() as Arc<dyn Executor>)]);
        let bot = SlackBot {
            config: config.clone(),
            executors: Arc::new(executors),
            store: store.clone(),
            batches: Batches::new(Arc::new(ConversationLocks::default())),
            api: api.clone(),
        };
        // The owner's own channel conversation, with a pending follow-up.
        bot.handle(slack_mention("my task", None)).await;
        let owner_follow_up = store.follow_up("slack", CHANNEL).unwrap().unwrap();
        let before = api.posts.lock().unwrap().len();

        let runner = proactive(config.clone(), executor.clone(), api.clone(), store.clone());
        crate::schedule::run_once(runner, "check").await.unwrap();

        let posts = api.posts.lock().unwrap().clone();
        assert_eq!(posts.len(), before + 1, "{posts:?}");
        let post = &posts[before];
        assert_eq!(post["channel"], CHANNEL);
        assert!(post.get("thread_ts").is_none());
        assert_eq!(post["link_names"], false);
        assert_eq!(
            post["text"],
            format!(
                "🔔 Check-in *check* in `example`\nCI is red on main.\n\n`t3` · 0:00 · <{OUR_LINK}|open in T3>"
            )
        );
        // The FakeApi answers post N with ts 1700000000.00000N.
        let thread = format!("1700000000.{:06}", before + 1);
        let at = |id: &str| {
            store
                .conversation("slack", id, std::path::Path::new("/example"))
                .unwrap()
                .map(|c| c.reference)
        };
        assert_eq!(at(&format!("{CHANNEL}:{thread}")).as_deref(), Some("ref-2"));
        // The owner's conversation and its follow-up are untouched.
        assert_eq!(at(CHANNEL).as_deref(), Some("ref-1"));
        assert_eq!(
            store.follow_up("slack", CHANNEL).unwrap(),
            Some(owner_follow_up)
        );

        // A mention in the check-in's thread continues the check-in's run ...
        bot.handle(slack_mention("is it still red?", Some(&thread)))
            .await;
        // ... and a plain mention in the channel the owner's own.
        bot.handle(slack_mention("and mine?", None)).await;
        let jobs = executor.jobs.lock().unwrap().clone();
        assert_eq!(jobs.len(), 4);
        assert_eq!(jobs[2].continue_from.as_deref(), Some("ref-2"));
        assert_eq!(jobs[2].prompt, "is it still red?");
        assert_eq!(jobs[3].continue_from.as_deref(), Some("ref-1"));
        let last = api.posts.lock().unwrap().clone();
        assert!(last.iter().any(|p| p["thread_ts"] == thread.as_str()));
    }

    #[tokio::test]
    async fn two_schedules_into_one_slack_channel_at_once_get_two_threads() {
        let mut config = bot_config(ConversationMode::Continue);
        schedule_into_channel(&mut config, "one");
        schedule_into_channel(&mut config, "two");
        let config = Arc::new(config);
        let executor = Answers::new(&["first finding", "second finding"]);
        let api = FakeApi::new(SOCKET_URL);
        let store = Arc::new(Store::open_in_memory().unwrap());
        let runner = proactive(config, executor.clone(), api.clone(), store.clone());
        let (a, b) = tokio::join!(
            crate::schedule::run_once(runner.clone(), "one"),
            crate::schedule::run_once(runner.clone(), "two")
        );
        a.unwrap();
        b.unwrap();
        let posts = api.posts.lock().unwrap().clone();
        assert_eq!(posts.len(), 2);
        let mut refs = Vec::new();
        for n in 1..=2 {
            let key = format!("{CHANNEL}:1700000000.{n:06}");
            let run = store
                .conversation("slack", &key, std::path::Path::new("/example"))
                .unwrap()
                .unwrap();
            refs.push(run.reference);
        }
        refs.sort();
        assert_eq!(refs, vec!["ref-1", "ref-2"], "each thread has its own run");
        assert!(
            store
                .conversation("slack", CHANNEL, std::path::Path::new("/example"))
                .unwrap()
                .is_none(),
            "the channel's conversation is not touched"
        );
    }

    #[tokio::test]
    async fn a_slack_thread_follow_up_that_cannot_be_posted_is_logged_once_and_cleared() {
        use crate::followup::{self, Fired, Firing};
        let thread = "1700000001.000001";
        let key = format!("{CHANNEL}:{thread}");
        let config = Arc::new(bot_config(ConversationMode::Continue));
        let executor = Answers::new(&["Started.\nFOLLOW_UP_IN: 1h | look", "Done."]);
        let executors: Arc<Executors> = Arc::new(HashMap::from([(
            ExecutorKind::T3,
            executor.clone() as Arc<dyn Executor>,
        )]));
        let api = FakeApi::new(SOCKET_URL);
        let store = Arc::new(Store::open_in_memory().unwrap());
        let locks = Arc::new(ConversationLocks::default());
        let bot = SlackBot {
            config: config.clone(),
            executors: executors.clone(),
            store: store.clone(),
            batches: Batches::new(locks.clone()),
            api: api.clone(),
        };
        bot.handle(slack_mention("start", Some(thread))).await;
        let row = store.follow_up("slack", &key).unwrap().unwrap();
        let due = row.due_at + 60;
        let firing = Firing {
            config: config.clone(),
            store: store.clone(),
            locks,
            executors,
            clock: followup::Clock {
                now: Arc::new(move || due),
                local: |unix| {
                    chrono::DateTime::from_timestamp(unix, 0)
                        .unwrap()
                        .naive_utc()
                },
                from_local: |local| Some(local.and_utc().timestamp()),
            },
        };
        let Fired::Post(messages) = firing.fire_on(Platform::Slack, row.clone()).await.unwrap()
        else {
            panic!("expected a post");
        };
        // The thread is gone: Slack answers the next post with an error.
        let attempts = api.attempts.lock().unwrap().len();
        *api.limit_attempt.lock().unwrap() = Some((attempts, Duration::from_secs(1)));
        let runner = proactive(config.clone(), executor.clone(), api.clone(), store.clone());
        let place = followup::place_of(Platform::Slack, &row).unwrap();
        runner.post_texts(&place, "test", &messages).await;
        assert_eq!(
            api.attempts.lock().unwrap().len(),
            attempts + 1,
            "one attempt, no retry loop"
        );
        assert!(store.follow_up("slack", &key).unwrap().is_none(), "cleared");
        let again = followup::candidates_on(
            Platform::Slack,
            &store,
            &config.follow_ups,
            &firing.clock,
            &std::collections::HashSet::new(),
        )
        .unwrap();
        assert!(again.is_empty(), "nothing fires again");
    }

    /// Issue #26's probe: a reply in the thread of a proactive message whose
    /// later parts are still being posted continues the proactive run, and
    /// finishing the post leaves the reply's run alone.
    #[tokio::test]
    async fn a_reply_while_a_split_proactive_post_is_still_posting_continues_its_run() {
        #[derive(Default)]
        struct HoldSecond {
            posts: Mutex<Vec<Value>>,
            release: Notify,
        }
        #[async_trait]
        impl SlackApi for HoldSecond {
            async fn open_connection(&self) -> anyhow::Result<String> {
                unreachable!()
            }
            async fn bot_user_id(&self) -> anyhow::Result<String> {
                unreachable!()
            }
            async fn post(&self, body: Value) -> anyhow::Result<String> {
                let n = {
                    let mut posts = self.posts.lock().unwrap();
                    posts.push(body);
                    posts.len()
                };
                if n == 2 {
                    self.release.notified().await;
                }
                Ok(format!("1700000100.{n:06}"))
            }
            async fn update(&self, _body: Value) -> anyhow::Result<()> {
                Ok(())
            }
            async fn delete(&self, _c: &str, _t: &str) -> anyhow::Result<()> {
                Ok(())
            }
        }
        let held = Arc::new(HoldSecond::default());
        let api = FakeApi::new(SOCKET_URL);
        let executor = Arc::new(FakeExecutor::default());
        let bot = Arc::new(bot_with(api.clone(), executor.clone()));
        let runner = proactive(
            bot.config.clone(),
            executor.clone(),
            held.clone(),
            bot.store.clone(),
        );
        let message = crate::source::Message {
            discord: String::new(),
            slack: vec!["part 1".into(), "part 2".into()],
            cookout: Vec::new(),
            run: Some((
                Conversation {
                    executor: ExecutorKind::T3,
                    reference: "proactive-ref".into(),
                },
                "/example".into(),
            )),
        };
        let posting = tokio::spawn({
            let runner = runner.clone();
            async move {
                let destination = crate::config::Destination::Slack(CHANNEL.into());
                runner.post(&destination, "test", &message).await;
            }
        });
        let thread = "1700000100.000001";
        let key = format!("{CHANNEL}:{thread}");
        let stored = || {
            bot.store
                .conversation("slack", &key, std::path::Path::new("/example"))
                .unwrap()
                .map(|c| c.reference)
        };
        until("the thread's conversation", || {
            stored().as_deref() == Some("proactive-ref")
        })
        .await;
        // The second part is held while posting.
        until("the second part", || held.posts.lock().unwrap().len() == 2).await;

        let mut event = mention_event("and now?", "1700000101.000001");
        event["thread_ts"] = json!(thread);
        let config = slack_config(Some(TEAM), ConversationMode::Continue);
        let mention = filter(&envelope("e", "EvT", event), &config).unwrap();
        bot.handle(mention).await;
        assert_eq!(
            executor.jobs.lock().unwrap()[0].continue_from.as_deref(),
            Some("proactive-ref")
        );
        assert_eq!(stored().as_deref(), Some("ref-1"));

        held.release.notify_one();
        posting.await.unwrap();
        assert_eq!(stored().as_deref(), Some("ref-1"), "the reply's run stays");
    }

    #[tokio::test]
    async fn proactive_slack_posts_escape_hostile_text_split_and_are_paced() {
        use crate::source::{Message, Rich, run_proactive_job};
        let api = FakeApi::new(SOCKET_URL);
        let clock = Arc::new(FakeClock::default());
        *api.clock.lock().unwrap() = Some(clock.clone());
        // The first post is rate limited for 3 seconds.
        *api.limit_attempt.lock().unwrap() = Some((0, Duration::from_secs(3)));
        let paced: Arc<dyn SlackApi> = Arc::new(Paced::new(api.clone(), clock.clone()));
        let long = format!("{HOSTILE}\n{}", "word ".repeat(1_500));
        let executor = Answers::new(&[&long]);
        let store = Arc::new(Store::open_in_memory().unwrap());
        let runner = proactive(
            Arc::new(bot_config(ConversationMode::Continue)),
            executor.clone(),
            paced,
            store,
        );
        let job = Job {
            project: "/example".into(),
            prompt: "triage".into(),
            title: "t".into(),
            worktree: None,
            continue_from: None,
        };
        let header = Rich::new()
            .text(format!("📝 New issue #1 in owner/name: {HOSTILE}"))
            .text(" · ")
            .link("https://github.com/owner/name/issues/1");
        let crate::source::Outcome::Report(message) =
            run_proactive_job(&job, ExecutorKind::T3, executor.as_ref(), &header, &header).await
        else {
            panic!("expected a report");
        };
        let destination = crate::config::Destination::Slack(CHANNEL.into());
        runner.post(&destination, "test", &message).await;
        // A notice (skipped events, a failing poll) is escaped the same way.
        let notice = Message::notice(&Rich::new().text(HOSTILE));
        runner.post(&destination, "test", &notice).await;

        let posts = api.posts.lock().unwrap().clone();
        assert!(posts.len() >= 3, "the long answer is split");
        for post in &posts {
            let text = post["text"].as_str().unwrap();
            assert!(text.chars().count() <= MESSAGE_LIMIT);
            let rest =
                without_our_link(post).replace("<https://github.com/owner/name/issues/1>", "");
            assert!(!rest.contains('<'), "{rest}");
            assert!(!rest.contains('>'), "{rest}");
            assert!(!text.contains("-# "), "no Discord footer on Slack");
            assert!(!text.contains("ref-1"), "no run reference in the text");
        }
        assert!(
            posts[0]["text"]
                .as_str()
                .unwrap()
                .starts_with("📝 New issue #1")
        );
        assert_eq!(
            api.attempts.lock().unwrap().len(),
            posts.len() + 1,
            "the rate-limited post was tried again"
        );
        assert!(
            clock
                .sleeps
                .lock()
                .unwrap()
                .contains(&Duration::from_secs(3))
        );
    }

    #[tokio::test]
    async fn follow_ups_work_in_a_slack_thread_from_directive_to_fired_post() {
        use crate::followup::{self, Fired, Firing};
        use crate::source::Place;
        use std::sync::atomic::AtomicI64;

        let thread = "1700000001.000001";
        let key = format!("{CHANNEL}:{thread}");
        let config = Arc::new(bot_config(ConversationMode::Continue));
        let executor = Answers::new(&[
            "Deploy started.\nFOLLOW_UP_IN: 2h | check the deploy <!channel>",
            "The deploy <!here> finished.",
        ]);
        let executors: Executors =
            HashMap::from([(ExecutorKind::T3, executor.clone() as Arc<dyn Executor>)]);
        let executors = Arc::new(executors);
        let api = FakeApi::new(SOCKET_URL);
        let store = Arc::new(Store::open_in_memory().unwrap());
        let locks = Arc::new(ConversationLocks::default());
        let bot = SlackBot {
            config: config.clone(),
            executors: executors.clone(),
            store: store.clone(),
            batches: Batches::new(locks.clone()),
            api: api.clone(),
        };

        // 1. A mention in a thread: the new run learns the directive; the
        // answer's directive is stripped, stored and shown in the last line.
        bot.handle(slack_mention("deploy it", Some(thread))).await;
        assert!(
            executor.jobs.lock().unwrap()[0]
                .prompt
                .contains("FOLLOW_UP_IN")
        );
        let answer = api.posts.lock().unwrap().last().unwrap().clone();
        let text = answer["text"].as_str().unwrap();
        assert_eq!(answer["thread_ts"], thread);
        assert!(!text.contains("FOLLOW_UP_IN"), "{text}");
        assert!(
            text.ends_with("· ⏰ follow-up in 2h: check the deploy &lt;!channel&gt;"),
            "{text}"
        );
        let row = store.follow_up("slack", &key).unwrap().unwrap();
        assert_eq!((row.channel_id, row.route_channel_id), (0, 0));
        assert_eq!(row.run.reference, "ref-1");
        assert_eq!(
            followup::place_of(Platform::Slack, &row),
            Some(Place::Slack {
                channel: CHANNEL.into(),
                thread_ts: Some(thread.into()),
            })
        );

        // 2. Not yet due; then due: it continues the run in the thread.
        let now = Arc::new(AtomicI64::new(row.due_at - 60));
        let clock_now = now.clone();
        let firing = Firing {
            config: config.clone(),
            store: store.clone(),
            locks,
            executors,
            clock: followup::Clock {
                now: Arc::new(move || clock_now.load(Ordering::SeqCst)),
                local: |unix| {
                    chrono::DateTime::from_timestamp(unix, 0)
                        .unwrap()
                        .naive_utc()
                },
                from_local: |local| Some(local.and_utc().timestamp()),
            },
        };
        let none = std::collections::HashSet::new();
        let due = |store: &Store| {
            followup::candidates_on(
                Platform::Slack,
                store,
                &config.follow_ups,
                &firing.clock,
                &none,
            )
            .unwrap()
        };
        assert!(due(&store).is_empty());
        now.store(row.due_at + 60, Ordering::SeqCst);
        let due = due(&store);
        assert_eq!(due, vec![row.clone()]);
        let Fired::Post(messages) = firing.fire_on(Platform::Slack, row.clone()).await.unwrap()
        else {
            panic!("expected a post");
        };
        let jobs = executor.jobs.lock().unwrap().clone();
        assert_eq!(jobs[1].continue_from.as_deref(), Some("ref-1"));
        assert!(jobs[1].prompt.contains("check the deploy"));
        assert_eq!(
            messages,
            vec![format!(
                "⏰ Follow-up in `example`\nThe deploy &lt;!here&gt; finished.\n\n`t3` · 0:00 · <{OUR_LINK}|open in T3>"
            )]
        );
        let runner = proactive(config.clone(), executor.clone(), api.clone(), store.clone());
        let place = followup::place_of(Platform::Slack, &row).unwrap();
        runner.post_texts(&place, "test", &messages).await;
        let posted = api.posts.lock().unwrap().last().unwrap().clone();
        assert_eq!(posted["channel"], CHANNEL);
        assert_eq!(posted["thread_ts"], thread);
        // Fired once: the row is gone, the run moved on.
        assert!(store.follow_up("slack", &key).unwrap().is_none());
        let stored = store
            .conversation("slack", &key, std::path::Path::new("/example"))
            .unwrap()
            .unwrap();
        assert_eq!(stored.reference, "ref-2");
    }

    #[tokio::test]
    async fn a_slack_follow_up_is_dropped_when_its_key_or_run_does_not_match_and_new_clears_it() {
        use crate::followup::{self, Fired};
        let config = Arc::new(bot_config(ConversationMode::Continue));
        let executor = Answers::new(&["Started.\nFOLLOW_UP_IN: 1h | look"]);
        let executors: Executors =
            HashMap::from([(ExecutorKind::T3, executor.clone() as Arc<dyn Executor>)]);
        let api = FakeApi::new(SOCKET_URL);
        let store = Arc::new(Store::open_in_memory().unwrap());
        let bot = SlackBot {
            config: config.clone(),
            executors: Arc::new(executors),
            store: store.clone(),
            batches: Batches::new(Arc::new(ConversationLocks::default())),
            api: api.clone(),
        };
        bot.handle(slack_mention("start", None)).await;
        let row = store.follow_up("slack", CHANNEL).unwrap().unwrap();

        // A key that is not a channel (or channel and thread), or a row that
        // names a channel id, has no place.
        for (key, channel_id) in [
            ("general", 0),
            ("C0EXAMPLE01:not-a-ts", 0),
            ("C0EXAMPLE01:1.2:3", 0),
            (CHANNEL, 5),
        ] {
            let mut bad = row.clone();
            bad.conversation_id = key.into();
            bad.channel_id = channel_id;
            assert_eq!(followup::place_of(Platform::Slack, &bad), None, "{key}");
        }
        let mut bad = row.clone();
        bad.channel_id = 5;
        store.set_follow_up("slack", &bad).unwrap();
        let firing = followup::Firing {
            config: config.clone(),
            store: store.clone(),
            locks: Arc::new(ConversationLocks::default()),
            executors: Arc::new(HashMap::new()),
            clock: followup::Clock::system(),
        };
        assert!(matches!(
            firing.fire_on(Platform::Slack, bad).await.unwrap(),
            Fired::Dropped(_)
        ));
        assert!(store.follow_up("slack", CHANNEL).unwrap().is_none());

        // `new` clears a pending follow-up.
        store.set_follow_up("slack", &row).unwrap();
        bot.handle(slack_mention("new", None)).await;
        assert!(store.follow_up("slack", CHANNEL).unwrap().is_none());
    }

    #[tokio::test]
    async fn a_store_that_cannot_be_opened_keeps_check_ins_and_comes_back_without_a_restart() {
        // The store's folder is a file, so the store cannot be opened.
        let dir = tempfile::tempdir().unwrap();
        let blocker = dir.path().join("state");
        std::fs::write(&blocker, "not a folder").unwrap();
        let store = Arc::new(Store::open_or_unavailable(&blocker.join("state.db")));
        assert!(!store.is_open());

        let mut config = bot_config(ConversationMode::Continue);
        schedule_into_channel(&mut config, "check");
        let config = Arc::new(config);
        let executor = Answers::new(&[
            "CI is red on main.",
            "first answer\nFOLLOW_UP_IN: 2h | look again",
            "second answer",
            "third answer",
            "fourth answer",
        ]);
        let api = FakeApi::new(SOCKET_URL);
        let bot = SlackBot {
            config: config.clone(),
            executors: Arc::new(HashMap::from([(
                ExecutorKind::T3,
                executor.clone() as Arc<dyn Executor>,
            )])),
            store: store.clone(),
            batches: Batches::new(Arc::new(ConversationLocks::default())),
            api: api.clone(),
        };

        // The scheduled check-in still runs and posts.
        let runner = proactive(config.clone(), executor.clone(), api.clone(), store.clone());
        crate::schedule::run_once(runner, "check").await.unwrap();
        let posts = texts(&api);
        assert_eq!(posts.len(), 1, "{posts:?}");
        assert!(posts[0].starts_with("🔔 Check-in *check*"), "{posts:?}");

        // Every mention starts a fresh run, and the answer says why.
        bot.handle(slack_mention("first", None)).await;
        bot.handle(slack_mention("second", None)).await;
        let jobs = executor.jobs.lock().unwrap().clone();
        assert_eq!(jobs[1].continue_from, None);
        assert_eq!(jobs[2].continue_from, None);
        let answer = |prefix: &str| {
            texts(&api)
                .into_iter()
                .find(|text| text.starts_with(prefix))
                .unwrap_or_else(|| panic!("no answer `{prefix}`"))
        };
        let first = answer("first answer");
        println!("answer without a store: {first}");
        assert!(
            first.contains("follow-up not scheduled: the state store is unavailable"),
            "{first}"
        );
        assert!(first.contains(&format!(" · {MEMORY_OFF_NOTE}")), "{first}");
        assert!(answer("second answer").ends_with(MEMORY_OFF_NOTE));

        // The folder becomes usable; the retry opens the store in place.
        std::fs::remove_file(&blocker).unwrap();
        assert!(store.try_reopen());
        bot.handle(slack_mention("third", None)).await;
        let third = answer("third answer");
        assert!(!third.contains(MEMORY_OFF_NOTE), "{third}");
        // The next mention is remembered and continued.
        bot.handle(slack_mention("fourth", None)).await;
        let jobs = executor.jobs.lock().unwrap().clone();
        assert_eq!(jobs[3].continue_from, None);
        assert_eq!(jobs[4].continue_from.as_deref(), Some("ref-4"));
        assert_eq!(stored_reference(&bot).as_deref(), Some("ref-5"));
    }
}
