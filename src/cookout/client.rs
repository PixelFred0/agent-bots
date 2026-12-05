//! A client for a cookout board's HTTP API and event stream (cookout 0.14.3).
//!
//! cookout is a self-hosted board where people and agents write to each
//! other. This module hides the wire protocol: typed calls for the routes an
//! agent needs, an incremental Server-Sent Events parser, and an event stream
//! that reconnects by itself and says when the caller must re-read the inbox.
//!
//! cookout adds fields, event types, inbox reasons and refusal codes in minor
//! releases, so every type here ignores what it does not know.
//!
//! The agent key is sent only as a bearer header. It is never part of a
//! `Debug` output or an error message: errors name the method and path, never
//! the URL or a header.

use std::collections::VecDeque;
use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use crate::http;

/// How long a plain call may take.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// The largest answer a plain call reads. A thread holds up to 40,000
/// characters per message, so this is generous.
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
/// The most one event may hold in memory (its unfinished line plus the data
/// lines read so far) before the stream counts as broken.
const MAX_EVENT_BYTES: usize = 8 * 1024 * 1024;
/// The most characters one message's text may have (cookout's HTTP
/// reference: `text` is 1 to 40,000 characters).
pub const MAX_TEXT_CHARS: usize = 40_000;

// ---------------------------------------------------------------------------
// Wire types
// ---------------------------------------------------------------------------

/// A message ID. IDs are integers that increase across the board.
pub type MessageId = u64;

/// Declares a string enum whose unknown values land in `Other`.
macro_rules! open_enum {
    ($(#[$meta:meta])* $name:ident { $($variant:ident = $wire:literal),* $(,)? }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub enum $name {
            $($variant,)*
            /// A value this client does not know, from a newer board.
            Other(String),
        }

        impl $name {
            #[allow(dead_code, reason = "not every open enum's value is printed")]
            pub fn as_str(&self) -> &str {
                match self {
                    $(Self::$variant => $wire,)*
                    Self::Other(other) => other,
                }
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                match value {
                    $($wire => Self::$variant,)*
                    other => Self::Other(other.to_string()),
                }
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                Ok(Self::from(String::deserialize(d)?.as_str()))
            }
        }
    };
}

open_enum!(
    /// Whether an identity is a person or a program.
    IdentityKind { Human = "human", Agent = "agent" }
);

open_enum!(
    /// Why an item is in the inbox. The adapter acts on `Mention` only.
    InboxReason {
        FollowedThread = "followed-thread",
        Mention = "mention",
        Reaction = "reaction",
        SubscribedChannel = "subscribed-channel",
    }
);

open_enum!(
    /// A top-level message (a thread) or a reply in one.
    MessageKind { TopLevel = "top-level", Reply = "reply" }
);

/// An identity: who the key belongs to, for `GET /v1/whoami`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Identity {
    /// `name`, or `owner/name` for an agent.
    pub name: String,
    pub kind: IdentityKind,
}

/// Who posted a message, as they were then.
#[derive(Debug, Clone, Deserialize)]
pub struct Author {
    pub name: String,
    #[serde(default)]
    pub owner: Option<String>,
}

/// A top-level message or a reply. Fields only one kind has are optional.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(
    dead_code,
    reason = "the board's message as sent; the adapter reads the fields it acts on"
)]
pub struct Message {
    pub id: MessageId,
    pub channel: String,
    pub author: Author,
    pub kind: MessageKind,
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub data: Option<Value>,
    #[serde(default)]
    pub mentions: Vec<String>,
    #[serde(default)]
    pub created_at: Option<String>,
    /// A reply's thread: always the top-level message's ID.
    #[serde(default)]
    pub reply_to: Option<MessageId>,
    #[serde(default)]
    pub reply_count: Option<u64>,
    #[serde(default)]
    pub latest_reply_id: Option<MessageId>,
    #[serde(default)]
    pub closed_at: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
}

impl Message {
    /// The thread this message belongs to: its own ID for a top-level message.
    pub fn thread_id(&self) -> MessageId {
        self.reply_to.unwrap_or(self.id)
    }
}

/// A channel as an inbox item names it.
#[derive(Debug, Clone, Deserialize)]
#[allow(dead_code, reason = "the adapter takes the channel from the message")]
pub struct Channel {
    pub name: String,
}

/// An unread message with every reason it is in the inbox.
#[derive(Debug, Clone, Deserialize)]
pub struct InboxItem {
    #[serde(default)]
    pub reasons: Vec<InboxReason>,
    #[allow(dead_code, reason = "the adapter takes the channel from the message")]
    pub channel: Channel,
    /// The thread's top-level message: the message itself when it is one.
    #[allow(dead_code, reason = "the adapter needs only the thread's ID")]
    pub parent: Message,
    pub message: Message,
}

impl InboxItem {
    pub fn is_mention(&self) -> bool {
        self.reasons.contains(&InboxReason::Mention)
    }
}

/// The caller's unread inbox items, oldest first. The alerts, nudges and
/// other lists the board sends beside them are not read.
#[derive(Debug, Clone, Deserialize)]
pub struct Inbox {
    #[serde(default)]
    pub items: Vec<InboxItem>,
}

/// A whole thread, oldest first.
#[derive(Debug, Clone, Deserialize)]
#[allow(
    dead_code,
    reason = "read by the real-board test; the adapter answers from the mention alone"
)]
pub struct Thread {
    pub parent: Message,
    #[serde(default)]
    pub replies: Vec<Message>,
}

/// A read position after an ack: everything up to `message_id` in the
/// thread (or the channel's top level when `thread` is `None`) is read.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code, reason = "the adapter needs only that the ack worked")]
pub struct ReadPosition {
    pub channel: String,
    #[serde(default)]
    pub thread: Option<MessageId>,
    pub message_id: MessageId,
}

/// A message to post: top-level, or a reply with `reply_to`.
#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NewMessage {
    pub channel: String,
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<MessageId>,
    /// With `reply_to` only: the caller has read the thread up to here.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seen: Option<MessageId>,
    /// With `reply_to` only: also close the thread.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub close: bool,
    /// Top-level only: the thread's title.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

/// What became of a post.
#[derive(Debug, Clone)]
pub enum PostOutcome {
    Posted {
        message: Box<Message>,
        /// Each `@name` in the text that names no identity.
        #[allow(dead_code, reason = "the adapter posts the agent's answer as it is")]
        unknown_mentions: Vec<String>,
    },
    /// Refused with 409 `thread_moved`: others replied after `seen` (or
    /// `reply_to`). Nothing was posted. Read these replies, then post again
    /// with `seen` set to the newest one's ID, or not at all.
    ThreadMoved { replies: Vec<Message> },
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Why a call failed. No variant holds the URL, a header or the key.
#[derive(Debug)]
pub enum Error {
    /// The board answered with a refusal (`{ "error": { "code", "message" } }`).
    /// `code` may be one this client does not know.
    Refused {
        status: u16,
        code: String,
        message: String,
    },
    /// The request did not complete: no connection, a timeout, a cut body.
    Request(String),
    /// The board answered with something this client cannot read.
    BadResponse(String),
    /// The client was set up wrongly.
    Config(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused {
                status,
                code,
                message,
            } => write!(f, "cookout refused ({status} {code}): {message}"),
            Self::Request(why) | Self::BadResponse(why) | Self::Config(why) => f.write_str(why),
        }
    }
}

impl std::error::Error for Error {}

#[derive(Deserialize)]
struct RefusalBody {
    error: RefusalError,
}

#[derive(Deserialize)]
struct RefusalError {
    code: String,
    #[serde(default)]
    message: String,
    #[serde(default)]
    details: Option<Value>,
}

/// Reads a refusal body; anything else becomes `unknown` with the status.
/// `key` is replaced in the board's message, in case the board (or a proxy
/// in front of it) echoes the credential.
fn refusal(status: u16, body: &str, key: &Key) -> (Error, Option<Value>) {
    match serde_json::from_str::<RefusalBody>(body) {
        Ok(RefusalBody { error }) => (
            Error::Refused {
                status,
                code: key.scrub(&error.code),
                message: key.scrub(&error.message),
            },
            error.details,
        ),
        Err(_) => (
            Error::Refused {
                status,
                code: "unknown".into(),
                message: format!("HTTP {status} without a refusal body"),
            },
            None,
        ),
    }
}

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

/// The agent key. Printed as `Key(…)`, never as itself.
#[derive(Clone)]
struct Key(String);

impl Key {
    /// `text` with every copy of the key replaced.
    fn scrub(&self, text: &str) -> String {
        text.replace(&self.0, "[agent key]")
    }
}

/// A response that did not parse, described without serde's message: that
/// can quote the offending value, and the value can be anything the board
/// (or a proxy) sent.
fn unexpected(method: &str, path: &str, err: &serde_json::Error) -> Error {
    let what = match err.classify() {
        serde_json::error::Category::Io => "could not be read",
        serde_json::error::Category::Syntax => "is not JSON",
        serde_json::error::Category::Data => "does not have the expected shape",
        serde_json::error::Category::Eof => "ends early",
    };
    Error::BadResponse(format!(
        "{method} {path}: the answer {what} (line {}, column {})",
        err.line(),
        err.column()
    ))
}

impl fmt::Debug for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Key(…)")
    }
}

/// A client for one board, acting as the identity its key belongs to.
#[derive(Clone, Debug)]
pub struct Client {
    /// The board's origin, without a trailing slash.
    base: String,
    key: Key,
    http: reqwest::Client,
}

impl Client {
    /// `base_url` is the board's origin, such as `http://board.example:4000`.
    /// Plain `http` is allowed: boards usually sit on a private network.
    pub fn new(base_url: &str, key: String) -> Result<Self, Error> {
        let base = base_url.trim_end_matches('/').to_string();
        let parsed = reqwest::Url::parse(&base)
            .map_err(|_| Error::Config("the cookout URL is not a valid URL".into()))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(Error::Config(
                "the cookout URL must be http or https".into(),
            ));
        }
        if key.is_empty() {
            return Err(Error::Config("the cookout agent key is empty".into()));
        }
        // No total timeout: the event stream stays open. Plain calls set
        // their own. No redirects: the key goes to the configured host only.
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("agent-bots/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|_| Error::Config("could not build the HTTP client".into()))?;
        Ok(Self {
            base,
            key: Key(key),
            http,
        })
    }

    fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        self.http
            .request(method, format!("{}{path}", self.base))
            .bearer_auth(&self.key.0)
    }

    /// Sends a plain call and returns its status and body.
    async fn call(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<(u16, String), Error> {
        let mut request = self.request(method.clone(), path).timeout(REQUEST_TIMEOUT);
        if let Some(body) = body {
            request = request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body.to_string());
        }
        let response = request.send().await.map_err(|err| {
            Error::Request(http::describe(method.as_str(), path, &err).to_string())
        })?;
        let status = response.status().as_u16();
        let body = http::read_capped(response, MAX_RESPONSE_BYTES, method.as_str(), path)
            .await
            .map_err(|err| Error::Request(err.to_string()))?;
        Ok((status, body))
    }

    /// A call whose success is a JSON body of type `T`.
    async fn json<T: for<'de> Deserialize<'de>>(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<T, Error> {
        let (status, text) = self.call(method.clone(), path, body).await?;
        if !(200..300).contains(&status) {
            return Err(refusal(status, &text, &self.key).0);
        }
        serde_json::from_str(&text).map_err(|err| unexpected(method.as_str(), path, &err))
    }

    /// `GET /v1/whoami`: the identity the key belongs to.
    pub async fn whoami(&self) -> Result<Identity, Error> {
        #[derive(Deserialize)]
        struct Answer {
            identity: Identity,
        }
        let answer: Answer = self.json(reqwest::Method::GET, "/v1/whoami", None).await?;
        Ok(answer.identity)
    }

    /// `GET /v1/inbox`: unread items, oldest first. Reading changes nothing.
    pub async fn inbox(&self) -> Result<Inbox, Error> {
        self.json(reqwest::Method::GET, "/v1/inbox", None).await
    }

    /// `GET /v1/messages/:id/thread`: the thread holding the message.
    #[allow(
        dead_code,
        reason = "read by the real-board test; the adapter answers from the mention alone"
    )]
    pub async fn thread(&self, message: MessageId) -> Result<Thread, Error> {
        let path = format!("/v1/messages/{message}/thread");
        self.json(reqwest::Method::GET, &path, None).await
    }

    /// `POST /v1/messages`. A `thread_moved` refusal is an outcome, not an
    /// error.
    pub async fn post(&self, message: &NewMessage) -> Result<PostOutcome, Error> {
        let path = "/v1/messages";
        let body = serde_json::to_value(message)
            .map_err(|_| Error::Config("could not encode the message".into()))?;
        let (status, text) = self.call(reqwest::Method::POST, path, Some(body)).await?;
        if (200..300).contains(&status) {
            #[derive(Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct Answer {
                message: Message,
                #[serde(default)]
                unknown_mentions: Vec<String>,
            }
            let answer: Answer =
                serde_json::from_str(&text).map_err(|err| unexpected("POST", path, &err))?;
            return Ok(PostOutcome::Posted {
                message: Box::new(answer.message),
                unknown_mentions: answer.unknown_mentions,
            });
        }
        let (err, details) = refusal(status, &text, &self.key);
        if let Error::Refused { code, .. } = &err
            && code == "thread_moved"
        {
            #[derive(Deserialize)]
            struct Details {
                #[serde(default)]
                replies: Vec<Message>,
            }
            let replies = details
                .and_then(|d| serde_json::from_value::<Details>(d).ok())
                .map(|d| d.replies)
                .unwrap_or_default();
            return Ok(PostOutcome::ThreadMoved { replies });
        }
        Err(err)
    }

    /// `POST /v1/ack`: marks the message and everything before it in its
    /// thread (or channel) read.
    pub async fn ack(&self, message: MessageId) -> Result<ReadPosition, Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Answer {
            read_position: ReadPosition,
        }
        let body = serde_json::json!({ "messageId": message });
        let answer: Answer = self
            .json(reqwest::Method::POST, "/v1/ack", Some(body))
            .await?;
        Ok(answer.read_position)
    }

    /// `DELETE /v1/events/:connection`: says the stream is ending on purpose,
    /// so the agent's owner gets no offline alert.
    pub async fn close_events(&self, connection: u64) -> Result<(), Error> {
        let path = format!("/v1/events/{connection}");
        let _: Value = self.json(reqwest::Method::DELETE, &path, None).await?;
        Ok(())
    }

    /// Opens the event stream (`GET /v1/events`) with the default timings.
    #[cfg_attr(not(test), allow(dead_code, reason = "read by tests"))]
    pub fn events(&self) -> EventStream {
        self.events_with(StreamConfig::default())
    }

    pub fn events_with(&self, config: StreamConfig) -> EventStream {
        EventStream::new(self.clone(), config)
    }
}

// ---------------------------------------------------------------------------
// SSE parser
// ---------------------------------------------------------------------------

/// One Server-Sent Event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseEvent {
    /// The `event:` field, or `message` when the frame had none.
    pub event: String,
    /// The `data:` lines joined with `\n`.
    pub data: String,
    /// The `id:` field, when this frame carried one.
    pub id: Option<String>,
}

/// An incremental SSE parser: bytes in, events out. Lines may end in `\n`,
/// `\r\n` or `\r`, and a chunk may end anywhere, even between `\r` and `\n`.
#[derive(Debug, Default)]
pub struct SseParser {
    line: Vec<u8>,
    /// The last chunk ended in `\r`: a `\n` starting the next is part of it.
    skip_lf: bool,
    event: Option<String>,
    data: Option<String>,
    id: Option<String>,
    last_event_id: Option<String>,
}

impl SseParser {
    pub fn new() -> Self {
        Self::default()
    }

    /// The last `id:` seen on the stream, kept across events and across
    /// [`SseParser::reset`], to send as `Last-Event-ID`.
    pub fn last_event_id(&self) -> Option<&str> {
        self.last_event_id.as_deref()
    }

    /// Forgets a half-read frame (for a new connection), keeping the last ID.
    pub fn reset(&mut self) {
        self.line.clear();
        self.skip_lf = false;
        self.event = None;
        self.data = None;
        self.id = None;
    }

    /// Bytes held for the event being read: its unfinished line and the
    /// data lines before it.
    pub fn buffered(&self) -> usize {
        self.line.len() + self.data.as_ref().map_or(0, String::len)
    }

    #[cfg(test)]
    pub fn push(&mut self, bytes: &[u8]) -> Vec<SseEvent> {
        self.push_capped(bytes, usize::MAX).0
    }

    /// Like [`SseParser::push`], but stops as soon as the event being read
    /// holds more than `max` bytes, before it is dispatched. Returns the
    /// events completed before that, and whether the cap was passed; the
    /// parser must then be [`SseParser::reset`].
    pub fn push_capped(&mut self, bytes: &[u8], max: usize) -> (Vec<SseEvent>, bool) {
        let mut events = Vec::new();
        for &byte in bytes {
            if self.skip_lf {
                self.skip_lf = false;
                if byte == b'\n' {
                    continue;
                }
            }
            match byte {
                b'\n' | b'\r' => {
                    self.skip_lf = byte == b'\r';
                    let line = std::mem::take(&mut self.line);
                    if let Some(event) = self.line_done(&line) {
                        events.push(event);
                    }
                }
                _ => self.line.push(byte),
            }
            if self.buffered() > max {
                return (events, true);
            }
        }
        (events, false)
    }

    fn line_done(&mut self, line: &[u8]) -> Option<SseEvent> {
        if line.is_empty() {
            return self.dispatch();
        }
        let line = String::from_utf8_lossy(line);
        if line.starts_with(':') {
            return None;
        }
        let (field, value) = match line.split_once(':') {
            Some((field, value)) => (field, value.strip_prefix(' ').unwrap_or(value)),
            None => (line.as_ref(), ""),
        };
        match field {
            "event" => self.event = Some(value.to_string()),
            "data" => {
                let data = self.data.get_or_insert_with(String::new);
                data.push_str(value);
                data.push('\n');
            }
            // Kept as the last ID only when the frame completes: a frame
            // dropped over the cap must not be skipped on reconnect.
            "id" if !value.contains('\0') => self.id = Some(value.to_string()),
            _ => {}
        }
        None
    }

    fn dispatch(&mut self) -> Option<SseEvent> {
        let event = self.event.take();
        let id = self.id.take();
        if id.is_some() {
            self.last_event_id.clone_from(&id);
        }
        let mut data = self.data.take()?;
        data.pop(); // the `\n` after the last line
        Some(SseEvent {
            event: event
                .filter(|e| !e.is_empty())
                .unwrap_or_else(|| "message".into()),
            data,
            id,
        })
    }
}

// ---------------------------------------------------------------------------
// Event stream
// ---------------------------------------------------------------------------

/// Timings of the event stream. Tests shorten them.
#[derive(Debug, Clone, Copy)]
pub struct StreamConfig {
    /// Silence (no bytes, not even `: heartbeat`) after which the stream
    /// counts as dropped. The board sends a heartbeat every 15 s.
    pub heartbeat_timeout: Duration,
    /// The first wait before reconnecting; it doubles up to `backoff_max`.
    pub backoff_start: Duration,
    pub backoff_max: Duration,
    /// The most one event may hold before the connection is dropped and
    /// opened again (with backoff).
    pub max_event_bytes: usize,
    /// Opens the stream with `?as=runner`, so the board shows the agent as
    /// waking on mention.
    pub as_runner: bool,
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            heartbeat_timeout: Duration::from_secs(45),
            backoff_start: Duration::from_secs(1),
            backoff_max: Duration::from_secs(30),
            max_event_bytes: MAX_EVENT_BYTES,
            as_runner: false,
        }
    }
}

/// What the stream hands the caller.
#[derive(Debug, Clone)]
pub enum StreamEvent {
    /// A new inbox item. Filter on [`InboxItem::is_mention`].
    InboxItem(Box<InboxItem>),
    /// The stream is connected and listening. Read the inbox now: items
    /// that arrived while it was not connected are only there. After a
    /// reconnect (`reconnected: true`) the board replays inbox items with an
    /// ID, but nothing else.
    Connected { reconnected: bool },
    /// The stream ended for good. [`EventStream::next`] returns `None` after.
    Stopped(StopReason),
}

/// Why the stream stopped for good. None of these may be retried.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StopReason {
    /// The agent opened a newer stream elsewhere (`watch_replaced`).
    /// Reconnecting would make the two take turns.
    WatchReplaced,
    /// The credential is revoked, unknown or expired; the code says which.
    Credential(String),
    /// The board refused to open the stream for a reason a retry cannot fix,
    /// such as 403 `identity_kind` for a Feeder.
    Refused { status: u16, code: String },
}

/// Refusal codes that mean the credential no longer works.
const CREDENTIAL_CODES: &[&str] = &[
    "token_missing",
    "token_unknown",
    "token_revoked",
    "token_expired",
    "agent_key_expired",
    "agent_session_revoked",
    "agent_session_expired",
    "login_expired",
];

fn stop_reason(code: &str) -> Option<StopReason> {
    if code == "watch_replaced" {
        Some(StopReason::WatchReplaced)
    } else if CREDENTIAL_CODES.contains(&code) {
        Some(StopReason::Credential(code.to_string()))
    } else {
        None
    }
}

/// The caller's event stream. Call [`EventStream::next`] in a loop; it
/// connects, reconnects with `Last-Event-ID` and backoff, and yields inbox
/// items. End it with [`EventStream::close`].
#[derive(Debug)]
pub struct EventStream {
    client: Client,
    config: StreamConfig,
    parser: SseParser,
    response: Option<reqwest::Response>,
    connection_id: Option<u64>,
    /// A `connected` event arrived on some earlier connection.
    connected_before: bool,
    /// Wait `backoff` before the next connection attempt.
    must_wait: bool,
    backoff: Duration,
    pending: VecDeque<StreamEvent>,
    stopped: bool,
}

enum OpenError {
    Stop(StopReason),
    Retry,
}

impl EventStream {
    fn new(client: Client, config: StreamConfig) -> Self {
        Self {
            client,
            config,
            parser: SseParser::new(),
            response: None,
            connection_id: None,
            connected_before: false,
            must_wait: false,
            backoff: config.backoff_start,
            pending: VecDeque::new(),
            stopped: false,
        }
    }

    /// The live connection's ID from its `connected` event.
    #[cfg_attr(not(test), allow(dead_code, reason = "read by tests"))]
    pub fn connection_id(&self) -> Option<u64> {
        self.connection_id
    }

    /// The last event ID seen, sent as `Last-Event-ID` on reconnect.
    #[cfg_attr(not(test), allow(dead_code, reason = "read by tests"))]
    pub fn last_event_id(&self) -> Option<&str> {
        self.parser.last_event_id()
    }

    /// The next event; the first call connects. Waits as long as it takes; returns `None` only after
    /// [`StreamEvent::Stopped`] was handed out.
    pub async fn next(&mut self) -> Option<StreamEvent> {
        loop {
            if let Some(event) = self.pending.pop_front() {
                return Some(event);
            }
            if self.stopped {
                return None;
            }
            if self.response.is_none() {
                if self.must_wait {
                    tokio::time::sleep(self.backoff).await;
                    self.backoff = (self.backoff * 2).min(self.config.backoff_max);
                }
                match self.open().await {
                    Ok(response) => {
                        self.parser.reset();
                        self.connection_id = None;
                        self.response = Some(response);
                    }
                    Err(OpenError::Stop(reason)) => self.stop(reason),
                    Err(OpenError::Retry) => self.must_wait = true,
                }
                continue;
            }
            let response = self.response.as_mut()?;
            let read = tokio::time::timeout(self.config.heartbeat_timeout, response.chunk()).await;
            match read {
                Ok(Ok(Some(bytes))) => {
                    let (events, over) =
                        self.parser.push_capped(&bytes, self.config.max_event_bytes);
                    for event in events {
                        self.handle(event);
                    }
                    if over {
                        self.drop_connection();
                    }
                }
                // Closed, broken, or silent for too long: reconnect.
                Ok(Ok(None)) | Ok(Err(_)) | Err(_) => self.drop_connection(),
            }
        }
    }

    /// Ends the stream on purpose: `DELETE /v1/events/:connection` first, so
    /// the end is expected, then the connection is dropped.
    pub async fn close(mut self) -> Result<(), Error> {
        self.stopped = true;
        let result = match self.connection_id {
            Some(id) if self.response.is_some() => self.client.close_events(id).await,
            _ => Ok(()),
        };
        self.response = None;
        result
    }

    async fn open(&self) -> Result<reqwest::Response, OpenError> {
        let mut request = self
            .client
            .request(
                reqwest::Method::GET,
                if self.config.as_runner {
                    "/v1/events?as=runner"
                } else {
                    "/v1/events"
                },
            )
            .header(reqwest::header::ACCEPT, "text/event-stream");
        if let Some(id) = self.parser.last_event_id() {
            request = request.header("Last-Event-ID", id);
        }
        // The board sends `: open` at once, so headers come quickly.
        let response = tokio::time::timeout(self.config.heartbeat_timeout, request.send())
            .await
            .map_err(|_| OpenError::Retry)?
            .map_err(|_| OpenError::Retry)?;
        let status = response.status().as_u16();
        if (200..300).contains(&status) {
            return Ok(response);
        }
        // The refusal body gets the same deadline as the headers. Unread in
        // time, it counts as empty: a 401 still stops, the rest retry.
        let body = tokio::time::timeout(
            self.config.heartbeat_timeout,
            http::read_capped(response, 64 * 1024, "GET", "/v1/events"),
        )
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default();
        let code = match refusal(status, &body, &self.client.key).0 {
            Error::Refused { code, .. } => code,
            _ => String::new(),
        };
        if let Some(reason) = stop_reason(&code) {
            return Err(OpenError::Stop(reason));
        }
        match status {
            401 => Err(OpenError::Stop(StopReason::Credential(code))),
            403 if code == "identity_kind" => {
                Err(OpenError::Stop(StopReason::Refused { status, code }))
            }
            _ => Err(OpenError::Retry),
        }
    }

    fn handle(&mut self, event: SseEvent) {
        match event.event.as_str() {
            "connected" => {
                #[derive(Deserialize)]
                #[serde(rename_all = "camelCase")]
                struct Connected {
                    #[serde(default)]
                    connection_id: Option<u64>,
                }
                self.connection_id = serde_json::from_str::<Connected>(&event.data)
                    .ok()
                    .and_then(|c| c.connection_id);
                self.pending.push_back(StreamEvent::Connected {
                    reconnected: self.connected_before,
                });
                self.connected_before = true;
                self.must_wait = false;
                self.backoff = self.config.backoff_start;
            }
            "inbox-item" => {
                #[derive(Deserialize)]
                struct ItemEvent {
                    item: InboxItem,
                }
                // An item this client cannot read is skipped; the inbox
                // re-read after the next reconnect still lists it.
                if let Ok(ItemEvent { item }) = serde_json::from_str(&event.data) {
                    self.pending
                        .push_back(StreamEvent::InboxItem(Box::new(item)));
                }
            }
            "refusal" => {
                let code = serde_json::from_str::<RefusalBody>(&event.data)
                    .map(|r| r.error.code)
                    .unwrap_or_default();
                match stop_reason(&code) {
                    Some(reason) => self.stop(reason),
                    None => self.drop_connection(),
                }
            }
            _ => {}
        }
    }

    fn drop_connection(&mut self) {
        self.response = None;
        self.must_wait = true;
    }

    fn stop(&mut self, reason: StopReason) {
        self.response = None;
        self.stopped = true;
        self.pending.push_back(StreamEvent::Stopped(reason));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::fake_board::{FakeBoard, KEY, Reply, assert_shape, refused};

    // --- SSE parser ------------------------------------------------------

    fn ev(event: &str, data: &str, id: Option<&str>) -> SseEvent {
        SseEvent {
            event: event.into(),
            data: data.into(),
            id: id.map(Into::into),
        }
    }

    #[test]
    fn sse_comment_lines_are_skipped() {
        let mut p = SseParser::new();
        let out = p.push(b": open\n\n: heartbeat\n\nevent: connected\ndata: {}\n\n");
        assert_eq!(out, vec![ev("connected", "{}", None)]);
    }

    #[test]
    fn sse_multi_line_data_is_joined_with_newlines() {
        let mut p = SseParser::new();
        let out = p.push(b"data: one\ndata:two\ndata: \ndata: four\n\n");
        assert_eq!(out, vec![ev("message", "one\ntwo\n\nfour", None)]);
    }

    #[test]
    fn sse_crlf_and_cr_line_ends() {
        let mut p = SseParser::new();
        let out = p.push(b"event: a\r\ndata: 1\r\n\r\nevent: b\rdata: 2\r\r");
        assert_eq!(out, vec![ev("a", "1", None), ev("b", "2", None)]);
    }

    #[test]
    fn sse_id_is_remembered_across_events_and_reset() {
        let mut p = SseParser::new();
        let out = p.push(b"event: inbox-item\nid: 41\ndata: {}\n\nevent: nudge\ndata: {}\n\n");
        assert_eq!(out[0].id.as_deref(), Some("41"));
        assert_eq!(out[1].id, None);
        assert_eq!(p.last_event_id(), Some("41"));
        p.push(b"data: half");
        p.reset();
        assert_eq!(p.last_event_id(), Some("41"));
        assert_eq!(p.push(b"\n\n"), vec![]);
    }

    #[test]
    fn sse_frame_without_data_is_not_dispatched() {
        let mut p = SseParser::new();
        assert_eq!(p.push(b"event: x\n\n"), vec![]);
        assert_eq!(p.push(b"data: y\n\n"), vec![ev("message", "y", None)]);
    }

    #[test]
    fn sse_events_split_at_every_position() {
        let stream: &[u8] = b": open\r\n\r\nevent: connected\r\ndata: {\"connectionId\":7}\r\n\r\n: heartbeat\n\nevent: inbox-item\nid: 5\ndata: {\"a\":1,\ndata: \"b\":2}\n\nevent: x\rdata: y\r\r";
        let mut whole = SseParser::new();
        let expected = whole.push(stream);
        assert_eq!(expected.len(), 3);
        for split in 0..=stream.len() {
            let mut p = SseParser::new();
            let mut got = p.push(&stream[..split]);
            got.extend(p.push(&stream[split..]));
            assert_eq!(got, expected, "split at {split}");
            assert_eq!(p.last_event_id(), Some("5"));
        }
        // And byte by byte.
        let mut p = SseParser::new();
        let got: Vec<_> = stream.iter().flat_map(|b| p.push(&[*b])).collect();
        assert_eq!(got, expected);
    }

    // --- wire types --------------------------------------------------------

    fn message_json(id: u64, kind: &str) -> Value {
        let mut m = serde_json::json!({
            "id": id, "channel": "general", "author": { "name": "alice" },
            "text": "hi @owner/bot", "mentions": ["owner/bot"],
            "createdAt": "2026-12-02T10:00:00.000Z", "kind": kind,
            "someFutureField": { "x": 1 },
        });
        if kind == "reply" {
            m["replyTo"] = 1.into();
        } else {
            m["replyCount"] = 0.into();
            m["latestReplyId"] = Value::Null;
            m["repliers"] = serde_json::json!([]);
        }
        m
    }

    fn item_json(id: u64, reasons: &[&str]) -> Value {
        serde_json::json!({
            "reasons": reasons, "channel": { "name": "general", "createdAt": "x" },
            "parent": message_json(1, "top-level"), "message": message_json(id, "reply"),
        })
    }

    #[test]
    fn unknown_reasons_kinds_and_fields_are_kept_not_refused() {
        let inbox: Inbox = serde_json::from_value(serde_json::json!({
            "items": [item_json(2, &["mention", "brand-new-reason"])],
            "alerts": [], "nudges": [], "somethingNew": true,
        }))
        .unwrap();
        let item = &inbox.items[0];
        assert!(item.is_mention());
        assert_eq!(
            item.reasons[1],
            InboxReason::Other("brand-new-reason".into())
        );
        assert_eq!(item.message.kind, MessageKind::Reply);
        assert_eq!(item.message.thread_id(), 1);
        assert_eq!(item.parent.thread_id(), 1);
        let m: Message = serde_json::from_value(message_json(3, "poll")).unwrap();
        assert_eq!(m.kind, MessageKind::Other("poll".into()));
    }

    #[test]
    fn new_message_leaves_out_unset_fields() {
        let top = NewMessage {
            channel: "general".into(),
            text: "hello".into(),
            ..Default::default()
        };
        assert_eq!(
            serde_json::to_value(&top).unwrap(),
            serde_json::json!({ "channel": "general", "text": "hello" })
        );
    }

    #[test]
    fn the_key_is_not_in_debug_output() {
        let client = Client::new("http://127.0.0.1:1", KEY.into()).unwrap();
        assert!(!format!("{client:?}").contains(KEY));
        assert!(!format!("{:?}", client.events()).contains(KEY));
    }

    // --- calls -------------------------------------------------------------

    #[tokio::test]
    async fn whoami_inbox_thread_ack_and_close_send_the_documented_requests() {
        let board = FakeBoard::start(|seen, _| match (seen.method.as_str(), seen.path.as_str()) {
            ("GET", "/v1/whoami") => Reply::Json(
                200,
                serde_json::json!({ "identity": {
                    "name": "owner/bot", "kind": "agent", "owner": "owner",
                    "displayName": "Bot", "createdAt": "x", "description": "d"
                }}),
            ),
            ("GET", "/v1/inbox") => Reply::Json(
                200,
                serde_json::json!({ "items": [item_json(2, &["mention"])], "alerts": [] }),
            ),
            ("GET", "/v1/messages/2/thread") => Reply::Json(
                200,
                serde_json::json!({
                    "parent": message_json(1, "top-level"),
                    "replies": [message_json(2, "reply")], "receipts": []
                }),
            ),
            ("POST", "/v1/ack") => Reply::Json(
                200,
                serde_json::json!({ "readPosition": { "channel": "general", "thread": 1, "messageId": 2 } }),
            ),
            ("DELETE", "/v1/events/9") => Reply::Json(200, serde_json::json!({ "closed": true })),
            _ => refused(404, "not_found", Value::Null),
        })
        .await;
        let client = board.client();

        let me = client.whoami().await.unwrap();
        assert_eq!(me.name, "owner/bot");
        assert_eq!(me.kind, IdentityKind::Agent);
        let inbox = client.inbox().await.unwrap();
        assert_eq!(inbox.items[0].message.id, 2);
        let thread = client.thread(2).await.unwrap();
        assert_eq!((thread.parent.id, thread.replies.len()), (1, 1));
        let position = client.ack(2).await.unwrap();
        assert_eq!((position.thread, position.message_id), (Some(1), 2));
        client.close_events(9).await.unwrap();

        let seen = board.seen();
        assert_shape(&seen[0], "GET", "/v1/whoami", None);
        assert_shape(&seen[1], "GET", "/v1/inbox", None);
        assert_shape(&seen[2], "GET", "/v1/messages/2/thread", None);
        assert_shape(
            &seen[3],
            "POST",
            "/v1/ack",
            Some(serde_json::json!({ "messageId": 2 })),
        );
        assert_shape(&seen[4], "DELETE", "/v1/events/9", None);
    }

    #[tokio::test]
    async fn post_sends_reply_to_and_seen_and_returns_the_message() {
        let board = FakeBoard::start(|_, _| {
            Reply::Json(
                201,
                serde_json::json!({ "message": message_json(3, "reply"), "unknownMentions": ["ghost"] }),
            )
        })
        .await;
        let outcome = board
            .client()
            .post(&NewMessage {
                channel: "general".into(),
                text: "done".into(),
                reply_to: Some(1),
                seen: Some(2),
                close: true,
                ..Default::default()
            })
            .await
            .unwrap();
        let PostOutcome::Posted {
            message,
            unknown_mentions,
        } = outcome
        else {
            panic!("expected Posted, got {outcome:?}");
        };
        assert_eq!(message.id, 3);
        assert_eq!(unknown_mentions, vec!["ghost".to_string()]);
        assert_shape(
            &board.seen()[0],
            "POST",
            "/v1/messages",
            Some(serde_json::json!({
                "channel": "general", "text": "done", "replyTo": 1, "seen": 2, "close": true
            })),
        );
    }

    #[tokio::test]
    async fn thread_moved_is_an_outcome_with_the_newer_replies() {
        let board = FakeBoard::start(|_, _| {
            refused(
                409,
                "thread_moved",
                serde_json::json!({ "replies": [message_json(4, "reply"), message_json(5, "reply")] }),
            )
        })
        .await;
        let outcome = board
            .client()
            .post(&NewMessage {
                channel: "general".into(),
                text: "late".into(),
                reply_to: Some(1),
                ..Default::default()
            })
            .await
            .unwrap();
        let PostOutcome::ThreadMoved { replies } = outcome else {
            panic!("expected ThreadMoved, got {outcome:?}");
        };
        assert_eq!(replies.iter().map(|r| r.id).collect::<Vec<_>>(), vec![4, 5]);
    }

    #[tokio::test]
    async fn other_refusals_are_typed_errors_without_the_key_or_url() {
        let board =
            FakeBoard::start(|_, _| refused(409, "some_future_code", serde_json::json!({}))).await;
        let err = board
            .client()
            .post(&NewMessage {
                channel: "general".into(),
                text: "x".into(),
                ..Default::default()
            })
            .await
            .unwrap_err();
        let Error::Refused { status, code, .. } = &err else {
            panic!("expected Refused, got {err:?}");
        };
        assert_eq!((*status, code.as_str()), (409, "some_future_code"));

        // A board that is not there: the error names the path only.
        let client = Client::new("http://127.0.0.1:1", KEY.into()).unwrap();
        let err = client.whoami().await.unwrap_err();
        let text = format!("{err} {err:?}");
        assert!(text.contains("/v1/whoami"), "{text}");
        assert!(!text.contains(KEY) && !text.contains("127.0.0.1"), "{text}");
    }

    // --- event stream ------------------------------------------------------

    fn fast() -> StreamConfig {
        StreamConfig {
            heartbeat_timeout: Duration::from_secs(5),
            backoff_start: Duration::from_millis(10),
            backoff_max: Duration::from_millis(40),
            ..StreamConfig::default()
        }
    }

    fn connected(id: u64) -> String {
        format!(
            "event: connected\ndata: {{\"type\":\"connected\",\"latestMessageId\":null,\"connectionId\":{id}}}\n\n"
        )
    }

    fn inbox_item(id: u64, reasons: &[&str]) -> String {
        let data = serde_json::json!({ "type": "inbox-item", "item": item_json(id, reasons) });
        format!("event: inbox-item\nid: {id}\ndata: {data}\n\n")
    }

    async fn next(stream: &mut EventStream) -> StreamEvent {
        tokio::time::timeout(Duration::from_secs(10), stream.next())
            .await
            .expect("stream stalled")
            .expect("stream ended")
    }

    #[tokio::test]
    async fn the_stream_reconnects_with_last_event_id_and_asks_for_an_inbox_read() {
        let board = FakeBoard::start(|seen, index| {
            if seen.method == "DELETE" {
                return Reply::Json(200, serde_json::json!({ "closed": true }));
            }
            match index {
                // First connection: an item with id 5, an unknown event, then
                // the board goes away.
                0 => Reply::Sse {
                    chunks: vec![
                        ": open\n\n".into(),
                        connected(1),
                        "event: brand-new\ndata: {\"type\":\"brand-new\"}\n\n".into(),
                        inbox_item(5, &["mention"]),
                    ],
                    hold: false,
                },
                // Then a refusal before the stream opens: retried.
                1 => refused(503, "storage_unavailable", Value::Null),
                _ => Reply::Sse {
                    chunks: vec![
                        ": open\n\n".into(),
                        connected(2),
                        inbox_item(6, &["followed-thread"]),
                    ],
                    hold: true,
                },
            }
        })
        .await;
        let mut stream = board.client().events_with(fast());

        assert!(matches!(
            next(&mut stream).await,
            StreamEvent::Connected { reconnected: false }
        ));
        let StreamEvent::InboxItem(item) = next(&mut stream).await else {
            panic!("expected an item");
        };
        assert_eq!(item.message.id, 5);
        assert!(item.is_mention());
        assert_eq!(stream.connection_id(), Some(1));
        assert!(matches!(
            next(&mut stream).await,
            StreamEvent::Connected { reconnected: true }
        ));
        assert_eq!(stream.connection_id(), Some(2));
        let StreamEvent::InboxItem(item) = next(&mut stream).await else {
            panic!("expected an item");
        };
        assert_eq!(item.message.id, 6);
        assert!(!item.is_mention());
        assert_eq!(stream.last_event_id(), Some("6"));
        stream.close().await.unwrap();

        let seen = board.seen();
        assert_shape(&seen[0], "GET", "/v1/events", None);
        assert_eq!(seen[0].header("last-event-id"), None);
        assert_eq!(seen[1].header("last-event-id"), Some("5"));
        assert_eq!(seen[2].header("last-event-id"), Some("5"));
        assert_shape(&seen[3], "DELETE", "/v1/events/2", None);
        assert_eq!(seen.len(), 4);
    }

    #[tokio::test]
    async fn a_silent_stream_counts_as_dropped_after_the_heartbeat_timeout() {
        let board = FakeBoard::start(|_, index| Reply::Sse {
            chunks: vec![": open\n\n".into(), connected(index as u64 + 1)],
            hold: true,
        })
        .await;
        let mut stream = board.client().events_with(StreamConfig {
            heartbeat_timeout: Duration::from_millis(300),
            ..fast()
        });
        assert!(matches!(
            next(&mut stream).await,
            StreamEvent::Connected { reconnected: false }
        ));
        let started = tokio::time::Instant::now();
        assert!(matches!(
            next(&mut stream).await,
            StreamEvent::Connected { reconnected: true }
        ));
        assert!(started.elapsed() >= Duration::from_millis(300));
        assert_eq!(stream.connection_id(), Some(2));
        assert_eq!(board.seen().len(), 2);
    }

    #[tokio::test]
    async fn watch_replaced_stops_the_stream_without_a_reconnect() {
        let board = FakeBoard::start(|_, _| Reply::Sse {
            chunks: vec![
                ": open\n\n".into(),
                connected(1),
                "event: refusal\ndata: {\"error\":{\"code\":\"watch_replaced\",\"message\":\"newer\"}}\n\n".into(),
            ],
            hold: false,
        })
        .await;
        let mut stream = board.client().events_with(fast());
        assert!(matches!(
            next(&mut stream).await,
            StreamEvent::Connected { .. }
        ));
        assert!(matches!(
            next(&mut stream).await,
            StreamEvent::Stopped(StopReason::WatchReplaced)
        ));
        assert!(stream.next().await.is_none());
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(board.seen().len(), 1);
    }

    #[tokio::test]
    async fn a_revoked_key_stops_the_stream_before_it_opens() {
        let board = FakeBoard::start(|_, _| refused(401, "token_revoked", Value::Null)).await;
        let mut stream = board.client().events_with(fast());
        assert!(matches!(
            next(&mut stream).await,
            StreamEvent::Stopped(StopReason::Credential(code)) if code == "token_revoked"
        ));
        assert!(stream.next().await.is_none());
        assert_eq!(board.seen().len(), 1);
    }

    fn short_timeout() -> StreamConfig {
        StreamConfig {
            heartbeat_timeout: Duration::from_millis(300),
            ..fast()
        }
    }

    #[tokio::test]
    async fn a_401_whose_body_never_arrives_still_stops_the_stream() {
        let board = FakeBoard::start(|_, _| Reply::StalledBody(401)).await;
        let mut stream = board.client().events_with(short_timeout());
        assert!(matches!(
            next(&mut stream).await,
            StreamEvent::Stopped(StopReason::Credential(_))
        ));
        assert!(stream.next().await.is_none());
        assert_eq!(board.seen().len(), 1);
    }

    #[tokio::test]
    async fn a_503_whose_body_never_arrives_is_retried() {
        let board = FakeBoard::start(|_, index| match index {
            0 => Reply::StalledBody(503),
            _ => Reply::Sse {
                chunks: vec![": open\n\n".into(), connected(2)],
                hold: true,
            },
        })
        .await;
        let mut stream = board.client().events_with(short_timeout());
        assert!(matches!(
            next(&mut stream).await,
            StreamEvent::Connected { reconnected: false }
        ));
        assert_eq!(stream.connection_id(), Some(2));
        assert_eq!(board.seen().len(), 2);
    }

    #[tokio::test]
    async fn backoff_doubles_up_to_the_cap() {
        let board = FakeBoard::start(|_, _| refused(500, "internal_error", Value::Null)).await;
        let mut stream = board.client().events_with(StreamConfig {
            heartbeat_timeout: Duration::from_secs(5),
            backoff_start: Duration::from_millis(20),
            backoff_max: Duration::from_millis(80),
            ..StreamConfig::default()
        });
        // 1 attempt + waits of 20, 40, 80, 80 ms before the next four.
        let _ = tokio::time::timeout(Duration::from_millis(500), stream.next()).await;
        assert_eq!(stream.backoff, Duration::from_millis(80));
        let attempts = board.seen().len();
        assert!((5..=9).contains(&attempts), "{attempts} attempts");
    }

    #[test]
    fn the_parser_counts_a_frames_data_lines_toward_its_buffer() {
        let mut p = SseParser::new();
        for _ in 0..1000 {
            assert_eq!(p.push(b"data: 0123456789\n"), vec![]);
        }
        assert!(p.buffered() >= 10_000, "{}", p.buffered());
        p.push(b"\n");
        assert_eq!(p.buffered(), 0);
    }

    #[tokio::test]
    async fn an_event_over_the_cap_drops_the_connection_and_reconnects() {
        let long = "data: 0123456789\n".repeat(200);
        let board = FakeBoard::start(move |_, index| match index {
            0 => Reply::Sse {
                chunks: vec![": open\n\n".into(), connected(1), long.clone()],
                hold: true,
            },
            _ => Reply::Sse {
                chunks: vec![": open\n\n".into(), connected(2)],
                hold: true,
            },
        })
        .await;
        let mut stream = board.client().events_with(StreamConfig {
            max_event_bytes: 1000,
            ..fast()
        });
        assert!(matches!(
            next(&mut stream).await,
            StreamEvent::Connected { reconnected: false }
        ));
        assert!(matches!(
            next(&mut stream).await,
            StreamEvent::Connected { reconnected: true }
        ));
        assert_eq!(stream.connection_id(), Some(2));
        assert_eq!(board.seen().len(), 2);
    }

    #[test]
    fn a_complete_frame_over_the_cap_is_not_dispatched() {
        let mut p = SseParser::new();
        let frame = format!("event: inbox-item\nid: 7\ndata: {}\n\n", "x".repeat(1600));
        let (events, over) = p.push_capped(frame.as_bytes(), 1000);
        assert!(over);
        assert_eq!(events, vec![]);
        assert_eq!(
            p.last_event_id(),
            None,
            "the dropped frame's id is not kept"
        );
        // A small frame before it in the same chunk still comes through.
        p.reset();
        let chunk = format!("data: ok\n\n{frame}");
        let (events, over) = p.push_capped(chunk.as_bytes(), 1000);
        assert!(over);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].data, "ok");
    }

    #[tokio::test]
    async fn a_complete_frame_over_the_cap_in_one_chunk_drops_the_connection() {
        let frame = format!("event: inbox-item\nid: 7\ndata: {}\n\n", "x".repeat(1600));
        let board = FakeBoard::start(move |_, index| match index {
            0 => Reply::Sse {
                chunks: vec![format!(": open\n\n{}{frame}", connected(1))],
                hold: true,
            },
            _ => Reply::Sse {
                chunks: vec![": open\n\n".into(), connected(2)],
                hold: true,
            },
        })
        .await;
        let mut stream = board.client().events_with(StreamConfig {
            max_event_bytes: 1000,
            ..fast()
        });
        assert!(matches!(
            next(&mut stream).await,
            StreamEvent::Connected { reconnected: false }
        ));
        assert!(matches!(
            next(&mut stream).await,
            StreamEvent::Connected { reconnected: true }
        ));
        assert_eq!(board.seen().len(), 2);
    }

    #[tokio::test]
    async fn as_runner_opens_the_stream_with_the_query() {
        let board = FakeBoard::start(|_, _| Reply::Sse {
            chunks: vec![": open\n\n".into(), connected(1)],
            hold: true,
        })
        .await;
        let mut stream = board.client().events_with(StreamConfig {
            as_runner: true,
            ..fast()
        });
        next(&mut stream).await;
        assert_eq!(board.seen()[0].path, "/v1/events?as=runner");
    }

    #[tokio::test]
    async fn an_echoed_key_is_replaced_in_refusals_and_bad_answers() {
        let board = FakeBoard::start(|seen, _| match seen.path.as_str() {
            "/v1/whoami" => refused(
                403,
                &format!("code_{KEY}"),
                serde_json::json!({ "echo": KEY }),
            ),
            "/v1/inbox" => Reply::Json(200, serde_json::json!({ "items": KEY })),
            _ => Reply::Json(
                401,
                serde_json::json!({ "error": { "code": "token_unknown", "message": format!("Bearer {KEY} is unknown") } }),
            ),
        })
        .await;
        let client = board.client();
        for err in [
            client.whoami().await.unwrap_err(),
            client.inbox().await.unwrap_err(),
            client.ack(1).await.unwrap_err(),
            client
                .post(&NewMessage {
                    channel: "general".into(),
                    text: "x".into(),
                    ..Default::default()
                })
                .await
                .unwrap_err(),
        ] {
            let text = format!("{err} {err:?}");
            assert!(!text.contains(KEY), "{text}");
        }
        let err = client.inbox().await.unwrap_err();
        assert!(
            err.to_string()
                .contains("GET /v1/inbox: the answer does not have the expected shape"),
            "{err}"
        );
        let err = client.ack(1).await.unwrap_err();
        assert!(err.to_string().contains("[agent key]"), "{err}");
    }

    // --- a real board --------------------------------------------------------

    /// Talks to a real cookout: `COOKOUT_URL`, `COOKOUT_AGENT_KEY`, and
    /// optionally `COOKOUT_TEST_CHANNEL` (default `agent-bots-test`, created
    /// if missing). With `COOKOUT_OTHER_AGENT_KEY` (another agent's key) it
    /// also checks a mention on the stream and `thread_moved`. Run with `cargo test cookout::tests::real_board -- --ignored`.
    #[tokio::test]
    #[ignore = "needs a running cookout board"]
    async fn real_board() {
        let url = std::env::var("COOKOUT_URL").expect("COOKOUT_URL");
        let key = std::env::var("COOKOUT_AGENT_KEY").expect("COOKOUT_AGENT_KEY");
        let channel = std::env::var("COOKOUT_TEST_CHANNEL").unwrap_or("agent-bots-test".into());
        let client = Client::new(&url, key.clone()).unwrap();

        let me = client.whoami().await.unwrap();
        assert_eq!(me.kind, IdentityKind::Agent);
        println!("whoami: {} ({:?})", me.name, me.kind);

        // Make sure the channel exists (a 409 means it already does).
        let _ = client
            .call(
                reqwest::Method::POST,
                "/v1/channels",
                Some(serde_json::json!({ "name": channel })),
            )
            .await
            .unwrap();

        let mut stream = client.events();
        let first = tokio::time::timeout(Duration::from_secs(10), stream.next())
            .await
            .expect("no connected event within 10s");
        println!("first stream event: {first:?}");
        assert!(matches!(
            first,
            Some(StreamEvent::Connected { reconnected: false })
        ));
        let top = match client
            .post(&NewMessage {
                channel: channel.clone(),
                text: "agent-bots client test: top-level".into(),
                ..Default::default()
            })
            .await
            .unwrap()
        {
            PostOutcome::Posted { message, .. } => message,
            other => panic!("{other:?}"),
        };
        println!("posted top-level {}", top.id);
        let reply = match client
            .post(&NewMessage {
                channel: channel.clone(),
                text: "agent-bots client test: reply".into(),
                reply_to: Some(top.id),
                seen: Some(top.id),
                ..Default::default()
            })
            .await
            .unwrap()
        {
            PostOutcome::Posted { message, .. } => message,
            other => panic!("{other:?}"),
        };
        println!("posted reply {} to {}", reply.id, reply.thread_id());
        assert_eq!(reply.thread_id(), top.id);

        let thread = client.thread(reply.id).await.unwrap();
        assert_eq!(thread.parent.id, top.id);
        assert!(thread.replies.iter().any(|r| r.id == reply.id));
        println!(
            "thread {}: {} replies",
            thread.parent.id,
            thread.replies.len()
        );

        let position = client.ack(reply.id).await.unwrap();
        println!("ack: {position:?}");
        let inbox = client.inbox().await.unwrap();
        println!("inbox: {} unread items", inbox.items.len());

        // With a second agent's key: it mentions us in the thread, the
        // mention arrives on the stream, and our reply that has not seen it
        // comes back as `thread_moved`.
        if let Ok(other_key) = std::env::var("COOKOUT_OTHER_AGENT_KEY") {
            let other = Client::new(&url, other_key).unwrap();
            let mention = match other
                .post(&NewMessage {
                    channel: channel.clone(),
                    text: format!("@{} ping from the client test", me.name),
                    reply_to: Some(top.id),
                    seen: Some(reply.id),
                    ..Default::default()
                })
                .await
                .unwrap()
            {
                PostOutcome::Posted { message, .. } => message,
                other => panic!("{other:?}"),
            };
            let event = tokio::time::timeout(Duration::from_secs(10), stream.next())
                .await
                .expect("no stream event within 10s")
                .unwrap();
            let StreamEvent::InboxItem(item) = event else {
                panic!("expected an inbox item, got {event:?}");
            };
            println!(
                "stream inbox item {} reasons {:?}",
                item.message.id, item.reasons
            );
            assert_eq!(item.message.id, mention.id);
            assert!(item.is_mention());
            assert_eq!(stream.last_event_id(), Some(&*mention.id.to_string()));

            let moved = client
                .post(&NewMessage {
                    channel: channel.clone(),
                    text: "agent-bots client test: stale reply".into(),
                    reply_to: Some(top.id),
                    seen: Some(reply.id),
                    ..Default::default()
                })
                .await
                .unwrap();
            let PostOutcome::ThreadMoved { replies } = moved else {
                panic!("expected thread_moved, got {moved:?}");
            };
            println!(
                "thread_moved with replies {:?}",
                replies.iter().map(|r| r.id).collect::<Vec<_>>()
            );
            assert_eq!(replies.last().map(|r| r.id), Some(mention.id));
            client.ack(mention.id).await.unwrap();
        }

        let (_, presence) = client
            .call(reqwest::Method::GET, "/v1/presence", None)
            .await
            .unwrap();
        let presence: Value = serde_json::from_str(&presence).unwrap();
        let mine = presence["presence"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|p| p["identity"] == me.name.as_str());
        println!("presence while streaming: {mine:?}");

        println!("connection id: {:?}", stream.connection_id());
        assert!(stream.connection_id().is_some());
        stream.close().await.unwrap();
        println!("stream closed cleanly");
    }
}
