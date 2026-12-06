//! A client for a cookout board's HTTP API (cookout 0.14.3): typed calls for
//! the routes an agent needs. The event stream is in `connection.rs`.
//!
//! cookout adds fields, event types, inbox reasons and refusal codes in minor
//! releases, so every type here ignores what it does not know.
//!
//! The agent key is sent only as a bearer header. It is never part of a
//! `Debug` output or an error message: errors name the method and path, never
//! the URL or a header.

use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use super::connection::{EventStream, StreamConfig};
use crate::core::http;

/// How long a plain call may take.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// The largest answer a plain call reads. A thread holds up to 40,000
/// characters per message, so this is generous.
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

/// The most characters one message's text may have (cookout's HTTP
/// reference: `text` is 1 to 40,000 characters).
pub const MAX_TEXT_CHARS: usize = 40_000;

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
pub(super) struct RefusalBody {
    pub(super) error: RefusalError,
}

#[derive(Deserialize)]
pub(super) struct RefusalError {
    pub(super) code: String,
    #[serde(default)]
    message: String,
    #[serde(default)]
    details: Option<Value>,
}

/// Reads a refusal body; anything else becomes `unknown` with the status.
/// `key` is replaced in the board's message, in case the board (or a proxy
/// in front of it) echoes the credential.
pub(super) fn refusal(status: u16, body: &str, key: &Key) -> (Error, Option<Value>) {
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

/// The agent key. Printed as `Key(…)`, never as itself.
#[derive(Clone)]
pub(super) struct Key(String);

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
    pub(super) key: Key,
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

    pub(super) fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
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

#[cfg(test)]
#[path = "tests/api.rs"]
pub(super) mod tests;
