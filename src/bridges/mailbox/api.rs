//! The mailbox's three routes over loopback HTTP. Errors name the route,
//! never the URL, a header, the token or a message's text.

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::Context;
use serde::Deserialize;

use crate::core::http::{describe, read_capped};

/// The largest answer read: 32 items of a long reply each, with room.
const MAX_BODY: usize = 8 * 1024 * 1024;

/// How long the bridge waits, and how it backs off.
#[derive(Debug, Clone, Copy)]
pub struct Timing {
    /// How long a poll waits for an item (`wait`, 0-60 seconds).
    pub poll_wait: Duration,
    /// How long a post or an acknowledgement may take; a poll may take
    /// this on top of its wait.
    pub request_timeout: Duration,
    /// The first wait after a failure, doubled with each further one.
    pub backoff_base: Duration,
    pub backoff_max: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            poll_wait: Duration::from_secs(30),
            request_timeout: Duration::from_secs(10),
            backoff_base: Duration::from_secs(1),
            backoff_max: Duration::from_secs(60),
        }
    }
}

/// The client. The token is held here only and sent as a bearer header; the
/// struct has no `Debug`.
pub struct Client {
    http: reqwest::Client,
    base: String,
    token: Option<String>,
    pub timing: Timing,
}

/// What the mailbox answered: the parsed body of a 2xx, or another status.
#[derive(Debug, PartialEq, Eq)]
pub enum Answer<T> {
    Done(T),
    Status(u16),
}

/// `202` to a post.
#[allow(
    dead_code,
    reason = "the entry point a chat platform calls with what it receives (docs/mailbox.md); none does yet"
)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub struct Posted {
    /// The message's inbox id; its reply names it as `in_reply_to`.
    pub id: i64,
    /// The message was stored before under this key; nothing new started.
    pub duplicate: bool,
}

/// An outbox item as the mailbox sends it. Only `id` and `conversation`
/// must be there, the envelope an acknowledgement needs. Every other field
/// is read only when it has the shape the protocol gives it, and is
/// missing otherwise: an item of a kind this bridge does not know may shape
/// its fields as it likes, and is still skipped and acknowledged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Item {
    pub id: i64,
    pub conversation: String,
    pub in_reply_to: Option<i64>,
    /// Empty when missing or not a string.
    pub kind: String,
    pub recovered: bool,
    pub text: Option<String>,
}

impl Item {
    /// The item, or `None` without an integer `id` and a string
    /// `conversation`.
    fn read(value: &serde_json::Value) -> Option<Self> {
        let field = |name: &str| value.get(name);
        Some(Self {
            id: field("id")?.as_i64()?,
            conversation: field("conversation")?.as_str()?.to_string(),
            in_reply_to: field("in_reply_to").and_then(serde_json::Value::as_i64),
            kind: field("kind")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_string(),
            recovered: field("recovered")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false),
            text: field("text")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string),
        })
    }
}

#[derive(Deserialize)]
struct Outbox {
    messages: Vec<serde_json::Value>,
}

/// One poll's items: those that parsed, oldest first, and how many did not
/// (an item without an id or a conversation cannot even be acknowledged).
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Polled {
    pub items: Vec<Item>,
    pub unreadable: usize,
}

/// A conversation name in a path: `/` and `#` escaped, as the mailbox
/// expects; every other character a valid name has is fine in a path.
#[allow(
    dead_code,
    reason = "the entry point a chat platform calls with what it receives (docs/mailbox.md); none does yet"
)]
fn path_segment(conversation: &str) -> String {
    conversation.replace('/', "%2F").replace('#', "%23")
}

impl Client {
    pub fn new(address: SocketAddr, token: Option<String>, timing: Timing) -> anyhow::Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(timing.request_timeout)
            .redirect(reqwest::redirect::Policy::none())
            // Never through a proxy from the environment: the token and
            // the messages stay on this machine.
            .no_proxy()
            .user_agent(concat!("agent-bots/", env!("CARGO_PKG_VERSION")))
            .build()
            .context("could not build the mailbox client")?;
        Ok(Self {
            http,
            base: format!("http://{address}"),
            token,
            timing,
        })
    }

    fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let builder = self.http.request(method, format!("{}{path}", self.base));
        match &self.token {
            Some(token) => builder.bearer_auth(token),
            None => builder,
        }
    }

    /// Sends a request; `route` names it in errors.
    async fn send(
        &self,
        builder: reqwest::RequestBuilder,
        route: &str,
    ) -> anyhow::Result<(u16, String)> {
        let (method, path) = route.split_once(' ').unwrap_or(("", route));
        let response = builder
            .send()
            .await
            .map_err(|err| describe(method, path, &err))?;
        let status = response.status().as_u16();
        let body = read_capped(response, MAX_BODY, method, path).await?;
        Ok((status, body))
    }

    /// `POST /v1/conversations/{conversation}/messages` with `key` as the
    /// `Idempotency-Key` and `body` as the JSON body.
    #[allow(
        dead_code,
        reason = "the entry point a chat platform calls with what it receives (docs/mailbox.md); none does yet"
    )]
    pub async fn post(
        &self,
        conversation: &str,
        key: &str,
        body: &str,
    ) -> anyhow::Result<Answer<Posted>> {
        let route = "POST /v1/conversations/{conversation}/messages";
        let builder = self
            .request(
                reqwest::Method::POST,
                &format!("/v1/conversations/{}/messages", path_segment(conversation)),
            )
            .header("idempotency-key", key)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body.to_string());
        let (status, body) = self.send(builder, route).await?;
        if !(200..300).contains(&status) {
            return Ok(Answer::Status(status));
        }
        let posted = serde_json::from_str(&body)
            .map_err(|_| anyhow::anyhow!("{route}: the answer is not {{id, duplicate}}"))?;
        Ok(Answer::Done(posted))
    }

    /// `GET /v1/outbox?wait=<poll_wait>`.
    pub async fn poll(&self) -> anyhow::Result<Answer<Polled>> {
        let route = "GET /v1/outbox";
        let wait = self.timing.poll_wait.as_secs().min(60);
        let builder = self
            .request(reqwest::Method::GET, &format!("/v1/outbox?wait={wait}"))
            .timeout(self.timing.poll_wait + self.timing.request_timeout);
        let (status, body) = self.send(builder, route).await?;
        if !(200..300).contains(&status) {
            return Ok(Answer::Status(status));
        }
        let outbox: Outbox = serde_json::from_str(&body)
            .map_err(|_| anyhow::anyhow!("{route}: the answer is not {{messages: [...]}}"))?;
        let mut polled = Polled::default();
        for value in &outbox.messages {
            match Item::read(value) {
                Some(item) => polled.items.push(item),
                None => polled.unreadable += 1,
            }
        }
        Ok(Answer::Done(polled))
    }

    /// `POST /v1/outbox/ack` for the conversation's items up to `through`.
    pub async fn ack(&self, conversation: &str, through: i64) -> anyhow::Result<Answer<()>> {
        let route = "POST /v1/outbox/ack";
        let body = serde_json::json!({ "conversation": conversation, "through": through });
        let builder = self
            .request(reqwest::Method::POST, "/v1/outbox/ack")
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body.to_string());
        let (status, _) = self.send(builder, route).await?;
        Ok(if (200..300).contains(&status) {
            Answer::Done(())
        } else {
            Answer::Status(status)
        })
    }
}
