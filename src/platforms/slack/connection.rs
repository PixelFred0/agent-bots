//! Socket Mode: the socket messages Slack sends, and the loop behind
//! [`Connector`] and [`MentionHandler`] that keeps one connection open, so
//! tests can stand in for Slack on 127.0.0.1.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use anyhow::Context;
use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Url;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use super::api::{MAX_RETRY_WAIT, SlackApi, retry_after};
use super::handler::{Ignored, Mention, SeenEvents, admit_mention, first_delivery, mention_from};
use crate::config::SlackConfig;
use crate::conversation::TurnItem;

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

/// Does the work for one mention that passed intake ([`admit_mention`]);
/// called on its own task, after the ack.
#[async_trait]
pub trait MentionHandler: Send + Sync + 'static {
    async fn handle(&self, mention: TurnItem<Mention>);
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
                let first = first_delivery(&mut self.seen.lock().unwrap(), &mention);
                if !first {
                    eprintln!("slack: event delivered again, ignored");
                    return;
                }
                let Some(mention) = admit_mention(mention, first, &self.config, &self.bot_user)
                else {
                    return;
                };
                let handler = self.handler.clone();
                tokio::spawn(async move { handler.handle(mention).await });
            }
            Err(Ignored::NotAllowlisted) => eprintln!("slack: mention from a user not allowed"),
            Err(Ignored::WrongTeam) => eprintln!("slack: event from another workspace ignored"),
            Err(_) => {}
        }
    }
}

#[cfg(test)]
#[path = "tests/connection.rs"]
pub(super) mod tests;
