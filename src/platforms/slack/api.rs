//! The Web API client, and [`Paced`], which spaces and retries calls per
//! channel as Slack's rate limits ask.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use async_trait::async_trait;
use serde_json::{Value, json};

use super::Tokens;
use super::handler::valid_ts;
use crate::core::http;

/// Every Web API call goes here and nowhere else.
const API_BASE: &str = "https://slack.com/api/";
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;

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
pub(super) const MAX_RETRY_WAIT: Duration = Duration::from_secs(90);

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

#[cfg(test)]
#[path = "tests/api.rs"]
pub(super) mod tests;
