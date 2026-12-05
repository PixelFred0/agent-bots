//! Discord's REST API, the few calls the bot makes, over the shared reqwest
//! client settings (`crate::http`): HTTPS only, no redirects, a timeout, a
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

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use reqwest::{Method, StatusCode};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::time::Instant;

use super::model::{Channel, Message};
use crate::http;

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
            let line: String = crate::conversation::one_line(&err.message)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::fake_board::{FakeBoard, Reply};

    const TOKEN: &str = "test-token-not-real";

    fn message(value: Value) -> Message {
        serde_json::from_value(value).unwrap()
    }

    fn sent_reply() -> Value {
        json!({"id": "900", "channel_id": "10", "author": {"id": "5", "bot": true}, "type": 19, "content": "ok"})
    }

    #[tokio::test]
    async fn a_reply_disables_every_ping_and_names_the_message_it_answers() {
        let fake = FakeBoard::start(|_, _| Reply::Json(200, sent_reply())).await;
        let http = Http::for_tests(TOKEN, &fake.url);
        let asked = message(json!({
            "id": "800", "channel_id": "10", "guild_id": "20",
            "author": {"id": "1"}, "type": 0, "content": "@everyone hi",
        }));
        let sent = http
            .send_message(10, "@everyone <@1> <@&2> done", Some(&asked))
            .await
            .unwrap();
        assert_eq!(sent.id, 900);
        let seen = fake.seen();
        assert_eq!(seen.len(), 1);
        assert_eq!(
            (seen[0].method.as_str(), seen[0].path.as_str()),
            ("POST", "/channels/10/messages")
        );
        assert_eq!(
            seen[0].header("authorization"),
            Some("Bot test-token-not-real")
        );
        assert!(
            seen[0]
                .header("user-agent")
                .unwrap()
                .starts_with("DiscordBot (")
        );
        let body: Value = serde_json::from_str(&seen[0].body).unwrap();
        assert_eq!(
            body,
            json!({
                "content": "@everyone <@1> <@&2> done",
                "allowed_mentions": {"parse": [], "users": [], "roles": []},
                "message_reference": {"type": 0, "message_id": "800", "channel_id": "10", "guild_id": "20"},
            })
        );
    }

    #[tokio::test]
    async fn edits_posts_and_plain_sends_disable_pings_too() {
        let fake = FakeBoard::start(|seen, _| match seen.path.as_str() {
            "/channels/30/threads" => Reply::Json(
                201,
                json!({"id": "31", "type": 11, "guild_id": "20", "parent_id": "30"}),
            ),
            _ => Reply::Json(200, sent_reply()),
        })
        .await;
        let http = Http::for_tests(TOKEN, &fake.url);
        http.send_message(10, "plain", None).await.unwrap();
        http.edit_message(10, 900, "edited").await.unwrap();
        let post = http.create_forum_post(30, "Title", "first").await.unwrap();
        assert_eq!(post.id, 31);
        let none = json!({"parse": [], "users": [], "roles": []});
        let seen = fake.seen();
        let bodies: Vec<Value> = seen
            .iter()
            .map(|s| serde_json::from_str(&s.body).unwrap())
            .collect();
        assert_eq!(
            bodies[0],
            json!({"content": "plain", "allowed_mentions": none})
        );
        assert_eq!(
            (seen[1].method.as_str(), seen[1].path.as_str()),
            ("PATCH", "/channels/10/messages/900")
        );
        assert_eq!(
            bodies[1],
            json!({"content": "edited", "allowed_mentions": none})
        );
        assert_eq!(
            bodies[2],
            json!({"name": "Title", "message": {"content": "first", "allowed_mentions": none}})
        );
    }

    #[tokio::test]
    async fn a_429_waits_for_retry_after_then_succeeds() {
        let fake = FakeBoard::start(|_, index| {
            if index == 0 {
                Reply::Json(429, json!({"message": "You are being rate limited.", "retry_after": 0.3, "global": false}))
            } else {
                Reply::Json(200, sent_reply())
            }
        })
        .await;
        let http = Http::for_tests(TOKEN, &fake.url);
        let started = std::time::Instant::now();
        http.send_message(10, "hi", None).await.unwrap();
        assert!(
            started.elapsed() >= Duration::from_millis(300),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(fake.seen().len(), 2);
    }

    #[tokio::test]
    async fn a_global_429_holds_every_route_and_repeated_429s_give_up() {
        let fake = FakeBoard::start(|seen, _| {
            if seen.path == "/channels/10/messages" {
                Reply::Json(
                    429,
                    json!({"message": "limited", "retry_after": 0.2, "global": true}),
                )
            } else {
                Reply::Json(200, json!({"id": "11", "type": 0, "guild_id": "1"}))
            }
        })
        .await;
        let http = Arc::new(Http::for_tests(TOKEN, &fake.url));
        let started = std::time::Instant::now();
        let err = http.send_message(10, "hi", None).await.unwrap_err();
        // Tried MAX_TRIES times, waiting each time, then gave up.
        assert_eq!(fake.seen().len(), MAX_TRIES as usize);
        assert!(started.elapsed() >= Duration::from_millis(400));
        let err = err.downcast::<HttpError>().unwrap();
        assert_eq!(err.status, 429);
        assert_eq!(
            err.to_string(),
            "POST /channels/10/messages: rate limited for 0.2s"
        );
        // The global limit set by the last 429 holds another route too.
        let before = std::time::Instant::now();
        http.get_channel(11).await.unwrap();
        assert!(
            before.elapsed() >= Duration::from_millis(150),
            "{:?}",
            before.elapsed()
        );
    }

    #[tokio::test]
    async fn a_cooldown_over_a_minute_is_waited_out_and_the_message_sent() {
        // Discord's own example 429 asks for 64.57 s; the bot waits it out
        // (on a clock shrunk a thousandfold) and sends, as serenity did.
        let fake = FakeBoard::start(|_, index| {
            if index == 0 {
                Reply::Json(
                    429,
                    json!({"message": "You are being rate limited.", "retry_after": 64.57, "global": false}),
                )
            } else {
                Reply::Json(200, sent_reply())
            }
        })
        .await;
        let http = Http::for_tests(TOKEN, &fake.url).with_time_scale(0.001);
        let started = std::time::Instant::now();
        let sent = http.send_message(10, "the answer", None).await.unwrap();
        assert_eq!(sent.id, 900);
        assert_eq!(fake.seen().len(), 2);
        assert!(
            started.elapsed() >= Duration::from_millis(64),
            "{:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn a_call_already_waiting_honours_a_global_limit_that_arrives_meanwhile() {
        let fake = FakeBoard::start(|seen, index| match seen.path.as_str() {
            "/channels/10/messages" if index == 0 => Reply::Json(
                429,
                json!({"message": "limited", "retry_after": 0.4, "global": true}),
            ),
            "/channels/10/messages" => Reply::Json(200, sent_reply()),
            _ => Reply::Json(200, json!({"id": "2", "type": 0, "guild_id": "1"})),
        })
        .await;
        let http = Arc::new(Http::for_tests(TOKEN, &fake.url));
        // The channel lookup's route is blocked for 100 ms, so it sleeps.
        http.block("GET /channels/2", Duration::from_millis(100), false);
        let started = std::time::Instant::now();
        let waiting = {
            let http = http.clone();
            tokio::spawn(async move {
                http.get_channel(2).await.unwrap();
                started.elapsed()
            })
        };
        // While it sleeps, another call gets a global 429 for 400 ms.
        tokio::time::sleep(Duration::from_millis(20)).await;
        http.send_message(10, "hi", None).await.unwrap();
        let sent_after = waiting.await.unwrap();
        assert!(
            sent_after >= Duration::from_millis(380),
            "the lookup went out during the global cooldown, after {sent_after:?}"
        );
    }

    #[tokio::test]
    async fn a_long_rate_limit_fails_the_call_at_once() {
        let fake = FakeBoard::start(|_, _| {
            Reply::Json(
                429,
                json!({"message": "limited", "retry_after": 3600.0, "global": false}),
            )
        })
        .await;
        let http = Http::for_tests(TOKEN, &fake.url);
        let started = std::time::Instant::now();
        assert!(http.delete_message(10, 900).await.is_err());
        assert_eq!(fake.seen().len(), 1);
        // The route stays blocked: the next call fails without a request.
        assert!(http.delete_message(10, 901).await.is_err());
        assert_eq!(fake.seen().len(), 1);
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn errors_name_the_route_and_discords_reason_but_not_the_token_or_host() {
        let fake = FakeBoard::start(|_, _| {
            Reply::Json(
                403,
                json!({"message": "Missing Permissions", "code": 50013}),
            )
        })
        .await;
        let http = Http::for_tests(TOKEN, &fake.url);
        let err = http.get_message(10, 900).await.unwrap_err();
        let text = format!("{err:#}");
        assert_eq!(
            text,
            "GET /channels/10/messages/:id: HTTP 403 (Missing Permissions)"
        );
        assert!(!text.contains(TOKEN) && !text.contains("127.0.0.1"));
        assert_eq!(fake.seen().len(), 1, "a refused call is not retried");
        assert!(!format!("{http:?}").contains(TOKEN));
        // A connection failure does not name the host either.
        let closed = Http::for_tests(TOKEN, "http://127.0.0.1:9");
        let text = format!("{:#}", closed.get_channel(1).await.unwrap_err());
        assert!(
            !text.contains("127.0.0.1") && !text.contains(TOKEN),
            "{text}"
        );
    }

    #[test]
    fn the_real_client_talks_only_to_discord_over_https() {
        let http = Http::new(TOKEN);
        assert_eq!(http.base, "https://discord.com/api/v10");
        assert!(http.client.is_some());
    }

    #[test]
    fn retry_after_falls_back_to_the_header_and_clamps_nonsense() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("retry-after", "2".parse().unwrap());
        assert_eq!(
            retry_after(&headers, "not json"),
            (Duration::from_secs(2), false)
        );
        headers.insert("x-ratelimit-global", "true".parse().unwrap());
        assert!(retry_after(&headers, "").1);
        assert_eq!(seconds(-1.0), Duration::from_secs(86_400));
        assert_eq!(seconds(f64::NAN), Duration::from_secs(86_400));
        assert_eq!(seconds(0.25), Duration::from_millis(250));
    }
}
