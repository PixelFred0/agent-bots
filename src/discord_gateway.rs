//! Discord's gateway: one WebSocket that delivers `READY` and
//! `MESSAGE_CREATE`, kept alive and resumed by the rules in
//! <https://discord.com/developers/docs/events/gateway> ("Connections"):
//!
//! - Before each Identify, `GET /gateway/bot` gives the URL and the session
//!   start limit; none left means waiting for its reset, since running out
//!   resets the bot token ("Identifying"). Identifies are at least five
//!   seconds apart (`max_concurrency` is per five seconds).
//! - Hello (op 10) gives the heartbeat interval. The first heartbeat goes
//!   after `interval * jitter`, then one every interval with the last
//!   sequence number; Discord may ask for one at once (op 1). No ACK
//!   (op 11) between two heartbeats means a zombie connection: close it
//!   with a code other than 1000/1001 and resume ("Sending Heartbeats").
//! - Resume (op 6) on `resume_gateway_url` with `session_id` and the last
//!   sequence after: a lost connection, a close code that allows it,
//!   Reconnect (op 7), or Invalid Session (op 9) with `d: true`. Op 9 with
//!   `d: false` and close codes 4003, 4007 and 4009 start a new session
//!   ("Resuming"); every other outcome of a resume keeps the session.
//! - Close codes 4004 and 4010-4014 end the run: reconnecting cannot help
//!   ("Gateway Close Event Codes" in opcodes-and-status-codes). Every other
//!   loss reconnects with capped exponential backoff and jitter.
//!
//! Plain JSON, no compression (`?v=10&encoding=json`). The token goes only
//! to URLs [`check_gateway_url`] accepts: `wss://` on `discord.gg` or one of
//! its subdomains. Tests reach a fake gateway through [`Gateway::for_tests`]
//! and its connector; nothing in the config or environment can.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use reqwest::Url;
use serde::Deserialize;
use serde::de::{DeserializeOwned, IgnoredAny};
use serde_json::json;
use tokio::net::TcpStream;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use super::model::{GatewayIntents, Message, Ready};
use super::rest::{Http, HttpError};

/// Used when Discord's answer names no acceptable URL.
const DEFAULT_GATEWAY: &str = "wss://gateway.discord.gg";

/// The gateway version and encoding, on every connection and resume.
const QUERY: &str = "v=10&encoding=json";

/// What the bot closes a connection it wants to resume with: not 1000 or
/// 1001, which would end the session.
const CLOSE_TO_RESUME: u16 = 4000;

pub type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// What the gateway hands the bot.
#[derive(Debug)]
pub enum Event {
    Ready(Ready),
    Message(Message),
}

/// Why the gateway stopped for good.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fatal {
    /// Close code 4004, or `401` from `GET /gateway/bot`.
    InvalidToken,
    /// Close code 4014: a privileged intent (Message Content) is not
    /// enabled for the application.
    DisallowedIntents,
    /// Close codes 4010-4013.
    Refused(u16),
}

impl Fatal {
    /// The fatal close codes; `None` for one to reconnect after.
    pub fn from_close(code: u16) -> Option<Self> {
        match code {
            4004 => Some(Self::InvalidToken),
            4014 => Some(Self::DisallowedIntents),
            4010..=4013 => Some(Self::Refused(code)),
            _ => None,
        }
    }
}

impl std::fmt::Display for Fatal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidToken => f.write_str(
                "Discord refused the bot token (authentication failed); check DISCORD_TOKEN",
            ),
            Self::DisallowedIntents => f.write_str(
                "Discord refused a privileged gateway intent that is not enabled for this application (close code 4014)",
            ),
            Self::Refused(code) => {
                let why = match code {
                    4010 => "invalid shard",
                    4011 => "sharding required",
                    4012 => "invalid API version",
                    _ => "invalid intents",
                };
                write!(
                    f,
                    "Discord closed the gateway with code {code} ({why}); not reconnecting"
                )
            }
        }
    }
}

impl std::error::Error for Fatal {}

/// Accepts only `wss://` on `discord.gg` or a subdomain, on the default
/// port, without credentials; returns it with the version and encoding as
/// its query. The error never repeats the URL.
pub fn check_gateway_url(text: &str) -> anyhow::Result<Url> {
    let refused = || anyhow::anyhow!("refused a gateway URL that is not wss:// on a Discord host");
    let mut url = Url::parse(text).map_err(|_| refused())?;
    let host = url.host_str().unwrap_or_default().to_ascii_lowercase();
    let discord = host == "discord.gg" || host.ends_with(".discord.gg");
    if url.scheme() != "wss"
        || !discord
        || !url.username().is_empty()
        || url.password().is_some()
        || url.port().is_some_and(|port| port != 443)
    {
        return Err(refused());
    }
    url.set_query(Some(QUERY));
    url.set_fragment(None);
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
            .map_err(|_| anyhow::anyhow!("could not open the Discord gateway"))?;
        Ok(stream)
    }
}

/// The gateway's waits; shorter in tests.
#[derive(Debug, Clone, Copy)]
pub struct Timing {
    pub backoff_base: Duration,
    pub backoff_max: Duration,
    /// How long a new connection may take to say Hello.
    pub hello_timeout: Duration,
    /// The least time between two Identifies.
    pub identify_gap: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            backoff_base: Duration::from_secs(1),
            backoff_max: Duration::from_secs(60),
            hello_timeout: Duration::from_secs(30),
            identify_gap: Duration::from_secs(5),
        }
    }
}

pub struct Gateway {
    token: String,
    intents: GatewayIntents,
    rest: Arc<Http>,
    connector: Arc<dyn Connector>,
    timing: Timing,
}

/// A session that can be resumed.
#[derive(Debug, Clone)]
struct Session {
    id: String,
    resume_url: Url,
}

/// What survives a connection.
#[derive(Debug, Default)]
struct State {
    session: Option<Session>,
    /// The last dispatch's sequence number.
    seq: Option<u64>,
}

/// How a connection ended.
#[derive(Debug, PartialEq, Eq)]
enum End {
    /// Reconnect, resuming the session when there is one; `now` skips the
    /// backoff (Discord asked for the reconnect).
    Reconnect {
        why: String,
        now: bool,
    },
    /// The session is gone: Identify on the next connection.
    NewSession(String),
    Fatal(Fatal),
}

/// The payload frame; `d` is read separately per opcode and event.
#[derive(Deserialize)]
struct Envelope<D> {
    op: u8,
    d: Option<D>,
    #[serde(default)]
    s: Option<u64>,
    #[serde(default)]
    t: Option<String>,
}

#[derive(Deserialize)]
struct Hello {
    heartbeat_interval: u64,
}

fn data<D: DeserializeOwned>(text: &str) -> Option<D> {
    serde_json::from_str::<Envelope<D>>(text).ok()?.d
}

fn jitter() -> f64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| f64::from(d.subsec_nanos()) / 1e9)
        .unwrap_or(0.5)
}

impl Gateway {
    pub fn new(token: &str, intents: GatewayIntents, rest: Arc<Http>) -> Self {
        Self {
            token: token.to_string(),
            intents,
            rest,
            connector: Arc::new(TlsConnector),
            timing: Timing::default(),
        }
    }

    /// A gateway whose connections go through `connector` (a fake on
    /// loopback). Test builds only.
    #[cfg(test)]
    pub fn for_tests(
        token: &str,
        intents: GatewayIntents,
        rest: Arc<Http>,
        connector: Arc<dyn Connector>,
        timing: Timing,
    ) -> Self {
        Self {
            token: token.to_string(),
            intents,
            rest,
            connector,
            timing,
        }
    }

    /// Connects, serves and reconnects until a fatal close; hands each
    /// `READY` and `MESSAGE_CREATE` to `on_event` as it arrives.
    pub async fn run(&self, on_event: &(dyn Fn(Event) + Send + Sync)) -> Result<(), Fatal> {
        let mut state = State::default();
        let mut failures = 0u32;
        let mut last_identify: Option<Instant> = None;
        loop {
            let (end, working) = match self.connect(&mut state, &mut last_identify).await {
                // A resume that ends without one is tried again: only an
                // explicit refusal (op 9 `false`, close codes 4003, 4007,
                // 4009) ends the session ("Resuming").
                Ok(Some((ws, resuming))) => {
                    self.connection(ws, &mut state, resuming, on_event).await
                }
                Ok(None) => continue,
                Err(end) => (end, false),
            };
            let (why, now) = match end {
                End::Fatal(fatal) => return Err(fatal),
                End::Reconnect { why, now } => (why, now),
                End::NewSession(why) => {
                    state = State::default();
                    (why, false)
                }
            };
            let delay = if now {
                failures = 0;
                Duration::ZERO
            } else {
                failures = if working {
                    1
                } else {
                    failures.saturating_add(1)
                };
                crate::slack::backoff(
                    failures,
                    self.timing.backoff_base,
                    self.timing.backoff_max,
                    jitter(),
                )
            };
            eprintln!(
                "discord: {why}; reconnecting in {:.0}s",
                delay.as_secs_f64().ceil()
            );
            tokio::time::sleep(delay).await;
        }
    }

    /// Opens the next connection: to the session's resume URL, else to the
    /// URL from `GET /gateway/bot` once the session start limit allows.
    /// `Ok(None)` after waiting for that limit.
    async fn connect(
        &self,
        state: &mut State,
        last_identify: &mut Option<Instant>,
    ) -> Result<Option<(WsStream, bool)>, End> {
        let lost = |err: anyhow::Error| End::Reconnect {
            why: format!("{err:#}"),
            now: false,
        };
        if let Some(session) = &state.session {
            let ws = self
                .connector
                .connect(&session.resume_url)
                .await
                .map_err(lost)?;
            return Ok(Some((ws, true)));
        }
        let bot = match self.rest.gateway_bot().await {
            Ok(bot) => bot,
            Err(err)
                if err
                    .downcast_ref::<HttpError>()
                    .is_some_and(|e| e.status == 401) =>
            {
                return Err(End::Fatal(Fatal::InvalidToken));
            }
            Err(err) => return Err(lost(err)),
        };
        if bot.session_start_limit.remaining == 0 {
            let wait = Duration::from_millis(bot.session_start_limit.reset_after);
            eprintln!(
                "discord: no session starts left today; waiting {}s for the limit to reset",
                wait.as_secs()
            );
            tokio::time::sleep(wait.max(Duration::from_secs(1))).await;
            return Ok(None);
        }
        let url = check_gateway_url(&bot.url).unwrap_or_else(|err| {
            eprintln!("discord: {err}; using the default gateway");
            check_gateway_url(DEFAULT_GATEWAY).expect("the default gateway URL is valid")
        });
        if let Some(at) = *last_identify {
            tokio::time::sleep_until(at + self.timing.identify_gap).await;
        }
        let ws = self.connector.connect(&url).await.map_err(lost)?;
        *last_identify = Some(Instant::now());
        Ok(Some((ws, false)))
    }

    /// Serves one connection: Hello, Identify or Resume, heartbeats and
    /// events, until it ends. Returns how, and whether the session became
    /// ready (`READY` or `RESUMED`).
    async fn connection(
        &self,
        mut ws: WsStream,
        state: &mut State,
        resuming: bool,
        on_event: &(dyn Fn(Event) + Send + Sync),
    ) -> (End, bool) {
        let reconnect = |why: &str| End::Reconnect {
            why: why.to_string(),
            now: false,
        };
        let interval = match tokio::time::timeout(self.timing.hello_timeout, hello(&mut ws)).await {
            Ok(Ok(interval)) => interval,
            Ok(Err(end)) => {
                close(&mut ws, CLOSE_TO_RESUME).await;
                return (end, false);
            }
            Err(_) => {
                close(&mut ws, CLOSE_TO_RESUME).await;
                return (reconnect("the gateway sent no Hello"), false);
            }
        };
        let opening = match (&state.session, state.seq) {
            (Some(session), Some(seq)) if resuming => json!({
                "op": 6,
                "d": {"token": self.token, "session_id": session.id, "seq": seq},
            }),
            _ => {
                state.session = None;
                json!({
                    "op": 2,
                    "d": {
                        "token": self.token,
                        "intents": self.intents.bits(),
                        "properties": {
                            "os": std::env::consts::OS,
                            "browser": "agent-bots",
                            "device": "agent-bots",
                        },
                    },
                })
            }
        };
        if ws.send(WsMessage::Text(opening.to_string())).await.is_err() {
            return (reconnect("the gateway connection failed"), false);
        }
        let mut working = false;
        let mut acked = true;
        let mut next_beat = Instant::now() + interval.mul_f64(jitter());
        loop {
            tokio::select! {
                () = tokio::time::sleep_until(next_beat) => {
                    if !acked {
                        close(&mut ws, CLOSE_TO_RESUME).await;
                        return (reconnect("no heartbeat ACK from the gateway"), working);
                    }
                    if send_heartbeat(&mut ws, state.seq).await.is_err() {
                        return (reconnect("the gateway connection failed"), working);
                    }
                    acked = false;
                    next_beat = Instant::now() + interval;
                }
                frame = ws.next() => {
                    let text = match frame {
                        Some(Ok(WsMessage::Text(text))) => text,
                        Some(Ok(WsMessage::Close(frame))) => {
                            let code = frame.map(|f| u16::from(f.code));
                            return (after_close(code, state), working);
                        }
                        Some(Ok(_)) => continue,
                        Some(Err(_)) | None => {
                            return (reconnect("the gateway connection was lost"), working);
                        }
                    };
                    let Ok(envelope) = serde_json::from_str::<Envelope<IgnoredAny>>(&text) else {
                        eprintln!("discord: unreadable gateway payload, ignored");
                        continue;
                    };
                    match envelope.op {
                        0 => {
                            if let Some(seq) = envelope.s {
                                state.seq = Some(seq);
                            }
                            match envelope.t.as_deref() {
                                Some("READY") => match data::<Ready>(&text) {
                                    Some(ready) => {
                                        let resume_url = check_gateway_url(&ready.resume_gateway_url)
                                            .unwrap_or_else(|err| {
                                                eprintln!("discord: {err}; resuming on the default gateway");
                                                check_gateway_url(DEFAULT_GATEWAY).expect("valid")
                                            });
                                        state.session = Some(Session {
                                            id: ready.session_id.clone(),
                                            resume_url,
                                        });
                                        working = true;
                                        on_event(Event::Ready(ready));
                                    }
                                    None => {
                                        close(&mut ws, CLOSE_TO_RESUME).await;
                                        return (End::NewSession("unreadable READY event".into()), working);
                                    }
                                },
                                Some("RESUMED") => {
                                    working = true;
                                    eprintln!("discord: resumed the gateway session");
                                }
                                Some("MESSAGE_CREATE") => match data::<Message>(&text) {
                                    Some(message) => on_event(Event::Message(message)),
                                    // The text is never logged: it comes from strangers.
                                    None => eprintln!("discord: unreadable message event, ignored"),
                                },
                                _ => {}
                            }
                        }
                        1 => {
                            if send_heartbeat(&mut ws, state.seq).await.is_err() {
                                return (reconnect("the gateway connection failed"), working);
                            }
                        }
                        7 => {
                            close(&mut ws, CLOSE_TO_RESUME).await;
                            return (asked_to_reconnect(), working);
                        }
                        9 => {
                            close(&mut ws, CLOSE_TO_RESUME).await;
                            let resumable = data::<bool>(&text).unwrap_or(false);
                            let end = if resumable && state.session.is_some() {
                                reconnect("Discord invalidated the session (resumable)")
                            } else {
                                End::NewSession("Discord invalidated the session".into())
                            };
                            return (end, working);
                        }
                        11 => acked = true,
                        _ => {}
                    }
                }
            }
        }
    }
}

fn asked_to_reconnect() -> End {
    End::Reconnect {
        why: "Discord asked for a reconnect".into(),
        now: true,
    }
}

/// Waits for Hello and returns its heartbeat interval. Reconnect (op 7)
/// may come at any time, before Hello too: it ends the wait at once.
async fn hello(ws: &mut WsStream) -> Result<Duration, End> {
    loop {
        match ws.next().await {
            Some(Ok(WsMessage::Text(text))) => {
                let Ok(envelope) = serde_json::from_str::<Envelope<IgnoredAny>>(&text) else {
                    continue;
                };
                match envelope.op {
                    7 => return Err(asked_to_reconnect()),
                    10 => {
                        if let Some(hello) = data::<Hello>(&text) {
                            // A zero interval would heartbeat in a tight loop.
                            return Ok(Duration::from_millis(hello.heartbeat_interval.max(10)));
                        }
                    }
                    _ => {}
                }
            }
            Some(Ok(WsMessage::Close(frame))) => {
                let mut state = State::default();
                return Err(after_close(frame.map(|f| u16::from(f.code)), &mut state));
            }
            Some(Ok(_)) => {}
            Some(Err(_)) | None => {
                return Err(End::Reconnect {
                    why: "the gateway connection was lost".into(),
                    now: false,
                });
            }
        }
    }
}

/// What a close code from Discord means for the next connection.
fn after_close(code: Option<u16>, state: &mut State) -> End {
    if let Some(fatal) = code.and_then(Fatal::from_close) {
        return End::Fatal(fatal);
    }
    let code_text = code.map_or("no code".to_string(), |c| format!("code {c}"));
    match code {
        // Not authenticated or invalidated, invalid sequence, timed out:
        // a new session.
        Some(4003 | 4007 | 4009) => {
            *state = State::default();
            End::NewSession(format!("the gateway closed the session ({code_text})"))
        }
        _ => End::Reconnect {
            why: format!("the gateway closed the connection ({code_text})"),
            now: false,
        },
    }
}

async fn send_heartbeat(ws: &mut WsStream, seq: Option<u64>) -> anyhow::Result<()> {
    let beat = json!({"op": 1, "d": seq});
    ws.send(WsMessage::Text(beat.to_string())).await?;
    Ok(())
}

/// Closes without waiting long: a zombie connection may never answer.
async fn close(ws: &mut WsStream, code: u16) {
    let frame = CloseFrame {
        code: CloseCode::from(code),
        reason: "".into(),
    };
    let _ = tokio::time::timeout(Duration::from_secs(1), ws.close(Some(frame))).await;
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::Mutex;

    use serde_json::Value;
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;

    use super::*;
    use crate::test_support::fake_board::{FakeBoard, Reply};

    const TOKEN: &str = "test-token-not-real";
    const RESUME_URL: &str = "wss://gateway-resume.discord.gg";

    /// Stands in for TLS: records the checked URL it was given and connects
    /// to the test's server on 127.0.0.1 instead.
    struct LocalConnector {
        addr: SocketAddr,
        urls: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl Connector for LocalConnector {
        async fn connect(&self, url: &Url) -> anyhow::Result<WsStream> {
            self.urls.lock().unwrap().push(url.to_string());
            let (ws, _) = tokio_tungstenite::connect_async(format!("ws://{}/", self.addr)).await?;
            Ok(ws)
        }
    }

    type ServerWs = WebSocketStream<TcpStream>;

    struct Fake {
        listener: TcpListener,
        connector: Arc<LocalConnector>,
        rest: FakeBoard,
        events: mpsc::UnboundedReceiver<Event>,
        run: tokio::task::JoinHandle<Result<(), Fatal>>,
    }

    impl Fake {
        async fn accept(&self) -> ServerWs {
            let (stream, _) = tokio::time::timeout(Duration::from_secs(5), self.listener.accept())
                .await
                .expect("the bot connects")
                .unwrap();
            tokio_tungstenite::accept_async(stream).await.unwrap()
        }

        async fn event(&mut self) -> Event {
            tokio::time::timeout(Duration::from_secs(5), self.events.recv())
                .await
                .expect("an event")
                .unwrap()
        }

        fn urls(&self) -> Vec<String> {
            self.connector.urls.lock().unwrap().clone()
        }

        fn gateway_bot_calls(&self) -> usize {
            self.rest
                .seen()
                .iter()
                .filter(|s| s.path == "/gateway/bot")
                .count()
        }
    }

    impl Drop for Fake {
        fn drop(&mut self) {
            self.run.abort();
        }
    }

    fn timing() -> Timing {
        Timing {
            backoff_base: Duration::from_millis(10),
            backoff_max: Duration::from_millis(50),
            hello_timeout: Duration::from_secs(2),
            identify_gap: Duration::ZERO,
        }
    }

    async fn start_with(rest: FakeBoard) -> Fake {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let connector = Arc::new(LocalConnector {
            addr: listener.local_addr().unwrap(),
            urls: Mutex::default(),
        });
        let gateway = Gateway::for_tests(
            TOKEN,
            GatewayIntents::GUILDS | GatewayIntents::GUILD_MESSAGES,
            Arc::new(Http::for_tests(TOKEN, &rest.url)),
            connector.clone(),
            timing(),
        );
        let (tx, events) = mpsc::unbounded_channel();
        let run = tokio::spawn(async move {
            gateway
                .run(&move |event| {
                    let _ = tx.send(event);
                })
                .await
        });
        Fake {
            listener,
            connector,
            rest,
            events,
            run,
        }
    }

    async fn start() -> Fake {
        start_with(
            FakeBoard::start(|_, _| {
                Reply::Json(
                    200,
                    json!({
                        "url": "wss://gateway.discord.gg",
                        "shards": 1,
                        "session_start_limit": {"total": 1000, "remaining": 999, "reset_after": 0, "max_concurrency": 1},
                    }),
                )
            })
            .await,
        )
        .await
    }

    async fn send(ws: &mut ServerWs, value: Value) {
        ws.send(WsMessage::Text(value.to_string())).await.unwrap();
    }

    /// The next payload from the bot, skipping heartbeats unless asked for.
    async fn receive(ws: &mut ServerWs, op: u64) -> Value {
        loop {
            let frame = tokio::time::timeout(Duration::from_secs(5), ws.next())
                .await
                .expect("a payload from the bot")
                .expect("the connection is open")
                .unwrap();
            let WsMessage::Text(text) = frame else {
                continue;
            };
            let value: Value = serde_json::from_str(&text).unwrap();
            if value["op"] == op {
                return value;
            }
            assert_eq!(value["op"], 1, "unexpected payload {value}");
        }
    }

    /// The close frame's code the bot sent, after any heartbeats.
    async fn closed_with(ws: &mut ServerWs) -> Option<u16> {
        loop {
            match tokio::time::timeout(Duration::from_secs(5), ws.next())
                .await
                .expect("the bot closes")
            {
                Some(Ok(WsMessage::Close(frame))) => return frame.map(|f| u16::from(f.code)),
                Some(Ok(_)) => {}
                _ => return None,
            }
        }
    }

    fn hello(interval_ms: u64) -> Value {
        json!({"op": 10, "d": {"heartbeat_interval": interval_ms}})
    }

    fn ready(seq: u64) -> Value {
        json!({
            "op": 0, "s": seq, "t": "READY",
            "d": {
                "v": 10,
                "user": {"id": "42", "username": "agent-bots", "bot": true},
                "guilds": [],
                "session_id": "session-1",
                "resume_gateway_url": RESUME_URL,
                "application": {"id": "42", "flags": 0},
            },
        })
    }

    fn message_create(seq: u64, content: &str) -> Value {
        json!({
            "op": 0, "s": seq, "t": "MESSAGE_CREATE",
            "d": {
                "id": "500", "channel_id": "10", "guild_id": "20", "type": 0,
                "content": content, "author": {"id": "1", "username": "someone"},
                "mentions": [{"id": "42", "username": "agent-bots", "bot": true}],
                "member": {"roles": []}, "tts": false,
            },
        })
    }

    /// Hello, Identify and READY on a new connection; returns the Identify.
    /// A heartbeat interval far beyond any test's deadline: at most one
    /// beat goes out, so a missed ACK can never cause the reconnect a test
    /// expects from something else.
    const NO_BEATS: u64 = 600_000;

    async fn identified(fake: &mut Fake, interval_ms: u64) -> (ServerWs, Value) {
        let mut ws = fake.accept().await;
        send(&mut ws, hello(interval_ms)).await;
        let identify = receive(&mut ws, 2).await;
        send(&mut ws, ready(1)).await;
        let Event::Ready(ready) = fake.event().await else {
            panic!("READY first");
        };
        assert_eq!(ready.user.id, 42);
        (ws, identify)
    }

    async fn expect_resume(fake: &Fake, seq: u64) -> ServerWs {
        let mut ws = fake.accept().await;
        send(&mut ws, hello(NO_BEATS)).await;
        let resume = receive(&mut ws, 6).await;
        assert_eq!(
            resume["d"],
            json!({"token": TOKEN, "session_id": "session-1", "seq": seq})
        );
        assert!(
            fake.urls().last().unwrap().starts_with(RESUME_URL),
            "{:?}",
            fake.urls()
        );
        send(
            &mut ws,
            json!({"op": 0, "s": seq + 1, "t": "RESUMED", "d": {}}),
        )
        .await;
        ws
    }

    #[tokio::test]
    async fn identifies_heartbeats_with_the_last_sequence_and_hands_on_events() {
        let mut fake = start().await;
        let (mut ws, identify) = identified(&mut fake, 100).await;
        assert_eq!(
            identify["d"]["token"], TOKEN,
            "the token goes in the Identify"
        );
        assert_eq!(identify["d"]["intents"], 513);
        assert_eq!(identify["d"]["properties"]["browser"], "agent-bots");
        assert!(identify["d"].get("compress").is_none());
        assert_eq!(
            fake.urls(),
            vec!["wss://gateway.discord.gg/?v=10&encoding=json"]
        );
        send(&mut ws, message_create(2, "fix the build")).await;
        let Event::Message(message) = fake.event().await else {
            panic!("a message");
        };
        assert_eq!(
            (message.id, message.content.as_str()),
            (500, "fix the build")
        );
        // An unreadable message is skipped; its sequence still counts.
        send(
            &mut ws,
            json!({"op": 0, "s": 3, "t": "MESSAGE_CREATE", "d": {"id": "x"}}),
        )
        .await;
        // Heartbeats carry the last sequence and continue while ACKed (the
        // first may have gone before the events above were read).
        let mut last = Value::Null;
        for _ in 0..3 {
            last = receive(&mut ws, 1).await["d"].clone();
            send(&mut ws, json!({"op": 11})).await;
        }
        assert_eq!(last, 3);
        // Discord asks for a heartbeat: one is sent at once.
        let asked = Instant::now();
        send(&mut ws, json!({"op": 1, "d": null})).await;
        receive(&mut ws, 1).await;
        assert!(asked.elapsed() < Duration::from_millis(90));
        assert_eq!(fake.urls().len(), 1, "no reconnect while ACKed");
    }

    #[tokio::test]
    async fn a_missed_ack_closes_the_zombie_and_resumes() {
        let mut fake = start().await;
        let (mut ws, _) = identified(&mut fake, 50).await;
        send(&mut ws, message_create(2, "hi")).await;
        fake.event().await;
        // The first heartbeat gets no ACK: at the next beat the bot closes
        // with a code that keeps the session, and resumes elsewhere.
        receive(&mut ws, 1).await;
        assert_eq!(closed_with(&mut ws).await, Some(CLOSE_TO_RESUME));
        let mut ws = expect_resume(&fake, 2).await;
        send(&mut ws, message_create(4, "after resume")).await;
        let Event::Message(message) = fake.event().await else {
            panic!("a message");
        };
        assert_eq!(message.content, "after resume");
        assert_eq!(
            fake.gateway_bot_calls(),
            1,
            "a resume needs no new gateway URL"
        );
    }

    #[tokio::test]
    async fn reconnect_op_7_resumes_at_once() {
        let mut fake = start().await;
        let (mut ws, _) = identified(&mut fake, NO_BEATS).await;
        send(&mut ws, json!({"op": 7, "d": null})).await;
        assert_eq!(closed_with(&mut ws).await, Some(CLOSE_TO_RESUME));
        expect_resume(&fake, 1).await;
    }

    #[tokio::test]
    async fn reconnect_op_7_before_hello_resumes_at_once() {
        let mut fake = start().await;
        let (mut ws, _) = identified(&mut fake, NO_BEATS).await;
        send(&mut ws, json!({"op": 7, "d": null})).await;
        // The next connection gets op 7 before any Hello, and stays open.
        let mut early = fake.accept().await;
        let asked = Instant::now();
        send(&mut early, json!({"op": 7, "d": null})).await;
        expect_resume(&fake, 1).await;
        assert!(
            asked.elapsed() < timing().hello_timeout / 2,
            "reconnected only after {:?}",
            asked.elapsed()
        );
    }

    #[tokio::test]
    async fn a_resumable_invalid_session_resumes() {
        let mut fake = start().await;
        let (mut ws, _) = identified(&mut fake, NO_BEATS).await;
        send(&mut ws, json!({"op": 9, "d": true})).await;
        expect_resume(&fake, 1).await;
    }

    #[tokio::test]
    async fn a_resumable_invalid_session_in_answer_to_resume_keeps_the_session() {
        let mut fake = start().await;
        let (mut ws, _) = identified(&mut fake, NO_BEATS).await;
        send(&mut ws, json!({"op": 7})).await;
        let mut resuming = fake.accept().await;
        send(&mut resuming, hello(NO_BEATS)).await;
        receive(&mut resuming, 6).await;
        // Refused for now, but resumable: the next connection resumes the
        // same session, so missed events are still replayed.
        send(&mut resuming, json!({"op": 9, "d": true})).await;
        expect_resume(&fake, 1).await;
        assert_eq!(fake.gateway_bot_calls(), 1, "no new session was started");
    }

    #[tokio::test]
    async fn an_invalid_session_that_cannot_resume_identifies_again() {
        let mut fake = start().await;
        let (mut ws, _) = identified(&mut fake, NO_BEATS).await;
        send(&mut ws, json!({"op": 9, "d": false})).await;
        let (_, identify) = identified(&mut fake, NO_BEATS).await;
        assert_eq!(identify["op"], 2);
        assert_eq!(
            fake.gateway_bot_calls(),
            2,
            "each Identify asks for the gateway first"
        );
        assert_eq!(
            fake.urls()[1],
            "wss://gateway.discord.gg/?v=10&encoding=json"
        );
    }

    #[tokio::test]
    async fn a_resume_dropped_before_resumed_is_tried_again() {
        let mut fake = start().await;
        let (mut ws, _) = identified(&mut fake, NO_BEATS).await;
        send(&mut ws, json!({"op": 7})).await;
        let mut ws = fake.accept().await;
        send(&mut ws, hello(NO_BEATS)).await;
        receive(&mut ws, 6).await;
        // Lost without a close code: Discord's rules say resume.
        drop(ws);
        expect_resume(&fake, 1).await;
        assert_eq!(fake.gateway_bot_calls(), 1);
    }

    #[tokio::test]
    async fn a_non_fatal_close_resumes_and_a_session_close_identifies() {
        let mut fake = start().await;
        let (mut ws, _) = identified(&mut fake, NO_BEATS).await;
        ws.close(Some(CloseFrame {
            code: CloseCode::from(4000),
            reason: "".into(),
        }))
        .await
        .unwrap();
        let mut ws = expect_resume(&fake, 1).await;
        ws.close(Some(CloseFrame {
            code: CloseCode::from(4009),
            reason: "".into(),
        }))
        .await
        .unwrap();
        let (_, identify) = identified(&mut fake, NO_BEATS).await;
        assert_eq!(identify["op"], 2);
    }

    async fn ended_by_close(code: u16) -> Result<(), Fatal> {
        let mut fake = start().await;
        let mut ws = fake.accept().await;
        send(&mut ws, hello(1000)).await;
        receive(&mut ws, 2).await;
        ws.close(Some(CloseFrame {
            code: CloseCode::from(code),
            reason: "".into(),
        }))
        .await
        .unwrap();
        let run = &mut fake.run;
        tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("the run ends")
            .unwrap()
    }

    #[tokio::test]
    async fn fatal_close_codes_end_the_run_with_their_error() {
        assert_eq!(ended_by_close(4014).await, Err(Fatal::DisallowedIntents));
        assert_eq!(ended_by_close(4004).await, Err(Fatal::InvalidToken));
        for code in 4010..=4013 {
            assert_eq!(ended_by_close(code).await, Err(Fatal::Refused(code)));
        }
        assert!(Fatal::InvalidToken.to_string().contains("DISCORD_TOKEN"));
        assert!(!Fatal::Refused(4012).to_string().contains(TOKEN));
    }

    #[tokio::test]
    async fn a_refused_token_at_get_gateway_bot_ends_the_run() {
        let mut fake = start_with(
            FakeBoard::start(|_, _| {
                Reply::Json(401, json!({"message": "401: Unauthorized", "code": 0}))
            })
            .await,
        )
        .await;
        let run = &mut fake.run;
        let result = tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("the run ends")
            .unwrap();
        assert_eq!(result, Err(Fatal::InvalidToken));
        assert!(
            fake.urls().is_empty(),
            "no gateway connection without a valid token"
        );
    }

    #[tokio::test]
    async fn repeated_failures_back_off_and_a_bad_gateway_url_is_never_used() {
        // Discord names a URL the bot refuses: it connects to the default.
        let fake = start_with(
            FakeBoard::start(|_, _| {
                Reply::Json(
                    200,
                    json!({"url": "wss://evil.example", "session_start_limit": {"remaining": 5, "reset_after": 0}}),
                )
            })
            .await,
        )
        .await;
        let started = Instant::now();
        for _ in 0..4 {
            // Hang up before Hello: each attempt fails.
            drop(fake.accept().await);
        }
        // 10 + 20 + 40 ms at least, capped at 50 ms with jitter.
        assert!(
            started.elapsed() >= Duration::from_millis(60),
            "{:?}",
            started.elapsed()
        );
        assert!(
            fake.urls()
                .iter()
                .all(|url| url == "wss://gateway.discord.gg/?v=10&encoding=json"),
            "{:?}",
            fake.urls()
        );
    }

    #[test]
    fn only_wss_urls_on_discord_hosts_are_accepted() {
        for good in [
            "wss://gateway.discord.gg",
            "wss://gateway-us-east1-b.discord.gg/",
            "wss://gateway.discord.gg:443/?v=9&compress=zlib-stream",
        ] {
            let url = check_gateway_url(good).unwrap();
            assert_eq!(url.query(), Some(QUERY), "{good}");
        }
        for bad in [
            "ws://gateway.discord.gg",
            "https://gateway.discord.gg",
            "wss://discord.gg.example.com",
            "wss://notdiscord.gg",
            "wss://user:pass@gateway.discord.gg",
            "wss://gateway.discord.gg:8443",
            "wss://127.0.0.1",
            "not a url",
        ] {
            let err = check_gateway_url(bad).unwrap_err().to_string();
            assert!(!err.contains(bad), "{err}");
        }
    }

    #[test]
    fn close_codes_split_into_fatal_new_session_and_resume() {
        let mut state = State {
            session: Some(Session {
                id: "s".into(),
                resume_url: check_gateway_url(RESUME_URL).unwrap(),
            }),
            seq: Some(5),
        };
        for code in [1000, 1001, 1006, 4000, 4001, 4002, 4005, 4008] {
            assert!(matches!(
                after_close(Some(code), &mut state),
                End::Reconnect { now: false, .. }
            ));
            assert!(state.session.is_some(), "{code} keeps the session");
        }
        assert!(matches!(
            after_close(None, &mut state),
            End::Reconnect { .. }
        ));
        for code in [4003, 4007, 4009] {
            state.session = Some(Session {
                id: "s".into(),
                resume_url: check_gateway_url(RESUME_URL).unwrap(),
            });
            assert!(matches!(
                after_close(Some(code), &mut state),
                End::NewSession(_)
            ));
            assert!(state.session.is_none() && state.seq.is_none());
        }
        for code in [4004, 4010, 4011, 4012, 4013, 4014] {
            assert!(matches!(after_close(Some(code), &mut state), End::Fatal(_)));
        }
    }
}
