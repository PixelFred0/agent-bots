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
