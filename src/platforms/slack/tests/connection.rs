use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use tokio::net::TcpListener;
use tokio::sync::Notify;

use super::*;
use crate::core::config::ConversationMode;
use crate::executors::{Executor, Job, ProgressSender, RunOutput};
use crate::platforms::slack::api::tests::*;
use crate::platforms::slack::handler::tests::*;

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
fn backoff_doubles_with_jitter_and_is_capped() {
    let (base, max) = (Duration::from_secs(1), Duration::from_secs(60));
    assert_eq!(backoff(1, base, max, 0.0), Duration::from_secs(1));
    assert_eq!(backoff(3, base, max, 0.0), Duration::from_secs(4));
    assert_eq!(backoff(3, base, max, 1.0), Duration::from_secs(6));
    for attempt in [7, 20, u32::MAX] {
        assert_eq!(backoff(attempt, base, max, 1.0), max);
    }
}

/// Stands in for the TLS connector: whatever checked Slack URL it gets,
/// it connects to the test's server on 127.0.0.1.
pub(in crate::platforms::slack) struct LocalConnector {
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

pub(in crate::platforms::slack) async fn accept(listener: &TcpListener) -> ServerWs {
    let (stream, _) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .expect("the bot connects")
        .unwrap();
    tokio_tungstenite::accept_async(stream).await.unwrap()
}

pub(in crate::platforms::slack) async fn send(ws: &mut ServerWs, value: Value) {
    ws.send(WsMessage::Text(value.to_string())).await.unwrap();
}

pub(in crate::platforms::slack) async fn next_text(ws: &mut ServerWs) -> String {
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

pub(in crate::platforms::slack) async fn eventually(what: &str, check: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !check() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

pub(in crate::platforms::slack) async fn start(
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
    async fn handle(&self, _mention: crate::core::conversation::TurnItem<SlackIntake>) {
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
