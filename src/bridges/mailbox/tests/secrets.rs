//! Startup, the token, and what reaches the log.

use std::sync::Arc;

use super::*;
use crate::bridges::mailbox::{ChatMessage, NO_CHAT, start, token_from_env};

const TOKEN: &str = "probe-token-SECRET";
const WRONG: &str = "probe-wrong-SECRET";
const TEXT: &str = "probe-text-SECRET";

fn with_token_env(fake: &FakeMailbox) -> MailboxConfig {
    MailboxConfig {
        token_env: Some("MAILBOX_TOKEN".into()),
        ..config(fake, &["owner"])
    }
}

#[tokio::test]
async fn without_a_chat_platform_the_mailbox_is_refused_before_the_token_is_read() {
    let fake = FakeMailbox::start(None).await;
    let asked = Mutex::new(Vec::<String>::new());
    let err = start(
        &with_token_env(&fake),
        None,
        Arc::new(Store::open_in_memory().unwrap()),
        |var| {
            asked.lock().unwrap().push(var.into());
            Some(TOKEN.into())
        },
    )
    .err()
    .unwrap();
    assert_eq!(err.to_string(), NO_CHAT);
    assert!(NO_CHAT.contains("no chat platform supports the assistant mailbox yet"));
    assert!(asked.lock().unwrap().is_empty());
    assert!(fake.seen().is_empty());
}

#[tokio::test]
async fn with_a_chat_platform_the_mailbox_starts_with_the_token() {
    let fake = FakeMailbox::start(Some(TOKEN)).await;
    let chat: Arc<dyn MailboxChat> = Arc::new(Chat::default());
    let store = Arc::new(Store::open_in_memory().unwrap());
    let (inbox, _outbox) = start(&with_token_env(&fake), Some(chat), store, |var| {
        (var == "MAILBOX_TOKEN").then(|| TOKEN.to_string())
    })
    .unwrap();
    let message = ChatMessage {
        id: "m1",
        text: "Hi",
        images: &[],
    };
    inbox.post("owner", &message).await.unwrap();
    assert_eq!(
        fake.seen()[0].header("authorization"),
        Some(&*format!("Bearer {TOKEN}"))
    );
}

#[test]
fn a_token_variable_that_is_unset_empty_or_not_a_header_is_refused_without_its_value() {
    let config = MailboxConfig {
        url: "http://127.0.0.1:8700".into(),
        token_env: Some("MAILBOX_TOKEN".into()),
        conversations: vec!["owner".into()],
    };
    for value in [
        None,
        Some(""),
        Some("probe token SECRET"),
        Some("probe\nSECRET"),
    ] {
        let err = token_from_env(&config, |_| value.map(str::to_string)).unwrap_err();
        let err = format!("{err:#}");
        assert!(err.contains("MAILBOX_TOKEN"), "{err}");
        assert!(!err.contains("SECRET"), "{err}");
    }
    let none = MailboxConfig {
        token_env: None,
        ..config.clone()
    };
    assert_eq!(token_from_env(&none, |_| Some(TOKEN.into())).unwrap(), None);
    assert_eq!(
        token_from_env(&config, |_| Some(TOKEN.into())).unwrap(),
        Some(TOKEN.to_string())
    );
}

/// Runs in a child process (see below) whose stderr the parent reads: every
/// path that logs, with a token and a message text that must not appear.
/// The child also has proxy variables pointing at a closed port, which the
/// bridge must not use.
#[tokio::test]
#[ignore = "run by neither_the_token_nor_message_text_reaches_the_log"]
async fn probe_mailbox_logs() {
    let fake = FakeMailbox::start(Some(TOKEN)).await;
    let bridge = mailbox(&fake, &["owner"], Some(TOKEN));
    let inbox = bridge.inbox();
    let message = |id: &'static str| ChatMessage {
        id,
        text: TEXT,
        images: &[],
    };
    // Retried after 503 and 500, then stored.
    fake.fail_posts(&[503, 500]);
    inbox.post("owner", &message("m1")).await.unwrap();
    // A key used for another message.
    let other = ChatMessage {
        id: "m1",
        text: "something else",
        images: &[],
    };
    let refused = inbox.post("owner", &other).await.unwrap_err().to_string();
    // A wrong token.
    let wrong = mailbox(&fake, &["owner"], Some(WRONG));
    let unauthorized = wrong
        .inbox()
        .post("owner", &message("m2"))
        .await
        .unwrap_err();
    // The outbox: a failed poll, a chat that fails, a failed ack, a skipped
    // kind, an item of another conversation.
    fake.push_item("owner", "unknown_kind", 1, TEXT);
    fake.push_item("someone-else", "reply", 1, TEXT);
    let chat = Arc::new(Chat::default());
    chat.fail_once(&format!("echo: {TEXT}"));
    let mut outbox = bridge.outbox(chat.clone(), Arc::new(Store::open_in_memory().unwrap()));
    fake.fail_polls(&[500]);
    assert!(!outbox.round().await);
    assert!(!outbox.round().await);
    fake.fail_acks(&[500]);
    assert!(!outbox.round().await);
    // Only acknowledged now: nothing reached the chat.
    assert!(!outbox.round().await);
    assert!(fake.outbox().iter().all(|item| item.acked));
    // The wrong token on every route.
    let mut wrong_outbox = wrong.outbox(chat, Arc::new(Store::open_in_memory().unwrap()));
    assert!(!wrong_outbox.round().await);
    // A mailbox that is not there.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let gone = MailboxConfig {
        url: format!("http://{}", listener.local_addr().unwrap()),
        ..config(&fake, &["owner"])
    };
    drop(listener);
    let mut gone = Mailbox::new(&gone, Some(TOKEN.into()), fast())
        .unwrap()
        .outbox(
            Arc::new(Chat::default()),
            Arc::new(Store::open_in_memory().unwrap()),
        );
    assert!(!gone.round().await);
    for err in [
        refused,
        unauthorized.to_string(),
        format!("{unauthorized:?}"),
    ] {
        eprintln!("error value: {err}");
    }
}

#[test]
fn neither_the_token_nor_message_text_reaches_the_log() {
    let probe = crate::test_support::probe::run(
        "bridges::mailbox::tests::secrets::probe_mailbox_logs",
        &[
            ("HTTP_PROXY", "http://127.0.0.1:9"),
            ("http_proxy", "http://127.0.0.1:9"),
            ("ALL_PROXY", "http://127.0.0.1:9"),
            ("all_proxy", "http://127.0.0.1:9"),
        ],
    );
    assert!(probe.passed, "{}\n{}", probe.stdout, probe.stderr);
    let log = format!("{}\n{}", probe.stdout, probe.stderr);
    for expected in [
        "mailbox: posting message m1 for owner failed (status 503)",
        "mailbox: message m1 for owner not posted: the mailbox refused it (409)",
        "(401): the token is missing or wrong",
        "mailbox: polling the outbox failed: status 500",
        "mailbox: polling the outbox failed: status 401",
        "mailbox: polling the outbox failed: GET /v1/outbox: could not connect",
        "mailbox: the chat did not take outbox item",
        "mailbox: acknowledging owner through",
        "its kind is one this bridge does not know",
        "the bridge does not carry its conversation",
    ] {
        assert!(log.contains(expected), "missing {expected:?} in\n{log}");
    }
    assert!(!log.contains("SECRET"), "{log}");
}
