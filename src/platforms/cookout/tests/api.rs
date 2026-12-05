use super::*;
use crate::platforms::cookout::connection::StreamEvent;
use crate::test_support::fake_board::{FakeBoard, KEY, Reply, assert_shape, refused};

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

pub(in crate::platforms::cookout) fn item_json(id: u64, reasons: &[&str]) -> Value {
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

// --- a real board --------------------------------------------------------

/// Talks to a real cookout: `COOKOUT_URL`, `COOKOUT_AGENT_KEY`, and
/// optionally `COOKOUT_TEST_CHANNEL` (default `agent-bots-test`, created
/// if missing). With `COOKOUT_OTHER_AGENT_KEY` (another agent's key) it
/// also checks a mention on the stream and `thread_moved`. Run with `cargo test cookout::api::tests::real_board -- --ignored`.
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
