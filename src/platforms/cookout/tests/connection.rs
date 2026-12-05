use serde_json::Value;

use super::*;
use crate::platforms::cookout::api::NewMessage;
use crate::platforms::cookout::api::tests::*;
use crate::test_support::fake_board::{FakeBoard, KEY, Reply, assert_shape, refused};

// --- SSE parser ------------------------------------------------------

fn ev(event: &str, data: &str, id: Option<&str>) -> SseEvent {
    SseEvent {
        event: event.into(),
        data: data.into(),
        id: id.map(Into::into),
    }
}

#[test]
fn sse_comment_lines_are_skipped() {
    let mut p = SseParser::new();
    let out = p.push(b": open\n\n: heartbeat\n\nevent: connected\ndata: {}\n\n");
    assert_eq!(out, vec![ev("connected", "{}", None)]);
}

#[test]
fn sse_multi_line_data_is_joined_with_newlines() {
    let mut p = SseParser::new();
    let out = p.push(b"data: one\ndata:two\ndata: \ndata: four\n\n");
    assert_eq!(out, vec![ev("message", "one\ntwo\n\nfour", None)]);
}

#[test]
fn sse_crlf_and_cr_line_ends() {
    let mut p = SseParser::new();
    let out = p.push(b"event: a\r\ndata: 1\r\n\r\nevent: b\rdata: 2\r\r");
    assert_eq!(out, vec![ev("a", "1", None), ev("b", "2", None)]);
}

#[test]
fn sse_id_is_remembered_across_events_and_reset() {
    let mut p = SseParser::new();
    let out = p.push(b"event: inbox-item\nid: 41\ndata: {}\n\nevent: nudge\ndata: {}\n\n");
    assert_eq!(out[0].id.as_deref(), Some("41"));
    assert_eq!(out[1].id, None);
    assert_eq!(p.last_event_id(), Some("41"));
    p.push(b"data: half");
    p.reset();
    assert_eq!(p.last_event_id(), Some("41"));
    assert_eq!(p.push(b"\n\n"), vec![]);
}

#[test]
fn sse_frame_without_data_is_not_dispatched() {
    let mut p = SseParser::new();
    assert_eq!(p.push(b"event: x\n\n"), vec![]);
    assert_eq!(p.push(b"data: y\n\n"), vec![ev("message", "y", None)]);
}

#[test]
fn sse_events_split_at_every_position() {
    let stream: &[u8] = b": open\r\n\r\nevent: connected\r\ndata: {\"connectionId\":7}\r\n\r\n: heartbeat\n\nevent: inbox-item\nid: 5\ndata: {\"a\":1,\ndata: \"b\":2}\n\nevent: x\rdata: y\r\r";
    let mut whole = SseParser::new();
    let expected = whole.push(stream);
    assert_eq!(expected.len(), 3);
    for split in 0..=stream.len() {
        let mut p = SseParser::new();
        let mut got = p.push(&stream[..split]);
        got.extend(p.push(&stream[split..]));
        assert_eq!(got, expected, "split at {split}");
        assert_eq!(p.last_event_id(), Some("5"));
    }
    // And byte by byte.
    let mut p = SseParser::new();
    let got: Vec<_> = stream.iter().flat_map(|b| p.push(&[*b])).collect();
    assert_eq!(got, expected);
}

// --- event stream ------------------------------------------------------

fn fast() -> StreamConfig {
    StreamConfig {
        heartbeat_timeout: Duration::from_secs(5),
        backoff_start: Duration::from_millis(10),
        backoff_max: Duration::from_millis(40),
        ..StreamConfig::default()
    }
}

fn connected(id: u64) -> String {
    format!(
        "event: connected\ndata: {{\"type\":\"connected\",\"latestMessageId\":null,\"connectionId\":{id}}}\n\n"
    )
}

fn inbox_item(id: u64, reasons: &[&str]) -> String {
    let data = serde_json::json!({ "type": "inbox-item", "item": item_json(id, reasons) });
    format!("event: inbox-item\nid: {id}\ndata: {data}\n\n")
}

async fn next(stream: &mut EventStream) -> StreamEvent {
    tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .expect("stream stalled")
        .expect("stream ended")
}

#[tokio::test]
async fn the_stream_reconnects_with_last_event_id_and_asks_for_an_inbox_read() {
    let board = FakeBoard::start(|seen, index| {
        if seen.method == "DELETE" {
            return Reply::Json(200, serde_json::json!({ "closed": true }));
        }
        match index {
            // First connection: an item with id 5, an unknown event, then
            // the board goes away.
            0 => Reply::Sse {
                chunks: vec![
                    ": open\n\n".into(),
                    connected(1),
                    "event: brand-new\ndata: {\"type\":\"brand-new\"}\n\n".into(),
                    inbox_item(5, &["mention"]),
                ],
                hold: false,
            },
            // Then a refusal before the stream opens: retried.
            1 => refused(503, "storage_unavailable", Value::Null),
            _ => Reply::Sse {
                chunks: vec![
                    ": open\n\n".into(),
                    connected(2),
                    inbox_item(6, &["followed-thread"]),
                ],
                hold: true,
            },
        }
    })
    .await;
    let mut stream = board.client().events_with(fast());

    assert!(matches!(
        next(&mut stream).await,
        StreamEvent::Connected { reconnected: false }
    ));
    let StreamEvent::InboxItem(item) = next(&mut stream).await else {
        panic!("expected an item");
    };
    assert_eq!(item.message.id, 5);
    assert!(item.is_mention());
    assert_eq!(stream.connection_id(), Some(1));
    assert!(matches!(
        next(&mut stream).await,
        StreamEvent::Connected { reconnected: true }
    ));
    assert_eq!(stream.connection_id(), Some(2));
    let StreamEvent::InboxItem(item) = next(&mut stream).await else {
        panic!("expected an item");
    };
    assert_eq!(item.message.id, 6);
    assert!(!item.is_mention());
    assert_eq!(stream.last_event_id(), Some("6"));
    stream.close().await.unwrap();

    let seen = board.seen();
    assert_shape(&seen[0], "GET", "/v1/events", None);
    assert_eq!(seen[0].header("last-event-id"), None);
    assert_eq!(seen[1].header("last-event-id"), Some("5"));
    assert_eq!(seen[2].header("last-event-id"), Some("5"));
    assert_shape(&seen[3], "DELETE", "/v1/events/2", None);
    assert_eq!(seen.len(), 4);
}

#[tokio::test]
async fn a_silent_stream_counts_as_dropped_after_the_heartbeat_timeout() {
    let board = FakeBoard::start(|_, index| Reply::Sse {
        chunks: vec![": open\n\n".into(), connected(index as u64 + 1)],
        hold: true,
    })
    .await;
    let mut stream = board.client().events_with(StreamConfig {
        heartbeat_timeout: Duration::from_millis(300),
        ..fast()
    });
    assert!(matches!(
        next(&mut stream).await,
        StreamEvent::Connected { reconnected: false }
    ));
    let started = tokio::time::Instant::now();
    assert!(matches!(
        next(&mut stream).await,
        StreamEvent::Connected { reconnected: true }
    ));
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert_eq!(stream.connection_id(), Some(2));
    assert_eq!(board.seen().len(), 2);
}

#[tokio::test]
async fn watch_replaced_stops_the_stream_without_a_reconnect() {
    let board = FakeBoard::start(|_, _| Reply::Sse {
        chunks: vec![
            ": open\n\n".into(),
            connected(1),
            "event: refusal\ndata: {\"error\":{\"code\":\"watch_replaced\",\"message\":\"newer\"}}\n\n".into(),
        ],
        hold: false,
    })
    .await;
    let mut stream = board.client().events_with(fast());
    assert!(matches!(
        next(&mut stream).await,
        StreamEvent::Connected { .. }
    ));
    assert!(matches!(
        next(&mut stream).await,
        StreamEvent::Stopped(StopReason::WatchReplaced)
    ));
    assert!(stream.next().await.is_none());
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(board.seen().len(), 1);
}

#[tokio::test]
async fn a_revoked_key_stops_the_stream_before_it_opens() {
    let board = FakeBoard::start(|_, _| refused(401, "token_revoked", Value::Null)).await;
    let mut stream = board.client().events_with(fast());
    assert!(matches!(
        next(&mut stream).await,
        StreamEvent::Stopped(StopReason::Credential(code)) if code == "token_revoked"
    ));
    assert!(stream.next().await.is_none());
    assert_eq!(board.seen().len(), 1);
}

fn short_timeout() -> StreamConfig {
    StreamConfig {
        heartbeat_timeout: Duration::from_millis(300),
        ..fast()
    }
}

#[tokio::test]
async fn a_401_whose_body_never_arrives_still_stops_the_stream() {
    let board = FakeBoard::start(|_, _| Reply::StalledBody(401)).await;
    let mut stream = board.client().events_with(short_timeout());
    assert!(matches!(
        next(&mut stream).await,
        StreamEvent::Stopped(StopReason::Credential(_))
    ));
    assert!(stream.next().await.is_none());
    assert_eq!(board.seen().len(), 1);
}

#[tokio::test]
async fn a_503_whose_body_never_arrives_is_retried() {
    let board = FakeBoard::start(|_, index| match index {
        0 => Reply::StalledBody(503),
        _ => Reply::Sse {
            chunks: vec![": open\n\n".into(), connected(2)],
            hold: true,
        },
    })
    .await;
    let mut stream = board.client().events_with(short_timeout());
    assert!(matches!(
        next(&mut stream).await,
        StreamEvent::Connected { reconnected: false }
    ));
    assert_eq!(stream.connection_id(), Some(2));
    assert_eq!(board.seen().len(), 2);
}

#[tokio::test]
async fn backoff_doubles_up_to_the_cap() {
    let board = FakeBoard::start(|_, _| refused(500, "internal_error", Value::Null)).await;
    let mut stream = board.client().events_with(StreamConfig {
        heartbeat_timeout: Duration::from_secs(5),
        backoff_start: Duration::from_millis(20),
        backoff_max: Duration::from_millis(80),
        ..StreamConfig::default()
    });
    // 1 attempt + waits of 20, 40, 80, 80 ms before the next four.
    let _ = tokio::time::timeout(Duration::from_millis(500), stream.next()).await;
    assert_eq!(stream.backoff, Duration::from_millis(80));
    let attempts = board.seen().len();
    assert!((5..=9).contains(&attempts), "{attempts} attempts");
}

#[test]
fn the_parser_counts_a_frames_data_lines_toward_its_buffer() {
    let mut p = SseParser::new();
    for _ in 0..1000 {
        assert_eq!(p.push(b"data: 0123456789\n"), vec![]);
    }
    assert!(p.buffered() >= 10_000, "{}", p.buffered());
    p.push(b"\n");
    assert_eq!(p.buffered(), 0);
}

#[tokio::test]
async fn an_event_over_the_cap_drops_the_connection_and_reconnects() {
    let long = "data: 0123456789\n".repeat(200);
    let board = FakeBoard::start(move |_, index| match index {
        0 => Reply::Sse {
            chunks: vec![": open\n\n".into(), connected(1), long.clone()],
            hold: true,
        },
        _ => Reply::Sse {
            chunks: vec![": open\n\n".into(), connected(2)],
            hold: true,
        },
    })
    .await;
    let mut stream = board.client().events_with(StreamConfig {
        max_event_bytes: 1000,
        ..fast()
    });
    assert!(matches!(
        next(&mut stream).await,
        StreamEvent::Connected { reconnected: false }
    ));
    assert!(matches!(
        next(&mut stream).await,
        StreamEvent::Connected { reconnected: true }
    ));
    assert_eq!(stream.connection_id(), Some(2));
    assert_eq!(board.seen().len(), 2);
}

#[test]
fn a_complete_frame_over_the_cap_is_not_dispatched() {
    let mut p = SseParser::new();
    let frame = format!("event: inbox-item\nid: 7\ndata: {}\n\n", "x".repeat(1600));
    let (events, over) = p.push_capped(frame.as_bytes(), 1000);
    assert!(over);
    assert_eq!(events, vec![]);
    assert_eq!(
        p.last_event_id(),
        None,
        "the dropped frame's id is not kept"
    );
    // A small frame before it in the same chunk still comes through.
    p.reset();
    let chunk = format!("data: ok\n\n{frame}");
    let (events, over) = p.push_capped(chunk.as_bytes(), 1000);
    assert!(over);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].data, "ok");
}

#[tokio::test]
async fn a_complete_frame_over_the_cap_in_one_chunk_drops_the_connection() {
    let frame = format!("event: inbox-item\nid: 7\ndata: {}\n\n", "x".repeat(1600));
    let board = FakeBoard::start(move |_, index| match index {
        0 => Reply::Sse {
            chunks: vec![format!(": open\n\n{}{frame}", connected(1))],
            hold: true,
        },
        _ => Reply::Sse {
            chunks: vec![": open\n\n".into(), connected(2)],
            hold: true,
        },
    })
    .await;
    let mut stream = board.client().events_with(StreamConfig {
        max_event_bytes: 1000,
        ..fast()
    });
    assert!(matches!(
        next(&mut stream).await,
        StreamEvent::Connected { reconnected: false }
    ));
    assert!(matches!(
        next(&mut stream).await,
        StreamEvent::Connected { reconnected: true }
    ));
    assert_eq!(board.seen().len(), 2);
}

#[tokio::test]
async fn as_runner_opens_the_stream_with_the_query() {
    let board = FakeBoard::start(|_, _| Reply::Sse {
        chunks: vec![": open\n\n".into(), connected(1)],
        hold: true,
    })
    .await;
    let mut stream = board.client().events_with(StreamConfig {
        as_runner: true,
        ..fast()
    });
    next(&mut stream).await;
    assert_eq!(board.seen()[0].path, "/v1/events?as=runner");
}

#[tokio::test]
async fn an_echoed_key_is_replaced_in_refusals_and_bad_answers() {
    let board = FakeBoard::start(|seen, _| match seen.path.as_str() {
        "/v1/whoami" => refused(
            403,
            &format!("code_{KEY}"),
            serde_json::json!({ "echo": KEY }),
        ),
        "/v1/inbox" => Reply::Json(200, serde_json::json!({ "items": KEY })),
        _ => Reply::Json(
            401,
            serde_json::json!({ "error": { "code": "token_unknown", "message": format!("Bearer {KEY} is unknown") } }),
        ),
    })
    .await;
    let client = board.client();
    for err in [
        client.whoami().await.unwrap_err(),
        client.inbox().await.unwrap_err(),
        client.ack(1).await.unwrap_err(),
        client
            .post(&NewMessage {
                channel: "general".into(),
                text: "x".into(),
                ..Default::default()
            })
            .await
            .unwrap_err(),
    ] {
        let text = format!("{err} {err:?}");
        assert!(!text.contains(KEY), "{text}");
    }
    let err = client.inbox().await.unwrap_err();
    assert!(
        err.to_string()
            .contains("GET /v1/inbox: the answer does not have the expected shape"),
        "{err}"
    );
    let err = client.ack(1).await.unwrap_err();
    assert!(err.to_string().contains("[agent key]"), "{err}");
}
