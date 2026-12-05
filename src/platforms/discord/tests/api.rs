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
