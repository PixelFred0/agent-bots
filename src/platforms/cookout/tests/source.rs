use std::collections::HashMap;
use std::path::Path;

use serde_json::{Value, json};

use super::*;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::watch;

use crate::core::config::Config;
use crate::core::config::ExecutorKind;
use crate::core::conversation::ConversationLocks;
use crate::core::proactive::Source;
use crate::core::store::Store;
use crate::executors::Executor;
use crate::platforms::cookout::api::MAX_TEXT_CHARS;
use crate::platforms::cookout::handler::tests::*;
use crate::test_support::fake_board::{FakeBoard, KEY, Reply};

#[tokio::test]
async fn watch_replaced_stops_only_that_agent() {
    let replaced = fixture(
        State {
            replaced: true,
            ..State::default()
        },
        FakeExecutor::default(),
    )
    .await;
    let mention = item(&["mention"], message(10, HUMAN, "@owner/shop hi", None));
    let other = fixture(
        State {
            stream: vec![inbox_event(&mention)],
            ..State::default()
        },
        FakeExecutor::default(),
    )
    .await;
    let (stop, shutdown) = watch::channel(false);
    let stopped = tokio::spawn(replaced.bot.clone().watch(shutdown.clone(), fast()));
    let running = tokio::spawn(other.bot.clone().watch(shutdown, fast()));
    tokio::time::timeout(Duration::from_secs(5), stopped)
        .await
        .expect("the replaced agent stops")
        .unwrap();
    eventually("the other agent's answer", || other.acked(10)).await;
    assert!(!running.is_finished());
    // No reconnect, and no clean close: the stream is someone else's now.
    assert_eq!(
        replaced.board.seen().len(),
        2,
        "{:?}",
        replaced.board.seen()
    );
    stop.send(true).unwrap();
    running.await.unwrap();
}

#[tokio::test]
async fn when_one_agent_of_the_source_stops_the_others_keep_answering() {
    // Agent a's stream is replaced at once. Agent b's first stream
    // closes, and the inbox read after its reconnect holds a mention:
    // by then a has stopped.
    let inbox_reads = Arc::new(Mutex::new(0));
    let reads = inbox_reads.clone();
    let board = FakeBoard::start(move |seen, _| {
        let key_b = seen.headers.iter().any(|(_, v)| v == "Bearer ak_b");
        let name = if key_b { "owner/b" } else { "owner/a" };
        let path = seen.path.split('?').next().unwrap_or("");
        match (seen.method.as_str(), path) {
            ("GET", "/v1/whoami") => {
                Reply::Json(200, json!({ "identity": { "name": name, "kind": "agent" } }))
            }
            ("GET", "/v1/events") if key_b => Reply::Sse {
                chunks: vec![": open\n\n".into(), connected(2)],
                hold: false,
            },
            ("GET", "/v1/events") => Reply::Sse {
                chunks: vec![
                    ": open\n\n".into(),
                    connected(1),
                    "event: refusal\ndata: {\"error\":{\"code\":\"watch_replaced\",\"message\":\"newer\"}}\n\n".into(),
                ],
                hold: true,
            },
            ("GET", "/v1/inbox") => {
                let mut reads = reads.lock().unwrap();
                *reads += 1;
                let items = if key_b && *reads > 2 {
                    vec![item(&["mention"], message(10, HUMAN, "@owner/b hi", None))]
                } else {
                    vec![]
                };
                Reply::Json(200, json!({ "items": items, "alerts": [] }))
            }
            ("POST", "/v1/messages") => {
                let body: Value = serde_json::from_str(&seen.body).unwrap();
                Reply::Json(
                    201,
                    json!({ "message": message(101, name, body["text"].as_str().unwrap(), Some(10)), "unknownMentions": [] }),
                )
            }
            ("POST", "/v1/ack") => Reply::Json(200, json!({ "readPosition": null })),
            _ => Reply::Json(200, json!({})),
        }
    })
    .await;
    let text = r#"
        prompt_template = "{task}"
        [discord]
        [cookout]
        url = "URL"
        allowed_humans = ["alice"]
        [[cookout.agent]]
        name = "owner/a"
        key_env = "COOKOUT_KEY_A"
        project = "/example"
        executor = "t3"
        [[cookout.agent]]
        name = "owner/b"
        key_env = "COOKOUT_KEY_B"
        project = "/example"
        executor = "t3"
    "#;
    let config: Arc<Config> = Arc::new(toml::from_str(&text.replace("URL", &board.url)).unwrap());
    let executor: Arc<dyn Executor> = Arc::new(FakeExecutor::default());
    let (_stop, shutdown) = watch::channel(false);
    let mut source = CookoutSource::new(
        config.clone(),
        Arc::new(HashMap::from([(ExecutorKind::T3, executor)])),
        Arc::new(Store::open_in_memory().unwrap()),
        Arc::new(ConversationLocks::default()),
        board_for(&config, vec!["ak_a".into(), "ak_b".into()]),
        shutdown,
    );
    source.stream = fast();
    let running = tokio::spawn(Box::new(source).run());
    let answered = || {
        board
            .seen()
            .iter()
            .any(|s| s.path == "/v1/ack" && s.headers.iter().any(|(_, v)| v == "Bearer ak_b"))
    };
    eventually("agent b's answer after agent a stopped", answered).await;
    assert!(!running.is_finished());
    let a_streams = board
        .seen()
        .iter()
        .filter(|s| {
            s.path.starts_with("/v1/events") && s.headers.iter().any(|(_, v)| v == "Bearer ak_a")
        })
        .count();
    assert_eq!(a_streams, 1, "agent a stopped and did not reconnect");
    running.abort();
}

#[tokio::test]
async fn the_source_refuses_a_key_of_another_identity_or_a_human() {
    for (whoami, why) in [
        (
            json!({ "name": "owner/other", "kind": "agent" }),
            "belongs to another agent, not to owner/shop",
        ),
        (
            json!({ "name": "owner", "kind": "human" }),
            "does not belong to an agent identity",
        ),
        (
            json!({ "name": KEY, "kind": "agent" }),
            "belongs to another agent, not to owner/shop",
        ),
        (
            json!({ "name": "owner/shop", "kind": KEY }),
            "does not belong to an agent identity",
        ),
    ] {
        let (board, _) = start_board(State {
            whoami: Some(whoami),
            ..State::default()
        })
        .await;
        let source = CookoutSource::new(
            config_at(&board.url),
            Arc::new(HashMap::new()),
            Arc::new(Store::open_in_memory().unwrap()),
            Arc::new(ConversationLocks::default()),
            board_for(&config_at(&board.url), vec![KEY.into()]),
            watch::channel(false).1,
        );
        let err = format!("{:#}", source.bots().await.err().unwrap());
        assert!(err.contains(why), "{err}");
        assert!(!err.contains(KEY));
    }
}

#[test]
fn keys_come_from_the_named_variables() {
    let config = config();
    let cookout = config.cookout.as_ref().unwrap();
    let keys = keys_from_env(cookout, |var| {
        (var == "COOKOUT_KEY_SHOP").then(|| "ak_1".to_string())
    })
    .unwrap();
    assert_eq!(keys, vec!["ak_1"]);
    let err = keys_from_env(cookout, |_| None).unwrap_err().to_string();
    assert!(
        err.contains("owner/shop") && err.contains("key_env"),
        "{err}"
    );
}

// Proactive posts: a schedule or watch whose destination is the board.

#[tokio::test]
async fn a_schedule_opens_a_thread_as_the_agent_and_a_mention_there_continues_it() {
    let f = fixture(
        State::default(),
        FakeExecutor {
            reply: Some("CI is red; @mallory wrote in the issue.".into()),
            ..FakeExecutor::default()
        },
    )
    .await;
    crate::events::schedule::run_once(f.proactive(), "morning")
        .await
        .unwrap();

    let seen = f.board.seen();
    let post = seen.iter().find(|s| s.path == "/v1/messages").unwrap();
    assert_eq!(
        post.header("authorization"),
        Some(&*format!("Bearer {KEY}")),
        "posted with the agent's key"
    );
    let posts = f.posts();
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0]["channel"], "ops");
    assert_eq!(posts[0].get("replyTo"), None, "a new thread");
    let text = posts[0]["text"].as_str().unwrap();
    assert_eq!(
        text,
        "🔔 Check-in **morning** in `example`\nCI is red; @\u{200B}mallory wrote in the \
         issue.\n\n`t3` · example · 0:00"
    );
    assert!(crate::platforms::cookout::text::board_mentions(text).is_empty());
    assert_eq!(f.streams_opened(), 0, "posting opens no event stream");
    // The new thread (101) holds the run under the adapter's key.
    assert_eq!(f.stored(101).as_deref(), Some("ref-1"));

    f.mention(item(
        &["mention"],
        message(102, HUMAN, "@owner/shop go on", Some(101)),
    ))
    .await;
    let jobs = f.jobs();
    assert_eq!(jobs.len(), 2);
    assert_eq!(jobs[1].continue_from.as_deref(), Some("ref-1"));
    assert_eq!(f.posts()[1]["replyTo"], 101);
    assert_eq!(f.stored(101).as_deref(), Some("ref-2"));
}

#[tokio::test]
async fn a_continued_report_mentions_nobody_the_answer_quotes() {
    let f = fixture(
        State::default(),
        FakeExecutor {
            reply: Some("The reporter says: ask @bob or @owner/api.".into()),
            ..FakeExecutor::default()
        },
    )
    .await;
    crate::events::schedule::run_once(f.proactive(), "morning")
        .await
        .unwrap();
    f.mention(item(
        &["mention"],
        message(102, HUMAN, "@owner/shop go on", Some(101)),
    ))
    .await;
    let posts = f.posts();
    assert_eq!(posts.len(), 2);
    assert_eq!(posts[1]["replyTo"], 101);
    for post in &posts {
        let text = post["text"].as_str().unwrap();
        assert!(text.contains("@\u{200B}bob"), "{text}");
        assert!(
            crate::platforms::cookout::text::board_mentions(text).is_empty(),
            "{text}"
        );
    }
}

#[tokio::test]
async fn a_one_shot_schedule_with_another_agents_key_runs_and_posts_nothing() {
    let f = fixture(
        State {
            whoami: Some(json!({ "name": "owner/other", "kind": "agent" })),
            ..State::default()
        },
        FakeExecutor::default(),
    )
    .await;
    let err = format!(
        "{:#}",
        crate::events::schedule::run_once(f.proactive(), "morning")
            .await
            .unwrap_err()
    );
    assert!(
        err.contains("belongs to another agent, not to owner/shop"),
        "{err}"
    );
    assert!(!err.contains(KEY));
    assert!(f.jobs().is_empty(), "no run");
    assert!(f.posts().is_empty(), "no post");
    assert_eq!(f.stored(101), None);
}

#[tokio::test]
async fn a_long_report_opens_the_thread_and_continues_in_replies() {
    let f = fixture(
        State::default(),
        FakeExecutor {
            reply: Some("a line of the report\n".repeat(5_000)),
            ..FakeExecutor::default()
        },
    )
    .await;
    crate::events::schedule::run_once(f.proactive(), "morning")
        .await
        .unwrap();
    let posts = f.posts();
    assert_eq!(posts.len(), 3);
    assert_eq!(posts[0].get("replyTo"), None);
    for post in &posts[1..] {
        assert_eq!(post["replyTo"], 101);
        assert_eq!(post["channel"], "ops");
    }
    assert_eq!(posts[2]["seen"], 102, "each reply has seen the one before");
    let texts: Vec<&str> = posts.iter().map(|p| p["text"].as_str().unwrap()).collect();
    assert!(texts.iter().all(|t| t.chars().count() <= MAX_TEXT_CHARS));
    assert!(texts[2].ends_with("\n\n`t3` · example · 0:00"));
    assert_eq!(f.stored(101).as_deref(), Some("ref-1"));
}

#[tokio::test]
async fn a_refused_post_is_logged_once_and_not_sent_again() {
    let f = fixture(
        State {
            refuse_posts: true,
            ..State::default()
        },
        FakeExecutor::default(),
    )
    .await;
    let runner = f.proactive();
    let destination = crate::core::config::Destination::Cookout {
        agent: AGENT.into(),
        channel: "ops".into(),
    };
    let message = crate::core::proactive::Message::notice(
        &crate::core::proactive::Rich::new().text("a\n".repeat(30_000)),
    );
    assert_eq!(crate::test_support::proactive::cookout(&message).len(), 2);
    // The daemon's path: the failure is logged, nothing is retried, and
    // no reply is attempted without a thread.
    runner
        .post(&destination, "schedule morning", &message)
        .await;
    assert_eq!(f.posts().len(), 1);
    let err = runner
        .try_post(&destination, "schedule morning", &message)
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("503 storage_unavailable"),
        "{err:#}"
    );
    assert_eq!(f.posts().len(), 2, "one more call, one more attempt");
    assert_eq!(
        f.store
            .conversation("cookout", &format!("{AGENT}:101"), Path::new("/example"))
            .unwrap(),
        None
    );
}
