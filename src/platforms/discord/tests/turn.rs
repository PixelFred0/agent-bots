use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::mpsc;

use super::*;
use crate::config::{ChannelRoute, Config, ConversationMode, ExecutorKind};
use crate::conversation::{self, Batches, Platform};
use crate::platforms::discord::api::*;
use crate::platforms::discord::model::*;
use crate::store::Store;
use crate::test_support::fake_board::{FakeBoard, Reply, Seen};

const CHANNEL: u64 = 10;
const QUEUED: &str =
    "⏳ Queued behind the current run in this conversation; it starts when that one ends.";
const TWO_QUEUED: &str = "⏳ 2 messages queued behind the current run in this conversation; they start together as one task when that one ends.";
const THREE_QUEUED: &str = "⏳ 3 messages queued behind the current run in this conversation; they start together as one task when that one ends.";
const TWO_DROPPED: &str = "2 earlier messages were dropped: `new` came after them.";
const FULL: &str = "Not queued: 10 messages are already waiting in this conversation. Send it again once the current run has finished.";

/// A fake Discord that tells the test each request as it arrives:
/// `post <channel> re <message>: <text>`, `edit <channel>/<id>: <text>`,
/// `delete <channel>/<id>`. A sent message gets id 900 + the request's
/// index.
struct FakeDiscord {
    board: FakeBoard,
    requests: mpsc::UnboundedReceiver<String>,
}

fn describe(seen: &Seen) -> String {
    let body: Value = serde_json::from_str(&seen.body).unwrap_or(Value::Null);
    let place = seen.path.trim_start_matches("/channels/");
    let text = body["content"].as_str().unwrap_or_default();
    match seen.method.as_str() {
        "POST" => format!(
            "post {} re {}: {text}",
            place.trim_end_matches("/messages"),
            body["message_reference"]["message_id"]
                .as_str()
                .unwrap_or("-")
        ),
        "PATCH" => format!("edit {}: {text}", place.replace("/messages", "")),
        "DELETE" => format!("delete {}", place.replace("/messages", "")),
        other => format!("{other} {}", seen.path),
    }
}

impl FakeDiscord {
    async fn start() -> Self {
        let (tx, requests) = mpsc::unbounded_channel();
        let board = FakeBoard::start(move |seen, index| {
            tx.send(describe(seen)).unwrap();
            match seen.method.as_str() {
                "POST" => Reply::Json(
                    200,
                    json!({
                        "id": (900 + index).to_string(),
                        "channel_id": CHANNEL.to_string(),
                        "author": {"id": "5", "bot": true},
                        "type": 19,
                        "content": "",
                    }),
                ),
                _ => Reply::Json(200, json!({})),
            }
        })
        .await;
        Self { board, requests }
    }

    /// The next request; fails when none comes, as when a note is
    /// never sent.
    async fn next(&mut self) -> String {
        tokio::time::timeout(Duration::from_secs(10), self.requests.recv())
            .await
            .expect("a request to the fake Discord")
            .unwrap()
    }

    /// Nothing more reached the fake.
    fn quiet(&mut self) -> bool {
        self.requests.try_recv().is_err()
    }
}

fn handler(fake: &FakeDiscord) -> Arc<Handler> {
    let config: Config = toml::from_str(
        "prompt_template = \"Template: {task}\"\n[discord]\nallowed_user_ids = [1]\n",
    )
    .unwrap();
    Arc::new(Handler {
        http: Arc::new(Http::for_tests("test-token-not-real", &fake.board.url)),
        config: Arc::new(config),
        executors: Arc::new(HashMap::new()),
        store: Arc::new(Store::open_in_memory().unwrap()),
        bot_id: OnceLock::new(),
        batches: Batches::new(Arc::default()),
        parents: Mutex::new(HashMap::new()),
        registered: Mutex::new(Some(HashMap::new())),
        kinds: Arc::new(KindState {
            forums: Mutex::new(HashSet::new()),
            unknown: Mutex::new(Vec::new()),
        }),
        retrying: std::sync::Once::new(),
        mention_free: true,
    })
}

/// The channel's route; mention-free routes batch.
fn route(require_mention: bool) -> ChannelRoute {
    ChannelRoute {
        require_mention: Some(require_mention),
        channel_id: CHANNEL,
        conversation: ConversationMode::Continue,
        project: PathBuf::from("/example"),
        executor: ExecutorKind::T3,
        worktree: None,
    }
}

fn incoming(id: u64) -> Message {
    serde_json::from_value(json!({
        "id": id.to_string(),
        "channel_id": CHANNEL.to_string(),
        "guild_id": "20",
        "author": {"id": "1"},
        "type": 0,
        "content": "",
    }))
    .unwrap()
}

/// The turn of message `id` with `task`, under `route`.
fn turn(
    handler: &Arc<Handler>,
    id: u64,
    task: &str,
    mentions_bot: bool,
    route: Option<ChannelRoute>,
) -> tokio::task::JoinHandle<Option<Turn<Message>>> {
    let (handler, task) = (handler.clone(), task.to_string());
    tokio::spawn(async move {
        handler
            .take_turn(incoming(id), task, mentions_bot, route.as_ref())
            .await
    })
}

/// Whether a turn ended at once with nothing to run; fails when it
/// waits instead.
async fn turned_away(turn: tokio::task::JoinHandle<Option<Turn<Message>>>) -> bool {
    tokio::time::timeout(Duration::from_secs(10), turn)
        .await
        .expect("turned away at once, not queued")
        .unwrap()
        .is_none()
}

/// A run that holds the channel's conversation.
fn busy(handler: &Handler) -> tokio::sync::OwnedMutexGuard<()> {
    handler
        .batches
        .locks()
        .for_conversation(Platform::Discord, &CHANNEL.to_string())
        .try_lock_owned()
        .unwrap()
}

#[tokio::test]
async fn a_queued_mention_gets_a_note_that_is_deleted_when_it_starts() {
    let mut discord = FakeDiscord::start().await;
    let handler = handler(&discord);
    let running = busy(&handler);
    let waiting = turn(&handler, 801, "next", true, Some(route(true)));
    assert_eq!(discord.next().await, format!("post 10 re 801: {QUEUED}"));
    drop(running);
    let turn = waiting.await.unwrap().unwrap();
    assert_eq!(
        (turn.msg.id, turn.task.as_str(), turn.single),
        (801, "next", true)
    );
    assert_eq!(discord.next().await, "delete 10/900");
    assert!(discord.quiet());
}

#[tokio::test]
async fn a_batch_note_counts_the_messages_and_is_deleted_when_the_batch_starts() {
    let mut discord = FakeDiscord::start().await;
    let handler = handler(&discord);
    let running = busy(&handler);
    let leader = turn(&handler, 801, "one", false, Some(route(false)));
    assert_eq!(discord.next().await, format!("post 10 re 801: {QUEUED}"));
    let joined = turn(&handler, 802, "two", false, Some(route(false)));
    assert!(joined.await.unwrap().is_none());
    assert_eq!(discord.next().await, format!("edit 10/900: {TWO_QUEUED}"));
    let joined = turn(&handler, 803, "three", true, Some(route(false)));
    assert!(joined.await.unwrap().is_none());
    assert_eq!(discord.next().await, format!("edit 10/900: {THREE_QUEUED}"));
    drop(running);
    let turn = leader.await.unwrap().unwrap();
    assert_eq!(
        (
            turn.msg.id,
            turn.task.as_str(),
            turn.mentions_bot,
            turn.single
        ),
        (803, "one\n\ntwo\n\nthree", false, false)
    );
    assert_eq!(discord.next().await, "delete 10/900");
    assert!(discord.quiet());
}

#[tokio::test]
async fn new_in_a_batch_says_how_many_were_dropped_in_reply_to_the_last() {
    let mut discord = FakeDiscord::start().await;
    let handler = handler(&discord);
    let running = busy(&handler);
    let leader = turn(&handler, 801, "a", false, Some(route(false)));
    assert_eq!(discord.next().await, format!("post 10 re 801: {QUEUED}"));
    for (id, task) in [(802, "b"), (803, "new c")] {
        assert!(
            turn(&handler, id, task, true, Some(route(false)))
                .await
                .unwrap()
                .is_none()
        );
        discord.next().await;
    }
    drop(running);
    let turn = leader.await.unwrap().unwrap();
    assert_eq!((turn.msg.id, turn.task.as_str()), (803, "new c"));
    assert!(turn.mentions_bot);
    assert_eq!(discord.next().await, "delete 10/900");
    assert_eq!(
        discord.next().await,
        format!("post 10 re 803: {TWO_DROPPED}")
    );
    assert!(discord.quiet());
}

/// The batched path takes its reply from the route
/// ([`turn_policy`]); a batching route is there, so it is exactly
/// the full-queue note.
#[tokio::test]
async fn a_full_batch_is_answered_with_exactly_the_full_queue_note() {
    let mut discord = FakeDiscord::start().await;
    let handler = handler(&discord);
    let running = busy(&handler);
    let leader = turn(&handler, 801, "m", false, Some(route(false)));
    assert_eq!(discord.next().await, format!("post 10 re 801: {QUEUED}"));
    for id in 802..801 + conversation::MAX_WAITING as u64 {
        assert!(
            turn(&handler, id, "m", false, Some(route(false)))
                .await
                .unwrap()
                .is_none()
        );
        assert!(discord.next().await.starts_with("edit 10/900: ⏳"));
    }
    assert!(turned_away(turn(&handler, 811, "late", false, Some(route(false)))).await);
    assert_eq!(discord.next().await, format!("post 10 re 811: {FULL}"));
    assert!(discord.quiet());
    drop(running);
    let turn = leader.await.unwrap().unwrap();
    assert_eq!(turn.task.matches('m').count(), conversation::MAX_WAITING);
    assert!(!turn.task.contains("late"));
}

/// Unbatched, a full queue is answered under a route and nothing is
/// said in a channel without one.
#[tokio::test]
async fn a_full_queue_is_answered_with_the_full_queue_note_only_under_a_route() {
    let mut discord = FakeDiscord::start().await;
    let handler = handler(&discord);
    let running = busy(&handler);
    let waiting: Vec<_> = (0..conversation::MAX_WAITING as u64)
        .map(|n| turn(&handler, 801 + n, "w", true, Some(route(true))))
        .collect();
    for _ in 0..conversation::MAX_WAITING {
        assert!(discord.next().await.ends_with(QUEUED));
    }
    assert!(turned_away(turn(&handler, 811, "told", true, Some(route(true)))).await);
    assert_eq!(discord.next().await, format!("post 10 re 811: {FULL}"));
    assert!(turned_away(turn(&handler, 812, "silent", true, None)).await);
    assert!(discord.quiet(), "nothing said without a route");
    drop(running);
    for waiter in waiting {
        assert!(waiter.await.unwrap().is_some());
    }
    for _ in 0..conversation::MAX_WAITING {
        assert!(discord.next().await.starts_with("delete 10/"));
    }
    assert!(discord.quiet());
}
