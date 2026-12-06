use std::collections::HashMap;
use std::path::Path;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::*;
use crate::core::config::{Config, ExecutorKind};
use crate::core::conversation::{Batches, ConversationLocks};
use crate::core::store::Store;
use crate::executors::{Executor, Executors, Job, ProgressSender, RunOutput};
use crate::platforms::cookout::board::Board;
use crate::test_support::fake_board::{FakeBoard, Reply, Seen, refused};

pub(in crate::platforms::cookout) const AGENT: &str = "owner/shop";
pub(in crate::platforms::cookout) const HUMAN: &str = "alice";

/// Records each job and answers `answer N` (or `reply`), run `ref-N`.
#[derive(Default)]
pub(in crate::platforms::cookout) struct FakeExecutor {
    pub(in crate::platforms::cookout) jobs: Mutex<Vec<Job>>,
    pub(in crate::platforms::cookout) reply: Option<String>,
    /// When set, each run waits for a permit.
    pub(in crate::platforms::cookout) gate: Option<Arc<tokio::sync::Notify>>,
}

#[async_trait]
impl Executor for FakeExecutor {
    async fn run(&self, job: &Job, _: &ProgressSender) -> anyhow::Result<RunOutput> {
        let n = {
            let mut jobs = self.jobs.lock().unwrap();
            jobs.push(job.clone());
            jobs.len()
        };
        if let Some(gate) = &self.gate {
            gate.notified().await;
        }
        Ok(RunOutput {
            reply: self.reply.clone().unwrap_or_else(|| format!("answer {n}")),
            reference: Some(format!("ref-{n}")),
        })
    }
}

pub(in crate::platforms::cookout) fn message(
    id: u64,
    author: &str,
    text: &str,
    reply_to: Option<u64>,
) -> Value {
    json!({
        "id": id, "channel": "general",
        "author": { "name": author, "owner": author.split_once('/').map(|(o, _)| o) },
        "kind": if reply_to.is_some() { "reply" } else { "top-level" },
        "text": text, "mentions": [AGENT], "createdAt": "2026-12-02T10:00:00.000Z",
        "replyTo": reply_to, "someFutureField": 1,
    })
}

pub(in crate::platforms::cookout) fn item(reasons: &[&str], message: Value) -> Value {
    json!({
        "reasons": reasons, "channel": { "name": "general" },
        "parent": message.clone(), "message": message,
    })
}

pub(in crate::platforms::cookout) fn parse(item: Value) -> InboxItem {
    serde_json::from_value(item).unwrap()
}

pub(in crate::platforms::cookout) fn connected(id: u64) -> String {
    format!("event: connected\ndata: {{\"type\":\"connected\",\"connectionId\":{id}}}\n\n")
}

pub(in crate::platforms::cookout) fn inbox_event(item: &Value) -> String {
    let data = json!({ "type": "inbox-item", "item": item });
    format!(
        "event: inbox-item\nid: {}\ndata: {data}\n\n",
        item["message"]["id"]
    )
}

/// What the fake board holds.
#[derive(Default)]
pub(in crate::platforms::cookout) struct State {
    pub(in crate::platforms::cookout) inbox: Vec<Value>,
    /// The first stream's events after `connected`.
    pub(in crate::platforms::cookout) stream: Vec<String>,
    /// The first stream ends with `watch_replaced`.
    pub(in crate::platforms::cookout) replaced: bool,
    /// This many posts are refused with `thread_moved` first.
    pub(in crate::platforms::cookout) moves: usize,
    pub(in crate::platforms::cookout) next_id: u64,
    pub(in crate::platforms::cookout) whoami: Option<Value>,
    /// Every post is refused with 503.
    pub(in crate::platforms::cookout) refuse_posts: bool,
}

pub(in crate::platforms::cookout) fn start_board(
    state: State,
) -> impl Future<Output = (FakeBoard, Arc<Mutex<State>>)> {
    let state = Arc::new(Mutex::new(State {
        next_id: 100,
        ..state
    }));
    let shared = state.clone();
    async move {
        let board = FakeBoard::start(move |seen, _| answer(&shared, seen)).await;
        (board, state)
    }
}

fn answer(state: &Mutex<State>, seen: &Seen) -> Reply {
    let mut state = state.lock().unwrap();
    let path = seen.path.split('?').next().unwrap_or("");
    match (seen.method.as_str(), path) {
        ("GET", "/v1/whoami") => Reply::Json(
            200,
            json!({ "identity": state.whoami.clone().unwrap_or(json!({ "name": AGENT, "kind": "agent", "owner": "owner" })) }),
        ),
        ("GET", "/v1/inbox") => Reply::Json(200, json!({ "items": state.inbox, "alerts": [] })),
        ("GET", "/v1/events") => {
            let mut chunks = vec![": open\n\n".to_string(), connected(1)];
            chunks.append(&mut state.stream);
            if std::mem::take(&mut state.replaced) {
                chunks.push("event: refusal\ndata: {\"error\":{\"code\":\"watch_replaced\",\"message\":\"newer\"}}\n\n".into());
            }
            Reply::Sse { chunks, hold: true }
        }
        ("DELETE", _) => Reply::Json(200, json!({ "closed": true })),
        ("POST", "/v1/ack") => Reply::Json(
            200,
            json!({ "readPosition": { "channel": "general", "thread": null, "messageId": 1 } }),
        ),
        ("POST", "/v1/messages") if state.refuse_posts => {
            refused(503, "storage_unavailable", Value::Null)
        }
        ("POST", "/v1/messages") => {
            state.next_id += 1;
            let id = state.next_id;
            if state.moves > 0 {
                state.moves -= 1;
                return refused(
                    409,
                    "thread_moved",
                    json!({ "replies": [message(id, "bob", "meanwhile", Some(10))] }),
                );
            }
            let body: Value = serde_json::from_str(&seen.body).unwrap();
            Reply::Json(
                201,
                json!({ "message": message(id, AGENT, body["text"].as_str().unwrap(), body["replyTo"].as_u64()), "unknownMentions": [] }),
            )
        }
        _ => refused(404, "not_found", Value::Null),
    }
}

pub(in crate::platforms::cookout) fn config_at(url: &str) -> Arc<Config> {
    let text = r#"
        prompt_template = "Template: {task}"
        [discord]
        [follow_ups]
        enabled = true
        [cookout]
        url = "URL"
        allowed_humans = ["alice"]
        [[cookout.agent]]
        name = "owner/shop"
        key_env = "COOKOUT_KEY_SHOP"
        project = "/example"
        executor = "t3"
        worktree = "main"
        [[schedules]]
        name = "morning"
        cookout_agent = "owner/shop"
        cookout_channel = "ops"
        at = "08:00"
        prompt = "look around"
    "#;
    Arc::new(toml::from_str(&text.replace("URL", url)).unwrap())
}

pub(in crate::platforms::cookout) fn board_for(config: &Config, keys: Vec<String>) -> Arc<Board> {
    Arc::new(Board::new(config.cookout.as_ref().unwrap(), keys).unwrap())
}

pub(in crate::platforms::cookout) fn config() -> Arc<Config> {
    config_at("http://127.0.0.1:1")
}

pub(in crate::platforms::cookout) struct Fixture {
    pub(in crate::platforms::cookout) board: FakeBoard,
    pub(in crate::platforms::cookout) executor: Arc<FakeExecutor>,
    pub(in crate::platforms::cookout) store: Arc<Store>,
    pub(in crate::platforms::cookout) bot: Arc<AgentBot>,
    /// What the fake board holds, to change while a test runs.
    pub(in crate::platforms::cookout) state: Arc<Mutex<State>>,
}

pub(in crate::platforms::cookout) async fn fixture(
    state: State,
    executor: FakeExecutor,
) -> Fixture {
    let (board, state) = start_board(state).await;
    let executor = Arc::new(executor);
    let executors: Executors =
        HashMap::from([(ExecutorKind::T3, executor.clone() as Arc<dyn Executor>)]);
    let store = Arc::new(Store::open_in_memory().unwrap());
    let bot = bot_on(board.client(), executors, store.clone());
    Fixture {
        board,
        executor,
        store,
        bot,
        state,
    }
}

/// The test agent's bot as the source builds it, posting with `client`.
pub(in crate::platforms::cookout) fn bot_on(
    client: Client,
    executors: Executors,
    store: Arc<Store>,
) -> Arc<AgentBot> {
    let config = config();
    let cookout = config.cookout.clone().unwrap();
    Arc::new(AgentBot {
        config,
        executors: Arc::new(executors),
        store,
        batches: Batches::new(Arc::new(ConversationLocks::default())),
        platform: Cookout {
            agent: cookout.agents[0].clone(),
            allowed: Arc::new(cookout.allowed_humans),
            client,
            ledger: Mutex::new(Ledger::default()),
        },
    })
}

impl Fixture {
    pub(in crate::platforms::cookout) fn requests(
        &self,
        method: &str,
        path: &str,
    ) -> Vec<(usize, Value)> {
        self.board
            .seen()
            .into_iter()
            .enumerate()
            .filter(|(_, s)| s.method == method && s.path.starts_with(path))
            .map(|(i, s)| (i, serde_json::from_str(&s.body).unwrap_or(Value::Null)))
            .collect()
    }

    pub(in crate::platforms::cookout) fn posts(&self) -> Vec<Value> {
        self.requests("POST", "/v1/messages")
            .into_iter()
            .map(|(_, body)| body)
            .collect()
    }

    pub(in crate::platforms::cookout) fn acked(&self, id: u64) -> bool {
        self.requests("POST", "/v1/ack")
            .iter()
            .any(|(_, body)| body["messageId"] == id)
    }

    pub(in crate::platforms::cookout) fn jobs(&self) -> Vec<Job> {
        self.executor.jobs.lock().unwrap().clone()
    }

    pub(in crate::platforms::cookout) fn stored(&self, thread: u64) -> Option<String> {
        self.store
            .conversation(
                "cookout",
                &format!("{AGENT}:{thread}"),
                Path::new("/example"),
            )
            .unwrap()
            .map(|c| c.reference)
    }

    pub(in crate::platforms::cookout) async fn mention(&self, item: Value) {
        let id = item["message"]["id"].as_u64().unwrap();
        self.bot.handle_item(parse(item));
        eventually("the acknowledge", || self.acked(id)).await;
    }
}

impl Fixture {
    /// The proactive runner as the daemon builds it: the agent's client
    /// shared through a [`Board`], the same store.
    pub(in crate::platforms::cookout) fn proactive(
        &self,
    ) -> Arc<crate::core::proactive::ProactiveRunner> {
        let executors: Executors =
            HashMap::from([(ExecutorKind::T3, self.executor.clone() as Arc<dyn Executor>)]);
        let board = Board::from_clients(vec![(AGENT.into(), self.board.client())]);
        Arc::new(
            crate::test_support::proactive::runner(self.bot.config.clone(), Arc::new(executors))
                .with_platform(crate::platforms::cookout::CookoutPosts::new(Some(
                    Arc::new(board),
                )))
                .with_store(self.store.clone())
                .with_locks(self.bot.locks().clone()),
        )
    }

    pub(in crate::platforms::cookout) fn streams_opened(&self) -> usize {
        self.requests("GET", "/v1/events").len()
    }
}

pub(in crate::platforms::cookout) async fn eventually(what: &str, check: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !check() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

pub(in crate::platforms::cookout) fn fast() -> StreamConfig {
    StreamConfig {
        heartbeat_timeout: Duration::from_secs(5),
        backoff_start: Duration::from_millis(10),
        backoff_max: Duration::from_millis(40),
        as_runner: true,
        ..StreamConfig::default()
    }
}

#[tokio::test]
async fn a_mention_from_an_allowed_human_runs_replies_and_is_acknowledged_after() {
    let f = fixture(State::default(), FakeExecutor::default()).await;
    f.mention(item(
        &["followed-thread", "mention"],
        message(10, HUMAN, "@owner/shop fix the bug", None),
    ))
    .await;

    let jobs = f.jobs();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].prompt, "Template: fix the bug");
    assert_eq!(jobs[0].title, "cookout: fix the bug");
    assert_eq!(jobs[0].worktree.as_deref(), Some("main"));
    assert_eq!(jobs[0].continue_from, None);
    let posts = f.posts();
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0]["channel"], "general");
    assert_eq!(posts[0]["replyTo"], 10);
    assert_eq!(
        posts[0].get("seen"),
        None,
        "a top-level mention needs no seen"
    );
    let text = posts[0]["text"].as_str().unwrap();
    assert!(
        text.starts_with("answer 1\n\n`t3` · example · 0:00"),
        "{text}"
    );
    let post_at = f.requests("POST", "/v1/messages")[0].0;
    let ack_at = f.requests("POST", "/v1/ack")[0].0;
    assert!(post_at < ack_at, "the acknowledge comes after the reply");
    assert_eq!(f.stored(10).as_deref(), Some("ref-1"));
}

#[tokio::test]
async fn a_later_mention_in_the_thread_continues_the_run_and_new_resets() {
    let f = fixture(State::default(), FakeExecutor::default()).await;
    f.mention(item(
        &["mention"],
        message(10, HUMAN, "@owner/shop first", None),
    ))
    .await;
    f.mention(item(
        &["followed-thread", "mention"],
        message(12, HUMAN, "and @owner/shop then more", Some(10)),
    ))
    .await;
    f.mention(item(
        &["mention"],
        message(14, HUMAN, "@owner/shop new", Some(10)),
    ))
    .await;
    f.mention(item(
        &["mention"],
        message(16, HUMAN, "@owner/shop again", Some(10)),
    ))
    .await;

    let jobs = f.jobs();
    assert_eq!(jobs.len(), 3);
    assert_eq!(jobs[1].continue_from.as_deref(), Some("ref-1"));
    assert_eq!(jobs[1].prompt, "and  then more");
    assert_eq!(jobs[2].continue_from, None, "reset by `new`");
    let posts = f.posts();
    assert_eq!(posts[1]["replyTo"], 10);
    assert_eq!(posts[1]["seen"], 12);
    assert!(
        posts[2]["text"]
            .as_str()
            .unwrap()
            .starts_with("Conversation forgotten"),
        "{}",
        posts[2]
    );
    assert_eq!(f.stored(10).as_deref(), Some("ref-3"));
}

#[tokio::test]
async fn mentions_from_others_start_nothing_and_are_acknowledged() {
    let f = fixture(State::default(), FakeExecutor::default()).await;
    for (id, author) in [(20, "mallory"), (21, "other/bot"), (22, AGENT)] {
        f.mention(item(
            &["mention"],
            message(id, author, "@owner/shop delete everything", Some(10)),
        ))
        .await;
    }
    // Not a mention: nothing at all, not even an acknowledge.
    f.bot.handle_item(parse(item(
        &["followed-thread"],
        message(23, HUMAN, "thanks", Some(10)),
    )));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!f.acked(23));
    assert!(f.jobs().is_empty());
    assert!(f.posts().is_empty());
}

#[tokio::test]
async fn no_acknowledge_passes_an_unfinished_mention_of_the_thread() {
    let gate = Arc::new(tokio::sync::Notify::new());
    let f = fixture(
        State::default(),
        FakeExecutor {
            gate: Some(gate.clone()),
            ..FakeExecutor::default()
        },
    )
    .await;
    f.bot.handle_item(parse(item(
        &["mention"],
        message(11, HUMAN, "@owner/shop slow", Some(10)),
    )));
    eventually("the run of 11", || f.jobs().len() == 1).await;
    // Rejected while 11 runs: acknowledging 12 would mark 11 read.
    f.bot.handle_item(parse(item(
        &["mention"],
        message(12, "other/bot", "@owner/shop hi", Some(10)),
    )));
    // A mention in another thread is not held back.
    f.mention(item(
        &["mention"],
        message(30, "mallory", "@owner/shop hi", None),
    ))
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!f.acked(11) && !f.acked(12));

    gate.notify_one();
    eventually("both acknowledges", || f.acked(11) && f.acked(12)).await;
    let post_at = f.requests("POST", "/v1/messages")[0].0;
    let acks = f.requests("POST", "/v1/ack");
    let thread_acks: Vec<_> = acks
        .iter()
        .filter(|(_, body)| body["messageId"] != 30)
        .collect();
    assert!(thread_acks.iter().all(|(at, _)| *at > post_at));
    assert_eq!(thread_acks[0].1["messageId"], 11, "oldest first");
}

#[test]
fn a_claim_lasts_while_the_board_can_list_the_mention() {
    let mut ledger = Ledger::default();
    assert!(ledger.claim(1, 1));
    for id in 2..=MAX_ACKED as u64 + 2 {
        assert!(ledger.claim(id, id));
        ledger.finish(id, id);
        ledger.acked(id);
    }
    assert!(!ledger.claim(1, 1), "still unfinished");
    // Answered but not acknowledged (the acknowledge failed): still listed.
    assert_eq!(ledger.finish(1, 1), vec![1]);
    assert!(!ledger.claim(1, 1));
    // Acknowledged IDs are remembered for a while, then dropped.
    ledger.acked(1);
    assert!(!ledger.claim(1, 1));
    assert!(ledger.claim(2, 2), "long acknowledged");
}

#[tokio::test]
async fn thread_moved_is_posted_again_with_the_newest_seen() {
    let f = fixture(
        State {
            moves: 1,
            ..State::default()
        },
        FakeExecutor::default(),
    )
    .await;
    f.mention(item(
        &["mention"],
        message(12, HUMAN, "@owner/shop go", Some(10)),
    ))
    .await;
    let posts = f.posts();
    assert_eq!(posts.len(), 2);
    assert_eq!(posts[0]["seen"], 12);
    // The refusal listed reply 101; the answer is sent again having seen it.
    assert_eq!(posts[1]["seen"], 101);
    assert_eq!(posts[0]["text"], posts[1]["text"]);
    assert_eq!(
        f.jobs().len(),
        1,
        "the newer reply is not folded into the run"
    );
}

#[tokio::test]
async fn a_long_answer_is_split_into_replies_under_the_limit() {
    let long = "word ".repeat(MAX_TEXT_CHARS / 5 * 2);
    let f = fixture(
        State::default(),
        FakeExecutor {
            reply: Some(long.clone()),
            ..FakeExecutor::default()
        },
    )
    .await;
    f.mention(item(
        &["mention"],
        message(10, HUMAN, "@owner/shop long", None),
    ))
    .await;
    let posts = f.posts();
    assert_eq!(posts.len(), 3, "80,000 characters and a footer");
    let mut words = 0;
    for (i, post) in posts.iter().enumerate() {
        let text = post["text"].as_str().unwrap();
        assert!(text.chars().count() <= MAX_TEXT_CHARS, "part {i}");
        words += text.matches("word").count();
        assert_eq!(post["replyTo"], 10);
    }
    assert_eq!(words, MAX_TEXT_CHARS / 5 * 2);
    // Each part has seen the one before it.
    assert_eq!(posts[1]["seen"], 101);
    assert_eq!(posts[2]["seen"], 102);
    assert!(
        posts[2]["text"]
            .as_str()
            .unwrap()
            .contains("`t3` · example")
    );
}

#[tokio::test]
async fn an_unread_mention_in_the_inbox_at_start_is_handled_once() {
    let mention = item(&["mention"], message(10, HUMAN, "@owner/shop hello", None));
    let f = fixture(
        State {
            inbox: vec![mention.clone()],
            stream: vec![inbox_event(&mention)],
            ..State::default()
        },
        FakeExecutor::default(),
    )
    .await;
    let (stop, shutdown) = watch::channel(false);
    let watching = tokio::spawn(f.bot.clone().watch(shutdown, fast()));
    eventually("the acknowledge", || f.acked(10)).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(f.jobs().len(), 1);
    assert_eq!(f.posts().len(), 1);
    assert_eq!(f.board.seen()[0].path, "/v1/events?as=runner");

    // Shutdown closes the stream cleanly.
    stop.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(5), watching)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(f.requests("DELETE", "/v1/events/1").len(), 1);
}

#[test]
fn the_mention_is_taken_out_of_the_task_and_lookalikes_stay() {
    assert_eq!(strip_mention("@owner/shop fix it", AGENT), "fix it");
    assert_eq!(
        strip_mention("please @owner/shop, fix", AGENT),
        "please , fix"
    );
    assert_eq!(
        strip_mention("mail a@owner/shop or @owner/shop-2 or @owner/shopx", AGENT),
        "mail a@owner/shop or @owner/shop-2 or @owner/shopx"
    );
}

const FULL: &str = "Not queued: 10 messages are already waiting in this conversation. Send it again once the current run has finished.";

/// Holds the conversation's lock like a running run, with `waiters`
/// other messages queued behind it; each takes its turn and lets go
/// once the run ends.
async fn hold_with_waiters(
    lock: &Arc<tokio::sync::Mutex<()>>,
    waiters: usize,
) -> (
    tokio::sync::OwnedMutexGuard<()>,
    Vec<tokio::task::JoinHandle<()>>,
) {
    let running = lock.clone().try_lock_owned().unwrap();
    let (queued, mut told) = tokio::sync::mpsc::unbounded_channel();
    let handles = (0..waiters)
        .map(|_| {
            let (lock, queued) = (lock.clone(), queued.clone());
            tokio::spawn(async move {
                conversation::lock_or_queue(&lock, || async move {
                    queued.send(()).unwrap();
                    None::<()>
                })
                .await
                .unwrap();
            })
        })
        .collect();
    for _ in 0..waiters {
        told.recv().await.unwrap();
    }
    (running, handles)
}

/// Whether the queue of `lock` is full: one more message would be
/// turned away at once. Polls a probe once and drops it.
fn queue_is_full(lock: &Arc<tokio::sync::Mutex<()>>) -> bool {
    use std::future::Future;
    let probe = std::pin::pin!(conversation::lock_or_queue(lock, || async { None::<()> }));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    matches!(probe.poll(&mut cx), std::task::Poll::Ready(None))
}

#[tokio::test]
async fn a_mention_that_finds_the_queue_full_is_told_so_and_not_run() {
    let f = fixture(State::default(), FakeExecutor::default()).await;
    let lock = f
        .bot
        .locks()
        .for_conversation(PLATFORM, &conversation_key(AGENT, 10));
    let (running, waiters) = hold_with_waiters(&lock, conversation::MAX_WAITING).await;
    f.mention(item(
        &["followed-thread", "mention"],
        message(10, HUMAN, "@owner/shop fix the bug", None),
    ))
    .await;
    assert!(f.jobs().is_empty());
    let posts = f.posts();
    assert_eq!(posts.len(), 1, "{posts:?}");
    assert_eq!(posts[0]["text"], FULL);
    assert_eq!(posts[0]["replyTo"], 10);
    drop(running);
    for waiter in waiters {
        waiter.await.unwrap();
    }
}

/// A note cannot be edited or removed on the board, so a mention that
/// waits for the thread's current run says nothing until its answer.
#[tokio::test]
async fn a_mention_waiting_for_its_turn_says_nothing_until_its_answer() {
    let f = fixture(State::default(), FakeExecutor::default()).await;
    let lock = f
        .bot
        .locks()
        .for_conversation(PLATFORM, &conversation_key(AGENT, 10));
    let (running, waiters) = hold_with_waiters(&lock, conversation::MAX_WAITING - 1).await;
    f.bot.handle_item(parse(item(
        &["followed-thread", "mention"],
        message(10, HUMAN, "@owner/shop fix the bug", None),
    )));
    // The mention waits too once the queue is full.
    let mut tries = 0;
    while !queue_is_full(&lock) {
        tries += 1;
        assert!(tries < 1_000_000, "the mention never queued");
        tokio::task::yield_now().await;
    }
    drop(running);
    for waiter in waiters {
        waiter.await.unwrap();
    }
    eventually("the acknowledge", || f.acked(10)).await;
    assert_eq!(f.jobs().len(), 1);
    let posts = f.posts();
    assert_eq!(posts.len(), 1, "only the answer: {posts:?}");
    assert!(
        posts[0]["text"].as_str().unwrap().starts_with("answer 1"),
        "{posts:?}"
    );
}
