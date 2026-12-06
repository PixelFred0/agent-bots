use std::collections::HashMap;
use std::sync::atomic::Ordering;

use serde_json::{Value, json};
use tokio::sync::Notify;

use super::*;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;

use super::api::Paced;
use super::handler::{Slack, SlackBot};
use crate::core::config::Config;
use crate::core::config::{ConversationMode, ExecutorKind};
use crate::core::conversation::{Batches, ConversationLocks};
use crate::core::conversation::{MEMORY_OFF_NOTE, Platform};
use crate::core::proactive::ProactivePosting;
use crate::core::store::Conversation;
use crate::core::store::Store;
use crate::executors::Executors;
use crate::executors::{Executor, Job, ProgressSender, RunOutput};
use crate::platforms::slack::api::tests::*;
use crate::platforms::slack::connection::MentionHandler;
use crate::platforms::slack::handler::tests::*;
use crate::platforms::slack::handler::{Mention, admitted};
use crate::platforms::slack::render::tests::*;

#[test]
fn tokens_come_from_both_variables_and_errors_name_only_the_variables() {
    let env = |app: Option<&str>, bot: Option<&str>| {
        let (app, bot) = (app.map(String::from), bot.map(String::from));
        move |var: &str| match var {
            "SLACK_APP_TOKEN" => app.clone(),
            "SLACK_BOT_TOKEN" => bot.clone(),
            _ => None,
        }
    };
    let tokens = tokens_from_env(env(Some("xapp-secret"), Some("xoxb-secret"))).unwrap();
    assert_eq!(
        (tokens.app.as_str(), tokens.bot.as_str()),
        ("xapp-secret", "xoxb-secret")
    );
    for (app, bot) in [
        (None, Some("xoxb-secret")),
        (Some("xapp-secret"), None),
        (Some("  "), Some("xoxb-secret")),
        (None, None),
    ] {
        let err = tokens_from_env(env(app, bot)).err().unwrap().to_string();
        assert!(
            err.contains("SLACK_APP_TOKEN") && err.contains("SLACK_BOT_TOKEN"),
            "{err}"
        );
        assert!(!err.contains("secret"), "{err}");
    }
}

/// Answers in order; every run gets reference `ref-N` and our T3 link.
#[derive(Default)]
struct Answers {
    replies: Mutex<std::collections::VecDeque<String>>,
    jobs: Mutex<Vec<Job>>,
}

impl Answers {
    fn new(replies: &[&str]) -> Arc<Self> {
        let answers = Self::default();
        answers
            .replies
            .lock()
            .unwrap()
            .extend(replies.iter().map(|r| r.to_string()));
        Arc::new(answers)
    }
}

#[async_trait]
impl Executor for Answers {
    async fn run(&self, job: &Job, progress: &ProgressSender) -> anyhow::Result<RunOutput> {
        let n = {
            let mut jobs = self.jobs.lock().unwrap();
            jobs.push(job.clone());
            jobs.len()
        };
        progress.send_modify(|p| p.link = Some(OUR_LINK.into()));
        Ok(RunOutput {
            reply: self.replies.lock().unwrap().pop_front().unwrap_or_default(),
            reference: Some(format!("ref-{n}")),
        })
    }
}

fn slack_mention(task: &str, thread_ts: Option<&str>) -> Mention {
    Mention {
        event_id: "Ev9".into(),
        channel: CHANNEL.into(),
        user: USER.into(),
        task: task.into(),
        ts: "1700000009.000001".into(),
        thread_ts: thread_ts.map(Into::into),
        mentions_bot: true,
    }
}

fn proactive(
    config: Arc<Config>,
    executor: Arc<dyn Executor>,
    api: Arc<dyn SlackApi>,
    store: Arc<Store>,
) -> Arc<crate::core::proactive::ProactiveRunner> {
    let executors: Executors = HashMap::from([(ExecutorKind::T3, executor)]);
    Arc::new(
        crate::test_support::proactive::runner(config, Arc::new(executors))
            .with_platform(crate::platforms::slack::SlackPosts::new(Some(api)))
            .with_store(store),
    )
}

fn schedule_into_channel(config: &mut Config, name: &str) {
    config.schedules.push(
        toml::from_str(&format!(
            "name = \"{name}\"\nslack_channel_id = \"{CHANNEL}\"\nat = \"08:00\"\nprompt = \"look\""
        ))
        .unwrap(),
    );
}

#[tokio::test]
async fn a_slack_schedule_posts_once_and_a_mention_in_its_thread_continues_it() {
    let mut config = bot_config(ConversationMode::Continue);
    schedule_into_channel(&mut config, "check");
    let config = Arc::new(config);
    let executor = Answers::new(&[
        "Started.\nFOLLOW_UP_IN: 2h | look again",
        "CI is red on main.",
        "It is green again.",
        "Back to my own work.",
    ]);
    let api = FakeApi::new(SOCKET_URL);
    let store = Arc::new(Store::open_in_memory().unwrap());
    let executors: Executors =
        HashMap::from([(ExecutorKind::T3, executor.clone() as Arc<dyn Executor>)]);
    let bot = SlackBot {
        config: config.clone(),
        executors: Arc::new(executors),
        store: store.clone(),
        batches: Batches::new(Arc::new(ConversationLocks::default())),
        platform: Slack { api: api.clone() },
    };
    // The owner's own channel conversation, with a pending follow-up.
    bot.handle(admitted(slack_mention("my task", None))).await;
    let owner_follow_up = store.follow_up("slack", CHANNEL).unwrap().unwrap();
    let before = api.posts.lock().unwrap().len();

    let runner = proactive(config.clone(), executor.clone(), api.clone(), store.clone());
    crate::events::schedule::run_once(runner, "check")
        .await
        .unwrap();

    let posts = api.posts.lock().unwrap().clone();
    assert_eq!(posts.len(), before + 1, "{posts:?}");
    let post = &posts[before];
    assert_eq!(post["channel"], CHANNEL);
    assert!(post.get("thread_ts").is_none());
    assert_eq!(post["link_names"], false);
    assert_eq!(
        post["text"],
        format!(
            "🔔 Check-in *check* in `example`\nCI is red on main.\n\n`t3` · 0:00 · <{OUR_LINK}|open in T3>"
        )
    );
    // The FakeApi answers post N with ts 1700000000.00000N.
    let thread = format!("1700000000.{:06}", before + 1);
    let at = |id: &str| {
        store
            .conversation("slack", id, std::path::Path::new("/example"))
            .unwrap()
            .map(|c| c.reference)
    };
    assert_eq!(at(&format!("{CHANNEL}:{thread}")).as_deref(), Some("ref-2"));
    // The owner's conversation and its follow-up are untouched.
    assert_eq!(at(CHANNEL).as_deref(), Some("ref-1"));
    assert_eq!(
        store.follow_up("slack", CHANNEL).unwrap(),
        Some(owner_follow_up)
    );

    // A mention in the check-in's thread continues the check-in's run ...
    bot.handle(admitted(slack_mention("is it still red?", Some(&thread))))
        .await;
    // ... and a plain mention in the channel the owner's own.
    bot.handle(admitted(slack_mention("and mine?", None))).await;
    let jobs = executor.jobs.lock().unwrap().clone();
    assert_eq!(jobs.len(), 4);
    assert_eq!(jobs[2].continue_from.as_deref(), Some("ref-2"));
    assert_eq!(jobs[2].prompt, "is it still red?");
    assert_eq!(jobs[3].continue_from.as_deref(), Some("ref-1"));
    let last = api.posts.lock().unwrap().clone();
    assert!(last.iter().any(|p| p["thread_ts"] == thread.as_str()));
}

#[tokio::test]
async fn two_schedules_into_one_slack_channel_at_once_get_two_threads() {
    let mut config = bot_config(ConversationMode::Continue);
    schedule_into_channel(&mut config, "one");
    schedule_into_channel(&mut config, "two");
    let config = Arc::new(config);
    let executor = Answers::new(&["first finding", "second finding"]);
    let api = FakeApi::new(SOCKET_URL);
    let store = Arc::new(Store::open_in_memory().unwrap());
    let runner = proactive(config, executor.clone(), api.clone(), store.clone());
    let (a, b) = tokio::join!(
        crate::events::schedule::run_once(runner.clone(), "one"),
        crate::events::schedule::run_once(runner.clone(), "two")
    );
    a.unwrap();
    b.unwrap();
    let posts = api.posts.lock().unwrap().clone();
    assert_eq!(posts.len(), 2);
    let mut refs = Vec::new();
    for n in 1..=2 {
        let key = format!("{CHANNEL}:1700000000.{n:06}");
        let run = store
            .conversation("slack", &key, std::path::Path::new("/example"))
            .unwrap()
            .unwrap();
        refs.push(run.reference);
    }
    refs.sort();
    assert_eq!(refs, vec!["ref-1", "ref-2"], "each thread has its own run");
    assert!(
        store
            .conversation("slack", CHANNEL, std::path::Path::new("/example"))
            .unwrap()
            .is_none(),
        "the channel's conversation is not touched"
    );
}

#[tokio::test]
async fn a_slack_thread_follow_up_that_cannot_be_posted_is_logged_once_and_cleared() {
    use crate::core::followup::{self, Fired, Firing};
    let thread = "1700000001.000001";
    let key = format!("{CHANNEL}:{thread}");
    let config = Arc::new(bot_config(ConversationMode::Continue));
    let executor = Answers::new(&["Started.\nFOLLOW_UP_IN: 1h | look", "Done."]);
    let executors: Arc<Executors> = Arc::new(HashMap::from([(
        ExecutorKind::T3,
        executor.clone() as Arc<dyn Executor>,
    )]));
    let api = FakeApi::new(SOCKET_URL);
    let store = Arc::new(Store::open_in_memory().unwrap());
    let locks = Arc::new(ConversationLocks::default());
    let bot = SlackBot {
        config: config.clone(),
        executors: executors.clone(),
        store: store.clone(),
        batches: Batches::new(locks.clone()),
        platform: Slack { api: api.clone() },
    };
    bot.handle(admitted(slack_mention("start", Some(thread))))
        .await;
    let row = store.follow_up("slack", &key).unwrap().unwrap();
    let due = row.due_at + 60;
    let firing = Firing {
        config: config.clone(),
        store: store.clone(),
        locks,
        executors,
        clock: followup::Clock {
            now: Arc::new(move || due),
            local: |unix| {
                chrono::DateTime::from_timestamp(unix, 0)
                    .unwrap()
                    .naive_utc()
            },
            from_local: |local| Some(local.and_utc().timestamp()),
        },
    };
    let Fired::Post(fired) = firing
        .fire_on(&SlackPosts::new(None), row.clone())
        .await
        .unwrap()
    else {
        panic!("expected a post");
    };
    // The thread is gone: Slack answers the next post with an error.
    let attempts = api.attempts.lock().unwrap().len();
    *api.limit_attempt.lock().unwrap() = Some((attempts, Duration::from_secs(1)));
    SlackPosts::new(Some(api.clone()))
        .post_fired(&row, "test", &fired)
        .await;
    assert_eq!(
        api.attempts.lock().unwrap().len(),
        attempts + 1,
        "one attempt, no retry loop"
    );
    assert!(store.follow_up("slack", &key).unwrap().is_none(), "cleared");
    let again = followup::candidates_on(
        Platform::SLACK,
        &store,
        &config.follow_ups,
        &firing.clock,
        &std::collections::HashSet::new(),
    )
    .unwrap();
    assert!(again.is_empty(), "nothing fires again");
}

/// Issue #26's probe: a reply in the thread of a proactive message whose
/// later parts are still being posted continues the proactive run, and
/// finishing the post leaves the reply's run alone.
#[tokio::test]
async fn a_reply_while_a_split_proactive_post_is_still_posting_continues_its_run() {
    #[derive(Default)]
    struct HoldSecond {
        posts: Mutex<Vec<Value>>,
        release: Notify,
    }
    #[async_trait]
    impl SlackApi for HoldSecond {
        async fn open_connection(&self) -> anyhow::Result<String> {
            unreachable!()
        }
        async fn bot_user_id(&self) -> anyhow::Result<String> {
            unreachable!()
        }
        async fn post(&self, body: Value) -> anyhow::Result<String> {
            let n = {
                let mut posts = self.posts.lock().unwrap();
                posts.push(body);
                posts.len()
            };
            if n == 2 {
                self.release.notified().await;
            }
            Ok(format!("1700000100.{n:06}"))
        }
        async fn update(&self, _body: Value) -> anyhow::Result<()> {
            Ok(())
        }
        async fn delete(&self, _c: &str, _t: &str) -> anyhow::Result<()> {
            Ok(())
        }
    }
    let held = Arc::new(HoldSecond::default());
    let api = FakeApi::new(SOCKET_URL);
    let executor = Arc::new(FakeExecutor::default());
    let bot = Arc::new(bot_with(api.clone(), executor.clone()));
    let runner = proactive(
        bot.config.clone(),
        executor.clone(),
        held.clone(),
        bot.store.clone(),
    );
    // A notice Slack posts in two parts.
    let text = format!("{}\npart 2", "x".repeat(MESSAGE_LIMIT - 1));
    let message = crate::core::proactive::Message {
        body: crate::core::proactive::Body::Notice(crate::core::proactive::Rich::new().text(text)),
        run: Some((
            Conversation {
                executor: ExecutorKind::T3,
                reference: "proactive-ref".into(),
            },
            "/example".into(),
        )),
    };
    let posting = tokio::spawn({
        let runner = runner.clone();
        async move {
            let destination = crate::core::config::Destination::Slack(CHANNEL.into());
            runner.post(&destination, "test", &message).await;
        }
    });
    let thread = "1700000100.000001";
    let key = format!("{CHANNEL}:{thread}");
    let stored = || {
        bot.store
            .conversation("slack", &key, std::path::Path::new("/example"))
            .unwrap()
            .map(|c| c.reference)
    };
    until("the thread's conversation", || {
        stored().as_deref() == Some("proactive-ref")
    })
    .await;
    // The second part is held while posting.
    until("the second part", || held.posts.lock().unwrap().len() == 2).await;

    let mut event = mention_event("and now?", "1700000101.000001");
    event["thread_ts"] = json!(thread);
    let config = slack_config(Some(TEAM), ConversationMode::Continue);
    let mention = filter(&envelope("e", "EvT", event), &config).unwrap();
    bot.handle(admitted(mention)).await;
    assert_eq!(
        executor.jobs.lock().unwrap()[0].continue_from.as_deref(),
        Some("proactive-ref")
    );
    assert_eq!(stored().as_deref(), Some("ref-1"));

    held.release.notify_one();
    posting.await.unwrap();
    assert_eq!(stored().as_deref(), Some("ref-1"), "the reply's run stays");
}

#[tokio::test]
async fn proactive_slack_posts_escape_hostile_text_split_and_are_paced() {
    use crate::core::proactive::{Message, Rich, run_proactive_job};
    let api = FakeApi::new(SOCKET_URL);
    let clock = Arc::new(FakeClock::default());
    *api.clock.lock().unwrap() = Some(clock.clone());
    // The first post is rate limited for 3 seconds.
    *api.limit_attempt.lock().unwrap() = Some((0, Duration::from_secs(3)));
    let paced: Arc<dyn SlackApi> = Arc::new(Paced::new(api.clone(), clock.clone()));
    let long = format!("{HOSTILE}\n{}", "word ".repeat(1_500));
    let executor = Answers::new(&[&long]);
    let store = Arc::new(Store::open_in_memory().unwrap());
    let runner = proactive(
        Arc::new(bot_config(ConversationMode::Continue)),
        executor.clone(),
        paced,
        store,
    );
    let job = Job {
        project: "/example".into(),
        prompt: "triage".into(),
        title: "t".into(),
        worktree: None,
        continue_from: None,
    };
    let header = Rich::new()
        .text(format!("📝 New issue #1 in owner/name: {HOSTILE}"))
        .text(" · ")
        .link("https://github.com/owner/name/issues/1");
    let crate::core::proactive::Outcome::Report(message) =
        run_proactive_job(&job, ExecutorKind::T3, executor.as_ref(), &header, &header).await
    else {
        panic!("expected a report");
    };
    let destination = crate::core::config::Destination::Slack(CHANNEL.into());
    runner.post(&destination, "test", &message).await;
    // A notice (skipped events, a failing poll) is escaped the same way.
    let notice = Message::notice(&Rich::new().text(HOSTILE));
    runner.post(&destination, "test", &notice).await;

    let posts = api.posts.lock().unwrap().clone();
    assert!(posts.len() >= 3, "the long answer is split");
    for post in &posts {
        let text = post["text"].as_str().unwrap();
        assert!(text.chars().count() <= MESSAGE_LIMIT);
        let rest = without_our_link(post).replace("<https://github.com/owner/name/issues/1>", "");
        assert!(!rest.contains('<'), "{rest}");
        assert!(!rest.contains('>'), "{rest}");
        assert!(!text.contains("-# "), "no Discord footer on Slack");
        assert!(!text.contains("ref-1"), "no run reference in the text");
    }
    assert!(
        posts[0]["text"]
            .as_str()
            .unwrap()
            .starts_with("📝 New issue #1")
    );
    assert_eq!(
        api.attempts.lock().unwrap().len(),
        posts.len() + 1,
        "the rate-limited post was tried again"
    );
    assert!(
        clock
            .sleeps
            .lock()
            .unwrap()
            .contains(&Duration::from_secs(3))
    );
}

#[tokio::test]
async fn follow_ups_work_in_a_slack_thread_from_directive_to_fired_post() {
    use crate::core::followup::{self, Fired, Firing};
    use std::sync::atomic::AtomicI64;

    let thread = "1700000001.000001";
    let key = format!("{CHANNEL}:{thread}");
    let config = Arc::new(bot_config(ConversationMode::Continue));
    let executor = Answers::new(&[
        "Deploy started.\nFOLLOW_UP_IN: 2h | check the deploy <!channel>",
        "The deploy <!here> finished.",
    ]);
    let executors: Executors =
        HashMap::from([(ExecutorKind::T3, executor.clone() as Arc<dyn Executor>)]);
    let executors = Arc::new(executors);
    let api = FakeApi::new(SOCKET_URL);
    let store = Arc::new(Store::open_in_memory().unwrap());
    let locks = Arc::new(ConversationLocks::default());
    let bot = SlackBot {
        config: config.clone(),
        executors: executors.clone(),
        store: store.clone(),
        batches: Batches::new(locks.clone()),
        platform: Slack { api: api.clone() },
    };

    // 1. A mention in a thread: the new run learns the directive; the
    // answer's directive is stripped, stored and shown in the last line.
    bot.handle(admitted(slack_mention("deploy it", Some(thread))))
        .await;
    assert!(
        executor.jobs.lock().unwrap()[0]
            .prompt
            .contains("FOLLOW_UP_IN")
    );
    let answer = api.posts.lock().unwrap().last().unwrap().clone();
    let text = answer["text"].as_str().unwrap();
    assert_eq!(answer["thread_ts"], thread);
    assert!(!text.contains("FOLLOW_UP_IN"), "{text}");
    assert!(
        text.ends_with("· ⏰ follow-up in 2h: check the deploy &lt;!channel&gt;"),
        "{text}"
    );
    let row = store.follow_up("slack", &key).unwrap().unwrap();
    assert_eq!((row.channel_id, row.route_channel_id), (0, 0));
    assert_eq!(row.run.reference, "ref-1");
    assert!(SlackPosts::new(None).follow_up_place(&row));

    // 2. Not yet due; then due: it continues the run in the thread.
    let now = Arc::new(AtomicI64::new(row.due_at - 60));
    let clock_now = now.clone();
    let firing = Firing {
        config: config.clone(),
        store: store.clone(),
        locks,
        executors,
        clock: followup::Clock {
            now: Arc::new(move || clock_now.load(Ordering::SeqCst)),
            local: |unix| {
                chrono::DateTime::from_timestamp(unix, 0)
                    .unwrap()
                    .naive_utc()
            },
            from_local: |local| Some(local.and_utc().timestamp()),
        },
    };
    let none = std::collections::HashSet::new();
    let due = |store: &Store| {
        followup::candidates_on(
            Platform::SLACK,
            store,
            &config.follow_ups,
            &firing.clock,
            &none,
        )
        .unwrap()
    };
    assert!(due(&store).is_empty());
    now.store(row.due_at + 60, Ordering::SeqCst);
    let due = due(&store);
    assert_eq!(due, vec![row.clone()]);
    let Fired::Post(fired) = firing
        .fire_on(&SlackPosts::new(None), row.clone())
        .await
        .unwrap()
    else {
        panic!("expected a post");
    };
    let messages = crate::test_support::proactive::slack_fired(&fired);
    let jobs = executor.jobs.lock().unwrap().clone();
    assert_eq!(jobs[1].continue_from.as_deref(), Some("ref-1"));
    assert!(jobs[1].prompt.contains("check the deploy"));
    assert_eq!(
        messages,
        vec![format!(
            "⏰ Follow-up in `example`\nThe deploy &lt;!here&gt; finished.\n\n`t3` · 0:00 · <{OUR_LINK}|open in T3>"
        )]
    );
    SlackPosts::new(Some(api.clone()))
        .post_fired(&row, "test", &fired)
        .await;
    let posted = api.posts.lock().unwrap().last().unwrap().clone();
    assert_eq!(posted["channel"], CHANNEL);
    assert_eq!(posted["thread_ts"], thread);
    // Fired once: the row is gone, the run moved on.
    assert!(store.follow_up("slack", &key).unwrap().is_none());
    let stored = store
        .conversation("slack", &key, std::path::Path::new("/example"))
        .unwrap()
        .unwrap();
    assert_eq!(stored.reference, "ref-2");
}

#[tokio::test]
async fn a_slack_follow_up_is_dropped_when_its_key_or_run_does_not_match_and_new_clears_it() {
    use crate::core::followup::{self, Fired};
    let config = Arc::new(bot_config(ConversationMode::Continue));
    let executor = Answers::new(&["Started.\nFOLLOW_UP_IN: 1h | look"]);
    let executors: Executors =
        HashMap::from([(ExecutorKind::T3, executor.clone() as Arc<dyn Executor>)]);
    let api = FakeApi::new(SOCKET_URL);
    let store = Arc::new(Store::open_in_memory().unwrap());
    let bot = SlackBot {
        config: config.clone(),
        executors: Arc::new(executors),
        store: store.clone(),
        batches: Batches::new(Arc::new(ConversationLocks::default())),
        platform: Slack { api: api.clone() },
    };
    bot.handle(admitted(slack_mention("start", None))).await;
    let row = store.follow_up("slack", CHANNEL).unwrap().unwrap();

    // A key that is not a channel (or channel and thread), or a row that
    // names a channel id, has no place.
    for (key, channel_id) in [
        ("general", 0),
        ("C0EXAMPLE01:not-a-ts", 0),
        ("C0EXAMPLE01:1.2:3", 0),
        (CHANNEL, 5),
    ] {
        let mut bad = row.clone();
        bad.conversation_id = key.into();
        bad.channel_id = channel_id;
        assert!(!SlackPosts::new(None).follow_up_place(&bad), "{key}");
    }
    let mut bad = row.clone();
    bad.channel_id = 5;
    store.set_follow_up("slack", &bad).unwrap();
    let firing = followup::Firing {
        config: config.clone(),
        store: store.clone(),
        locks: Arc::new(ConversationLocks::default()),
        executors: Arc::new(HashMap::new()),
        clock: followup::Clock::system(),
    };
    assert!(matches!(
        firing.fire_on(&SlackPosts::new(None), bad).await.unwrap(),
        Fired::Dropped(_)
    ));
    assert!(store.follow_up("slack", CHANNEL).unwrap().is_none());

    // `new` clears a pending follow-up.
    store.set_follow_up("slack", &row).unwrap();
    bot.handle(admitted(slack_mention("new", None))).await;
    assert!(store.follow_up("slack", CHANNEL).unwrap().is_none());
}

#[tokio::test]
async fn a_store_that_cannot_be_opened_keeps_check_ins_and_comes_back_without_a_restart() {
    // The store's folder is a file, so the store cannot be opened.
    let dir = tempfile::tempdir().unwrap();
    let blocker = dir.path().join("state");
    std::fs::write(&blocker, "not a folder").unwrap();
    let store = Arc::new(Store::open_or_unavailable(&blocker.join("state.db")));
    assert!(!store.is_open());

    let mut config = bot_config(ConversationMode::Continue);
    schedule_into_channel(&mut config, "check");
    let config = Arc::new(config);
    let executor = Answers::new(&[
        "CI is red on main.",
        "first answer\nFOLLOW_UP_IN: 2h | look again",
        "second answer",
        "third answer",
        "fourth answer",
    ]);
    let api = FakeApi::new(SOCKET_URL);
    let bot = SlackBot {
        config: config.clone(),
        executors: Arc::new(HashMap::from([(
            ExecutorKind::T3,
            executor.clone() as Arc<dyn Executor>,
        )])),
        store: store.clone(),
        batches: Batches::new(Arc::new(ConversationLocks::default())),
        platform: Slack { api: api.clone() },
    };

    // The scheduled check-in still runs and posts.
    let runner = proactive(config.clone(), executor.clone(), api.clone(), store.clone());
    crate::events::schedule::run_once(runner, "check")
        .await
        .unwrap();
    let posts = texts(&api);
    assert_eq!(posts.len(), 1, "{posts:?}");
    assert!(posts[0].starts_with("🔔 Check-in *check*"), "{posts:?}");

    // Every mention starts a fresh run, and the answer says why.
    bot.handle(admitted(slack_mention("first", None))).await;
    bot.handle(admitted(slack_mention("second", None))).await;
    let jobs = executor.jobs.lock().unwrap().clone();
    assert_eq!(jobs[1].continue_from, None);
    assert_eq!(jobs[2].continue_from, None);
    let answer = |prefix: &str| {
        texts(&api)
            .into_iter()
            .find(|text| text.starts_with(prefix))
            .unwrap_or_else(|| panic!("no answer `{prefix}`"))
    };
    let first = answer("first answer");
    println!("answer without a store: {first}");
    assert!(
        first.contains("follow-up not scheduled: the state store is unavailable"),
        "{first}"
    );
    assert!(first.contains(&format!(" · {MEMORY_OFF_NOTE}")), "{first}");
    assert!(answer("second answer").ends_with(MEMORY_OFF_NOTE));

    // The folder becomes usable; the retry opens the store in place.
    std::fs::remove_file(&blocker).unwrap();
    assert!(store.try_reopen());
    bot.handle(admitted(slack_mention("third", None))).await;
    let third = answer("third answer");
    assert!(!third.contains(MEMORY_OFF_NOTE), "{third}");
    // The next mention is remembered and continued.
    bot.handle(admitted(slack_mention("fourth", None))).await;
    let jobs = executor.jobs.lock().unwrap().clone();
    assert_eq!(jobs[3].continue_from, None);
    assert_eq!(jobs[4].continue_from.as_deref(), Some("ref-4"));
    assert_eq!(stored_reference(&bot).as_deref(), Some("ref-5"));
}
