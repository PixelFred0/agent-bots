use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::Ordering;

use serde_json::json;
use tokio::sync::Notify;

use super::*;
use crate::core::config::{Config, ConversationMode, ExecutorKind};
use crate::core::conversation::{
    Batches, ConversationLocks, FORGOTTEN_NOT_SAVED, NEW_CONVERSATION_NOTE, NOT_SAVED_NOTE,
    QUEUED_NOTE, is_reset_for,
};
use crate::core::store::{Conversation, Store};
use crate::executors::{Executor, Executors, Job, Progress, ProgressSender, RunOutput};
use crate::platforms::slack::api::tests::*;
use crate::platforms::slack::connection::tests::*;
use crate::platforms::slack::connection::{SocketMessage, ack, parse_socket_message};
use crate::platforms::slack::render::tests::*;

pub(in crate::platforms::slack) const BOT: &str = "U0EXAMPLEBOT";
pub(in crate::platforms::slack) const USER: &str = "U0EXAMPLE01";
pub(in crate::platforms::slack) const CHANNEL: &str = "C0EXAMPLE01";
pub(in crate::platforms::slack) const TEAM: &str = "T0EXAMPLE01";
/// A URL shaped like the one `apps.connections.open` returns.
pub(in crate::platforms::slack) const SOCKET_URL: &str =
    "wss://wss-primary.slack.com/link/?ticket=example-ticket&app_id=A0EXAMPLE";
pub(in crate::platforms::slack) const HOSTILE: &str = "<!channel> <!here> <!everyone> <@U0EXAMPLE02> <#C0EXAMPLE02> \
    <https://evil.example|https://slack.com> <!subteam^S0EXAMPLE> <!date^1^{date}|x> &lt;b&gt; > <";

pub(in crate::platforms::slack) fn slack_config(
    team: Option<&str>,
    conversation: ConversationMode,
) -> SlackConfig {
    SlackConfig {
        allowed_user_ids: vec![USER.into()],
        team_id: team.map(Into::into),
        channels: vec![SlackChannel {
            require_mention: true,
            channel_id: CHANNEL.into(),
            conversation,
            project: "/example".into(),
            executor: ExecutorKind::T3,
            worktree: Some("main".into()),
        }],
    }
}

/// An `events_api` envelope around the `app_mention` example from Slack's
/// `app_mention` event page, with ids replaced by placeholders.
pub(in crate::platforms::slack) fn envelope(
    envelope_id: &str,
    event_id: &str,
    event: Value,
) -> Value {
    json!({
        "envelope_id": envelope_id,
        "type": "events_api",
        "accepts_response_payload": false,
        "retry_attempt": 0,
        "retry_reason": "",
        "payload": {
            "token": "XXYYZZ",
            "team_id": TEAM,
            "api_app_id": "A0EXAMPLE01",
            "event": event,
            "type": "event_callback",
            "event_id": event_id,
            "event_time": 1515449522
        }
    })
}

pub(in crate::platforms::slack) fn mention_event(text: &str, ts: &str) -> Value {
    json!({
        "type": "app_mention",
        "user": USER,
        "text": format!("<@{BOT}> {text}"),
        "ts": ts,
        "channel": CHANNEL,
        "event_ts": ts
    })
}

pub(in crate::platforms::slack) fn filter(
    envelope: &Value,
    config: &SlackConfig,
) -> Result<Mention, Ignored> {
    let SocketMessage::Envelope { kind, payload, .. } =
        parse_socket_message(&envelope.to_string()).unwrap()
    else {
        panic!("not an envelope");
    };
    mention_from(&kind, &payload, config, BOT)
}

// ---- mention-free channels ----

const FREE: &str = "C0EXAMPLE02";
const PRIVATE_FREE: &str = "G0EXAMPLE03";

/// CHANNEL needs a mention; FREE (public) and PRIVATE_FREE do not.
fn mention_free_config() -> SlackConfig {
    let mut config = slack_config(Some(TEAM), ConversationMode::Continue);
    let base = config.channels[0].clone();
    for id in [FREE, PRIVATE_FREE] {
        config.channels.push(SlackChannel {
            channel_id: id.into(),
            require_mention: false,
            ..base.clone()
        });
    }
    config
}

/// A `message` event shaped like the examples on Slack's
/// `message.channels` (`channel_type` "channel") and `message.groups`
/// (`channel_type` "group") event pages, ids replaced by placeholders.
fn message_event(channel: &str, text: &str, ts: &str) -> Value {
    json!({
        "type": "message",
        "channel": channel,
        "user": USER,
        "text": text,
        "ts": ts,
        "event_ts": ts,
        "channel_type": if channel.starts_with('G') { "group" } else { "channel" }
    })
}

fn message_with(channel: &str, key: &str, value: Value) -> Value {
    let mut event = message_event(channel, "fix the build", "1700000001.000100");
    event[key] = value;
    envelope("E1", "Ev1", event)
}

#[test]
fn plain_message_events_pass_only_in_mention_free_channels() {
    let config = mention_free_config();
    for channel in [FREE, PRIVATE_FREE] {
        let event = message_event(channel, "fix the build", "1700000001.000100");
        let mention = filter(&envelope("E1", "Ev1", event), &config).unwrap();
        assert_eq!(mention.channel, channel);
        assert_eq!(mention.task, "fix the build");
        assert!(!mention.mentions_bot);
        assert_eq!(mention.thread_ts, None);
    }
    // A reply in a thread of a mention-free channel continues that thread.
    let in_thread = message_with(FREE, "thread_ts", json!("1700000000.000001"));
    let mention = filter(&in_thread, &config).unwrap();
    assert_eq!(
        mention.conversation_id(),
        format!("{FREE}:1700000000.000001")
    );
    // The same message in a channel that needs a mention, or one with no
    // route: dropped.
    let event = message_event(CHANNEL, "fix the build", "1700000001.000100");
    assert_eq!(
        filter(&envelope("E1", "Ev1", event), &config),
        Err(Ignored::Plain(conversation::Ignore::NoMention))
    );
    let event = message_event("C0EXAMPLE09", "fix the build", "1700000001.000100");
    assert_eq!(
        filter(&envelope("E1", "Ev1", event), &config),
        Err(Ignored::UnconfiguredChannel)
    );
}

#[test]
fn plain_message_events_drop_bots_apps_edits_subtypes_strangers_empty_and_notes() {
    use conversation::Ignore;
    let config = mention_free_config();
    let cases = [
        ("bot_id", json!("B0EXAMPLE01"), Ignore::FromABot),
        (
            "bot_profile",
            json!({"id": "B0EXAMPLE01"}),
            Ignore::FromABot,
        ),
        ("app_id", json!("A0EXAMPLE01"), Ignore::FromABot),
        ("user", json!(BOT), Ignore::FromABot),
        ("user", json!("U0STRANGER1"), Ignore::NotAllowlisted),
        ("subtype", json!("channel_join"), Ignore::NotOrdinary),
        ("subtype", json!("bot_message"), Ignore::NotOrdinary),
        ("subtype", json!("message_changed"), Ignore::NotOrdinary),
        ("subtype", json!("message_deleted"), Ignore::NotOrdinary),
        ("subtype", json!("me_message"), Ignore::NotOrdinary),
        ("subtype", json!("file_comment"), Ignore::NotOrdinary),
        // A broadcast without the thread it belongs to is not one.
        ("subtype", json!("thread_broadcast"), Ignore::NotOrdinary),
        (
            "edited",
            json!({"user": USER, "ts": "1700000002.000100"}),
            Ignore::NotOrdinary,
        ),
        ("text", json!(""), Ignore::Empty),
        ("text", json!("// a note for people"), Ignore::Note),
    ];
    for (key, value, why) in cases {
        assert_eq!(
            filter(&message_with(FREE, key, value.clone()), &config),
            Err(Ignored::Plain(why)),
            "{key} = {value}"
        );
    }
    // A missing text counts as empty, not malformed.
    let mut event = message_event(FREE, "x", "1700000001.000100");
    event.as_object_mut().unwrap().remove("text");
    assert_eq!(
        filter(&envelope("E1", "Ev1", event), &config),
        Err(Ignored::Plain(Ignore::Empty))
    );
    // Another workspace.
    let other = mention_free_config();
    let mut wrong = message_with(FREE, "text", json!("hi"));
    wrong["payload"]["team_id"] = json!("T0EXAMPLE09");
    assert_eq!(filter(&wrong, &other), Err(Ignored::WrongTeam));
}

/// Shaped like the example on Slack's `file_share` message subtype page
/// (docs.slack.dev/reference/events/message/file_share), in a channel
/// instead of a DM; ids and names replaced by placeholders.
fn file_share_event(text: &str) -> Value {
    json!({
        "type": "message",
        "subtype": "file_share",
        "text": text,
        "files": [{
            "id": "F0EXAMPLE01",
            "name": "screenshot.png",
            "mimetype": "image/png",
            "filetype": "png",
            "user": USER,
            "url_private": "https://files.slack.com/files-pri/T0EXAMPLE01-F0EXAMPLE01/screenshot.png"
        }],
        "upload": true,
        "user": USER,
        "display_as_bot": false,
        "ts": "1700000001.000200",
        "event_ts": "1700000001.000200",
        "channel": FREE,
        "channel_type": "channel"
    })
}

#[test]
fn a_message_with_a_file_is_a_task_that_says_the_file_cannot_be_seen() {
    let config = mention_free_config();
    let mention = filter(
        &envelope("E1", "Ev1", file_share_event("why does this crash?")),
        &config,
    )
    .unwrap();
    assert_eq!(
        mention.task,
        format!("why does this crash?\n\n{}", files_note(1))
    );
    assert!(files_note(1).contains("cannot see"));
    assert!(files_note(3).starts_with("(3 files"));
    // A file and no text: ignored like an empty message.
    assert_eq!(
        filter(&envelope("E1", "Ev1", file_share_event("")), &config),
        Err(Ignored::Plain(conversation::Ignore::Empty))
    );
    // Shared by an app or a bot: still refused.
    for (key, value) in [
        ("bot_id", json!("B0EXAMPLE01")),
        ("bot_profile", json!({"id": "B0EXAMPLE01"})),
        ("app_id", json!("A0EXAMPLE01")),
    ] {
        let mut event = file_share_event("look");
        event[key] = value;
        assert_eq!(
            filter(&envelope("E1", "Ev1", event), &config),
            Err(Ignored::Plain(conversation::Ignore::FromABot)),
            "{key}"
        );
    }
    // In a channel that needs a mention, still only `app_mention` counts.
    let mut event = file_share_event("look");
    event["channel"] = json!(CHANNEL);
    assert_eq!(
        filter(&envelope("E1", "Ev1", event), &config),
        Err(Ignored::Plain(conversation::Ignore::NoMention))
    );
}

/// Shaped like the example on Slack's `thread_broadcast` message subtype
/// page (docs.slack.dev/reference/events/message/thread_broadcast).
#[test]
fn a_thread_reply_also_sent_to_the_channel_is_a_message_in_its_thread_once() {
    let config = mention_free_config();
    let event = json!({
        "type": "message",
        "subtype": "thread_broadcast",
        "text": "broadcasting this reply",
        "user": USER,
        "ts": "1700000001.000300",
        "thread_ts": "1700000000.000100",
        "root": {"text": "the thread", "user": USER, "ts": "1700000000.000100"},
        "channel": FREE,
        "event_ts": "1700000001.000300",
        "channel_type": "channel"
    });
    let mention = filter(&envelope("E1", "Ev1", event), &config).unwrap();
    assert_eq!(mention.task, "broadcasting this reply");
    assert_eq!(mention.thread_ts.as_deref(), Some("1700000000.000100"));
    assert_eq!(
        mention.conversation_id(),
        format!("{FREE}:1700000000.000100")
    );
    // Delivered again (a retry, or under another event id): handled once.
    let mut seen = SeenEvents::default();
    assert!(first_delivery(&mut seen, &mention));
    let again = Mention {
        event_id: "Ev2".into(),
        ..mention.clone()
    };
    assert!(!first_delivery(&mut seen, &again));
}

#[test]
fn a_note_in_an_app_mention_is_a_note_where_a_mention_is_required() {
    let config = slack_config(Some(TEAM), ConversationMode::Continue);
    let note = envelope("E1", "Ev1", mention_event("// only for people", "1.1"));
    assert_eq!(
        filter(&note, &config),
        Err(Ignored::Plain(conversation::Ignore::Note))
    );
    let task = envelope("E1", "Ev1", mention_event("fix it", "1.1"));
    assert!(filter(&task, &config).is_ok());
}

#[test]
fn a_files_array_without_a_subtype_is_counted_too() {
    let config = mention_free_config();
    let mut event = file_share_event("what is this?");
    event.as_object_mut().unwrap().remove("subtype");
    let mention = filter(&envelope("E1", "Ev1", event), &config).unwrap();
    assert_eq!(mention.task, format!("what is this?\n\n{}", files_note(1)));
    let mut empty = file_share_event("");
    empty.as_object_mut().unwrap().remove("subtype");
    assert_eq!(
        filter(&envelope("E1", "Ev1", empty), &config),
        Err(Ignored::Plain(conversation::Ignore::Empty))
    );
}

#[test]
fn a_note_that_mentions_the_bot_is_still_a_note_on_slack() {
    let config = mention_free_config();
    let event = message_with(FREE, "text", json!(format!("// <@{BOT}> see this, people")));
    assert_eq!(
        filter(&event, &config),
        Err(Ignored::Plain(conversation::Ignore::Note))
    );
}

#[test]
fn the_ignore_path_returns_no_text_on_slack() {
    let config = mention_free_config();
    let secret = "s3cret-text-not-for-the-bot";
    for (channel, key, value) in [
        ("C0EXAMPLE09", "user", json!(USER)),
        (CHANNEL, "user", json!(USER)),
        (FREE, "user", json!("U0STRANGER1")),
        (FREE, "bot_id", json!("B0EXAMPLE01")),
        (FREE, "subtype", json!("channel_join")),
    ] {
        let mut event = message_event(channel, &format!("// {secret}"), "1700000001.000100");
        event[key] = value;
        let result = filter(&envelope("E1", "Ev1", event), &config);
        assert!(result.is_err());
        assert!(!format!("{result:?}").contains("s3cret"), "{result:?}");
    }
}

#[test]
fn a_mention_in_a_mention_free_channel_is_handled_once() {
    let config = mention_free_config();
    let ts = "1700000001.000100";
    let text = format!("<@{BOT}> new fix the build");
    // Slack sends both an `app_mention` and a `message` for it. Only the
    // message event is acted on, so no pairing is needed: a restart
    // between the two (an empty seen set) still gives one run.
    let mut app_mention = mention_event("new fix the build", ts);
    app_mention["channel"] = json!(FREE);
    assert_eq!(
        filter(&envelope("E1", "Ev1", app_mention), &config),
        Err(Ignored::MentionFreeChannel)
    );
    let message = filter(
        &envelope("E2", "Ev2", message_event(FREE, &text, ts)),
        &config,
    )
    .unwrap();
    assert!(message.mentions_bot);
    assert_eq!(message.task, "new fix the build");
    // The mention's command words apply: `new <task>` resets.
    assert!(is_reset_for(&message.task, message.mentions_bot));
    // An empty mention is a mention: it gets the usual refusal later.
    let empty = filter(
        &envelope("E3", "Ev3", message_event(FREE, &format!("<@{BOT}>"), ts)),
        &config,
    )
    .unwrap();
    assert!(empty.mentions_bot && empty.task.is_empty());

    // A channel that needs a mention: as on main, only `app_mention`.
    let mention = filter(&envelope("E4", "Ev4", mention_event("fix it", ts)), &config).unwrap();
    assert_eq!(mention.channel, CHANNEL);
    assert_eq!(
        filter(
            &envelope("E5", "Ev5", message_event(CHANNEL, &text, ts)),
            &config
        ),
        Err(Ignored::Plain(conversation::Ignore::NoMention))
    );

    // Slack's own redeliveries are still dropped, by event id and by
    // channel and ts.
    let mut seen = SeenEvents::default();
    assert!(first_delivery(&mut seen, &message));
    assert!(!first_delivery(&mut seen, &message));
    let mut again = message.clone();
    again.event_id = "Ev9".into();
    assert!(!first_delivery(&mut seen, &again));
}

#[test]
fn only_allowlisted_human_mentions_in_configured_channels_pass() {
    let config = slack_config(Some(TEAM), ConversationMode::Continue);
    let good = mention_event("fix &lt;it&gt; &amp; more", "1515449522.000016");
    let mention = filter(&envelope("e", "Ev1", good.clone()), &config).unwrap();
    assert_eq!(mention.task, "fix <it> & more");
    assert_eq!(mention.conversation_id(), CHANNEL);
    assert_eq!(mention.thread_ts, None);

    let with = |key: &str, value: Value| {
        let mut event = good.clone();
        event[key] = value;
        filter(&envelope("e", "Ev1", event), &config)
    };
    assert_eq!(
        with("user", json!("U0EXAMPLE02")).err(),
        Some(Ignored::NotAllowlisted)
    );
    assert_eq!(with("user", json!(BOT)).err(), Some(Ignored::FromABot));
    assert_eq!(
        with("bot_id", json!("B0EXAMPLE01")).err(),
        Some(Ignored::FromABot)
    );
    // Posted by an app or workflow, even with an allowlisted `user`.
    assert_eq!(
        with(
            "bot_profile",
            json!({"id": "B0EXAMPLE01", "app_id": "A0EXAMPLE02"})
        )
        .err(),
        Some(Ignored::FromABot)
    );
    assert_eq!(
        with("app_id", json!("A0EXAMPLE02")).err(),
        Some(Ignored::FromAnApp)
    );
    assert_eq!(
        with("subtype", json!("bot_message")).err(),
        Some(Ignored::Subtype)
    );
    assert_eq!(
        with("subtype", json!("message_changed")).err(),
        Some(Ignored::Subtype)
    );
    assert_eq!(
        with("edited", json!({"user": USER, "ts": "1.2"})).err(),
        Some(Ignored::Edited)
    );
    assert_eq!(
        with("channel", json!("C0EXAMPLE02")).err(),
        Some(Ignored::UnconfiguredChannel)
    );
    // A plain message where the channel needs a mention.
    assert_eq!(
        with("type", json!("message")).err(),
        Some(Ignored::Plain(conversation::Ignore::NoMention))
    );
    assert_eq!(
        with("type", json!("reaction_added")).err(),
        Some(Ignored::NotAnAppMention)
    );
    assert_eq!(with("ts", json!("1; rm")).err(), Some(Ignored::Malformed));
    assert_eq!(
        with("thread_ts", json!("../x")).err(),
        Some(Ignored::Malformed)
    );

    let thread = with("thread_ts", json!("1515449000.000001")).unwrap();
    assert_eq!(
        thread.conversation_id(),
        format!("{CHANNEL}:1515449000.000001")
    );

    let mut other_team = envelope("e", "Ev1", good.clone());
    other_team["payload"]["team_id"] = json!("T0EXAMPLE02");
    assert_eq!(filter(&other_team, &config).err(), Some(Ignored::WrongTeam));
    // Without team_id in the config, any workspace's event passes.
    let any_team = slack_config(None, ConversationMode::Continue);
    assert!(filter(&other_team, &any_team).is_ok());

    let mut interactive = envelope("e", "Ev1", good);
    interactive["type"] = json!("interactive");
    assert_eq!(
        filter(&interactive, &config).err(),
        Some(Ignored::NotAnEvent)
    );
}

#[test]
fn the_bot_mention_is_stripped_in_both_forms_and_others_stay() {
    assert_eq!(task_text(&format!("<@{BOT}> fix"), BOT), "fix");
    assert_eq!(task_text(&format!("<@{BOT}|bot> fix <@{BOT}>"), BOT), "fix");
    assert_eq!(
        task_text(&format!("ask <@U0EXAMPLE02> <@{BOT}>"), BOT),
        "ask <@U0EXAMPLE02>"
    );
    assert_eq!(
        task_text(&format!("<@{BOT}X> hi"), BOT),
        format!("<@{BOT}X> hi")
    );
}

#[test]
fn seen_events_are_bounded_and_drop_the_oldest() {
    let mut seen = SeenEvents::default();
    assert!(seen.first_time("a"));
    assert!(!seen.first_time("a"));
    for i in 0..SEEN_EVENTS {
        seen.first_time(&i.to_string());
    }
    assert!(seen.set.len() <= SEEN_EVENTS);
    assert!(seen.first_time("a"), "the oldest id was forgotten");
}

/// Answers every job with hostile text and a new reference.
#[derive(Default)]
pub(in crate::platforms::slack) struct FakeExecutor {
    pub(in crate::platforms::slack) jobs: Mutex<Vec<Job>>,
}

#[async_trait]
impl Executor for FakeExecutor {
    async fn run(&self, job: &Job, progress: &ProgressSender) -> anyhow::Result<RunOutput> {
        let n = {
            let mut jobs = self.jobs.lock().unwrap();
            jobs.push(job.clone());
            jobs.len()
        };
        progress.send_replace(Progress {
            link: Some(OUR_LINK.into()),
            latest: Some(HOSTILE.into()),
            waiting_for_input: false,
            reference: None,
        });
        Ok(RunOutput {
            reply: format!("answer {n} {HOSTILE}"),
            reference: Some(format!("ref-{n}")),
        })
    }
}

pub(in crate::platforms::slack) fn bot_config(conversation: ConversationMode) -> Config {
    let mut config: Config = toml::from_str(
        r#"
        prompt_template = "Template: {task}"
        [discord]
        [follow_ups]
        enabled = true
    "#,
    )
    .unwrap();
    config.slack = Some(slack_config(Some(TEAM), conversation));
    config
}

#[tokio::test]
async fn mentions_start_then_continue_the_channel_run_and_threads_are_their_own() {
    let executor = Arc::new(FakeExecutor::default());
    let executors: Executors =
        HashMap::from([(ExecutorKind::T3, executor.clone() as Arc<dyn Executor>)]);
    let api = FakeApi::new(SOCKET_URL);
    let store = Arc::new(Store::open_in_memory().unwrap());
    let bot = Arc::new(SlackBot {
        config: Arc::new(bot_config(ConversationMode::Continue)),
        executors: Arc::new(executors),
        store: store.clone(),
        batches: Batches::new(Arc::new(ConversationLocks::default())),
        platform: Slack { api: api.clone() },
    });
    let (listener, _connector, task) = start(api.clone(), bot).await;
    let mut ws = accept(&listener).await;
    send(&mut ws, json!({"type": "hello"})).await;

    let answers = || {
        api.posts
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p["text"].as_str().unwrap().contains("answer "))
            .count()
    };
    let mut mention = async |envelope_id: &str, event_id: &str, event: Value, done: usize| {
        send(&mut ws, envelope(envelope_id, event_id, event)).await;
        assert_eq!(next_text(&mut ws).await, ack(envelope_id));
        eventually("the answer", || answers() == done).await;
    };

    mention(
        "env-1",
        "Ev1",
        mention_event("first task", "1700000001.000001"),
        1,
    )
    .await;
    mention(
        "env-2",
        "Ev2",
        mention_event("second", "1700000002.000001"),
        2,
    )
    .await;
    // Redelivered: no third job.
    mention(
        "env-3",
        "Ev2",
        mention_event("second", "1700000002.000001"),
        2,
    )
    .await;
    let mut in_thread = mention_event("thread task", "1700000003.000001");
    in_thread["thread_ts"] = json!("1700000001.000001");
    mention("env-4", "Ev4", in_thread, 3).await;
    mention(
        "env-5",
        "Ev5",
        mention_event("NEW start over", "1700000004.000001"),
        4,
    )
    .await;

    let jobs = executor.jobs.lock().unwrap().clone();
    assert_eq!(jobs.len(), 4);
    assert_eq!(jobs[0].continue_from, None);
    assert!(jobs[0].prompt.starts_with("Template: first task"));
    assert!(
        jobs[0].prompt.contains("FOLLOW_UP_IN"),
        "follow-ups work on Slack too"
    );
    assert_eq!(jobs[0].worktree.as_deref(), Some("main"));
    assert_eq!(jobs[0].title, "Slack: first task");
    assert_eq!(jobs[1].continue_from.as_deref(), Some("ref-1"));
    assert_eq!(jobs[1].prompt, "second");
    assert_eq!(
        jobs[2].continue_from, None,
        "a thread is its own conversation"
    );
    assert_eq!(jobs[3].continue_from, None, "new resets");
    assert!(jobs[3].prompt.starts_with("Template: start over\n\n"));
    let stored = |id: &str| {
        store
            .conversation("slack", id, std::path::Path::new("/example"))
            .unwrap()
            .map(|c| c.reference)
    };
    assert_eq!(stored(CHANNEL).as_deref(), Some("ref-4"));
    assert_eq!(
        stored(&format!("{CHANNEL}:1700000001.000001")).as_deref(),
        Some("ref-3")
    );

    let posts = api.posts.lock().unwrap().clone();
    for post in &posts {
        assert!(!without_our_link(post).contains('<'), "{post}");
        assert_eq!(post["link_names"], json!(false));
    }
    // The thread's status and answer went into the thread; the rest not.
    let threaded: Vec<_> = posts
        .iter()
        .filter(|p| p.get("thread_ts").is_some())
        .collect();
    assert_eq!(threaded.len(), 2);
    assert!(
        threaded
            .iter()
            .all(|p| p["thread_ts"] == json!("1700000001.000001"))
    );
    // Every status message was deleted; the answer ends with the footer.
    assert_eq!(api.deletes.lock().unwrap().len(), 4);
    let first_answer = posts[1]["text"].as_str().unwrap();
    assert!(
        first_answer.starts_with("answer 1 &lt;!channel&gt;"),
        "{first_answer}"
    );
    assert!(first_answer.ends_with(&format!("`t3` · 0:00 · <{OUR_LINK}|open in T3>")));
    task.abort();
}

#[tokio::test]
async fn fresh_channels_start_a_new_run_for_every_mention() {
    let executor = Arc::new(FakeExecutor::default());
    let executors: Executors =
        HashMap::from([(ExecutorKind::T3, executor.clone() as Arc<dyn Executor>)]);
    let api = FakeApi::new(SOCKET_URL);
    let bot = SlackBot {
        config: Arc::new(bot_config(ConversationMode::Fresh)),
        executors: Arc::new(executors),
        store: Arc::new(Store::open_in_memory().unwrap()),
        batches: Batches::new(Arc::new(ConversationLocks::default())),
        platform: Slack { api },
    };
    let config = slack_config(Some(TEAM), ConversationMode::Fresh);
    for (i, ts) in ["1.1", "1.2"].iter().enumerate() {
        let mention = filter(
            &envelope("e", &format!("Ev{i}"), mention_event("task", ts)),
            &config,
        )
        .unwrap();
        bot.handle(admitted(mention)).await;
    }
    let jobs = executor.jobs.lock().unwrap();
    assert!(jobs.iter().all(|job| job.continue_from.is_none()));
}

#[tokio::test]
async fn a_stored_run_from_another_project_or_invalid_is_not_continued() {
    let executor = Arc::new(FakeExecutor::default());
    let executors: Executors =
        HashMap::from([(ExecutorKind::T3, executor.clone() as Arc<dyn Executor>)]);
    let api = FakeApi::new(SOCKET_URL);
    let store = Arc::new(Store::open_in_memory().unwrap());
    let run = |reference: &str| Conversation {
        executor: ExecutorKind::T3,
        reference: reference.into(),
    };
    store
        .set_conversation(
            "slack",
            CHANNEL,
            &run("elsewhere"),
            std::path::Path::new("/other"),
        )
        .unwrap();
    let bot = SlackBot {
        config: Arc::new(bot_config(ConversationMode::Continue)),
        executors: Arc::new(executors),
        store: store.clone(),
        batches: Batches::new(Arc::new(ConversationLocks::default())),
        platform: Slack { api: api.clone() },
    };
    let config = slack_config(Some(TEAM), ConversationMode::Continue);
    let mention = |ts: &str, text: &str| {
        filter(&envelope("e", ts, mention_event(text, ts)), &config).unwrap()
    };
    bot.handle(admitted(mention("1.1", "task"))).await;
    assert_eq!(executor.jobs.lock().unwrap()[0].continue_from, None);
    // A planted flag-like reference is refused, not run.
    store.raw_execute(
        "UPDATE conversations SET reference = ?1 WHERE platform = 'slack'",
        "--flag",
    );
    bot.handle(admitted(mention("1.2", "task"))).await;
    assert_eq!(executor.jobs.lock().unwrap().len(), 1);
    let last = api.posts.lock().unwrap().last().unwrap()["text"].clone();
    assert!(
        last.as_str()
            .unwrap()
            .contains("Send @bot new &lt;task&gt;"),
        "{last}"
    );
    // ... and `new` still resets it.
    bot.handle(admitted(mention("1.3", "new task"))).await;
    assert_eq!(executor.jobs.lock().unwrap()[1].continue_from, None);
}

pub(in crate::platforms::slack) fn bot_with(
    api: Arc<FakeApi>,
    executor: Arc<dyn Executor>,
) -> SlackBot {
    SlackBot {
        config: Arc::new(bot_config(ConversationMode::Continue)),
        executors: Arc::new(HashMap::from([(ExecutorKind::T3, executor)])),
        store: Arc::new(Store::open_in_memory().unwrap()),
        batches: Batches::new(Arc::new(ConversationLocks::default())),
        platform: Slack { api },
    }
}

#[tokio::test]
async fn a_status_that_cannot_be_deleted_shows_its_final_state_and_the_answer_still_posts() {
    let api = FakeApi::new(SOCKET_URL);
    api.fail_delete.store(true, Ordering::SeqCst);
    let bot = bot_with(api.clone(), Arc::new(FakeExecutor::default()));
    let config = slack_config(Some(TEAM), ConversationMode::Continue);
    let mention = filter(&envelope("e", "Ev1", mention_event("task", "1.1")), &config).unwrap();
    bot.handle(admitted(mention)).await;
    let updates = api.updates.lock().unwrap().clone();
    let last = updates.last().expect("a final status edit");
    assert_eq!(last["ts"], json!("1700000000.000001"));
    assert!(
        last["text"]
            .as_str()
            .unwrap()
            .starts_with(":white_check_mark: `t3` finished"),
        "{last}"
    );
    let posts = api.posts.lock().unwrap();
    assert_eq!(posts.len(), 2);
    assert!(posts[1]["text"].as_str().unwrap().starts_with("answer 1"));
}

/// Reports its reference at once, continues the run it is given (a new
/// run gets `ref-<n>`), and with `hold_first` keeps the first run going
/// until `release`. Logs when each run starts and ends.
#[derive(Default)]
struct GateExecutor {
    hold_first: bool,
    jobs: Mutex<Vec<Job>>,
    events: Mutex<Vec<String>>,
    started: Notify,
    release: Notify,
}

#[async_trait]
impl Executor for GateExecutor {
    async fn run(&self, job: &Job, progress: &ProgressSender) -> anyhow::Result<RunOutput> {
        let n = {
            let mut jobs = self.jobs.lock().unwrap();
            jobs.push(job.clone());
            jobs.len()
        };
        let reference = job.continue_from.clone().unwrap_or(format!("ref-{n}"));
        self.events.lock().unwrap().push(format!("start {n}"));
        progress.send_replace(Progress {
            reference: Some(reference.clone()),
            ..Progress::default()
        });
        self.started.notify_one();
        if self.hold_first && n == 1 {
            self.release.notified().await;
        }
        self.events.lock().unwrap().push(format!("end {n}"));
        Ok(RunOutput {
            reply: format!("answer {n}"),
            reference: Some(reference),
        })
    }
}

/// A mention in the test channel.
fn at(text: &str, ts: &str) -> Mention {
    let config = slack_config(Some(TEAM), ConversationMode::Continue);
    filter(
        &envelope("e", &format!("Ev{ts}"), mention_event(text, ts)),
        &config,
    )
    .unwrap()
}

/// Lets other tasks and the blocking pool run until `check` holds; never
/// sleeps.
pub(in crate::platforms::slack) async fn until(what: &str, check: impl Fn() -> bool) {
    for _ in 0..1_000_000 {
        if check() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("never happened: {what}");
}

pub(in crate::platforms::slack) fn texts(api: &FakeApi) -> Vec<String> {
    api.posts
        .lock()
        .unwrap()
        .iter()
        .map(|p| p["text"].as_str().unwrap().to_string())
        .collect()
}

pub(in crate::platforms::slack) fn stored_reference(bot: &SlackBot) -> Option<String> {
    bot.store
        .conversation("slack", CHANNEL, std::path::Path::new("/example"))
        .unwrap()
        .map(|c| c.reference)
}

/// The queued note goes through the same escaping as every other note:
/// its bytes are posted unchanged, and a note text with Slack's control
/// characters is escaped on that path.
#[tokio::test]
async fn the_queued_note_is_escaped_like_every_other_note() {
    let api = FakeApi::new(SOCKET_URL);
    let bot = bot_with(api.clone(), Arc::new(GateExecutor::default()));
    let notes = &bot.platform;
    let mention = at("next", "1.1");
    notes.say_queued(&mention).await.unwrap();
    notes
        .say(&mention, &Escaped::note("a & <b> > c"))
        .await
        .unwrap();
    assert_eq!(texts(&api), [QUEUED_NOTE, "a &amp; &lt;b&gt; &gt; c"]);
}

#[tokio::test]
async fn a_second_message_is_told_it_is_queued_and_runs_after_the_first() {
    let api = FakeApi::new(SOCKET_URL);
    let executor = Arc::new(GateExecutor {
        hold_first: true,
        ..GateExecutor::default()
    });
    let bot = Arc::new(bot_with(api.clone(), executor.clone()));
    let first = tokio::spawn({
        let bot = bot.clone();
        async move { bot.handle(admitted(at("first", "1.1"))).await }
    });
    executor.started.notified().await;
    // Saved while the run is still going: a restart now keeps it.
    until("the early save", || {
        stored_reference(&bot).as_deref() == Some("ref-1")
    })
    .await;

    let second = tokio::spawn({
        let bot = bot.clone();
        async move { bot.handle(admitted(at("second", "1.2"))).await }
    });
    until("the queued note", || {
        texts(&api).iter().any(|t| t == QUEUED_NOTE)
    })
    .await;
    assert_eq!(*executor.events.lock().unwrap(), ["start 1"]);
    let note = texts(&api).iter().position(|t| t == QUEUED_NOTE).unwrap();
    println!("queued note: {}", texts(&api)[note]);

    executor.release.notify_one();
    first.await.unwrap();
    second.await.unwrap();
    assert_eq!(
        *executor.events.lock().unwrap(),
        ["start 1", "end 1", "start 2", "end 2"]
    );
    assert_eq!(
        executor.jobs.lock().unwrap()[1].continue_from.as_deref(),
        Some("ref-1")
    );
    // The note went away when the second run started.
    let note_ts = format!("1700000000.{:06}", note + 1);
    assert!(api.deletes.lock().unwrap().contains(&note_ts));
}

/// A plain message in the mention-free channel, optionally in a thread.
fn free(text: &str, ts: &str, thread: Option<&str>) -> Mention {
    let mut event = message_event(FREE, text, ts);
    if let Some(thread) = thread {
        event["thread_ts"] = json!(thread);
    }
    filter(
        &envelope("e", &format!("Ev{ts}"), event),
        &mention_free_config(),
    )
    .unwrap()
}

fn free_bot(api: Arc<FakeApi>, executor: Arc<dyn Executor>) -> SlackBot {
    let mut bot = bot_with(api, executor);
    let mut config = bot_config(ConversationMode::Continue);
    config.slack = Some(mention_free_config());
    bot.config = Arc::new(config);
    bot
}

/// In a mention-free channel (and in a thread there), three messages
/// that arrive during a run get one queued note that counts to three and
/// become one follow-on run with the three texts in order; a mention in
/// the batch is batched like the rest.
#[tokio::test]
async fn messages_during_a_run_in_a_mention_free_channel_become_one_run() {
    for thread in [None, Some("1700000000.000900")] {
        let api = FakeApi::new(SOCKET_URL);
        let executor = Arc::new(GateExecutor {
            hold_first: true,
            ..GateExecutor::default()
        });
        let bot = Arc::new(free_bot(api.clone(), executor.clone()));
        let first = tokio::spawn({
            let bot = bot.clone();
            async move { bot.handle(admitted(free("first", "1.1", thread))).await }
        });
        executor.started.notified().await;
        let leader = tokio::spawn({
            let bot = bot.clone();
            async move { bot.handle(admitted(free("one", "1.2", thread))).await }
        });
        until("the queued note", || {
            texts(&api).iter().any(|t| t == QUEUED_NOTE)
        })
        .await;
        bot.handle(admitted(free("two", "1.3", thread))).await;
        bot.handle(admitted(free(&format!("<@{BOT}> three"), "1.4", thread)))
            .await;
        let updates = api.updates.lock().unwrap().clone();
        let counts: Vec<&str> = updates
            .iter()
            .map(|u| u["text"].as_str().unwrap())
            .collect();
        assert_eq!(
            counts,
            [
                "⏳ 2 messages queued behind the current run in this conversation; they start together as one task when that one ends.",
                "⏳ 3 messages queued behind the current run in this conversation; they start together as one task when that one ends.",
            ]
        );
        // Each edit goes to the note's channel, which the message it is
        // attached to decides.
        for update in &updates {
            assert_eq!(update["channel"], json!(FREE), "{update}");
        }
        assert_eq!(
            texts(&api).iter().filter(|t| t.starts_with('⏳')).count(),
            1,
            "one note for the batch"
        );
        executor.release.notify_one();
        first.await.unwrap();
        leader.await.unwrap();
        let jobs = executor.jobs.lock().unwrap().clone();
        assert_eq!(jobs.len(), 2, "exactly one follow-on run");
        assert_eq!(jobs[1].prompt, "one\n\ntwo\n\nthree");
        assert_eq!(jobs[1].continue_from.as_deref(), Some("ref-1"));
        // The note went when the batch started; the answers stay in
        // the thread.
        let note = texts(&api).iter().position(|t| t == QUEUED_NOTE).unwrap();
        assert!(
            api.deletes
                .lock()
                .unwrap()
                .contains(&format!("1700000000.{:06}", note + 1))
        );
        for post in api.posts.lock().unwrap().iter() {
            assert_eq!(post.get("thread_ts").and_then(Value::as_str), thread);
        }
    }
}

#[tokio::test]
async fn new_in_a_slack_batch_drops_what_came_before_with_one_notice() {
    let api = FakeApi::new(SOCKET_URL);
    let executor = Arc::new(GateExecutor {
        hold_first: true,
        ..GateExecutor::default()
    });
    let bot = Arc::new(free_bot(api.clone(), executor.clone()));
    let first = tokio::spawn({
        let bot = bot.clone();
        async move { bot.handle(admitted(free("first", "1.1", None))).await }
    });
    executor.started.notified().await;
    let leader = tokio::spawn({
        let bot = bot.clone();
        async move { bot.handle(admitted(free("old idea", "1.2", None))).await }
    });
    until("the queued note", || {
        texts(&api).iter().any(|t| t == QUEUED_NOTE)
    })
    .await;
    bot.handle(admitted(free("new", "1.3", None))).await;
    bot.handle(admitted(free("fresh task", "1.4", None))).await;
    executor.release.notify_one();
    first.await.unwrap();
    leader.await.unwrap();
    let jobs = executor.jobs.lock().unwrap().clone();
    assert_eq!(jobs.len(), 2);
    assert_eq!(jobs[1].continue_from, None, "a fresh conversation");
    assert!(jobs[1].prompt.starts_with("Template: fresh task"));
    assert!(!jobs[1].prompt.contains("old idea"));
    let notices: Vec<_> = texts(&api)
        .into_iter()
        .filter(|t| t == "1 earlier message was dropped: `new` came after it.")
        .collect();
    assert_eq!(notices.len(), 1);
}

/// In a mention-free channel the eleventh message that arrives during a
/// run is told the queue is full, in its place, and is not run.
#[tokio::test]
async fn a_full_batch_in_a_mention_free_channel_is_answered_with_the_full_queue_note() {
    let api = FakeApi::new(SOCKET_URL);
    let executor = Arc::new(GateExecutor {
        hold_first: true,
        ..GateExecutor::default()
    });
    let bot = Arc::new(free_bot(api.clone(), executor.clone()));
    let first = tokio::spawn({
        let bot = bot.clone();
        async move { bot.handle(admitted(free("first", "1.1", None))).await }
    });
    executor.started.notified().await;
    let leader = tokio::spawn({
        let bot = bot.clone();
        async move { bot.handle(admitted(free("m0", "2.0", None))).await }
    });
    until("the queued note", || {
        texts(&api).iter().any(|t| t == QUEUED_NOTE)
    })
    .await;
    for n in 1..conversation::MAX_WAITING {
        bot.handle(admitted(free(&format!("m{n}"), &format!("2.{n}"), None)))
            .await;
    }
    let posts_before = texts(&api).len();
    bot.handle(admitted(free("late", "3.0", None))).await;
    let posts = api.posts.lock().unwrap().clone();
    assert_eq!(posts.len(), posts_before + 1);
    let told = posts.last().unwrap();
    assert_eq!(
        told["text"],
        json!(
            "Not queued: 10 messages are already waiting in this conversation. Send it again once the current run has finished."
        )
    );
    assert_eq!(told["channel"], json!(FREE));
    executor.release.notify_one();
    first.await.unwrap();
    leader.await.unwrap();
    let jobs = executor.jobs.lock().unwrap().clone();
    assert_eq!(jobs.len(), 2);
    assert!(jobs[1].prompt.contains("m9"));
    assert!(!jobs[1].prompt.contains("late"));
}

#[tokio::test]
async fn a_queued_note_that_cannot_be_deleted_shows_that_its_run_started() {
    let api = FakeApi::new(SOCKET_URL);
    api.fail_delete.store(true, Ordering::SeqCst);
    let executor = Arc::new(GateExecutor {
        hold_first: true,
        ..GateExecutor::default()
    });
    let bot = Arc::new(bot_with(api.clone(), executor.clone()));
    let first = tokio::spawn({
        let bot = bot.clone();
        async move { bot.handle(admitted(at("first", "1.1"))).await }
    });
    executor.started.notified().await;
    let second = tokio::spawn({
        let bot = bot.clone();
        async move { bot.handle(admitted(at("second", "1.2"))).await }
    });
    until("the queued note", || {
        texts(&api).iter().any(|t| t == QUEUED_NOTE)
    })
    .await;
    let note = texts(&api).iter().position(|t| t == QUEUED_NOTE).unwrap();
    executor.release.notify_one();
    first.await.unwrap();
    second.await.unwrap();
    let note_ts = format!("1700000000.{:06}", note + 1);
    let updates = api.updates.lock().unwrap().clone();
    assert!(
        updates
            .iter()
            .any(|u| u["ts"] == json!(note_ts)
                && u["text"] == json!(conversation::QUEUED_NOTE_STARTED)),
        "{updates:?}"
    );
}

#[tokio::test]
async fn new_says_a_new_conversation_started_only_when_context_was_dropped() {
    let api = FakeApi::new(SOCKET_URL);
    let executor = Arc::new(GateExecutor::default());
    let bot = bot_with(api.clone(), executor.clone());
    bot.handle(admitted(at("first", "1.1"))).await;
    bot.handle(admitted(at("New tests fail in CI", "1.2")))
        .await;
    let jobs = executor.jobs.lock().unwrap().clone();
    assert_eq!(jobs[1].continue_from, None);
    assert!(jobs[1].prompt.starts_with("Template: tests fail in CI\n"));
    let answer = texts(&api).last().unwrap().clone();
    println!("answer after `new`: {answer}");
    assert!(
        answer.ends_with(" · started a new conversation"),
        "{answer}"
    );
    // Nothing stored: nothing dropped, nothing said.
    bot.store.clear_conversation("slack", CHANNEL).unwrap();
    bot.handle(admitted(at("new start", "1.3"))).await;
    let answer = texts(&api).last().unwrap().clone();
    assert!(!answer.contains(NEW_CONVERSATION_NOTE), "{answer}");
}

#[tokio::test]
async fn a_store_that_cannot_write_does_not_stop_runs_or_reset() {
    let api = FakeApi::new(SOCKET_URL);
    let executor = Arc::new(GateExecutor::default());
    let bot = bot_with(api.clone(), executor.clone());
    bot.handle(admitted(at("first", "1.1"))).await;
    assert_eq!(stored_reference(&bot).as_deref(), Some("ref-1"));
    bot.store.raw_batch(
        "CREATE TRIGGER no_insert BEFORE INSERT ON conversations BEGIN SELECT RAISE(ABORT, 'disk full'); END;
         CREATE TRIGGER no_update BEFORE UPDATE ON conversations BEGIN SELECT RAISE(ABORT, 'disk full'); END;
         CREATE TRIGGER no_delete BEFORE DELETE ON conversations BEGIN SELECT RAISE(ABORT, 'disk full'); END;",
    );

    // The same run continues: nothing to write, no warning.
    bot.handle(admitted(at("second", "1.2"))).await;
    assert_eq!(
        executor.jobs.lock().unwrap()[1].continue_from.as_deref(),
        Some("ref-1")
    );
    let answer = texts(&api).last().unwrap().clone();
    assert!(answer.starts_with("answer 2"), "{answer}");
    assert!(!answer.contains(NOT_SAVED_NOTE), "{answer}");

    // `new` alone: the row stays, but this process forgets it.
    bot.handle(admitted(at("new", "1.3"))).await;
    assert_eq!(texts(&api).last().unwrap(), FORGOTTEN_NOT_SAVED);
    assert_eq!(stored_reference(&bot).as_deref(), Some("ref-1"));
    bot.handle(admitted(at("third", "1.4"))).await;
    assert_eq!(executor.jobs.lock().unwrap()[2].continue_from, None);
    let answer = texts(&api).last().unwrap().clone();
    println!("answer when the store cannot save: {answer}");
    assert!(answer.starts_with("answer 3"), "{answer}");
    assert!(
        answer.ends_with(" · ⚠️ could not save this conversation"),
        "{answer}"
    );

    // `new <task>` with a failing delete still starts fresh, and says so.
    bot.handle(admitted(at("new fourth", "1.5"))).await;
    assert_eq!(executor.jobs.lock().unwrap()[3].continue_from, None);
    let answer = texts(&api).last().unwrap().clone();
    assert!(
        answer.ends_with(" · started a new conversation · ⚠️ could not save this conversation"),
        "{answer}"
    );
    assert!(bot.locks().is_forgotten(PLATFORM, CHANNEL));

    // The disk has room again: a reset that is saved drops the marker.
    bot.store
        .raw_batch("DROP TRIGGER no_insert; DROP TRIGGER no_update; DROP TRIGGER no_delete;");
    bot.handle(admitted(at("new", "1.6"))).await;
    assert_eq!(stored_reference(&bot), None);
    assert!(!bot.locks().is_forgotten(PLATFORM, CHANNEL));
}
