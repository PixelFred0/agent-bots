use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::Duration;

use super::*;
use crate::core::config::ChannelKind;
use crate::platforms::discord::model::*;
use crate::platforms::discord::routing::*;

const TEXT: u64 = 100;
const FORUM: u64 = 200;
const POST_IN_FORUM: u64 = 201;
const THREAD_IN_TEXT: u64 = 101;
const FAILING: u64 = 300;
const STALLED: u64 = 400;

/// Discord as a table: a missing id fails, a stalled one never answers.
#[derive(Default)]
struct FakeRest {
    channels: Mutex<HashMap<u64, ChannelInfo>>,
    stalled: HashSet<u64>,
    sent: Mutex<Vec<(u64, String)>>,
    posts: Mutex<Vec<(u64, String, String)>>,
}

fn info(kind: ChannelType, parent: Option<u64>) -> ChannelInfo {
    ChannelInfo { kind, parent }
}

fn discord_like() -> FakeRest {
    FakeRest {
        channels: Mutex::new(HashMap::from([
            (TEXT, info(ChannelType::Text, None)),
            (FORUM, info(ChannelType::Forum, None)),
            (POST_IN_FORUM, info(ChannelType::PublicThread, Some(FORUM))),
            (THREAD_IN_TEXT, info(ChannelType::PublicThread, Some(TEXT))),
        ])),
        stalled: HashSet::from([STALLED]),
        ..FakeRest::default()
    }
}

#[async_trait]
impl DiscordRest for FakeRest {
    async fn channel(&self, id: u64) -> anyhow::Result<ChannelInfo> {
        if self.stalled.contains(&id) {
            std::future::pending::<()>().await;
        }
        let found = self.channels.lock().unwrap().get(&id).copied();
        found.ok_or_else(|| anyhow::anyhow!("Unknown Channel"))
    }

    async fn send(&self, channel: u64, text: String) -> anyhow::Result<()> {
        self.sent.lock().unwrap().push((channel, text));
        Ok(())
    }

    async fn start_forum_post(
        &self,
        forum: u64,
        title: String,
        text: String,
    ) -> anyhow::Result<u64> {
        self.posts.lock().unwrap().push((forum, title, text));
        Ok(999)
    }
}

const SHORT: Duration = Duration::from_millis(50);

#[tokio::test]
async fn kinds_come_from_discord_and_a_failed_or_stalled_lookup_stays_unknown() {
    let rest = discord_like();
    let ids = [TEXT, FORUM, POST_IN_FORUM, THREAD_IN_TEXT, FAILING, STALLED];
    let started = std::time::Instant::now();
    let kinds = fetch_kinds(&rest, &ids, SHORT, Duration::from_secs(5), false).await;
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "the stall is cut off"
    );
    assert_eq!(
        kinds.known,
        HashMap::from([
            (TEXT, ChannelKind::Text),
            (FORUM, ChannelKind::Forum),
            // A forum post's id in the config counts as a forum.
            (POST_IN_FORUM, ChannelKind::Forum),
            (THREAD_IN_TEXT, ChannelKind::Text),
        ])
    );
    assert_eq!(kinds.unknown, vec![FAILING, STALLED]);
}

#[tokio::test]
async fn all_lookups_together_are_bounded_too() {
    let rest = FakeRest {
        stalled: (1..=20).collect(),
        ..FakeRest::default()
    };
    let ids: Vec<u64> = (1..=20).collect();
    let started = std::time::Instant::now();
    // Each call may take a minute, all of them 100 ms.
    let kinds = fetch_kinds(
        &rest,
        &ids,
        Duration::from_secs(60),
        Duration::from_millis(100),
        false,
    )
    .await;
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(kinds.unknown, ids);
}

#[tokio::test]
async fn an_unknown_channel_counts_as_text_until_a_later_lookup_finds_a_forum() {
    let mut config = crate::platforms::discord::handler::tests::discord(vec![1]);
    config.channels[0].channel_id = FAILING;
    config.channels[0].require_mention = None;
    let rest = discord_like();
    let kinds = fetch_kinds(&rest, &kind_dependent(&config), SHORT, SHORT * 4, false).await;
    let state = KindState {
        forums: Mutex::new(configured_forums(&config, &kinds.known)),
        unknown: Mutex::new(kinds.unknown),
    };
    let plain_in_post = |forums: &HashSet<u64>| {
        route_for(
            &Routes {
                config: &config,
                registered: &HashMap::new(),
                forums,
            },
            Sent {
                author_id: 1,
                author_is_bot: false,
                channel_id: 7,
                parent_id: Some(FAILING),
                mentions_bot: false,
            },
        )
    };
    // Failed: a text channel, a plain message is ignored.
    assert_eq!(state.unknown(), vec![FAILING]);
    assert!(plain_in_post(&state.forums()).is_none());

    // Discord answers later: the retry finds the forum, and since the
    // bot connected without the intent it asks for a restart.
    rest.channels
        .lock()
        .unwrap()
        .insert(FAILING, info(ChannelType::Forum, None));
    let found = fetch_kinds(&rest, &state.unknown(), SHORT, SHORT * 4, false).await;
    assert_eq!(
        state.apply(&found, false),
        vec![forum_needs_restart(FAILING)]
    );
    assert!(state.unknown().is_empty());
    assert!(plain_in_post(&state.forums()).is_some());
    // Taking the same answer again logs nothing new.
    assert!(state.apply(&found, false).is_empty());
}

#[tokio::test]
async fn the_retry_stops_once_every_kind_is_known() {
    let rest = discord_like();
    let state = KindState {
        forums: Mutex::new(HashSet::new()),
        unknown: Mutex::new(vec![FORUM, TEXT]),
    };
    tokio::time::timeout(
        Duration::from_secs(5),
        retry_kinds(&rest, &state, true, SHORT),
    )
    .await
    .expect("returns once all are known");
    assert_eq!(state.forums(), HashSet::from([FORUM]));
    assert!(state.unknown().is_empty());
}

#[tokio::test]
async fn a_proactive_post_to_a_forum_opens_a_post_and_elsewhere_sends() {
    let rest = discord_like();
    let long = "x".repeat(MESSAGE_LIMIT + 10);

    // A text channel: every part goes to the channel.
    assert_eq!(
        post_with(&rest, TEXT, "schedule morning", &long)
            .await
            .unwrap(),
        TEXT
    );
    assert_eq!(rest.sent.lock().unwrap().len(), 2);
    assert!(rest.posts.lock().unwrap().is_empty());
    rest.sent.lock().unwrap().clear();

    // A forum: the first part opens a post titled after the source, the
    // rest follow in the post.
    assert_eq!(
        post_with(&rest, FORUM, "schedule morning", &long)
            .await
            .unwrap(),
        999
    );
    let posts = rest.posts.lock().unwrap().clone();
    assert_eq!(posts.len(), 1);
    assert_eq!(
        (posts[0].0, posts[0].1.as_str()),
        (FORUM, "schedule morning")
    );
    let sent = rest.sent.lock().unwrap().clone();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, 999);
    rest.sent.lock().unwrap().clear();

    // A post (thread) in a forum is a channel that takes messages.
    post_with(&rest, POST_IN_FORUM, "follow-up", "done")
        .await
        .unwrap();
    assert_eq!(
        rest.sent.lock().unwrap().clone(),
        vec![(POST_IN_FORUM, "done".to_string())]
    );
    rest.sent.lock().unwrap().clear();

    // The kind lookup failed: sent as before.
    post_with(&rest, FAILING, "x", "hi").await.unwrap();
    assert_eq!(
        rest.sent.lock().unwrap().clone(),
        vec![(FAILING, "hi".to_string())]
    );
}

#[tokio::test]
async fn a_stalled_kind_lookup_before_a_post_falls_back_to_a_send() {
    let rest = discord_like();
    let started = std::time::Instant::now();
    post_with_timeout(&rest, STALLED, "x", "hi", SHORT)
        .await
        .unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(
        rest.sent.lock().unwrap().clone(),
        vec![(STALLED, "hi".to_string())]
    );
}

#[tokio::test]
async fn later_messages_follow_the_first_into_the_post_it_opened() {
    let rest = discord_like();
    let texts = ["first".to_string(), "second".to_string()];
    assert!(
        post_texts_with(&rest, FORUM, "follow-up", &texts)
            .await
            .is_empty()
    );
    assert_eq!(rest.posts.lock().unwrap().len(), 1, "one post, not two");
    assert_eq!(
        rest.sent.lock().unwrap().clone(),
        vec![(999, "second".to_string())]
    );
}

#[test]
fn a_forum_post_title_is_one_line_within_the_limit() {
    assert_eq!(post_title("schedule morning"), "schedule morning");
    assert_eq!(post_title("  "), "agent-bots");
    assert_eq!(
        post_title(&"a".repeat(300)).chars().count(),
        POST_TITLE_LIMIT
    );
    assert!(!post_title("a\nb").contains('\n'));
}
