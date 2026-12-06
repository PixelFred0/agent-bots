use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use super::*;
use crate::core::config::{
    ChannelKind, ChannelRoute, Config, ConversationMode, DiscordConfig, ExecutorKind,
};
use crate::core::conversation::decide;
use crate::core::conversation::{self, ConversationLocks, Decision, Incoming, Platform};
use crate::core::store::{Conversation, Store};
use crate::executors::Job;
use crate::platforms::discord::connection::Fatal;
use crate::platforms::discord::model::*;
use crate::platforms::discord::routing::*;
use crate::platforms::discord::{INTENT_REFUSED, after_client_stopped};

pub(in crate::platforms::discord) fn discord(allowed: Vec<u64>) -> DiscordConfig {
    DiscordConfig {
        allowed_user_ids: allowed,
        channels: vec![ChannelRoute {
            require_mention: Some(true),
            channel_id: 10,
            conversation: ConversationMode::Continue,
            project: PathBuf::from("/p"),
            executor: ExecutorKind::T3,
            worktree: None,
        }],
        auto_register: None,
    }
}

fn test_config() -> Config {
    toml::from_str(
        r#"
            prompt_template = "Template: {task}"
            [discord]
            allowed_user_ids = [1]
            [[discord.channels]]
            channel_id = 10
            project = "/example"
            executor = "t3"
            worktree = "main"
        "#,
    )
    .unwrap()
}

// Drives the production decision and job builder with a local store, no Discord.
fn planned(
    config: &Config,
    store: &Store,
    id: u64,
    text: &str,
    reply: Option<&Conversation>,
) -> Option<Job> {
    let route = &config.discord.channels[0];
    let stored = store
        .conversation("discord", &id.to_string(), &route.project)
        .unwrap();
    match decide(route, text, reply, stored.as_ref()) {
        Decision::Run {
            task,
            continuation,
            reset,
        } => {
            if reset {
                store
                    .clear_conversation("discord", &id.to_string())
                    .unwrap();
            }
            let job = job_for(config, route, &task, continuation.clone());
            if let Some(run) = continuation {
                store
                    .set_conversation("discord", &id.to_string(), &run, &route.project)
                    .unwrap();
            }
            Some(job)
        }
        Decision::Reset => {
            store
                .clear_conversation("discord", &id.to_string())
                .unwrap();
            None
        }
        Decision::Refuse(reason) => panic!("{reason}"),
    }
}

#[test]
fn channel_continues_thread_starts_and_new_resets() {
    let config = test_config();
    let store = Store::open_in_memory().unwrap();
    let first = planned(&config, &store, 10, "first", None).unwrap();
    assert_eq!(first.continue_from, None);
    assert_eq!(first.prompt, "Template: first");
    assert_eq!(first.worktree.as_deref(), Some("main"));
    let output = Conversation {
        executor: ExecutorKind::T3,
        reference: "returned-by-executor".into(),
    };
    store
        .set_conversation("discord", "10", &output, Path::new("/example"))
        .unwrap();
    let second = planned(&config, &store, 10, "second", None).unwrap();
    assert_eq!(
        second.continue_from.as_deref(),
        Some(output.reference.as_str())
    );
    assert_eq!(second.prompt, "second");
    assert_eq!(second.worktree, None);
    assert_eq!(
        planned(&config, &store, 11, "thread task", None)
            .unwrap()
            .continue_from,
        None
    );
    let reset = planned(&config, &store, 10, "NeW next task", None).unwrap();
    assert_eq!(reset.continue_from, None);
    assert_eq!(reset.prompt, "Template: next task");
    assert_eq!(
        store
            .conversation("discord", "10", Path::new("/example"))
            .unwrap(),
        None
    );
    store
        .set_conversation("discord", "10", &output, Path::new("/example"))
        .unwrap();
    assert!(planned(&config, &store, 10, "new", None).is_none());
    assert_eq!(
        store
            .conversation("discord", "10", Path::new("/example"))
            .unwrap(),
        None
    );
    assert!(
        matches!(decide(&config.discord.channels[0], "newspaper", None, None),
        Decision::Run { task, reset: false, .. } if task == "newspaper")
    );
}

#[test]
fn fresh_starts_each_mention_but_reply_overrides_and_updates_current() {
    let mut config = test_config();
    let store = Store::open_in_memory().unwrap();
    let old = Conversation {
        executor: ExecutorKind::T3,
        reference: "old".into(),
    };
    let reply = Conversation {
        executor: ExecutorKind::T3,
        reference: "check-in-output".into(),
    };
    store
        .set_conversation("discord", "10", &old, Path::new("/example"))
        .unwrap();
    for mode in [ConversationMode::Continue, ConversationMode::Fresh] {
        config.discord.channels[0].conversation = mode;
        assert_eq!(
            planned(&config, &store, 10, "answer", Some(&reply))
                .unwrap()
                .continue_from
                .as_deref(),
            Some("check-in-output")
        );
        assert_eq!(
            store
                .conversation("discord", "10", Path::new("/example"))
                .unwrap(),
            Some(reply.clone())
        );
    }
    assert_eq!(
        planned(&config, &store, 10, "another", None)
            .unwrap()
            .continue_from,
        None
    );
}

#[test]
fn decision_refuses_mismatched_executor_and_invalid_stored_reference() {
    let config = test_config();
    let route = &config.discord.channels[0];
    for kind in [ExecutorKind::T3, ExecutorKind::Claude] {
        let run = Conversation {
            executor: kind,
            reference: "valid".into(),
        };
        for (reply, stored) in [(Some(&run), None), (None, Some(&run))] {
            assert_eq!(
                matches!(decide(route, "task", reply, stored), Decision::Run { .. }),
                kind == route.executor
            );
        }
    }
    let invalid = Conversation {
        executor: ExecutorKind::T3,
        reference: "--flag".into(),
    };
    assert!(matches!(
        decide(route, "task", None, Some(&invalid)),
        Decision::Refuse(_)
    ));
    assert!(matches!(
        decide(route, "new task", Some(&invalid), Some(&invalid)),
        Decision::Run {
            continuation: None,
            reset: true,
            ..
        }
    ));
}

#[test]
fn threads_inherit_only_a_configured_parent_and_keep_filters() {
    let config = discord(vec![1]);
    assert_eq!(
        route_for(
            &Routes {
                config: &config,
                registered: &HashMap::new(),
                forums: &HashSet::new()
            },
            Sent {
                author_id: 1,
                author_is_bot: false,
                channel_id: 11,
                parent_id: Some(10),
                mentions_bot: true
            }
        )
        .unwrap()
        .channel_id,
        10
    );
    assert!(
        route_for(
            &Routes {
                config: &config,
                registered: &HashMap::new(),
                forums: &HashSet::new()
            },
            Sent {
                author_id: 1,
                author_is_bot: false,
                channel_id: 11,
                parent_id: Some(12),
                mentions_bot: true
            }
        )
        .is_none()
    );
    assert!(
        route_for(
            &Routes {
                config: &config,
                registered: &HashMap::new(),
                forums: &HashSet::new()
            },
            Sent {
                author_id: 1,
                author_is_bot: false,
                channel_id: 11,
                parent_id: Some(10),
                mentions_bot: false
            }
        )
        .is_none()
    );
    assert!(
        route_for(
            &Routes {
                config: &config,
                registered: &HashMap::new(),
                forums: &HashSet::new()
            },
            Sent {
                author_id: 2,
                author_is_bot: false,
                channel_id: 11,
                parent_id: Some(10),
                mentions_bot: true
            }
        )
        .is_none()
    );
    assert!(
        route_for(
            &Routes {
                config: &config,
                registered: &HashMap::new(),
                forums: &HashSet::new()
            },
            Sent {
                author_id: 1,
                author_is_bot: true,
                channel_id: 11,
                parent_id: Some(10),
                mentions_bot: true
            }
        )
        .is_none()
    );
}

#[test]
fn registrations_route_channels_and_threads_but_config_wins() {
    let config = discord(vec![1]);
    let registered_route = |id: u64| ChannelRoute {
        require_mention: Some(true),
        channel_id: id,
        conversation: ConversationMode::Continue,
        project: PathBuf::from("/registered"),
        executor: ExecutorKind::Claude,
        worktree: None,
    };
    let registered: HashMap<u64, ChannelRoute> =
        [(10, registered_route(10)), (20, registered_route(20))].into();
    let route = route_for(
        &Routes {
            config: &config,
            registered: &registered,
            forums: &HashSet::new(),
        },
        Sent {
            author_id: 1,
            author_is_bot: false,
            channel_id: 10,
            parent_id: None,
            mentions_bot: true,
        },
    )
    .unwrap();
    assert_eq!(route.project, PathBuf::from("/p"), "config wins");
    assert_eq!(register::unregister(&config, 10), Unregister::InConfig);
    let route = route_for(
        &Routes {
            config: &config,
            registered: &registered,
            forums: &HashSet::new(),
        },
        Sent {
            author_id: 1,
            author_is_bot: false,
            channel_id: 20,
            parent_id: None,
            mentions_bot: true,
        },
    )
    .unwrap();
    assert_eq!(route.project, PathBuf::from("/registered"));
    let thread = route_for(
        &Routes {
            config: &config,
            registered: &registered,
            forums: &HashSet::new(),
        },
        Sent {
            author_id: 1,
            author_is_bot: false,
            channel_id: 21,
            parent_id: Some(20),
            mentions_bot: true,
        },
    )
    .unwrap();
    assert_eq!(thread.channel_id, 20);
    assert_eq!(
        register::unregister(&config, thread.channel_id),
        Unregister::Remove(20)
    );
    assert!(
        route_for(
            &Routes {
                config: &config,
                registered: &registered,
                forums: &HashSet::new()
            },
            Sent {
                author_id: 2,
                author_is_bot: false,
                channel_id: 20,
                parent_id: None,
                mentions_bot: true
            }
        )
        .is_none()
    );
    assert!(
        route_for(
            &Routes {
                config: &config,
                registered: &registered,
                forums: &HashSet::new()
            },
            Sent {
                author_id: 1,
                author_is_bot: false,
                channel_id: 20,
                parent_id: None,
                mentions_bot: false
            }
        )
        .is_none()
    );
    // A registered channel behaves like a configured one from then on.
    let config = test_config();
    let route = route_for(
        &Routes {
            config: &config.discord,
            registered: &registered,
            forums: &HashSet::new(),
        },
        Sent {
            author_id: 1,
            author_is_bot: false,
            channel_id: 20,
            parent_id: None,
            mentions_bot: true,
        },
    )
    .unwrap();
    let Decision::Run {
        task, continuation, ..
    } = decide(&route, "first", None, None)
    else {
        panic!("expected a run");
    };
    let job = job_for(&config, &route, &task, continuation);
    assert_eq!(job.project, PathBuf::from("/registered"));
    assert_eq!(job.prompt, "Template: first");
}

#[test]
fn a_re_registered_channel_and_its_threads_start_fresh_in_the_new_project() {
    let config = test_config();
    let store = Store::open_in_memory().unwrap();
    let route = |project: &str| ChannelRoute {
        require_mention: Some(true),
        channel_id: 20,
        conversation: ConversationMode::Continue,
        project: PathBuf::from(project),
        executor: ExecutorKind::T3,
        worktree: None,
    };
    let run_in_a = Conversation {
        executor: ExecutorKind::T3,
        reference: "thread-in-a".into(),
    };
    let a = route("/projects/a");
    // A run in project A in the channel (20) and in a thread under it (21).
    for id in ["20", "21"] {
        store
            .set_conversation("discord", id, &run_in_a, &a.project)
            .unwrap();
    }
    // unregister, rename the channel to project B, mention the bot again.
    store.unregister_channel("discord", 20).unwrap();
    let b = route("/projects/b");
    for id in ["20", "21"] {
        let stored = store.conversation("discord", id, &b.project).unwrap();
        assert_eq!(stored, None, "conversation {id}");
        let Decision::Run {
            task, continuation, ..
        } = decide(&b, "next task", None, stored.as_ref())
        else {
            panic!("expected a run");
        };
        let job = job_for(&config, &b, &task, continuation);
        assert_eq!(job.continue_from, None);
        assert_eq!(job.project, PathBuf::from("/projects/b"));
        assert_eq!(job.prompt, "Template: next task");
    }
    // Back in A, the old run still continues.
    assert_eq!(
        store.conversation("discord", "20", &a.project).unwrap(),
        Some(run_in_a)
    );
}

#[test]
fn only_a_mention_free_route_batches_and_no_route_gets_no_not_queued_note() {
    let mut config = test_config();
    let route = config.discord.channels[0].clone();
    assert!(route.resolved_needs_mention());
    assert!(
        !turn_policy(Some(&route)).batching,
        "a mention stays its own run"
    );
    assert!(!turn_policy(None).batching);
    config.discord.channels[0].require_mention = Some(false);
    // A mention in a mention-free channel batches like a plain message.
    let free = route_for(
        &Routes {
            config: &config.discord,
            registered: &HashMap::new(),
            forums: &HashSet::new(),
        },
        Sent {
            author_id: 1,
            author_is_bot: false,
            channel_id: 10,
            parent_id: None,
            mentions_bot: true,
        },
    );
    assert!(turn_policy(free.as_ref()).batching);
    assert_eq!(
        turn_policy(Some(&route)).when_full,
        Some(conversation::QUEUE_FULL_NOTE)
    );
    // A mention in a channel without a route: silent when full.
    let none = route_for(
        &Routes {
            config: &config.discord,
            registered: &HashMap::new(),
            forums: &HashSet::new(),
        },
        Sent {
            author_id: 1,
            author_is_bot: false,
            channel_id: 99,
            parent_id: None,
            mentions_bot: true,
        },
    );
    assert!(none.is_none());
    assert_eq!(turn_policy(none.as_ref()).when_full, None);
}

#[tokio::test]
async fn different_conversations_execute_concurrently() {
    let locks = ConversationLocks::default();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let mut tasks = tokio::task::JoinSet::new();
    for key in [10, 11] {
        let lock = locks.for_key(key);
        let barrier = barrier.clone();
        tasks.spawn(async move {
            let _guard = lock.lock().await;
            // Both critical sections must be entered before either can finish.
            barrier.wait().await;
        });
    }
    tokio::time::timeout(Duration::from_secs(1), async {
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn same_conversation_waits_for_reference_while_other_keys_run_in_parallel() {
    let locks = ConversationLocks::default();
    let store = Arc::new(Store::open_in_memory().unwrap());
    let first_lock = locks.for_key(10);
    let first = first_lock.lock().await;
    let second_lock = locks.for_key(10);
    let other_lock = locks.for_key(11);
    // A different conversation can acquire its lock while A is held.
    let other = tokio::time::timeout(Duration::from_secs(1), other_lock.lock())
        .await
        .unwrap();
    drop(other);
    let store2 = store.clone();
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let second = tokio::spawn(async move {
        let _guard = second_lock.lock().await;
        entered_tx.send(()).unwrap();
        let config = test_config();
        planned(&config, &store2, 10, "second", None)
            .unwrap()
            .continue_from
    });
    let mut entered_rx = entered_rx;
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut entered_rx)
            .await
            .is_err()
    );
    store
        .set_conversation(
            "discord",
            "10",
            &Conversation {
                executor: ExecutorKind::T3,
                reference: "first-result".into(),
            },
            Path::new("/example"),
        )
        .unwrap();
    drop(first);
    entered_rx.await.unwrap();
    assert_eq!(second.await.unwrap().as_deref(), Some("first-result"));
    drop(first_lock);
    // Weak entries do not keep an idle conversation's mutex alive forever.
    assert_eq!(Arc::strong_count(&locks.for_key(10)), 1);
}

// ---- mention-free channels ----

const OWNER: u64 = 1;
const STRANGER: u64 = 2;
const FREE: u64 = 20;
const NORMAL: u64 = 10;

/// Channel 10 needs a mention (as `discord()`), channel 20 does not.
fn mention_free_discord() -> DiscordConfig {
    let mut config = discord(vec![OWNER]);
    config.channels.push(ChannelRoute {
        require_mention: Some(false),
        channel_id: FREE,
        ..config.channels[0].clone()
    });
    config
}

fn msg(author: u64, bot: bool, kind: MessageType, mentions: bool, text: &str) -> (Incoming, u64) {
    (
        Incoming::new(author == OWNER, bot, is_ordinary(kind), mentions, text),
        author,
    )
}

fn handled(
    config: &DiscordConfig,
    message: (Incoming, u64),
    channel: u64,
    parent: Option<u64>,
) -> Option<u64> {
    routed_task(
        &Routes {
            config,
            registered: &HashMap::new(),
            forums: &HashSet::new(),
        },
        message.0,
        message.1,
        channel,
        parent,
    )
    .ok()
    .map(|route| route.channel_id)
}

#[test]
fn the_message_content_intent_is_requested_only_for_a_mention_free_route() {
    let base = GatewayIntents::GUILDS | GatewayIntents::GUILD_MESSAGES;
    let mut config = discord(vec![OWNER]);
    assert_eq!(intents(&config, &HashSet::new(), &[]), base);
    assert_eq!(intents(&config, &HashSet::new(), &[true, true]), base);
    // A stored registration without a mention.
    assert_eq!(
        intents(&config, &HashSet::new(), &[true, false]),
        base | GatewayIntents::MESSAGE_CONTENT
    );
    // New registrations without a mention.
    config.auto_register = Some(crate::core::config::AutoRegister {
        require_mention: false,
        guild_id: 1,
        projects_root: "/projects".into(),
        executor: ExecutorKind::T3,
        worktree: None,
        category_id: None,
    });
    assert_eq!(
        intents(&config, &HashSet::new(), &[]),
        base | GatewayIntents::MESSAGE_CONTENT
    );
    config.auto_register.as_mut().unwrap().require_mention = true;
    assert_eq!(intents(&config, &HashSet::new(), &[]), base);
    // A configured channel without a mention.
    assert_eq!(
        intents(&mention_free_discord(), &HashSet::new(), &[]),
        base | GatewayIntents::MESSAGE_CONTENT
    );
    // Never anything but these three.
    let all = intents(&mention_free_discord(), &HashSet::new(), &[false]);
    assert_eq!(all, base | GatewayIntents::MESSAGE_CONTENT);
}

// ---- forum channels: mention-free unless set ----

const TEXT: u64 = 40;
const FORUM: u64 = 41;
const FORUM_WITH_MENTION: u64 = 42;
const TEXT_WITHOUT_MENTION: u64 = 43;
const POST: u64 = 99;

/// Routes with `require_mention` unset on a text channel and a forum,
/// and set against the kind on another of each; the kinds as Discord
/// reports them before connecting.
fn kinds_discord() -> (DiscordConfig, HashMap<u64, ChannelKind>) {
    let mut config = discord(vec![OWNER]);
    let route = |id, require_mention| ChannelRoute {
        require_mention,
        channel_id: id,
        ..config.channels[0].clone()
    };
    config.channels = vec![
        route(TEXT, None),
        route(FORUM, None),
        route(FORUM_WITH_MENTION, Some(true)),
        route(TEXT_WITHOUT_MENTION, Some(false)),
    ];
    let kinds = [
        (TEXT, ChannelKind::Text),
        (FORUM, ChannelKind::Forum),
        (FORUM_WITH_MENTION, ChannelKind::Forum),
        (TEXT_WITHOUT_MENTION, ChannelKind::Text),
    ]
    .into();
    (config, kinds)
}

fn handled_in(
    config: &DiscordConfig,
    forums: &HashSet<u64>,
    message: (Incoming, u64),
    channel: u64,
    parent: Option<u64>,
) -> Option<u64> {
    routed_task(
        &Routes {
            config,
            registered: &HashMap::new(),
            forums,
        },
        message.0,
        message.1,
        channel,
        parent,
    )
    .ok()
    .map(|route| route.channel_id)
}

#[test]
fn text_channels_need_a_mention_and_forum_posts_do_not_unless_set() {
    let (config, kinds) = kinds_discord();
    let forums = configured_forums(&config, &kinds);
    // Only the forum with an unset value counts as a forum route.
    assert_eq!(forums, HashSet::from([FORUM]));
    let plain = msg(OWNER, false, MessageType::Regular, false, "fix the build");
    let mention = msg(OWNER, false, MessageType::Regular, true, "fix the build");
    let reply = msg(OWNER, false, MessageType::InlineReply, false, "and tests");
    let run = |message, channel, parent| handled_in(&config, &forums, message, channel, parent);

    // Text channel: unmentioned ignored, mentioned a task.
    assert_eq!(run(plain, TEXT, None), None);
    assert_eq!(run(reply, TEXT, None), None, "a reply without a ping");
    assert_eq!(run(mention, TEXT, None), Some(TEXT));
    // A thread under a text channel follows the text channel.
    assert_eq!(run(plain, POST, Some(TEXT)), None);
    assert_eq!(run(mention, POST, Some(TEXT)), Some(TEXT));
    // A post in a forum: a task without a mention, and with one.
    assert_eq!(run(plain, POST, Some(FORUM)), Some(FORUM));
    assert_eq!(run(reply, POST, Some(FORUM)), Some(FORUM));
    assert_eq!(run(mention, POST, Some(FORUM)), Some(FORUM));
    // A forum with `require_mention = true`: unmentioned ignored.
    assert_eq!(run(plain, POST, Some(FORUM_WITH_MENTION)), None);
    assert_eq!(
        run(mention, POST, Some(FORUM_WITH_MENTION)),
        Some(FORUM_WITH_MENTION)
    );
    // A text channel with `require_mention = false`: a task.
    assert_eq!(
        run(plain, TEXT_WITHOUT_MENTION, None),
        Some(TEXT_WITHOUT_MENTION)
    );
    // Strangers and bots stay out of forums too.
    let stranger = msg(STRANGER, false, MessageType::Regular, false, "hi");
    assert_eq!(run(stranger, POST, Some(FORUM)), None);
    let bot = msg(OWNER, true, MessageType::Regular, false, "hi");
    assert_eq!(run(bot, POST, Some(FORUM)), None);

    // The route carries the resolved value: forum posts batch, a
    // mention in a text channel does not.
    let route = |channel, parent, mentions| {
        route_for(
            &Routes {
                config: &config,
                registered: &HashMap::new(),
                forums: &forums,
            },
            Sent {
                author_id: OWNER,
                author_is_bot: false,
                channel_id: channel,
                parent_id: parent,
                mentions_bot: mentions,
            },
        )
    };
    let forum = route(POST, Some(FORUM), false);
    assert_eq!(forum.as_ref().unwrap().require_mention, Some(false));
    assert!(turn_policy(forum.as_ref()).batching);
    let text = route(TEXT, None, true);
    assert_eq!(text.as_ref().unwrap().require_mention, Some(true));
    assert!(!turn_policy(text.as_ref()).batching);
}

#[test]
fn a_channel_whose_kind_is_unknown_counts_as_a_text_channel() {
    let (config, _) = kinds_discord();
    // The lookup failed for every channel.
    let forums = configured_forums(&config, &HashMap::new());
    assert!(forums.is_empty());
    let plain = msg(OWNER, false, MessageType::Regular, false, "fix the build");
    assert_eq!(handled_in(&config, &forums, plain, POST, Some(FORUM)), None);
}

#[test]
fn the_intent_is_requested_for_a_mention_free_forum_and_never_without_one() {
    let base = GatewayIntents::GUILDS | GatewayIntents::GUILD_MESSAGES;
    // Text channels only, all unset (the setup before forums): exactly
    // as before, no Message Content intent.
    let mut text_only = discord(vec![OWNER]);
    text_only.channels[0].require_mention = None;
    let kinds = HashMap::from([(10, ChannelKind::Text)]);
    let forums = configured_forums(&text_only, &kinds);
    assert_eq!(intents(&text_only, &forums, &[]), base);
    assert_eq!(intents(&text_only, &forums, &[true]), base);
    // Kind lookup failed: still no intent.
    assert_eq!(intents(&text_only, &HashSet::new(), &[]), base);

    // A forum with an unset value: the intent is requested.
    let mut with_forum = discord(vec![OWNER]);
    with_forum.channels[0].require_mention = None;
    let kinds = HashMap::from([(10, ChannelKind::Forum)]);
    let forums = configured_forums(&with_forum, &kinds);
    assert_eq!(
        intents(&with_forum, &forums, &[]),
        base | GatewayIntents::MESSAGE_CONTENT
    );
    // The same forum with `require_mention = true`: no intent.
    with_forum.channels[0].require_mention = Some(true);
    let forums = configured_forums(&with_forum, &kinds);
    assert_eq!(intents(&with_forum, &forums, &[]), base);
}

#[test]
fn handling_decision_for_plain_messages_by_channel_author_and_kind() {
    let config = mention_free_discord();
    let task = |author, bot, kind, text| msg(author, bot, kind, false, text);
    let plain = task(OWNER, false, MessageType::Regular, "fix the build");
    // Mention-free channel and a thread or forum post under it.
    assert_eq!(handled(&config, plain, FREE, None), Some(FREE));
    assert_eq!(handled(&config, plain, 99, Some(FREE)), Some(FREE));
    // A reply counts like an ordinary message.
    let reply = task(OWNER, false, MessageType::InlineReply, "and the tests");
    assert_eq!(handled(&config, reply, FREE, None), Some(FREE));
    // A normal channel and a thread under it: nothing.
    assert_eq!(handled(&config, plain, NORMAL, None), None);
    assert_eq!(handled(&config, plain, 99, Some(NORMAL)), None);
    // An unrouted channel: nothing (auto-registration needs a mention).
    assert_eq!(handled(&config, plain, 77, None), None);
    // Not allowlisted, a bot, system messages, empty, `//`.
    let ignored = [
        task(STRANGER, false, MessageType::Regular, "fix the build"),
        task(OWNER, true, MessageType::Regular, "fix the build"),
        task(OWNER, false, MessageType::ThreadCreated, "fix the build"),
        task(OWNER, false, MessageType::MemberJoin, ""),
        task(OWNER, false, MessageType::PinsAdd, ""),
        task(OWNER, false, MessageType::Regular, ""),
        task(
            OWNER,
            false,
            MessageType::Regular,
            "// for people, not the bot",
        ),
    ];
    for message in ignored {
        assert_eq!(handled(&config, message, FREE, None), None, "{message:?}");
        assert_eq!(
            handled(&config, message, 99, Some(FREE)),
            None,
            "{message:?}"
        );
        assert_eq!(handled(&config, message, NORMAL, None), None, "{message:?}");
    }
    // Mentions work as before everywhere routed; strangers and bots never.
    let mention = msg(OWNER, false, MessageType::Regular, true, "fix it");
    assert_eq!(handled(&config, mention, FREE, None), Some(FREE));
    assert_eq!(handled(&config, mention, NORMAL, None), Some(NORMAL));
    assert_eq!(handled(&config, mention, 99, Some(NORMAL)), Some(NORMAL));
    let stranger = msg(STRANGER, false, MessageType::Regular, true, "fix it");
    assert_eq!(handled(&config, stranger, FREE, None), None);
}

#[test]
fn a_mention_in_a_mention_free_channel_is_one_task_with_mention_rules() {
    // Discord delivers one message event per message; with a mention the
    // decision is the same single route, and `new <task>` resets as today.
    let config = mention_free_discord();
    let mention = msg(OWNER, false, MessageType::Regular, true, "new fix it");
    assert_eq!(handled(&config, mention, FREE, None), Some(FREE));
    assert!(is_reset_for("new fix it", mention.0.mentions_bot));
    // Without the mention, the same words are a task, not a reset.
    assert!(!is_reset_for("new fix it", false));
}

#[test]
fn two_plain_messages_start_then_continue_in_a_mention_free_channel_only() {
    let config = mention_free_discord();
    let store = Store::open_in_memory().unwrap();
    // What the handler does with a message, up to the job (no Discord,
    // no agent run): routed_task, then the conversation decision.
    let job = |channel: u64, text: &str| -> Option<Job> {
        let message = msg(OWNER, false, MessageType::Regular, false, text);
        let route = routed_task(
            &Routes {
                config: &config,
                registered: &HashMap::new(),
                forums: &HashSet::new(),
            },
            message.0,
            OWNER,
            channel,
            None,
        )
        .ok()?;
        let stored = store
            .conversation("discord", &channel.to_string(), &route.project)
            .unwrap();
        let Decision::Run {
            task, continuation, ..
        } = conversation::decide_message(&route, text, false, None, stored.as_ref())
        else {
            panic!("expected a run");
        };
        let continuing = continuation.is_some();
        let job = conversation::job_for(
            &test_config(),
            &route,
            &task,
            continuation,
            Platform::DISCORD,
        );
        if !continuing {
            // The run the executor would report back.
            let run = Conversation {
                executor: route.executor,
                reference: "thread:example-1".into(),
            };
            store
                .set_conversation("discord", &channel.to_string(), &run, &route.project)
                .unwrap();
        }
        Some(job)
    };
    let first = job(FREE, "fix the build").expect("a start");
    assert_eq!(first.continue_from, None);
    let second = job(FREE, "and run the tests").expect("a continuation");
    assert_eq!(second.continue_from.as_deref(), Some("thread:example-1"));
    assert_eq!(second.prompt, "and run the tests");
    // The same two messages in a normal channel: nothing.
    assert!(job(NORMAL, "fix the build").is_none());
    assert!(job(NORMAL, "and run the tests").is_none());
}

#[tokio::test]
async fn a_refused_intent_parks_discord_and_other_errors_stop_it() {
    // Refused: logged once, then the source never returns, so the other
    // sources (Slack, schedules, event sources) keep the daemon running
    // and nothing reconnects.
    let refused = after_client_stopped(Err(Fatal::DisallowedIntents));
    let other = tokio::spawn(async { "other source still running" });
    tokio::select! {
        _ = refused => panic!("the Discord source returned"),
        _ = tokio::time::sleep(Duration::from_millis(200)) => {}
    }
    assert_eq!(other.await.unwrap(), "other source still running");
    assert!(INTENT_REFUSED.contains("Privileged Gateway Intents, Message Content Intent"));
    assert!(INTENT_REFUSED.contains("require_mention = false"));
    // Anything else stops the source as before; a clean stop is Ok.
    assert!(
        after_client_stopped(Err(Fatal::InvalidToken))
            .await
            .is_err()
    );
    assert!(after_client_stopped(Ok(())).await.is_ok());
}

/// Discord's "Example Message" from the message resource page (without
/// its reaction), author id replaced by the allowlisted placeholder.
fn example_message() -> serde_json::Value {
    serde_json::json!({
        "attachments": [],
        "tts": false,
        "embeds": [],
        "timestamp": "2017-07-11T17:27:07.299000+00:00",
        "mention_everyone": false,
        "id": "334385199974967042",
        "pinned": false,
        "edited_timestamp": null,
        "author": {
            "username": "Mason",
            "discriminator": "9999",
            "id": "1",
            "avatar": "a_bab14f271d565501444b2ca3be944b25"
        },
        "mention_roles": [],
        "content": "Supa Hot",
        "channel_id": "290926798999357250",
        "mentions": [],
        "type": 0
    })
}

fn message_from(value: serde_json::Value) -> Message {
    serde_json::from_value(value).expect("a message Discord could send")
}

fn with(changes: serde_json::Value) -> Message {
    let mut value = example_message();
    for (key, change) in changes.as_object().unwrap() {
        value[key] = change.clone();
    }
    message_from(value)
}

#[test]
fn an_ordinary_message_was_typed_here() {
    assert!(!not_typed_here(&message_from(example_message())));
    // A reply (reference of the default kind) was typed here too.
    let reply = with(serde_json::json!({
        "type": 19,
        "message_reference": {"type": 0, "message_id": "306588351130107906", "channel_id": "290926798999357250"}
    }));
    assert!(!not_typed_here(&reply));
}

#[test]
fn a_crossposted_message_is_never_a_task() {
    // Discord's "Example Crossposted Message": the original author's id,
    // type 0, flag IS_CROSSPOST (2), a reference to the announcement.
    let crosspost = with(serde_json::json!({
        "content": "Big news! In this <#278325129692446722> channel!",
        "mention_channels": [{"id": "278325129692446722", "guild_id": "278325129692446720", "name": "big-news", "type": 5}],
        "flags": 2,
        "message_reference": {"type": 0, "channel_id": "278325129692446722", "guild_id": "278325129692446720", "message_id": "306588351130107906"}
    }));
    assert!(not_typed_here(&crosspost));
}

#[test]
fn a_webhook_message_is_never_a_task() {
    let webhook = with(serde_json::json!({"webhook_id": "223704706495545344"}));
    assert!(not_typed_here(&webhook));
}

#[test]
fn an_application_message_is_never_a_task() {
    let app = with(serde_json::json!({"application_id": "223704706495545344"}));
    assert!(not_typed_here(&app));
}

#[test]
fn an_interaction_response_is_never_a_task() {
    // `interaction_metadata` as in the message resource page's
    // "Message Interaction Metadata Object" (an application command).
    let interaction = with(serde_json::json!({
        "type": 20,
        "interaction_metadata": {
            "id": "1234567890123456789",
            "type": 2,
            "name": "example",
            "user": {"username": "Mason", "discriminator": "9999", "id": "1", "avatar": null},
            "authorizing_integration_owners": {"0": "278325129692446720"}
        }
    }));
    assert!(not_typed_here(&interaction));
}

#[test]
fn a_forwarded_message_is_never_a_task() {
    // A forward: a reference of type FORWARD (1) and a message snapshot
    // (`message` with the documented subset of fields, no author).
    let forward = with(serde_json::json!({
        "content": "",
        "message_reference": {"type": 1, "channel_id": "278325129692446722", "guild_id": "278325129692446720", "message_id": "306588351130107906"},
        "message_snapshots": [{"message": {
            "type": 0, "content": "fix the build", "embeds": [], "attachments": [],
            "timestamp": "2017-07-11T17:27:07.299000+00:00", "edited_timestamp": null,
            "flags": 0, "mentions": [], "mention_roles": []
        }}]
    }));
    assert!(not_typed_here(&forward));
    // Either sign alone is enough.
    let reference_only = with(serde_json::json!({
        "message_reference": {"type": 1, "channel_id": "278325129692446722", "message_id": "306588351130107906"}
    }));
    assert!(not_typed_here(&reference_only));
}

#[test]
fn the_intent_follows_only_registrations_in_effect() {
    use crate::core::store::Registration;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    std::fs::create_dir(root.join("example-project")).unwrap();
    let registration = |id: u64| Registration {
        channel_id: id,
        project: root.join("example-project"),
        executor: ExecutorKind::T3,
        worktree: None,
    };
    let stored = vec![(registration(30), false), (registration(NORMAL), false)];
    let base = GatewayIntents::GUILDS | GatewayIntents::GUILD_MESSAGES;
    let flags = |config: &DiscordConfig| -> Vec<bool> {
        effective_registrations(config, register::load_routes_with_mention(config, &stored))
            .values()
            .map(|route| route.resolved_needs_mention())
            .collect()
    };
    // auto_register removed: the stored mention-free registration is
    // rejected, so no intent.
    let config = discord(vec![OWNER]);
    assert_eq!(intents(&config, &HashSet::new(), &flags(&config)), base);
    // auto_register present (with require_mention = true): channel 30 is
    // in effect and mention-free, so the intent is requested.
    let mut config = discord(vec![OWNER]);
    config.auto_register = Some(crate::core::config::AutoRegister {
        require_mention: true,
        guild_id: 1,
        projects_root: root.clone(),
        executor: ExecutorKind::T3,
        worktree: None,
        category_id: None,
    });
    assert_eq!(
        intents(&config, &HashSet::new(), &flags(&config)),
        base | GatewayIntents::MESSAGE_CONTENT
    );
    // Only the stale registration under a config channel (10, which
    // needs a mention) is mention-free: the config wins, no intent.
    let only_stale = vec![(registration(NORMAL), false)];
    let effective = effective_registrations(
        &config,
        register::load_routes_with_mention(&config, &only_stale),
    );
    assert!(effective.is_empty());
    assert_eq!(intents(&config, &HashSet::new(), &[]), base);
}

#[test]
fn a_registration_notice_says_when_plain_messages_start_working() {
    let say = || "Registered this channel.".to_string();
    assert_eq!(registration_notice(say(), true, false), say());
    assert_eq!(registration_notice(say(), false, true), say());
    assert_eq!(
        registration_notice(say(), false, false),
        format!("{} {AFTER_RESTART_NOTE}", say())
    );
}

#[test]
fn allowed_user_mentioning_bot_in_configured_channel_is_routed() {
    let config = discord(vec![1]);
    let route = route_for(
        &Routes {
            config: &config,
            registered: &HashMap::new(),
            forums: &HashSet::new(),
        },
        Sent {
            author_id: 1,
            author_is_bot: false,
            channel_id: 10,
            parent_id: None,
            mentions_bot: true,
        },
    )
    .unwrap();
    assert_eq!(route.channel_id, 10);
}

#[test]
fn everything_else_is_ignored() {
    let config = discord(vec![1]);
    assert!(
        route_for(
            &Routes {
                config: &config,
                registered: &HashMap::new(),
                forums: &HashSet::new()
            },
            Sent {
                author_id: 2,
                author_is_bot: false,
                channel_id: 10,
                parent_id: None,
                mentions_bot: true
            }
        )
        .is_none(),
        "user not on allowlist"
    );
    assert!(
        route_for(
            &Routes {
                config: &config,
                registered: &HashMap::new(),
                forums: &HashSet::new()
            },
            Sent {
                author_id: 1,
                author_is_bot: false,
                channel_id: 11,
                parent_id: None,
                mentions_bot: true
            }
        )
        .is_none(),
        "channel not configured"
    );
    assert!(
        route_for(
            &Routes {
                config: &config,
                registered: &HashMap::new(),
                forums: &HashSet::new()
            },
            Sent {
                author_id: 1,
                author_is_bot: false,
                channel_id: 10,
                parent_id: None,
                mentions_bot: false
            }
        )
        .is_none(),
        "bot not mentioned where the route needs it"
    );
    assert!(
        route_for(
            &Routes {
                config: &config,
                registered: &HashMap::new(),
                forums: &HashSet::new()
            },
            Sent {
                author_id: 1,
                author_is_bot: true,
                channel_id: 10,
                parent_id: None,
                mentions_bot: true
            }
        )
        .is_none(),
        "author is a bot"
    );
}

#[test]
fn empty_allowlist_allows_nobody() {
    let config = discord(vec![]);
    assert!(
        route_for(
            &Routes {
                config: &config,
                registered: &HashMap::new(),
                forums: &HashSet::new()
            },
            Sent {
                author_id: 1,
                author_is_bot: false,
                channel_id: 10,
                parent_id: None,
                mentions_bot: true
            }
        )
        .is_none()
    );
    assert!(
        route_for(
            &Routes {
                config: &config,
                registered: &HashMap::new(),
                forums: &HashSet::new()
            },
            Sent {
                author_id: 0,
                author_is_bot: false,
                channel_id: 10,
                parent_id: None,
                mentions_bot: true
            }
        )
        .is_none()
    );
}

#[test]
fn strips_both_mention_forms_anywhere() {
    assert_eq!(strip_mention("<@42> fix the build", 42), "fix the build");
    assert_eq!(strip_mention("<@!42>   fix it  ", 42), "fix it");
    assert_eq!(strip_mention("please <@42> look", 42), "please  look");
    assert_eq!(strip_mention("<@42>", 42), "");
    // Other users' mentions stay: they may be part of the task.
    assert_eq!(strip_mention("<@42> ask <@7>", 42), "ask <@7>");
}
