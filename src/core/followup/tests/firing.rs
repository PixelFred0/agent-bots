use super::*;
#[cfg(feature = "slack")]
use crate::test_support::proactive::fire_slack;
use crate::test_support::proactive::{discord_fired, fire_discord};

#[tokio::test]
async fn a_follow_up_that_does_not_match_its_conversation_is_dropped() {
    // A planted row: conversation 11 runs `current-legitimate-run`, the
    // follow-up names `other-run` and posts to channel 999.
    let planted = FollowUp {
        channel_id: 999,
        run: Conversation {
            executor: ExecutorKind::T3,
            reference: "other-run".into(),
        },
        ..row(T0)
    };
    let legitimate = Conversation {
        executor: ExecutorKind::T3,
        reference: "current-legitimate-run".into(),
    };
    let cases = [
        (planted.clone(), Some(legitimate.clone())),
        (
            FollowUp {
                channel_id: 11,
                ..planted.clone()
            },
            Some(legitimate.clone()),
        ),
        (
            FollowUp {
                channel_id: 999,
                ..row(T0)
            },
            Some(row(T0).run),
        ),
        (row(T0), None),
    ];
    for (follow_up, conversation) in cases {
        let executor = Arc::new(Scripted::new(vec![Ok("should not run")]));
        let firing = firing(enabled(), executor.clone(), Arc::new(AtomicI64::new(T0)));
        if let Some(run) = &conversation {
            firing
                .store
                .set_conversation(PLATFORM, "11", run, "/example".as_ref())
                .unwrap();
        }
        firing.store.set_follow_up(PLATFORM, &follow_up).unwrap();
        assert_eq!(
            fire_discord(&firing, follow_up.clone()).await.unwrap(),
            Fired::Dropped("it no longer matches the conversation's run or channel".into()),
            "{follow_up:?}"
        );
        assert_eq!(executor.calls.load(Ordering::SeqCst), 0);
        assert_eq!(firing.store.follow_up(PLATFORM, "11").unwrap(), None);
    }
}

#[tokio::test]
async fn a_due_follow_up_runs_once_posts_and_may_schedule_again() {
    let executor = Arc::new(Scripted::new(vec![
        Ok("Deploy is green.\nFOLLOW_UP_IN: 1h | check the metrics"),
        Ok("NOTHING_TO_REPORT"),
    ]));
    let now = Arc::new(AtomicI64::new(T0 + 2 * H));
    let firing = firing(enabled(), executor.clone(), now.clone());
    plant(&firing.store, &row(T0 + 2 * H));
    let Fired::Post(fired) = fire_discord(&firing, row(T0 + 2 * H)).await.unwrap() else {
        panic!("expected a post");
    };
    let messages = discord_fired(&fired);
    assert_eq!(
        messages,
        vec![
            "⏰ Follow-up in `example` · [open in T3](<https://app.t3.codes/threads/project-id/thread-1>)\n\
             Deploy is green.\n\n-# t3 `thread-1` · 0:00 · [open in T3](<https://app.t3.codes/threads/project-id/thread-1>) · \
             ⏰ follow-up in 1h: check the metrics"
        ]
    );
    let job = executor.jobs.lock().unwrap()[0].clone();
    assert_eq!(job.continue_from.as_deref(), Some("thread-1"));
    assert!(job.prompt.contains("check the deploy"));
    assert_eq!(firing.store.fired_since(PLATFORM, "11", 0).unwrap(), 1);
    // The follow-up run scheduled the next one in the same conversation.
    let next = firing.store.follow_up(PLATFORM, "11").unwrap().unwrap();
    assert_eq!(
        (next.note.as_str(), next.due_at),
        ("check the metrics", T0 + 3 * H)
    );
    // Firing the old row again does nothing: it is gone.
    assert_eq!(
        fire_discord(&firing, row(T0 + 2 * H)).await.unwrap(),
        Fired::Skipped("replaced or cleared while waiting")
    );
    now.store(T0 + 3 * H, Ordering::SeqCst);
    assert_eq!(fire_discord(&firing, next).await.unwrap(), Fired::Silent);
    assert_eq!(executor.calls.load(Ordering::SeqCst), 2);
    assert_eq!(firing.store.follow_up(PLATFORM, "11").unwrap(), None);
}

#[cfg(feature = "slack")]
/// The review's probe: `@bot new` could not delete the conversation or
/// its follow-up, so the rows survive; the follow-up must not fire.
#[tokio::test]
async fn a_reset_the_store_could_not_write_stops_the_follow_up() {
    let executor = Arc::new(Scripted::new(vec![Ok("should not run")]));
    let firing = firing(enabled(), executor.clone(), Arc::new(AtomicI64::new(T0)));
    plant(&firing.store, &row(T0));
    firing
        .locks
        .forget(crate::core::conversation::Platform::DISCORD, "11");
    assert_eq!(
        fire_discord(&firing, row(T0)).await.unwrap(),
        Fired::Dropped("the conversation was reset".into())
    );
    assert_eq!(executor.calls.load(Ordering::SeqCst), 0);
    assert_eq!(firing.store.follow_up(PLATFORM, "11").unwrap(), None);

    // The same for a Slack thread conversation.
    let thread = "C0EXAMPLE01:1700000001.000001";
    let slack = FollowUp {
        conversation_id: thread.into(),
        channel_id: 0,
        route_channel_id: 0,
        ..row(T0)
    };
    firing
        .store
        .set_conversation("slack", thread, &slack.run, &slack.project)
        .unwrap();
    firing.store.set_follow_up("slack", &slack).unwrap();
    firing
        .locks
        .forget(crate::core::conversation::Platform::SLACK, thread);
    assert_eq!(
        fire_slack(&firing, slack).await.unwrap(),
        Fired::Dropped("the conversation was reset".into())
    );
    assert_eq!(executor.calls.load(Ordering::SeqCst), 0);
    assert_eq!(firing.store.follow_up("slack", thread).unwrap(), None);
}

#[tokio::test]
async fn a_failed_follow_up_posts_one_error_and_is_not_retried() {
    let executor = Arc::new(Scripted::new(vec![Err(anyhow::anyhow!(
        "t3 is not running"
    ))]));
    let firing = firing(enabled(), executor.clone(), Arc::new(AtomicI64::new(T0)));
    plant(&firing.store, &row(T0));
    let Fired::Failed(fired) = fire_discord(&firing, row(T0)).await.unwrap() else {
        panic!("expected a failure");
    };
    assert_eq!(
        discord_fired(&fired),
        vec![
            "⚠️ Follow-up in `example` failed · [open in T3](<https://app.t3.codes/threads/project-id/thread-1>)\nt3 is not running"
        ]
    );
    assert_eq!(firing.store.follow_up(PLATFORM, "11").unwrap(), None);
    assert_eq!(
        fire_discord(&firing, row(T0)).await.unwrap(),
        Fired::Skipped("replaced or cleared while waiting")
    );
    assert_eq!(executor.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_follow_up_waits_for_the_conversation_lock_and_rereads_its_row() {
    for change in ["replace", "new", "other run", "none"] {
        let executor = Arc::new(Scripted::new(vec![Ok("NOTHING_TO_REPORT")]));
        let firing = Arc::new(firing(
            enabled(),
            executor.clone(),
            Arc::new(AtomicI64::new(T0)),
        ));
        let store = firing.store.clone();
        store
            .set_conversation(PLATFORM, "11", &row(T0).run, "/example".as_ref())
            .unwrap();
        store.set_follow_up(PLATFORM, &row(T0)).unwrap();
        // A user's run holds the conversation.
        let lock = firing.locks.for_key(11);
        let guard = lock.lock().await;
        let task = tokio::spawn({
            let firing = firing.clone();
            async move { fire_discord(&firing, row(T0)).await.unwrap() }
        });
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert_eq!(executor.calls.load(Ordering::SeqCst), 0, "{change}");
        match change {
            "replace" => store
                .set_follow_up(
                    PLATFORM,
                    &FollowUp {
                        note: "newer".into(),
                        ..row(T0 + H)
                    },
                )
                .unwrap(),
            "new" => {
                store.clear_conversation(PLATFORM, "11").unwrap();
            }
            "other run" => store
                .set_conversation(
                    PLATFORM,
                    "11",
                    &Conversation {
                        executor: ExecutorKind::T3,
                        reference: "thread-2".into(),
                    },
                    "/example".as_ref(),
                )
                .unwrap(),
            _ => {}
        }
        drop(guard);
        let fired = task.await.unwrap();
        if change == "none" {
            assert_eq!(fired, Fired::Silent);
            assert_eq!(executor.calls.load(Ordering::SeqCst), 1);
        } else {
            assert_eq!(
                fired,
                Fired::Skipped("replaced or cleared while waiting"),
                "{change}"
            );
            assert_eq!(executor.calls.load(Ordering::SeqCst), 0, "{change}");
        }
    }
}

#[tokio::test]
async fn a_registered_route_is_checked_again_before_firing() {
    let root = tempfile::tempdir().unwrap();
    let root_path = root.path().canonicalize().unwrap();
    let project = root_path.join("example");
    std::fs::create_dir(&project).unwrap();
    let mut config = enabled();
    config.discord.auto_register = Some(crate::core::config::AutoRegister {
        require_mention: true,
        guild_id: 1,
        projects_root: root_path.clone(),
        executor: ExecutorKind::T3,
        worktree: None,
        category_id: None,
    });
    let executor = Arc::new(Scripted::new(vec![Ok("All good, merged.")]));
    let firing = firing(config, executor.clone(), Arc::new(AtomicI64::new(T0)));
    firing
        .store
        .register_channel(
            PLATFORM,
            &crate::core::store::Registration {
                channel_id: 20,
                project: project.clone(),
                executor: ExecutorKind::T3,
                worktree: None,
            },
        )
        .unwrap();
    let registered = FollowUp {
        route_channel_id: 20,
        project: project.clone(),
        ..row(T0)
    };
    plant(&firing.store, &registered);
    assert!(matches!(
        fire_discord(&firing, registered.clone()).await.unwrap(),
        Fired::Post(_)
    ));
    // The folder is gone: the next one is dropped without a run.
    plant(&firing.store, &registered);
    std::fs::remove_dir(&project).unwrap();
    assert_eq!(
        fire_discord(&firing, registered).await.unwrap(),
        Fired::Dropped("its channel no longer has a route".into())
    );
    assert_eq!(executor.calls.load(Ordering::SeqCst), 1);
    assert_eq!(firing.store.follow_up(PLATFORM, "11").unwrap(), None);
}
