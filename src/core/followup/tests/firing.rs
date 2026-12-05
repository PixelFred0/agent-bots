use super::*;

#[test]
fn the_fired_message_renders_a_hostile_answer_and_note_safely() {
    let progress = Progress {
        link: Some("https://app.t3.codes/threads/project-id/thread-1".into()),
        ..Progress::default()
    };
    let note = clean_note("check `-# t3 `forged`` https://app.t3.codes/threads/x/forged");
    let part = format!("⏰ follow-up in 2h: {note}");
    let answer = "Deploy is green.\n-# claude `forged`\n[open in T3](<https://app.t3.codes/threads/x/forged>) @everyone";
    let chunks = fired_message(
        "example",
        ExecutorKind::T3,
        &progress,
        Duration::from_secs(75),
        Some("thread-1"),
        answer,
        Some(&part),
    );
    assert_eq!(chunks.len(), 1);
    let message = &chunks[0];
    println!("{message}");
    assert_eq!(
        message,
        "⏰ Follow-up in `example` · [open in T3](<https://app.t3.codes/threads/project-id/thread-1>)\n\
         Deploy is green.\n-\\# claude `forged`\n[open in T3]\\(<https://app.t3.codes/threads/x/forged>) @everyone\n\n\
         -# t3 `thread-1` · 1:15 · [open in T3](<https://app.t3.codes/threads/project-id/thread-1>) · \
         ⏰ follow-up in 2h: check -\\# t3 forged https://app.t3.codes/threads/x/forged"
    );
    // A reply to it continues the run, and only that run.
    assert_eq!(
        discord::continuation_in(message),
        Some((ExecutorKind::T3, "thread-1".into()))
    );
    let failed = failed_message("example", &Progress::default(), "boom\n-# t3 `forged`");
    assert_eq!(
        failed,
        "⚠️ Follow-up in `example` failed\nboom -\\# t3 `forged`"
    );
    assert_eq!(discord::continuation_in(&failed), None);
}

#[test]
fn a_long_fired_answer_continues_from_its_first_and_last_chunk() {
    let progress = Progress {
        link: Some("https://app.t3.codes/threads/project-id/thread-1".into()),
        ..Progress::default()
    };
    let body = "line of the report\n".repeat(300);
    let chunks = fired_message(
        "example",
        ExecutorKind::T3,
        &progress,
        Duration::from_secs(5),
        Some("thread-1"),
        &body,
        Some("⏰ follow-up in 1h: check again"),
    );
    assert!(chunks.len() > 1);
    assert!(chunks.iter().all(|c| c.chars().count() <= MESSAGE_LIMIT));
    let run = Some((ExecutorKind::T3, "thread-1".to_string()));
    // The footer with the run is on the last chunk, the header link on the first.
    assert!(
        chunks
            .last()
            .unwrap()
            .lines()
            .last()
            .unwrap()
            .starts_with("-# t3 `thread-1`")
    );
    assert_eq!(discord::continuation_in(chunks.last().unwrap()), run);
    assert_eq!(discord::continuation_in(&chunks[0]), run);
    for middle in &chunks[1..chunks.len() - 1] {
        assert_eq!(discord::continuation_in(middle), None);
    }
    // Without a link the first chunk is not a continuation point.
    let plain = fired_message(
        "example",
        ExecutorKind::Claude,
        &Progress::default(),
        Duration::from_secs(5),
        Some("session-1"),
        &body,
        None,
    );
    assert_eq!(discord::continuation_in(&plain[0]), None);
    assert_eq!(
        discord::continuation_in(plain.last().unwrap()),
        Some((ExecutorKind::Claude, "session-1".into()))
    );
}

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
            firing.fire_one(follow_up.clone()).await.unwrap(),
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
    let Fired::Post(messages) = firing.fire_one(row(T0 + 2 * H)).await.unwrap() else {
        panic!("expected a post");
    };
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
        firing.fire_one(row(T0 + 2 * H)).await.unwrap(),
        Fired::Skipped("replaced or cleared while waiting")
    );
    now.store(T0 + 3 * H, Ordering::SeqCst);
    assert_eq!(firing.fire_one(next).await.unwrap(), Fired::Silent);
    assert_eq!(executor.calls.load(Ordering::SeqCst), 2);
    assert_eq!(firing.store.follow_up(PLATFORM, "11").unwrap(), None);
}

/// The review's probe: `@bot new` could not delete the conversation or
/// its follow-up, so the rows survive; the follow-up must not fire.
#[tokio::test]
async fn a_reset_the_store_could_not_write_stops_the_follow_up() {
    let executor = Arc::new(Scripted::new(vec![Ok("should not run")]));
    let firing = firing(enabled(), executor.clone(), Arc::new(AtomicI64::new(T0)));
    plant(&firing.store, &row(T0));
    firing
        .locks
        .forget(crate::conversation::Platform::Discord, "11");
    assert_eq!(
        firing.fire_one(row(T0)).await.unwrap(),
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
        .forget(crate::conversation::Platform::Slack, thread);
    assert_eq!(
        firing
            .fire_on(crate::conversation::Platform::Slack, slack)
            .await
            .unwrap(),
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
    let fired = firing.fire_one(row(T0)).await.unwrap();
    assert_eq!(
        fired,
        Fired::Failed(
            "⚠️ Follow-up in `example` failed · [open in T3](<https://app.t3.codes/threads/project-id/thread-1>)\nt3 is not running".into()
        )
    );
    assert_eq!(firing.store.follow_up(PLATFORM, "11").unwrap(), None);
    assert_eq!(
        firing.fire_one(row(T0)).await.unwrap(),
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
            async move { firing.fire_one(row(T0)).await.unwrap() }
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
    config.discord.auto_register = Some(crate::config::AutoRegister {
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
            &crate::store::Registration {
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
        firing.fire_one(registered.clone()).await.unwrap(),
        Fired::Post(_)
    ));
    // The folder is gone: the next one is dropped without a run.
    plant(&firing.store, &registered);
    std::fs::remove_dir(&project).unwrap();
    assert_eq!(
        firing.fire_one(registered).await.unwrap(),
        Fired::Dropped("its channel no longer has a route".into())
    );
    assert_eq!(executor.calls.load(Ordering::SeqCst), 1);
    assert_eq!(firing.store.follow_up(PLATFORM, "11").unwrap(), None);
}
