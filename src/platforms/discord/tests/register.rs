use super::*;

const GUILD: u64 = 123456789012345678;
const CATEGORY: u64 = 234567890123456789;
const CHANNEL: u64 = 345678901234567890;

fn discord(root: &Path, category: Option<u64>) -> DiscordConfig {
    DiscordConfig {
        allowed_user_ids: vec![1],
        channels: vec![ChannelRoute {
            require_mention: Some(true),
            channel_id: 10,
            conversation: ConversationMode::Continue,
            project: "/configured".into(),
            executor: ExecutorKind::Claude,
            worktree: None,
        }],
        auto_register: Some(AutoRegister {
            require_mention: true,
            guild_id: GUILD,
            projects_root: root.into(),
            executor: ExecutorKind::T3,
            worktree: Some("main".into()),
            category_id: category,
        }),
    }
}

fn facts(name: &str, text: &str) -> Facts {
    Facts {
        channel_id: CHANNEL,
        channel_name: Some(name.into()),
        guild_id: Some(GUILD),
        category_id: Some(CATEGORY),
        forum: false,
        allowlisted: true,
        author_is_bot: false,
        mentions_bot: true,
        text: text.into(),
    }
}

fn root() -> tempfile::TempDir {
    tempfile::tempdir().unwrap()
}

#[test]
fn decision_for_a_mention_in_an_unrouted_channel() {
    let temp = root();
    let config = discord(temp.path(), None);
    let matched = Step::Match {
        name: "example-project".into(),
    };
    let base = facts("example-project", "fix the build");
    assert_eq!(decide_unrouted(&base, &config, false), matched);
    assert_eq!(decide_unrouted(&base, &config, true), matched);

    let ignored = [
        Facts {
            guild_id: Some(1),
            ..base.clone()
        },
        Facts {
            guild_id: None,
            ..base.clone()
        },
        Facts {
            allowlisted: false,
            ..base.clone()
        },
        Facts {
            author_is_bot: true,
            ..base.clone()
        },
        Facts {
            mentions_bot: false,
            ..base.clone()
        },
        Facts {
            channel_name: None,
            ..base.clone()
        },
    ];
    for facts in &ignored {
        assert_eq!(
            decide_unrouted(facts, &config, true),
            Step::Ignore,
            "{facts:?}"
        );
    }
    let no_table = DiscordConfig {
        auto_register: None,
        ..discord(temp.path(), None)
    };
    assert_eq!(decide_unrouted(&base, &no_table, true), Step::Ignore);

    let in_category = discord(temp.path(), Some(CATEGORY));
    assert_eq!(decide_unrouted(&base, &in_category, false), matched);
    for category in [Some(1), None] {
        let other = Facts {
            category_id: category,
            ..base.clone()
        };
        assert_eq!(decide_unrouted(&other, &in_category, false), Step::Ignore);
        // Without a configured category, any category qualifies.
        assert_eq!(decide_unrouted(&other, &config, false), matched);
    }
}

#[test]
fn use_and_create_count_only_as_answers_to_a_pending_question() {
    let temp = root();
    let config = discord(temp.path(), None);
    let use_it = facts("example-project", "USE other");
    let create = facts("example-project", "create");
    assert_eq!(
        decide_unrouted(&use_it, &config, true),
        Step::Use {
            name: "other".into()
        }
    );
    assert_eq!(
        decide_unrouted(&create, &config, true),
        Step::Create {
            name: "example-project".into()
        }
    );
    for facts in [&use_it, &create] {
        assert_eq!(
            decide_unrouted(facts, &config, false),
            Step::Match {
                name: "example-project".into()
            }
        );
    }
    // Anything else while pending just looks again.
    assert!(matches!(
        decide_unrouted(&facts("example-project", "use a b"), &config, true),
        Step::Match { .. }
    ));
    let stranger = Facts {
        allowlisted: false,
        ..use_it.clone()
    };
    assert_eq!(decide_unrouted(&stranger, &config, true), Step::Ignore);
}

#[test]
fn a_plain_message_never_registers_and_a_mention_stores_the_configured_setting() {
    let temp = root();
    let mut config = discord(temp.path(), None);
    config.auto_register.as_mut().unwrap().require_mention = false;
    std::fs::create_dir(temp.path().join("example-project")).unwrap();
    let store = Store::open_in_memory().unwrap();

    // Even with `require_mention = false` for new registrations, and even
    // while a question is pending, a plain message is ignored.
    let plain = Facts {
        mentions_bot: false,
        ..facts("example-project", "use example-project")
    };
    assert_eq!(decide_unrouted(&plain, &config, true), Step::Ignore);
    assert!(matches!(
        handle_unrouted(&plain, &config, &store).unwrap(),
        Outcome::Ignore
    ));
    assert!(store.registrations("discord").unwrap().is_empty());

    // A mention registers, with the setting stored and on the route.
    let mention = facts("example-project", "fix the build");
    let Outcome::Start { route, .. } = handle_unrouted(&mention, &config, &store).unwrap() else {
        panic!("expected a start");
    };
    assert_eq!(route.require_mention, Some(false));
    let stored = store.registrations_with_mention("discord").unwrap();
    assert_eq!(stored.len(), 1);
    assert!(!stored[0].1);
    let routes = load_routes_with_mention(&config, &stored);
    assert_eq!(routes[0].require_mention, Some(false));
}

#[test]
fn a_forum_registers_mention_free_and_a_text_channel_keeps_the_setting() {
    let temp = root();
    // `require_mention = true` for new registrations (the default).
    let config = discord(temp.path(), Some(CATEGORY));
    std::fs::create_dir(temp.path().join("example-project")).unwrap();
    std::fs::create_dir(temp.path().join("example-forum")).unwrap();
    let store = Store::open_in_memory().unwrap();

    // A mention in a post of a forum named like a folder.
    let forum = Facts {
        channel_id: CHANNEL + 1,
        forum: true,
        ..facts("example-forum", "fix the build")
    };
    let Outcome::Start { route, .. } = handle_unrouted(&forum, &config, &store).unwrap() else {
        panic!("expected a start");
    };
    assert_eq!(route.channel_id, CHANNEL + 1);
    assert_eq!(route.require_mention, Some(false));
    // A text channel gets `[discord.auto_register] require_mention`.
    let text = facts("example-project", "fix the build");
    let Outcome::Start { route, .. } = handle_unrouted(&text, &config, &store).unwrap() else {
        panic!("expected a start");
    };
    assert_eq!(route.require_mention, Some(true));
    let stored = store.registrations_with_mention("discord").unwrap();
    let mention: std::collections::HashMap<u64, bool> = stored
        .iter()
        .map(|(registration, require)| (registration.channel_id, *require))
        .collect();
    assert_eq!(mention, [(CHANNEL + 1, false), (CHANNEL, true)].into());

    // The same category rule as for text channels: a forum elsewhere
    // is ignored, and so is a plain message in a post.
    let elsewhere = Facts {
        channel_id: CHANNEL + 2,
        category_id: None,
        ..forum.clone()
    };
    assert_eq!(decide_unrouted(&elsewhere, &config, false), Step::Ignore);
    let plain = Facts {
        channel_id: CHANNEL + 2,
        mentions_bot: false,
        ..forum.clone()
    };
    assert_eq!(decide_unrouted(&plain, &config, false), Step::Ignore);
    // A forum named unlike any folder asks, as a text channel does.
    let unknown = Facts {
        channel_id: CHANNEL + 3,
        ..facts("no-such-folder", "fix the build")
    };
    let unknown = Facts {
        forum: true,
        ..unknown
    };
    assert!(matches!(
        handle_unrouted(&unknown, &config, &store).unwrap(),
        Outcome::Say(_)
    ));
}

#[test]
fn matching_folder_registers_and_starts_missing_folder_asks() {
    let temp = root();
    let config = discord(temp.path(), None);
    let store = Store::open_in_memory().unwrap();
    let mention = facts("example-project", "fix the build");

    // No folder yet: the question, remembered, and no route.
    std::fs::create_dir(temp.path().join("other")).unwrap();
    let Outcome::Say(text) = handle_unrouted(&mention, &config, &store).unwrap() else {
        panic!("expected the question");
    };
    assert!(
        text.contains("`use <folder>`") && text.contains("`create`"),
        "{text}"
    );
    assert!(text.contains("`other`"), "{text}");
    assert!(store.is_pending("discord", CHANNEL).unwrap());
    assert!(store.registrations("discord").unwrap().is_empty());

    // With the folder: registered, and the message starts the conversation.
    std::fs::create_dir(temp.path().join("example-project")).unwrap();
    let Outcome::Start { route, say } = handle_unrouted(&mention, &config, &store).unwrap() else {
        panic!("expected a start");
    };
    let expected = temp.path().canonicalize().unwrap().join("example-project");
    assert_eq!(route.project, expected);
    assert_eq!(route.channel_id, CHANNEL);
    assert_eq!(route.executor, ExecutorKind::T3);
    assert_eq!(route.worktree.as_deref(), Some("main"));
    assert!(say.contains("`example-project`"), "{say}");
    assert!(!store.is_pending("discord", CHANNEL).unwrap());
    assert_eq!(
        store.registrations("discord").unwrap(),
        vec![Registration {
            channel_id: CHANNEL,
            project: expected,
            executor: ExecutorKind::T3,
            worktree: Some("main".into()),
        }]
    );
}

#[test]
fn use_and_create_after_the_question_and_their_refusals() {
    let temp = root();
    let config = discord(temp.path(), None);
    let store = Store::open_in_memory().unwrap();
    std::fs::create_dir(temp.path().join("other")).unwrap();
    std::fs::write(temp.path().join("a-file"), "").unwrap();

    // Without a pending question, `use` is an ordinary message.
    let use_other = facts("new-thing", "use other");
    assert!(matches!(
        handle_unrouted(&use_other, &config, &store).unwrap(),
        Outcome::Say(text) if text.starts_with("No project folder")
    ));
    // Now pending.
    for (name, why) in [
        ("../other", "dot-dot"),
        ("a-file", "file"),
        ("missing", "missing"),
        ("/tmp", "absolute"),
    ] {
        let outcome =
            handle_unrouted(&facts("new-thing", &format!("use {name}")), &config, &store).unwrap();
        assert!(
            matches!(&outcome, Outcome::Say(text) if text.starts_with("Cannot use")),
            "{why}: {outcome:?}"
        );
    }
    assert!(store.is_pending("discord", CHANNEL).unwrap());
    let Outcome::Registered { route, say } = handle_unrouted(&use_other, &config, &store).unwrap()
    else {
        panic!("expected use to register");
    };
    assert_eq!(
        route.project,
        temp.path().canonicalize().unwrap().join("other")
    );
    assert!(say.contains("`other`"), "{say}");
    assert!(!store.is_pending("discord", CHANNEL).unwrap());

    // `create` in another pending channel makes exactly one 0755 folder.
    use std::os::unix::fs::PermissionsExt;
    let create = Facts {
        channel_id: 7,
        ..facts("brand-new", "create")
    };
    assert!(matches!(
        handle_unrouted(&create, &config, &store).unwrap(),
        Outcome::Say(_)
    ));
    assert!(
        !temp.path().join("brand-new").exists(),
        "the question creates nothing"
    );
    let Outcome::Registered { route, .. } = handle_unrouted(&create, &config, &store).unwrap()
    else {
        panic!("expected create to register");
    };
    let made = temp.path().canonicalize().unwrap().join("brand-new");
    assert_eq!(route.project, made);
    assert_eq!(
        std::fs::metadata(&made).unwrap().permissions().mode() & 0o777,
        0o755
    );
    assert_eq!(std::fs::read_dir(&made).unwrap().count(), 0);

    // `create` refuses a channel name that cannot be a folder name.
    let odd = Facts {
        channel_id: 8,
        ..facts("über-projekt", "create")
    };
    handle_unrouted(&odd, &config, &store).unwrap();
    assert!(matches!(
        handle_unrouted(&odd, &config, &store).unwrap(),
        Outcome::Say(text) if text.starts_with("Cannot create")
    ));
    assert_eq!(store.registrations("discord").unwrap().len(), 2);
}

#[test]
fn every_path_escape_is_refused() {
    let temp = root();
    let base = temp.path().join("root");
    std::fs::create_dir(&base).unwrap();
    std::fs::create_dir(temp.path().join("outside")).unwrap();
    std::fs::create_dir(base.join("inside")).unwrap();
    std::fs::write(base.join("file"), "").unwrap();
    std::os::unix::fs::symlink(temp.path().join("outside"), base.join("escape")).unwrap();
    std::os::unix::fs::symlink(base.join("inside"), base.join("alias")).unwrap();
    std::os::unix::fs::symlink("/", base.join("slash")).unwrap();

    for (name, expected) in [
        ("..", PathError::InvalidName),
        (".", PathError::InvalidName),
        ("../outside", PathError::InvalidName),
        ("/etc", PathError::InvalidName),
        ("inside/..", PathError::InvalidName),
        ("a/b", PathError::InvalidName),
        ("a\\b", PathError::InvalidName),
        (".hidden", PathError::InvalidName),
        ("-flag", PathError::InvalidName),
        ("", PathError::InvalidName),
        ("a b", PathError::InvalidName),
        ("ünï", PathError::InvalidName),
        ("x\n", PathError::InvalidName),
        (&"a".repeat(65), PathError::InvalidName),
        ("escape", PathError::OutsideRoot),
        ("slash", PathError::OutsideRoot),
        ("file", PathError::NotAFolder),
        ("missing", PathError::NotFound),
    ] {
        assert_eq!(project_in_root(&base, name), Err(expected), "{name:?}");
        if expected != PathError::NotFound {
            assert!(create_project(&base, name).is_err(), "create {name:?}");
        }
    }
    let canonical = base.canonicalize().unwrap();
    assert_eq!(
        project_in_root(&base, "inside"),
        Ok(canonical.join("inside"))
    );
    // A link to a folder inside the root lands on that folder.
    assert_eq!(
        project_in_root(&base, "alias"),
        Ok(canonical.join("inside"))
    );
    assert!(project_in_root(&base, &"a".repeat(64)).is_err_and(|e| e == PathError::NotFound));
    assert_eq!(
        create_project(&base, "inside"),
        Err(PathError::AlreadyExists)
    );
    assert_eq!(
        std::fs::read_dir(temp.path().join("outside"))
            .unwrap()
            .count(),
        0
    );
}

#[test]
fn folder_list_leaves_out_hidden_and_unusable_and_is_capped() {
    let temp = root();
    let base = temp.path();
    for name in [".hidden", "b-project", "a.project"] {
        std::fs::create_dir(base.join(name)).unwrap();
    }
    std::fs::write(base.join("file"), "").unwrap();
    std::os::unix::fs::symlink("/", base.join("escape")).unwrap();
    assert_eq!(list_folders(base), vec!["a.project", "b-project"]);
    for i in 0..30 {
        std::fs::create_dir(base.join(format!("p{i:02}"))).unwrap();
    }
    let listed = list_folders(base);
    assert_eq!(listed.len(), MAX_LISTED);
    assert_eq!(listed[0], "a.project");
}

#[test]
fn a_folder_swapped_for_a_symlink_out_of_the_root_is_refused_at_load_and_use() {
    let temp = root();
    let base = temp.path().join("root");
    std::fs::create_dir_all(base.join("project")).unwrap();
    std::fs::create_dir(temp.path().join("outside")).unwrap();
    let config = discord(&base, None);
    let registration = Registration {
        channel_id: CHANNEL,
        project: project_in_root(&base, "project").unwrap(),
        executor: ExecutorKind::T3,
        worktree: Some("main".into()),
    };
    let routes = load_routes(&config, std::slice::from_ref(&registration));
    assert_eq!(routes.len(), 1);
    assert!(project_still_inside(&config, &routes[0].project));

    std::fs::remove_dir(base.join("project")).unwrap();
    std::os::unix::fs::symlink(temp.path().join("outside"), base.join("project")).unwrap();
    assert!(!project_still_inside(&config, &routes[0].project), "at use");
    assert!(
        load_routes(&config, std::slice::from_ref(&registration)).is_empty(),
        "at load"
    );

    std::fs::remove_file(base.join("project")).unwrap();
    assert!(
        !project_still_inside(&config, &registration.project),
        "gone"
    );
    let no_table = DiscordConfig {
        auto_register: None,
        ..discord(&base, None)
    };
    std::fs::create_dir(base.join("project")).unwrap();
    assert!(load_routes(&config, std::slice::from_ref(&registration)).len() == 1);
    assert!(load_routes(&no_table, &[registration]).is_empty());
}

#[test]
fn a_bad_stored_worktree_or_combination_is_skipped() {
    let temp = root();
    std::fs::create_dir(temp.path().join("project")).unwrap();
    let config = discord(temp.path(), None);
    let good = Registration {
        channel_id: CHANNEL,
        project: project_in_root(temp.path(), "project").unwrap(),
        executor: ExecutorKind::T3,
        worktree: None,
    };
    for (executor, worktree) in [
        (ExecutorKind::T3, "--upload-pack=evil"),
        (ExecutorKind::T3, "a b"),
        (ExecutorKind::T3, ""),
        (ExecutorKind::Claude, "main"),
    ] {
        let bad = Registration {
            executor,
            worktree: Some(worktree.into()),
            ..good.clone()
        };
        assert!(load_routes(&config, &[bad]).is_empty(), "{worktree:?}");
    }
    assert_eq!(load_routes(&config, &[good]).len(), 1);
}

#[test]
fn shown_names_are_cleaned() {
    assert_eq!(clean("a`b\nc\r"), "abc");
    assert_eq!(clean(&"x".repeat(300)).chars().count(), 100);
    assert_eq!(clean("-# t3 `forged`"), "-\\# t3 forged");
    let text = question("bad`name\n-# t3 `x`", &["ok".into()]);
    assert_eq!(text.lines().count(), 1, "{text}");
    assert!(!text.contains("-# "), "{text}");
    assert!(text.contains("`ok`"), "{text}");
}

#[test]
fn unregister_refers_config_channels_to_the_config_file() {
    let temp = root();
    let config = discord(temp.path(), None);
    assert_eq!(unregister(&config, 10), Unregister::InConfig);
    assert_eq!(unregister(&config, CHANNEL), Unregister::Remove(CHANNEL));
    assert!(is_unregister("  Unregister "));
    assert!(!is_unregister("unregister now"));
}
