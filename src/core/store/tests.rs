use super::*;
fn run() -> Conversation {
    Conversation {
        executor: ExecutorKind::T3,
        reference: "thread:example-1".into(),
    }
}

const P: &str = "/projects/example";

#[test]
fn round_trip_and_clear() {
    let store = Store::open_in_memory().unwrap();
    store
        .set_conversation("discord", "123", &run(), P.as_ref())
        .unwrap();
    assert_eq!(
        store.conversation("discord", "123", P.as_ref()).unwrap(),
        Some(run())
    );
    assert_eq!(
        store.conversation("slack", "123", P.as_ref()).unwrap(),
        None
    );
    store.clear_conversation("discord", "123").unwrap();
    assert_eq!(
        store.conversation("discord", "123", P.as_ref()).unwrap(),
        None
    );
}

#[test]
fn empty_file_migrates_reopens_and_has_private_permissions() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("state/state.db");
    let store = Store::open(&path).unwrap();
    store
        .set_conversation("discord", "123", &run(), P.as_ref())
        .unwrap();
    drop(store);
    assert_eq!(
        Store::open(&path)
            .unwrap()
            .conversation("discord", "123", P.as_ref())
            .unwrap(),
        Some(run())
    );
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        std::fs::metadata(path.parent().unwrap())
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o700
    );
}

#[test]
fn an_existing_folder_keeps_its_permissions() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempfile::tempdir().unwrap();
    let folder = temp.path().join("shared");
    std::fs::create_dir(&folder).unwrap();
    std::fs::set_permissions(&folder, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = folder.join("state.db");
    Store::open(&path).unwrap();
    let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&folder), 0o755);
    assert_eq!(mode(&path), 0o600);
}

#[test]
fn rejects_invalid_written_and_stored_reference() {
    let store = Store::open_in_memory().unwrap();
    for reference in ["", "--help", "x/y", "x\ny"] {
        let run = Conversation {
            reference: reference.into(),
            ..run()
        };
        assert!(
            store
                .set_conversation("discord", "123", &run, P.as_ref())
                .is_err()
        );
    }
    store
        .lock()
        .unwrap()
        .execute(
            "INSERT INTO conversations VALUES (?1, ?2, ?3, ?4, 0, NULL)",
            params!["discord", "123", "t3", "--help"],
        )
        .unwrap();
    assert!(store.conversation("discord", "123", P.as_ref()).is_err());
}

fn registration() -> Registration {
    Registration {
        channel_id: 123456789012345678,
        project: "/projects/example-project".into(),
        executor: ExecutorKind::T3,
        worktree: Some("main".into()),
    }
}

#[test]
fn registrations_round_trip_and_clear_the_pending_question() {
    let store = Store::open_in_memory().unwrap();
    let id = registration().channel_id;
    assert!(!store.is_pending("discord", id).unwrap());
    store.set_pending("discord", id).unwrap();
    store.set_pending("discord", id).unwrap();
    assert!(store.is_pending("discord", id).unwrap());
    assert!(!store.is_pending("slack", id).unwrap());
    store.register_channel("discord", &registration()).unwrap();
    assert!(!store.is_pending("discord", id).unwrap());
    assert_eq!(
        store.registrations("discord").unwrap(),
        vec![registration()]
    );
    assert!(store.registrations("slack").unwrap().is_empty());
    assert!(store.unregister_channel("discord", id).unwrap());
    assert!(!store.unregister_channel("discord", id).unwrap());
    assert!(store.registrations("discord").unwrap().is_empty());
}

#[test]
fn require_mention_is_stored_with_a_registration_and_round_trips() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("state.db");
    let store = Store::open(&path).unwrap();
    store
        .register_channel_with_mention("discord", &registration(), false)
        .unwrap();
    let mut other = registration();
    other.channel_id = 42;
    store.register_channel("discord", &other).unwrap();
    drop(store);
    let store = Store::open(&path).unwrap();
    assert_eq!(
        store.registrations_with_mention("discord").unwrap(),
        vec![(registration(), false), (other, true)]
    );
    // Registering again overwrites the stored value.
    store.register_channel("discord", &registration()).unwrap();
    assert!(
        store
            .registrations_with_mention("discord")
            .unwrap()
            .iter()
            .all(|(_, require)| *require)
    );
}

/// Asserts every registration of a migrated file counts as `true`.
fn migrated_registrations_require_a_mention(path: &Path) {
    let store = Store::open(path).unwrap();
    let rows = store.registrations_with_mention("discord").unwrap();
    assert!(!rows.is_empty());
    assert!(rows.iter().all(|(_, require)| *require));
    let version: u32 = store
        .lock()
        .unwrap()
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, SCHEMA_VERSION);
}

#[test]
fn version_4_database_migrates_in_place_and_old_registrations_require_a_mention() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("state.db");
    {
        let store = Store::open(&path).unwrap();
        // Roll the file back to exactly what version 4 created.
        store.raw_batch(
                "DROP TABLE mailbox_deliveries;
                 DROP TABLE registered_channels;
                 CREATE TABLE registered_channels (
                    platform TEXT NOT NULL, channel_id TEXT NOT NULL,
                    project TEXT NOT NULL, executor TEXT NOT NULL, worktree TEXT,
                    created_at INTEGER NOT NULL,
                    PRIMARY KEY(platform, channel_id)
                 );
                 INSERT INTO registered_channels VALUES ('discord', '123456789012345678', '/projects/example-project', 't3', 'main', 0);
                 PRAGMA user_version = 4;",
            );
    }
    migrated_registrations_require_a_mention(&path);
    let store = Store::open(&path).unwrap();
    assert_eq!(
        store.registrations("discord").unwrap(),
        vec![registration()]
    );
    check_event_state_round_trip(&path);
}

#[test]
fn version_1_database_migrates_in_place_and_reopens() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("state.db");
    {
        let connection = Connection::open(&path).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE conversations (
                    platform TEXT NOT NULL, conversation_id TEXT NOT NULL,
                    executor TEXT NOT NULL, reference TEXT NOT NULL, updated_at INTEGER NOT NULL,
                    PRIMARY KEY(platform, conversation_id)
                ); PRAGMA user_version = 1;
                INSERT INTO conversations VALUES ('discord', '123', 't3', 'thread:example-1', 0);",
            )
            .unwrap();
    }
    let store = Store::open(&path).unwrap();
    assert_eq!(
        store.conversation("discord", "123", P.as_ref()).unwrap(),
        Some(run())
    );
    store.register_channel("discord", &registration()).unwrap();
    store.set_pending("discord", 42).unwrap();
    store
        .set_follow_up("discord", &follow_up("thread:example-1", P))
        .unwrap();
    drop(store);
    let store = Store::open(&path).unwrap();
    let version: u32 = store
        .lock()
        .unwrap()
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, SCHEMA_VERSION);
    check_event_state_round_trip(&path);
    assert_eq!(
        store.conversation("discord", "123", P.as_ref()).unwrap(),
        Some(run())
    );
    assert_eq!(
        store.registrations("discord").unwrap(),
        vec![registration()]
    );
    assert!(store.is_pending("discord", 42).unwrap());
    assert!(store.follow_up("discord", "123").unwrap().is_some());
    // A row from version 1 has no project and is accepted for any.
    assert_eq!(
        store
            .conversation("discord", "123", Path::new("/projects/any"))
            .unwrap(),
        Some(run())
    );
    drop(store);
    migrated_registrations_require_a_mention(&path);
}

#[test]
fn a_run_from_another_project_is_no_stored_run() {
    let store = Store::open_in_memory().unwrap();
    let other = Path::new("/projects/other");
    store
        .set_conversation("discord", "123", &run(), P.as_ref())
        .unwrap();
    assert_eq!(store.conversation("discord", "123", other).unwrap(), None);
    assert_eq!(
        store.conversation("discord", "123", P.as_ref()).unwrap(),
        Some(run())
    );
    // Starting over in the other project replaces the row.
    store
        .set_conversation("discord", "123", &run(), other)
        .unwrap();
    assert_eq!(
        store.conversation("discord", "123", P.as_ref()).unwrap(),
        None
    );
}

fn follow_up(reference: &str, project: &str) -> FollowUp {
    FollowUp {
        conversation_id: "123".into(),
        channel_id: 123,
        route_channel_id: 100,
        due_at: 7200,
        note: "check the deploy".into(),
        run: Conversation {
            executor: ExecutorKind::T3,
            reference: reference.into(),
        },
        project: project.into(),
        created_at: 0,
    }
}

#[test]
fn a_follow_up_is_replaced_cleared_by_new_and_dropped_when_the_run_changes() {
    let store = Store::open_in_memory().unwrap();
    let pending = |store: &Store| store.follow_up("discord", "123").unwrap();
    store
        .set_conversation("discord", "123", &run(), P.as_ref())
        .unwrap();
    store
        .set_follow_up("discord", &follow_up("thread:example-1", P))
        .unwrap();
    let newer = FollowUp {
        note: "newer".into(),
        ..follow_up("thread:example-1", P)
    };
    store.set_follow_up("discord", &newer).unwrap();
    assert_eq!(pending(&store), Some(newer.clone()));
    assert_eq!(store.follow_ups("slack").unwrap().len(), 0);
    // The same run stored again keeps it.
    store
        .set_conversation("discord", "123", &run(), P.as_ref())
        .unwrap();
    assert_eq!(pending(&store), Some(newer.clone()));
    // `new` clears it with the conversation.
    store.clear_conversation("discord", "123").unwrap();
    assert_eq!(pending(&store), None);
    // Another reference, executor or project drops it.
    for other in [
        Conversation {
            reference: "thread:example-2".into(),
            ..run()
        },
        Conversation {
            executor: ExecutorKind::Claude,
            ..run()
        },
    ] {
        store.set_follow_up("discord", &newer).unwrap();
        store
            .set_conversation("discord", "123", &other, P.as_ref())
            .unwrap();
        assert_eq!(pending(&store), None);
    }
    store.set_follow_up("discord", &newer).unwrap();
    store
        .set_conversation("discord", "123", &run(), "/projects/other".as_ref())
        .unwrap();
    assert_eq!(pending(&store), None);
    assert!(store.clear_follow_up("discord", "123").is_ok());
}

#[test]
fn firing_takes_the_follow_up_and_counts_over_a_rolling_day() {
    let store = Store::open_in_memory().unwrap();
    store
        .set_follow_up("discord", &follow_up("thread:example-1", P))
        .unwrap();
    store.mark_fired("discord", "123", 1000).unwrap();
    assert_eq!(store.follow_up("discord", "123").unwrap(), None);
    store.mark_fired("discord", "123", 5000).unwrap();
    assert_eq!(store.fired_since("discord", "123", 0).unwrap(), 2);
    assert_eq!(store.fired_since("discord", "123", 1000).unwrap(), 1);
    assert_eq!(store.fired_since("discord", "124", 0).unwrap(), 0);
    // Entries older than two days are pruned on the next firing.
    store
        .mark_fired("discord", "124", 1000 + 3 * 86_400)
        .unwrap();
    assert_eq!(store.fired_since("discord", "123", 0).unwrap(), 0);
}

#[test]
fn version_2_database_migrates_in_place_and_keeps_its_rows() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("state.db");
    {
        let connection = Connection::open(&path).unwrap();
        connection
                .execute_batch(
                    "CREATE TABLE conversations (
                    platform TEXT NOT NULL, conversation_id TEXT NOT NULL,
                    executor TEXT NOT NULL, reference TEXT NOT NULL, updated_at INTEGER NOT NULL,
                    project TEXT,
                    PRIMARY KEY(platform, conversation_id)
                );
                CREATE TABLE registered_channels (
                    platform TEXT NOT NULL, channel_id TEXT NOT NULL,
                    project TEXT NOT NULL, executor TEXT NOT NULL, worktree TEXT,
                    created_at INTEGER NOT NULL,
                    PRIMARY KEY(platform, channel_id)
                );
                CREATE TABLE pending_registrations (
                    platform TEXT NOT NULL, channel_id TEXT NOT NULL, asked_at INTEGER NOT NULL,
                    PRIMARY KEY(platform, channel_id)
                ); PRAGMA user_version = 2;
                INSERT INTO conversations VALUES ('discord', '123', 't3', 'thread:example-1', 0, '/projects/example');
                INSERT INTO registered_channels VALUES ('discord', '123456789012345678', '/projects/example-project', 't3', 'main', 0);
                INSERT INTO pending_registrations VALUES ('discord', '42', 0);",
                )
                .unwrap();
    }
    let store = Store::open(&path).unwrap();
    store
        .set_follow_up("discord", &follow_up("thread:example-1", P))
        .unwrap();
    drop(store);
    let store = Store::open(&path).unwrap();
    let version: u32 = store
        .lock()
        .unwrap()
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, SCHEMA_VERSION);
    check_event_state_round_trip(&path);
    assert_eq!(
        store.conversation("discord", "123", P.as_ref()).unwrap(),
        Some(run())
    );
    assert_eq!(
        store.registrations("discord").unwrap(),
        vec![registration()]
    );
    assert!(store.is_pending("discord", 42).unwrap());
    assert_eq!(
        store.follow_up("discord", "123").unwrap(),
        Some(follow_up("thread:example-1", P))
    );
    drop(store);
    migrated_registrations_require_a_mention(&path);
}

/// Writes event-source state, reopens the file and reads it back.
fn check_event_state_round_trip(path: &Path) {
    let store = Store::open(path).unwrap();
    store
        .record_seen(
            "github",
            "owner/name",
            &["ci:1".into(), "issue:2".into()],
            1_000,
        )
        .unwrap();
    store
        .record_seen("github", "owner/name", &["ci:1".into()], 5_000)
        .unwrap();
    store
        .record_seen("sentry", "o/p/", &["7".into()], 2_000)
        .unwrap();
    store.record_charge("github", "owner/name", 3_000).unwrap();
    store.set_cutoff("github", "owner/name", 4_000).unwrap();
    store.set_cutoff("github", "owner/name", 6_000).unwrap();
    // A wall clock that went backwards does not move the cutoff back.
    store.set_cutoff("github", "owner/name", 5_000).unwrap();
    drop(store);
    let store = Store::open(path).unwrap();
    let mut seen = store.seen_since("github", "owner/name", 0).unwrap();
    seen.sort();
    // The first time an event was seen is kept.
    assert_eq!(
        seen,
        vec![("ci:1".into(), 1_000), ("issue:2".into(), 1_000)]
    );
    assert_eq!(store.seen_since("sentry", "o/p/", 0).unwrap().len(), 1);
    assert_eq!(
        store.charges_since("github", "owner/name", 0).unwrap(),
        vec![3_000]
    );
    assert!(
        store
            .charges_since("github", "other/repo", 0)
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.cutoff("github", "owner/name").unwrap(), Some(6_000));
    assert_eq!(store.cutoff("sentry", "o/p/").unwrap(), None);
}

#[test]
fn version_3_database_migrates_in_place_and_keeps_its_rows() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("state.db");
    {
        let store = Store::open(&path).unwrap();
        store
            .set_follow_up("discord", &follow_up("thread:example-1", P))
            .unwrap();
        // Roll the file back to exactly what version 3 created.
        store.raw_batch(
                "DROP TABLE event_seen; DROP TABLE event_charges; DROP TABLE event_cutoffs;
                 DROP TABLE mailbox_deliveries;
                 DROP TABLE registered_channels;
                 CREATE TABLE registered_channels (
                    platform TEXT NOT NULL, channel_id TEXT NOT NULL,
                    project TEXT NOT NULL, executor TEXT NOT NULL, worktree TEXT,
                    created_at INTEGER NOT NULL,
                    PRIMARY KEY(platform, channel_id)
                 );
                 INSERT INTO registered_channels VALUES ('discord', '123456789012345678', '/projects/example-project', 't3', 'main', 0);
                 PRAGMA user_version = 3;",
            );
    }
    let store = Store::open(&path).unwrap();
    assert_eq!(
        store.follow_up("discord", "123").unwrap(),
        Some(follow_up("thread:example-1", P))
    );
    drop(store);
    check_event_state_round_trip(&path);
    migrated_registrations_require_a_mention(&path);
}

#[test]
fn deletes_event_state_older_than_the_given_times() {
    let store = Store::open_in_memory().unwrap();
    store
        .record_seen("github", "w", &["old".into()], 100)
        .unwrap();
    store
        .record_seen("github", "w", &["new".into()], 200)
        .unwrap();
    store.record_charge("github", "w", 100).unwrap();
    store.record_charge("github", "w", 200).unwrap();
    store
        .record_seen("github", "w", &["ci:2:1".into()], 50)
        .unwrap();
    store
        .record_seen("github", "w", &["ci:1:1".into()], 70)
        .unwrap();
    // Every listed prefix is long-lived: ph:a at 80 stays too.
    store
        .record_seen("posthog", "1", &["ph:a".into()], 80)
        .unwrap();
    // CI attempts are kept until the longer cutoff (60): ci:2:1 at 50 goes.
    assert_eq!(
        store
            .delete_event_state_before(200, 100, &["ci:", "ph:"], 60)
            .unwrap(),
        3
    );
    let mut seen = store.seen_since("github", "w", 0).unwrap();
    seen.sort();
    assert_eq!(seen, vec![("ci:1:1".into(), 70), ("new".into(), 200)]);
    assert_eq!(store.charges_since("github", "w", 0).unwrap(), vec![200]);
}

#[test]
fn refuses_a_newer_schema() {
    let connection = Connection::open_in_memory().unwrap();
    connection
        .execute_batch("PRAGMA user_version = 7;")
        .unwrap();
    assert!(Store::from_connection(connection).is_err());
}

#[test]
fn a_store_that_cannot_be_opened_refuses_every_call_until_it_reopens() {
    let temp = tempfile::tempdir().unwrap();
    let blocker = temp.path().join("state");
    std::fs::write(&blocker, "not a folder").unwrap();
    let store = Store::open_or_unavailable(&blocker.join("state.db"));
    assert!(!store.is_open());
    let err = store
        .conversation("discord", "123", P.as_ref())
        .unwrap_err();
    assert_eq!(err.to_string(), UNAVAILABLE);
    assert!(store.registrations("discord").is_err());
    // Still unusable: the retry fails quietly.
    assert!(!store.try_reopen());

    std::fs::remove_file(&blocker).unwrap();
    assert!(store.try_reopen());
    assert!(store.is_open());
    store
        .set_conversation("discord", "123", &run(), P.as_ref())
        .unwrap();
    drop(store);
    // It is the file at the configured path.
    let store = Store::open(&blocker.join("state.db")).unwrap();
    assert_eq!(
        store.conversation("discord", "123", P.as_ref()).unwrap(),
        Some(run())
    );
}

use super::mailbox::DeliveryMark;

#[test]
fn a_delivery_mark_keeps_its_first_time_turns_delivered_and_clears_on_ack() {
    let store = Store::open_in_memory().unwrap();
    assert_eq!(store.delivery_mark("owner", 7, 11).unwrap(), None);
    store.mark_delivering("owner", 7, 11, 1_000).unwrap();
    // A second attempt of the same item keeps the first time.
    store.mark_delivering("owner", 7, 11, 2_000).unwrap();
    let delivering = DeliveryMark {
        first_tried_at: 1_000,
        delivered: false,
    };
    assert_eq!(
        store.delivery_mark("owner", 7, 11).unwrap(),
        Some(delivering)
    );
    // Another conversation, another item or another text has no mark.
    assert_eq!(store.delivery_mark("family", 7, 11).unwrap(), None);
    assert_eq!(store.delivery_mark("owner", 8, 11).unwrap(), None);
    assert_eq!(store.delivery_mark("owner", 7, 12).unwrap(), None);

    store.mark_delivered("owner", 7).unwrap();
    assert!(
        store
            .delivery_mark("owner", 7, 11)
            .unwrap()
            .unwrap()
            .delivered
    );
    store.mark_delivering("owner", 9, 13, 3_000).unwrap();
    store.mark_delivering("family", 8, 14, 3_000).unwrap();
    // The acknowledgement is cumulative and per conversation.
    store.clear_delivery_marks("owner", 8).unwrap();
    assert_eq!(store.delivery_mark("owner", 7, 11).unwrap(), None);
    assert!(store.delivery_mark("owner", 9, 13).unwrap().is_some());
    assert!(store.delivery_mark("family", 8, 14).unwrap().is_some());
}

#[test]
fn a_mark_of_another_text_under_the_same_id_is_replaced() {
    let store = Store::open_in_memory().unwrap();
    store.mark_delivering("owner", 1, 11, 1_000).unwrap();
    store.mark_delivered("owner", 1).unwrap();
    // The assistant started its ids again: item 1 is a new message.
    store.mark_delivering("owner", 1, 22, 5_000).unwrap();
    assert_eq!(store.delivery_mark("owner", 1, 11).unwrap(), None);
    assert_eq!(
        store.delivery_mark("owner", 1, 22).unwrap(),
        Some(DeliveryMark {
            first_tried_at: 5_000,
            delivered: false
        })
    );
}

#[test]
fn old_delivery_marks_are_pruned() {
    let store = Store::open_in_memory().unwrap();
    store.mark_delivering("owner", 1, 11, 1_000).unwrap();
    store.mark_delivering("owner", 2, 12, 9_000).unwrap();
    assert_eq!(store.prune_delivery_marks(5_000).unwrap(), 1);
    assert_eq!(store.delivery_mark("owner", 1, 11).unwrap(), None);
    assert!(store.delivery_mark("owner", 2, 12).unwrap().is_some());
}

#[test]
fn version_5_database_migrates_to_delivery_marks_and_keeps_its_rows() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("state.db");
    {
        let store = Store::open(&path).unwrap();
        store
            .set_conversation("discord", "123", &run(), P.as_ref())
            .unwrap();
        // Roll the file back to exactly what version 5 had.
        store.raw_batch("DROP TABLE mailbox_deliveries; PRAGMA user_version = 5;");
    }
    let store = Store::open(&path).unwrap();
    assert_eq!(
        store.conversation("discord", "123", P.as_ref()).unwrap(),
        Some(run())
    );
    store.mark_delivering("owner", 1, 11, 1_000).unwrap();
    assert!(store.delivery_mark("owner", 1, 11).unwrap().is_some());
}

#[test]
fn an_unavailable_store_refuses_delivery_marks() {
    let temp = tempfile::tempdir().unwrap();
    let blocker = temp.path().join("state");
    std::fs::write(&blocker, "not a folder").unwrap();
    let store = Store::open_or_unavailable(&blocker.join("state.db"));
    assert!(store.mark_delivering("owner", 1, 11, 1_000).is_err());
    assert!(store.delivery_mark("owner", 1, 11).is_err());
}
