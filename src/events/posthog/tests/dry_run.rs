use super::*;

#[tokio::test]
async fn poll_posthog_once_without_a_state_file_creates_none() {
    let dir = tempfile::tempdir().unwrap();
    let mut config: Config =
        toml::from_str("prompt_template = \"{task}\"\n[discord]\nallowed_user_ids = [1]").unwrap();
    config.state_path = dir.path().join("state/state.db");
    config.posthog = Some(PosthogConfig {
        base_url: "https://eu.posthog.com".into(),
        watch: vec![watch()],
    });
    let client = PosthogClient::new(FakeTransport::new(both(&[(ID_A, 100, 1)])), base());
    poll_once_with(&config, &client).await.unwrap();
    assert!(!dir.path().join("state").exists());
}

/// Every file in `dir` with its bytes.
fn snapshot(dir: &std::path::Path) -> Vec<(String, Vec<u8>)> {
    let mut files: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .map(|p| (p.display().to_string(), std::fs::read(&p).unwrap()))
        .collect();
    files.sort();
    files
}

#[tokio::test]
async fn poll_posthog_once_leaves_an_existing_store_byte_for_byte_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let t0 = Utc::now() - TimeDelta::minutes(30);
    let mut state = start_watch(&dir, t0).await;
    poll_at(&mut state, nothing(), t0).await;
    poll_at(
        &mut state,
        both(&[(ID_A, 100, 1)]),
        t0 + TimeDelta::minutes(1),
    )
    .await;
    drop(state);
    let before = snapshot(dir.path());

    let mut config: Config =
        toml::from_str("prompt_template = \"{task}\"\n[discord]\nallowed_user_ids = [1]").unwrap();
    config.state_path = dir.path().join("state.db");
    config.posthog = Some(PosthogConfig {
        base_url: "https://eu.posthog.com".into(),
        watch: vec![watch()],
    });
    let client = PosthogClient::new(
        FakeTransport::new(both(&[(ID_A, 100, 1), (ID_B, 90, 1)])),
        base(),
    );
    poll_once_with(&config, &client).await.unwrap();
    assert_eq!(snapshot(dir.path()), before);
}

fn once_config(path: std::path::PathBuf) -> Config {
    let mut config: Config =
        toml::from_str("prompt_template = \"{task}\"\n[discord]\nallowed_user_ids = [1]").unwrap();
    config.state_path = path;
    config.posthog = Some(PosthogConfig {
        base_url: "https://eu.posthog.com".into(),
        watch: vec![watch()],
    });
    config
}

#[tokio::test]
async fn poll_posthog_once_does_not_migrate_an_older_store() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.db");
    {
        let connection = rusqlite::Connection::open(&path).unwrap();
        connection
            .execute_batch("CREATE TABLE conversations (x TEXT); PRAGMA user_version = 3;")
            .unwrap();
    }
    let before = snapshot(dir.path());
    let err = open_read_only(&path).unwrap_err();
    assert_eq!(
        err,
        format!(
            "the state file has schema 3 while this build reads {}",
            crate::core::store::SCHEMA_VERSION
        )
    );
    let client = PosthogClient::new(FakeTransport::new(both(&[(ID_A, 100, 1)])), base());
    poll_once_with(&once_config(path), &client).await.unwrap();
    assert_eq!(snapshot(dir.path()), before);
}

/// A store with one reported issue, written through the normal path.
async fn reported_store(dir: &tempfile::TempDir) {
    let t0 = Utc::now() - TimeDelta::minutes(30);
    let mut state = start_watch(dir, t0).await;
    poll_at(&mut state, nothing(), t0).await;
    poll_at(
        &mut state,
        both(&[(ID_A, 100, 1)]),
        t0 + TimeDelta::minutes(1),
    )
    .await;
}

#[cfg(all(feature = "discord", feature = "posthog"))]
#[tokio::test]
async fn poll_posthog_once_reads_a_read_only_file() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    reported_store(&dir).await;
    let path = dir.path().join("state.db");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400)).unwrap();
    let connection = open_read_only(&path).unwrap();
    let state = read_state(&connection, &watch(), Utc::now()).unwrap();
    assert!(state.polled);
    assert!(state.seen.contains(&IssueId::parse(ID_A).unwrap()));
    assert_eq!(state.charges.len(), 1);
    let before = snapshot(dir.path());
    let client = PosthogClient::new(FakeTransport::new(both(&[(ID_A, 100, 1)])), base());
    poll_once_with(&once_config(path), &client).await.unwrap();
    assert_eq!(snapshot(dir.path()), before);
}

#[tokio::test]
async fn poll_posthog_once_reads_beside_an_open_daemon_store() {
    let dir = tempfile::tempdir().unwrap();
    reported_store(&dir).await;
    let path = dir.path().join("state.db");
    // The daemon keeps its store open (and writes) while the flag reads.
    let daemon = Store::open(&path).unwrap();
    daemon
        .record_seen("posthog", "12345", &[format!("ph:{ID_B}")], ms(Utc::now()))
        .unwrap();
    let connection = open_read_only(&path).unwrap();
    let state = read_state(&connection, &watch(), Utc::now()).unwrap();
    assert!(state.seen.contains(&IssueId::parse(ID_B).unwrap()));
    let client = PosthogClient::new(FakeTransport::new(both(&[(ID_A, 100, 1)])), base());
    poll_once_with(&once_config(path), &client).await.unwrap();
    drop(daemon);
}

#[tokio::test]
async fn poll_posthog_once_says_why_the_store_cannot_be_opened() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing.db");
    assert_eq!(
        open_read_only(&missing).unwrap_err(),
        format!("{} does not exist", missing.display())
    );
    let locked = dir.path().join("locked.db");
    std::fs::write(&locked, b"").unwrap();
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
    // Root reads anything; the check means something only as a user.
    if std::fs::File::open(&locked).is_err() {
        assert_eq!(
            open_read_only(&locked).unwrap_err(),
            format!("no permission to read {}", locked.display())
        );
    }
    let text = dir.path().join("notes.db");
    std::fs::write(
        &text,
        "this is not a database, just some text that is long enough to have a header",
    )
    .unwrap();
    assert_eq!(
        open_read_only(&text).unwrap_err(),
        format!("{} is not an SQLite database", text.display())
    );
    // Each error names only the configured path.
    for err in [
        open_read_only(&missing).unwrap_err(),
        open_read_only(&text).unwrap_err(),
    ] {
        assert_eq!(
            err.matches(&*dir.path().display().to_string()).count(),
            1,
            "{err}"
        );
    }
}

#[cfg(all(feature = "discord", feature = "posthog"))]
#[tokio::test]
async fn poll_posthog_once_counts_an_unparsable_stored_id_as_the_daemon_logs_it() {
    let dir = tempfile::tempdir().unwrap();
    reported_store(&dir).await;
    let path = dir.path().join("state.db");
    {
        let daemon = Store::open(&path).unwrap();
        daemon
            .record_seen(
                "posthog",
                &watch_key(&watch()),
                &["ph:not-a-uuid".to_string()],
                ms(Utc::now()),
            )
            .unwrap();
    }
    let connection = open_read_only(&path).unwrap();
    let state = read_state(&connection, &watch(), Utc::now()).unwrap();
    assert_eq!(state.unreadable, 1);
    assert!(state.seen.contains(&IssueId::parse(ID_A).unwrap()));
}

#[cfg(all(feature = "discord", feature = "posthog"))]
/// The daemon uses a watch's stored cutoff only to know whether it has
/// polled before; it does not skip an issue that was first seen before
/// the cutoff. The flag agrees: both treat such an issue as new.
#[tokio::test]
async fn an_issue_first_seen_before_the_cutoff_runs_in_the_daemon_and_in_the_flag() {
    let dir = tempfile::tempdir().unwrap();
    let t0 = Utc::now() - TimeDelta::minutes(30);
    {
        let mut state = start_watch(&dir, t0).await;
        poll_at(&mut state, nothing(), t0).await;
    }
    let later = t0 + TimeDelta::minutes(5);
    let old = issue(ID_B, 100, 1);
    assert!(old.first_seen.unwrap() < t0, "predates the stored cutoff");
    let connection = open_read_only(&dir.path().join("state.db")).unwrap();
    let state = read_state(&connection, &watch(), later).unwrap();
    assert_eq!(
        classify(&watch(), &[old], &state, later),
        [Verdict::WouldRun]
    );
    drop(connection);
    let mut daemon = start_watch(&dir, later).await;
    let poll = poll_at(&mut daemon, both(&[(ID_B, 100, 1)]), later).await;
    assert_eq!(poll.jobs.len(), 1, "the daemon runs it too");
}

#[test]
fn the_once_flag_tells_the_four_cases_apart() {
    let now = utc("2026-12-01T10:00:00Z");
    let mut w = watch();
    w.max_runs_per_hour = 2;
    let ids: Vec<String> = (0..4)
        .map(|i| format!("01890000-0000-7000-8000-00000000020{i}"))
        .collect();
    let issues: Vec<PosthogIssue> = ids.iter().map(|id| issue(id, 100, 1)).collect();
    let new_watch = StoredState {
        polled: false,
        seen: HashSet::new(),
        charges: Vec::new(),
        unreadable: 0,
    };
    assert_eq!(
        classify(&w, &issues, &new_watch, now),
        vec![Verdict::Baseline; 4]
    );
    // One seen, one charge already this hour: one more run, then the cap.
    let running = StoredState {
        polled: true,
        seen: [issues[0].id.clone()].into(),
        charges: vec![now - TimeDelta::minutes(10)],
        unreadable: 0,
    };
    let verdicts = classify(&w, &issues, &running, now);
    assert_eq!(
        verdicts,
        vec![
            Verdict::AlreadySeen,
            Verdict::WouldRun,
            Verdict::WouldSkip,
            Verdict::WouldSkip
        ]
    );
    let labels: HashSet<&str> = [
        Verdict::Baseline,
        Verdict::AlreadySeen,
        Verdict::WouldRun,
        Verdict::WouldSkip,
    ]
    .iter()
    .map(|v| v.label())
    .collect();
    assert_eq!(labels.len(), 4);
    // A charge older than an hour no longer counts.
    let old = StoredState {
        polled: true,
        seen: HashSet::new(),
        charges: vec![now - TimeDelta::hours(2); 5],
        unreadable: 0,
    };
    assert_eq!(
        classify(&w, &issues[..2], &old, now),
        vec![Verdict::WouldRun; 2]
    );
}
