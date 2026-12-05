use super::*;

use crate::test_support::poll::RecordingPoster;

/// `gh issue list` JSON for issues `(number, created at)`.
fn issues_json(issues: &[(u64, DateTime<Utc>)]) -> &'static str {
    let items: Vec<String> = issues
        .iter()
        .map(|(n, at)| {
            format!(
                r#"{{"number": {n}, "title": "Issue {n}", "body": "", "url": "https://github.com/owner/name/issues/{n}", "createdAt": "{}", "author": {{"login": "stranger"}}}}"#,
                at.to_rfc3339()
            )
        })
        .collect();
    Box::leak(format!("[{}]", items.join(",")).into_boxed_str())
}

fn issue_watch(cap: usize) -> GithubWatch {
    GithubWatch {
        repo: "owner/name".into(),
        channel_id: Some(1002),
        slack_channel_id: None,
        cookout_agent: None,
        cookout_channel: None,
        events: vec![GithubEventKind::IssueOpened],
        branches: None,
        poll_secs: 120,
        max_runs_per_hour: cap,
    }
}

fn issue_route() -> ChannelRoute {
    ChannelRoute {
        require_mention: Some(true),
        channel_id: 1002,
        conversation: crate::config::ConversationMode::Continue,
        project: PathBuf::from("/code/my-app"),
        executor: ExecutorKind::Claude,
        worktree: None,
    }
}

/// Starts a watch the way the daemon does after a restart: a new `Store`
/// on the same file and new in-memory state.
async fn start_watch(
    dir: &tempfile::TempDir,
    cap: usize,
    now: DateTime<Utc>,
) -> WatchState<EventKey> {
    let store = Arc::new(Store::open(&dir.path().join("state.db")).unwrap());
    let store = WatchStore::new(store, "github", "owner/name".into(), "test".into());
    WatchState::start(Some(store), cap, now).await
}

/// One poll at `now` of issues `issues`; returns the issue numbers run.
async fn poll_issues_at(
    state: &mut WatchState<EventKey>,
    cap: usize,
    issues: &[(u64, DateTime<Utc>)],
    now: DateTime<Utc>,
    poster: &RecordingPoster,
) -> Vec<String> {
    let gh = FakeGh {
        default_branch: REPO_VIEW_FIXTURE,
        runs_json: "[]",
        issues_json: issues_json(issues),
        failed_log: "",
    };
    let executor = RecordingExecutor {
        reply: "Looked at it.".into(),
        reference: None,
        jobs: Mutex::new(Vec::new()),
    };
    let route = issue_route();
    poll_and_act(
        &gh,
        &issue_watch(cap),
        state,
        &mut PollHealth::default(),
        &mut None,
        &|| now,
        || Ok((&route as &(dyn Route + Sync), &executor as &dyn Executor)),
        poster,
        &Destination::Discord(1002),
        None,
    )
    .await
    .unwrap();
    executor
        .jobs
        .into_inner()
        .unwrap()
        .into_iter()
        .map(|job| job.title)
        .collect()
}

#[tokio::test]
async fn a_watch_posts_to_a_cookout_channel_as_its_agent_and_mentions_nobody() {
    let t0 = utc("2026-12-01T10:00:00Z");
    let issues = issues_json(&[(7, t0 + TimeDelta::minutes(2))])
        .replace("\"Issue 7\"", "\"Broken for @alice **now** <b>\"");
    let gh = FakeGh {
        default_branch: REPO_VIEW_FIXTURE,
        runs_json: "[]",
        issues_json: Box::leak(issues.into_boxed_str()),
        failed_log: "",
    };
    let executor = RecordingExecutor {
        reply: "Ask @bob, see the log.".into(),
        reference: None,
        jobs: Mutex::new(Vec::new()),
    };
    let route = issue_route();
    let poster = RecordingPoster::default();
    let destination = Destination::Cookout {
        agent: "owner/shop".into(),
        channel: "ops".into(),
    };
    let mut state = WatchState::start(None, 6, t0).await;
    poll_and_act(
        &gh,
        &issue_watch(6),
        &mut state,
        &mut PollHealth::default(),
        &mut None,
        &|| t0 + TimeDelta::minutes(5),
        || Ok((&route as &(dyn Route + Sync), &executor as &dyn Executor)),
        &poster,
        &destination,
        None,
    )
    .await
    .unwrap();

    let posts = poster.cookout_posts.lock().unwrap().clone();
    assert_eq!(posts.len(), 1);
    let (agent, channel, parts) = &posts[0];
    assert_eq!((agent.as_str(), channel.as_str()), ("owner/shop", "ops"));
    assert_eq!(parts.len(), 1);
    let text = &parts[0];
    assert!(
        text.starts_with(
            "📝 New issue #7 in owner/name: Broken for @\u{200B}alice \\*\\*now\\*\\* \\<b\\> · \
                 <https://github.com/owner/name/issues/7>\nAsk @\u{200B}bob, see the log."
        ),
        "{text}"
    );
    assert!(
        crate::cookout::text::board_mentions(text).is_empty(),
        "{text}"
    );
    // The untrusted-data block and the run budget are the same as for
    // any destination.
    let jobs = executor.jobs.into_inner().unwrap();
    assert!(jobs[0].prompt.contains("<<<UNTRUSTED_GITHUB_DATA>>>"));
    assert!(poster.posts.lock().unwrap().is_empty());
    assert!(poster.slack_posts.lock().unwrap().is_empty());
}

#[tokio::test]
async fn after_a_restart_only_the_unseen_event_runs() {
    let dir = tempfile::tempdir().unwrap();
    let t0 = utc("2026-12-01T10:00:00Z");
    let at = |minutes| t0 + TimeDelta::minutes(minutes);
    let poster = RecordingPoster::default();

    let mut state = start_watch(&dir, 2, t0).await;
    let three = [(1, at(2)), (2, at(3)), (3, at(4))];
    let ran = poll_issues_at(&mut state, 2, &three, at(5), &poster).await;
    assert_eq!(ran, vec!["Issue #1: owner/name", "Issue #2: owner/name"]);
    let posts = poster.posts.lock().unwrap().clone();
    assert!(
        posts
            .last()
            .unwrap()
            .1
            .starts_with("⏭️ Skipped 1 GitHub event")
    );

    // The daemon restarts two hours later (the hour's cap is free again).
    drop(state);
    let mut state = start_watch(&dir, 2, at(120)).await;
    let four = [(1, at(2)), (2, at(3)), (3, at(4)), (4, at(90))];
    let ran = poll_issues_at(&mut state, 2, &four, at(122), &poster).await;
    assert_eq!(ran, vec!["Issue #4: owner/name"]);
}

#[tokio::test]
async fn catch_up_after_a_restart_respects_the_cap_and_lists_the_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let t0 = utc("2026-12-01T10:00:00Z");
    let at = |minutes| t0 + TimeDelta::minutes(minutes);
    let poster = RecordingPoster::default();

    let mut state = start_watch(&dir, 2, t0).await;
    // An issue from before the first start (and its overlap) is never acted on.
    let before = [(9, t0 - TimeDelta::minutes(30))];
    assert!(
        poll_issues_at(&mut state, 2, &before, at(1), &poster)
            .await
            .is_empty()
    );
    drop(state);

    // Down for five hours; three issues opened meanwhile.
    let mut state = start_watch(&dir, 2, at(300)).await;
    let missed = [
        (9, t0 - TimeDelta::minutes(30)),
        (10, at(60)),
        (11, at(120)),
        (12, at(180)),
    ];
    let ran = poll_issues_at(&mut state, 2, &missed, at(302), &poster).await;
    assert_eq!(ran, vec!["Issue #10: owner/name", "Issue #11: owner/name"]);
    let posts = poster.posts.into_inner().unwrap();
    let notice = &posts.last().unwrap().1;
    assert!(
        notice.starts_with("⏭️ Skipped 1 GitHub event in owner/name (reached cap of 2 runs/hour):")
    );
    assert!(notice.contains("/issues/12"));
}

#[tokio::test]
async fn poll_github_once_writes_no_state() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    // A stand-in for `gh` that answers every list with an empty array.
    let gh = dir.path().join("gh");
    std::fs::write(&gh, "#!/bin/sh\necho '[]'\n").unwrap();
    std::fs::set_permissions(&gh, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut config: Config =
        toml::from_str("prompt_template = \"{task}\"\n[discord]\nallowed_user_ids = [1]").unwrap();
    config.state_path = dir.path().join("state/state.db");
    config.github.command = gh.to_str().unwrap().into();
    let mut watch = issue_watch(2);
    watch.events = vec![GithubEventKind::IssueOpened, GithubEventKind::CiFailure];
    watch.branches = Some(vec!["main".into()]);
    config.github.watch = vec![watch];
    poll_once(&config).await.unwrap();
    assert!(!config.state_path.exists());
    assert!(!dir.path().join("state").exists());
}

/// `gh run list` JSON for failed runs `(id, created at, updated at)` on
/// main, as gh printed it before `attempt` and `startedAt` were asked for.
fn runs_json(runs: &[(u64, DateTime<Utc>, DateTime<Utc>)]) -> &'static str {
    let items: Vec<String> = runs
        .iter()
        .map(|(id, created, updated)| {
            format!(
                r#"{{"databaseId": {id}, "workflowName": "CI", "headBranch": "main", "displayTitle": "Run {id}", "url": "https://github.com/owner/name/actions/runs/{id}", "createdAt": "{}", "updatedAt": "{}"}}"#,
                created.to_rfc3339(),
                updated.to_rfc3339()
            )
        })
        .collect();
    Box::leak(format!("[{}]", items.join(",")).into_boxed_str())
}

/// `gh run list` JSON for one failed attempt of run 7 on main.
fn attempt_json(attempt: u32, started: DateTime<Utc>, updated: DateTime<Utc>) -> &'static str {
    Box::leak(
        format!(
            r#"[{{"databaseId": 7, "attempt": {attempt}, "workflowName": "CI", "headBranch": "main", "displayTitle": "Run 7", "url": "https://github.com/owner/name/actions/runs/7", "createdAt": "2026-12-01T09:00:00Z", "startedAt": "{}", "updatedAt": "{}"}}]"#,
            started.to_rfc3339(),
            updated.to_rfc3339()
        )
        .into_boxed_str(),
    )
}

/// Starts each job's run and then never finishes it, after telling `started`.
struct HangingExecutor {
    started: tokio::sync::mpsc::UnboundedSender<String>,
}

#[async_trait]
impl Executor for HangingExecutor {
    async fn run(&self, job: &Job, _progress: &ProgressSender) -> anyhow::Result<RunOutput> {
        self.started.send(job.title.clone()).unwrap();
        std::future::pending().await
    }
}

#[tokio::test]
async fn a_crash_during_a_run_leaves_the_unstarted_events_for_the_next_start() {
    let dir = tempfile::tempdir().unwrap();
    let t0 = utc("2026-12-01T10:00:00Z");
    let at = |minutes| t0 + TimeDelta::minutes(minutes);
    let three = [(1, at(2)), (2, at(3)), (3, at(4))];

    let mut state = start_watch(&dir, 5, t0).await;
    let gh = FakeGh {
        default_branch: REPO_VIEW_FIXTURE,
        runs_json: "[]",
        issues_json: issues_json(&three),
        failed_log: "",
    };
    let (tx, mut started) = tokio::sync::mpsc::unbounded_channel();
    let executor = HangingExecutor { started: tx };
    let route = issue_route();
    let poster = RecordingPoster::default();
    let watch = issue_watch(5);
    let mut health = PollHealth::default();
    let mut branch = None;
    let clock = || at(5);
    let poll = poll_and_act(
        &gh,
        &watch,
        &mut state,
        &mut health,
        &mut branch,
        &clock,
        || Ok((&route as &(dyn Route + Sync), &executor as &dyn Executor)),
        &poster,
        &Destination::Discord(1002),
        None,
    );
    // The daemon dies while the first run is in progress.
    tokio::select! {
        _ = poll => panic!("the run never finishes"),
        title = started.recv() => assert_eq!(title.unwrap(), "Issue #1: owner/name"),
    }
    drop(state);

    let mut state = start_watch(&dir, 5, at(30)).await;
    let ran = poll_issues_at(&mut state, 5, &three, at(31), &poster).await;
    // The one in progress is not retried; the two never started run now.
    assert_eq!(ran, vec!["Issue #2: owner/name", "Issue #3: owner/name"]);
}

#[tokio::test]
async fn a_restart_picks_up_issues_listed_late_around_the_cutoff() {
    let dir = tempfile::tempdir().unwrap();
    let cutoff = utc("2026-12-01T10:05:00Z");
    let poster = RecordingPoster::default();
    let mut state = start_watch(&dir, 5, utc("2026-12-01T10:00:00Z")).await;
    // The 10:05:00 poll lists issue 1, stamped in that same second.
    let ran = poll_issues_at(&mut state, 5, &[(1, cutoff)], cutoff, &poster).await;
    assert_eq!(ran, vec!["Issue #1: owner/name"]);
    drop(state);

    // After a restart the provider lists two it had not shown yet: one from
    // the cutoff's own second and one from 10:04:59.
    let mut state = start_watch(&dir, 5, utc("2026-12-01T10:30:00Z")).await;
    let late = [(1, cutoff), (2, cutoff), (3, utc("2026-12-01T10:04:59Z"))];
    let ran = poll_issues_at(&mut state, 5, &late, utc("2026-12-01T10:31:00Z"), &poster).await;
    assert_eq!(ran, vec!["Issue #3: owner/name", "Issue #2: owner/name"]);
    drop(state);

    // None of them again after the next restart.
    let mut state = start_watch(&dir, 5, utc("2026-12-01T10:40:00Z")).await;
    let ran = poll_issues_at(&mut state, 5, &late, utc("2026-12-01T10:41:00Z"), &poster).await;
    assert!(ran.is_empty(), "{ran:?}");
}

/// One poll of failed runs on main at `now`; returns how many ran.
async fn poll_runs_at(
    state: &mut WatchState<EventKey>,
    runs: &'static str,
    now: DateTime<Utc>,
) -> usize {
    let gh = FakeGh {
        default_branch: REPO_VIEW_FIXTURE,
        runs_json: runs,
        issues_json: "[]",
        failed_log: "log",
    };
    let mut watch = issue_watch(5);
    watch.events = vec![GithubEventKind::CiFailure];
    watch.branches = Some(vec!["main".into()]);
    let executor = RecordingExecutor {
        reply: "Looked at it.".into(),
        reference: None,
        jobs: Mutex::new(Vec::new()),
    };
    let route = issue_route();
    poll_and_act(
        &gh,
        &watch,
        state,
        &mut PollHealth::default(),
        &mut None,
        &|| now,
        || Ok((&route as &(dyn Route + Sync), &executor as &dyn Executor)),
        &RecordingPoster::default(),
        &Destination::Discord(1002),
        None,
    )
    .await
    .unwrap();
    executor.jobs.into_inner().unwrap().len()
}

#[tokio::test]
async fn a_run_started_before_the_cutoff_that_failed_after_it_is_reported_once() {
    let dir = tempfile::tempdir().unwrap();
    let t0 = utc("2026-12-01T10:00:00Z");
    let at = |minutes| t0 + TimeDelta::minutes(minutes);
    let mut state = start_watch(&dir, 5, t0).await;
    // Run 7 starts before the first start; nothing has failed at 10:05.
    assert_eq!(poll_runs_at(&mut state, "[]", at(5)).await, 0);
    drop(state);

    // It fails at 10:20, while the daemon is down; restart at 10:30.
    let failed = runs_json(&[(7, t0 - TimeDelta::minutes(30), at(20))]);
    let mut state = start_watch(&dir, 5, at(30)).await;
    assert_eq!(poll_runs_at(&mut state, failed, at(31)).await, 1);
    assert_eq!(poll_runs_at(&mut state, failed, at(33)).await, 0, "once");
}

#[tokio::test]
async fn each_failed_attempt_is_reported_once_whenever_it_happens() {
    let dir = tempfile::tempdir().unwrap();
    let t0 = utc("2026-12-01T10:00:00Z");
    let at = |minutes| t0 + TimeDelta::minutes(minutes);
    let mut state = start_watch(&dir, 5, t0).await;

    // Attempt 1 starts at 10:01 and fails at 10:04: reported once.
    let first = attempt_json(1, at(1), at(4));
    assert_eq!(poll_runs_at(&mut state, first, at(5)).await, 1);
    assert_eq!(poll_runs_at(&mut state, first, at(6)).await, 0, "once");
    // GitHub updates the same attempt later (an annotation, a log): not
    // a new failure.
    let touched = attempt_json(1, at(1), at(40));
    assert_eq!(poll_runs_at(&mut state, touched, at(41)).await, 0);

    // Re-run: attempt 2 starts at 11:00 and fails too: reported once.
    let second = attempt_json(2, at(60), at(65));
    assert_eq!(poll_runs_at(&mut state, second, at(66)).await, 1);
    assert_eq!(poll_runs_at(&mut state, second, at(67)).await, 0, "once");
    drop(state);

    // An update of attempt 2 after 26 hours and after 20 days, each after
    // a restart that cleaned up old rows, reports nothing: CI rows are
    // kept 35 days.
    for later in [at(65 + 26 * 60), at(65 + 20 * 24 * 60)] {
        let mut state = start_watch(&dir, 5, later).await;
        let stale = attempt_json(2, at(60), later - TimeDelta::minutes(1));
        assert_eq!(
            poll_runs_at(&mut state, stale, later + TimeDelta::minutes(1)).await,
            0
        );
        assert!(state.seen.keys_mut().contains(&EventKey::CiFailure(7, 2)));
    }
    // A third attempt that fails now is new.
    let later = at(65 + 20 * 24 * 60);
    let mut state = start_watch(&dir, 5, later).await;
    let third = attempt_json(3, later, later + TimeDelta::minutes(2));
    assert_eq!(
        poll_runs_at(&mut state, third, later + TimeDelta::minutes(3)).await,
        1
    );
}

#[tokio::test]
async fn a_run_id_stored_by_an_older_build_counts_as_its_first_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let t0 = utc("2026-12-01T10:00:00Z");
    let at = |minutes| t0 + TimeDelta::minutes(minutes);
    {
        // What the previous build wrote: the run id alone.
        let store = Arc::new(Store::open(&dir.path().join("state.db")).unwrap());
        let watch = WatchStore::new(store, "github", "owner/name".into(), "test".into());
        watch.record_seen_ids(vec!["ci:7".into()], at(4)).await;
        watch.set_cutoff(at(5)).await;
    }
    let mut state = start_watch(&dir, 5, at(10)).await;
    assert!(state.seen.keys_mut().contains(&EventKey::CiFailure(7, 1)));
    // The failure it reported is not reported again after the upgrade.
    let first = attempt_json(1, at(1), at(4));
    assert_eq!(poll_runs_at(&mut state, first, at(11)).await, 0);
    // A re-run that fails is.
    let second = attempt_json(2, at(20), at(25));
    assert_eq!(poll_runs_at(&mut state, second, at(26)).await, 1);
}

#[test]
fn ci_keys_round_trip_with_the_attempt() {
    use poll::StoredKey;
    for key in [
        EventKey::CiFailure(7, 1),
        EventKey::CiFailure(7, 3),
        EventKey::IssueOpened(9),
    ] {
        assert_eq!(EventKey::from_stored(&key.to_stored()), Some(key));
    }
    assert_eq!(
        EventKey::from_stored("ci:7"),
        Some(EventKey::CiFailure(7, 1))
    );
    assert_eq!(EventKey::from_stored("ci:7:x"), None);
    assert_eq!(EventKey::from_stored("issue:9:2"), None);
}

#[tokio::test]
async fn without_a_store_a_watch_keeps_its_state_in_memory() {
    let dir = tempfile::tempdir().unwrap();
    let blocker = dir.path().join("state");
    std::fs::write(&blocker, "not a folder").unwrap();
    let store = Arc::new(Store::open_or_unavailable(&blocker.join("state.db")));
    let watch = WatchStore::new(store, "github", "owner/name".into(), "test".into());
    let t0 = utc("2026-12-01T10:00:00Z");
    let at = |minutes| t0 + TimeDelta::minutes(minutes);
    let mut state = WatchState::start(Some(watch), 5, t0).await;
    let failed = attempt_json(1, at(1), at(4));
    assert_eq!(poll_runs_at(&mut state, failed, at(5)).await, 1);
    assert_eq!(poll_runs_at(&mut state, failed, at(6)).await, 0, "once");
}

#[tokio::test]
async fn an_attempt_that_started_long_ago_and_failed_now_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let now = utc("2026-12-02T12:00:00Z");
    let mut state = start_watch(&dir, 5, now - TimeDelta::minutes(5)).await;
    // Waited for an approval: started 25 hours ago, failed a minute ago.
    let failed = attempt_json(1, now - TimeDelta::hours(25), now - TimeDelta::minutes(1));
    assert_eq!(poll_runs_at(&mut state, failed, now).await, 1);
}

#[tokio::test]
async fn issue_rows_are_still_cleaned_up_after_25_hours() {
    let dir = tempfile::tempdir().unwrap();
    let t0 = utc("2026-12-01T10:00:00Z");
    {
        let store = Arc::new(Store::open(&dir.path().join("state.db")).unwrap());
        let watch = WatchStore::new(store, "github", "owner/name".into(), "test".into());
        watch
            .record_seen_ids(vec!["issue:4".into(), "ci:7:1".into()], t0)
            .await;
    }
    let mut state = start_watch(&dir, 5, t0 + TimeDelta::hours(26)).await;
    let seen = state.seen.keys_mut();
    assert!(!seen.contains(&EventKey::IssueOpened(4)));
    assert!(seen.contains(&EventKey::CiFailure(7, 1)));
}

#[tokio::test]
async fn a_cutoff_in_the_future_does_not_stop_the_catch_up() {
    let dir = tempfile::tempdir().unwrap();
    let t0 = utc("2026-12-01T10:00:00Z");
    {
        // Stored while the clock was a week ahead.
        let store = Arc::new(Store::open(&dir.path().join("state.db")).unwrap());
        let watch = WatchStore::new(store, "github", "owner/name".into(), "test".into());
        watch.set_cutoff(t0 + TimeDelta::days(7)).await;
    }
    // The clock is right again: a restart resumes from now ...
    drop(start_watch(&dir, 5, t0).await);
    // ... and after downtime the next restart catches up on an issue
    // opened while the bot was down.
    let poster = RecordingPoster::default();
    let mut state = start_watch(&dir, 5, t0 + TimeDelta::hours(2)).await;
    let ran = poll_issues_at(
        &mut state,
        5,
        &[(5, t0 + TimeDelta::hours(1))],
        t0 + TimeDelta::hours(2),
        &poster,
    )
    .await;
    assert_eq!(ran, vec!["Issue #5: owner/name"]);
}
