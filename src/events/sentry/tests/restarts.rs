use super::*;

fn issues_json(issues: &[(u64, DateTime<Utc>)]) -> String {
    let items: Vec<String> = issues
        .iter()
        .map(|(id, at)| {
            format!(
                r#"{{"id": "{id}", "shortId": "EXAMPLE-PROJECT-{id}", "title": "Error {id}", "culprit": "app/x.ts", "level": "error", "count": "1", "userCount": 1, "firstSeen": "{}", "permalink": "https://example-org.sentry.io/issues/{id}/"}}"#,
                at.to_rfc3339()
            )
        })
        .collect();
    format!("[{}]", items.join(","))
}

async fn start_watch(dir: &tempfile::TempDir, now: DateTime<Utc>) -> Watcher<SentrySource> {
    let store = Arc::new(Store::open(&dir.path().join("state.db")).unwrap());
    let source = SentrySource::with_client(
        SentryClient::new(FakeTransport::new(Vec::new()), base()),
        vec![watch()],
    );
    Watcher::start(&source, watch(), Some(store), now).await
}

/// One poll at `now`; returns the titles of the jobs started.
async fn poll_at(
    watcher: &mut Watcher<SentrySource>,
    issues: &[(u64, DateTime<Utc>)],
    now: DateTime<Utc>,
) -> Vec<String> {
    let mut responses = vec![(ORG_ISSUES_PATH, ok(&issues_json(issues)))];
    let event_paths: Vec<String> = issues
        .iter()
        .map(|(id, _)| format!("/api/0/organizations/example-org/issues/{id}/events/latest/"))
        .collect();
    for path in &event_paths {
        responses.push((path.as_str(), ok(EVENT_FIXTURE)));
    }
    let executor = recording("Looked at it.");
    tick(
        watcher,
        FakeTransport::new(responses),
        executor.clone(),
        now,
    )
    .await;
    executor
        .jobs
        .lock()
        .unwrap()
        .iter()
        .map(|j| j.title.clone())
        .collect()
}

#[test]
fn the_watch_key_comes_from_config_values() {
    let mut w = watch();
    assert_eq!(watch_key(&w), "example-org/example-project/");
    w.environment = Some("production".into());
    assert_eq!(watch_key(&w), "example-org/example-project/production");
}

#[cfg(all(feature = "discord", feature = "sentry"))]
#[tokio::test]
async fn an_issue_seen_before_a_restart_does_not_run_again() {
    let dir = tempfile::tempdir().unwrap();
    let t0 = utc("2026-12-01T10:00:00Z");
    let at = |minutes| t0 + TimeDelta::minutes(minutes);
    let mut state = start_watch(&dir, t0).await;
    assert_eq!(poll_at(&mut state, &[(4501, at(2))], at(5)).await.len(), 1);
    drop(state);
    let mut state = start_watch(&dir, at(60)).await;
    let ran = poll_at(&mut state, &[(4501, at(2)), (4502, at(30))], at(61)).await;
    assert_eq!(ran.len(), 1);
    assert!(ran[0].contains("4502"), "{ran:?}");
}

#[tokio::test]
async fn poll_sentry_once_writes_no_state() {
    let dir = tempfile::tempdir().unwrap();
    let mut config: Config =
        toml::from_str("prompt_template = \"{task}\"\n[discord]\nallowed_user_ids = [1]").unwrap();
    config.state_path = dir.path().join("state/state.db");
    config.sentry.watch = vec![watch()];
    let client = SentryClient::new(
        FakeTransport::new(vec![(ORG_ISSUES_PATH, ok("[]"))]),
        base(),
    );
    poll_once_with(&config, &client).await.unwrap();
    assert!(!dir.path().join("state").exists());
}

#[tokio::test]
async fn an_in_flight_success_does_not_clear_a_rate_limit_backoff() {
    let client = SentryClient::new(FakeTransport::new(Vec::new()), base());
    let now = Utc::now();
    client.note_backoff(
        &SentryResponse {
            status: 429,
            retry_after: Some("600".into()),
            ..SentryResponse::default()
        },
        now,
    );
    // A request sent before the 429 returns 200 with room left.
    client.note_backoff(
        &SentryResponse {
            status: 200,
            rate_limit_remaining: Some("40".into()),
            ..SentryResponse::default()
        },
        now,
    );
    let err = client.list_new_issues(&watch(), now).await.unwrap_err();
    assert!(err.to_string().contains("rate limit"), "{err}");
    assert_eq!(
        *client.not_before.lock().unwrap(),
        Some(now + TimeDelta::seconds(600))
    );
}
