use super::*;

#[test]
fn validates_slugs_and_rejects_hostile_inputs() {
    for good in ["example-org", "a", "0rg_1-x", &"a".repeat(100)] {
        assert!(validate_slug(good).is_ok(), "{good}");
    }
    for bad in [
        "",
        "-org",
        "_org",
        "Org",
        "org/x",
        "..",
        "../x",
        "org x",
        "org\n",
        "org%2F",
        "org?x=1",
        "örg",
        &"a".repeat(101),
    ] {
        assert!(validate_slug(bad).is_err(), "{bad:?}");
    }
}

#[test]
fn validates_issue_ids_and_environments() {
    assert_eq!(validate_issue_id("4507").unwrap(), 4507);
    for bad in ["", "-1", "12a", "1/2", "../4", " 4", "4\n", &"9".repeat(21)] {
        assert!(validate_issue_id(bad).is_err(), "{bad:?}");
    }
    assert!(validate_environment("production").is_ok());
    for bad in ["", "a b", "a/b", "a\nb", &"e".repeat(65)] {
        assert!(validate_environment(bad).is_err(), "{bad:?}");
    }
}

#[test]
fn parses_issue_list_and_skips_hostile_ids() {
    let issues = parse_issues(ISSUES_FIXTURE).unwrap();
    assert_eq!(
        issues.iter().map(|i| i.id).collect::<Vec<_>>(),
        vec![4507, 4506, 4500]
    );
    let first = &issues[0];
    assert_eq!(first.short_id, "EXAMPLE-PROJECT-2");
    assert_eq!(first.level, "error");
    assert_eq!(first.count, "150");
    assert_eq!(first.user_count, 12);
    assert_eq!(first.first_seen, utc("2026-12-01T00:20:00.123456Z"));
    assert!(parse_issues("{\"detail\": \"nope\"}").is_err());
    let odd = parse_issues(
        r#"[{"id": 7, "count": "1; rm", "userCount": "x", "firstSeen": "2026-12-01T00:00:00Z"}]"#,
    )
    .unwrap();
    assert_eq!(odd[0].id, 7);
    assert_eq!(odd[0].count, "?");
    assert_eq!(odd[0].user_count, 0);
}

#[test]
fn parses_latest_event_innermost_frame_first() {
    let event = parse_latest_event(EVENT_FIXTURE).unwrap();
    assert_eq!(
        event.exceptions,
        vec![(
            "TypeError".to_string(),
            "Cannot read properties of undefined (reading 'id')".to_string()
        )]
    );
    assert_eq!(event.frames.len(), 3);
    assert_eq!(event.frames[0].function, "getUser");
    assert_eq!(event.frames[0].location, "app/handlers/user.ts");
    assert_eq!(event.frames[0].line, Some(12));
    assert!(event.frames[0].in_app);
    assert_eq!(event.frames[2].function, "processTicks");
    assert_eq!(event.tags[0], ("environment".into(), "production".into()));

    let message = parse_latest_event(
        r#"{"entries": [{"type": "message", "data": {"formatted": "disk full"}}]}"#,
    )
    .unwrap();
    assert_eq!(message.message, "disk full");
    assert!(parse_latest_event("\"not an event\"").is_err());
}

#[test]
fn reads_the_next_cursor_from_the_link_header() {
    let link = "<https://sentry.io/api/0/organizations/example-org/issues/?&cursor=0:0:1>; rel=\"previous\"; results=\"false\"; cursor=\"0:0:1\", <https://sentry.io/api/0/organizations/example-org/issues/?&cursor=0:100:0>; rel=\"next\"; results=\"true\"; cursor=\"0:100:0\"";
    assert_eq!(next_cursor(link).as_deref(), Some("0:100:0"));
    assert_eq!(
        next_cursor(&link.replace("results=\"true\"", "results=\"false\"")),
        None
    );
    assert_eq!(
        next_cursor(&link.replace("cursor=\"0:100:0\"", "cursor=\"0:1&x=y\"")),
        None
    );
    assert_eq!(next_cursor(""), None);

    // Cursor only inside the next URL, as in Sentry's pagination docs.
    let url_only = "<https://sentry.io/api/0/organizations/example-org/issues/?&cursor=0:0:1>; rel=\"previous\"; results=\"false\", <https://evil.example/elsewhere/?&cursor=0:100:0>; rel=\"next\"; results=\"true\"";
    assert_eq!(next_cursor(url_only).as_deref(), Some("0:100:0"));
    assert_eq!(
        next_cursor(&url_only.replace("cursor=0:100:0", "cursor=0:1%26x%3Dy")),
        None
    );
    assert_eq!(
        next_cursor(&url_only.replace("results=\"true\"", "results=\"false\"")),
        None
    );
}

#[test]
fn backs_off_when_rate_limit_headers_say_so() {
    let now = utc("2026-12-01T00:00:00Z");
    let reset = (now + TimeDelta::seconds(90)).timestamp().to_string();
    let limited = SentryResponse {
        status: 429,
        rate_limit_reset: Some(reset.clone()),
        ..SentryResponse::default()
    };
    assert_eq!(
        backoff_until(&limited, now),
        Some(now + TimeDelta::seconds(90))
    );
    let exhausted = SentryResponse {
        status: 200,
        rate_limit_remaining: Some("0".into()),
        rate_limit_reset: Some(reset),
        ..SentryResponse::default()
    };
    assert_eq!(
        backoff_until(&exhausted, now),
        Some(now + TimeDelta::seconds(90))
    );
    let bare_429 = SentryResponse {
        status: 429,
        ..SentryResponse::default()
    };
    assert_eq!(backoff_until(&bare_429, now), Some(now + DEFAULT_BACKOFF));
    let retry_after = SentryResponse {
        status: 429,
        retry_after: Some("30".into()),
        ..SentryResponse::default()
    };
    assert_eq!(
        backoff_until(&retry_after, now),
        Some(now + TimeDelta::seconds(30))
    );
    let far_future = SentryResponse {
        status: 429,
        rate_limit_reset: Some("99999999999".into()),
        ..SentryResponse::default()
    };
    assert_eq!(backoff_until(&far_future, now), Some(now + MAX_BACKOFF));
    let fine = SentryResponse {
        status: 200,
        rate_limit_remaining: Some("39".into()),
        ..SentryResponse::default()
    };
    assert_eq!(backoff_until(&fine, now), None);
}

#[tokio::test]
async fn client_waits_out_a_rate_limit_without_sending_requests() {
    let reset = (Utc::now() + TimeDelta::minutes(5)).timestamp().to_string();
    let transport = FakeTransport::new(vec![(
        ORG_ISSUES_PATH,
        SentryResponse {
            status: 429,
            rate_limit_reset: Some(reset),
            ..SentryResponse::default()
        },
    )]);
    let client = SentryClient::new(transport.clone(), base());
    let since = Utc::now();
    let err = client.list_new_issues(&watch(), since).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        format!("GET {ORG_ISSUES_PATH} returned HTTP 429")
    );
    let err = client.list_new_issues(&watch(), since).await.unwrap_err();
    assert!(err.to_string().contains("rate limit"), "{err}");
    assert_eq!(transport.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn client_builds_the_documented_query_and_follows_cursors() {
    let link = "<https://sentry.io/x>; rel=\"next\"; results=\"true\"; cursor=\"0:100:0\"";
    let transport = FakeTransport::new(vec![
        (
            ORG_ISSUES_PATH,
            SentryResponse {
                link: Some(link.into()),
                ..ok(ISSUES_FIXTURE)
            },
        ),
        (ORG_ISSUES_PATH, ok("[]")),
    ]);
    let client = SentryClient::new(transport.clone(), base());
    let watch = SentryWatch {
        environment: Some("production".into()),
        ..watch()
    };
    let issues = client
        .list_new_issues(&watch, Utc::now() - TimeDelta::minutes(10))
        .await
        .unwrap();
    assert_eq!(issues.len(), 3);
    let requests = transport.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    let first: Vec<(String, String)> = requests[0].query_pairs().into_owned().collect();
    assert_eq!(requests[0].host_str(), Some("sentry.io"));
    assert!(first.contains(&("project".into(), "example-project".into())));
    assert!(first.contains(&("environment".into(), "production".into())));
    assert!(first.contains(&("sort".into(), "new".into())));
    assert!(first.contains(&("limit".into(), "100".into())));
    assert!(first.contains(&(
        "query".into(),
        "is:unresolved level:[error, fatal] firstSeen:-12m".into()
    )));
    assert!(
        requests[1]
            .query_pairs()
            .any(|(k, v)| k == "cursor" && v == "0:100:0")
    );
}

#[tokio::test]
async fn every_min_level_puts_its_level_filter_in_the_query() {
    for (level, filter) in [
        (SentryLevel::Warning, "level:[warning, error, fatal]"),
        (SentryLevel::Error, "level:[error, fatal]"),
        (SentryLevel::Fatal, "level:fatal"),
    ] {
        let transport = FakeTransport::new(vec![(ORG_ISSUES_PATH, ok("[]"))]);
        let client = SentryClient::new(transport.clone(), base());
        let watch = SentryWatch {
            min_level: level,
            ..watch()
        };
        client.list_new_issues(&watch, Utc::now()).await.unwrap();
        let query: String = transport.requests.lock().unwrap()[0]
            .query_pairs()
            .find(|(k, _)| k == "query")
            .unwrap()
            .1
            .into_owned();
        assert!(
            query.starts_with(&format!("is:unresolved {filter} ")),
            "{query}"
        );
    }
}

/// Stands in for a server that applies the level filter: 500 newer
/// warnings and one older error. With the filter in the query the error
/// arrives on the first page; without it five pages of warnings would
/// hide it.
struct LevelFilteringTransport {
    requests: Mutex<Vec<Url>>,
}

#[async_trait]
impl Transport for LevelFilteringTransport {
    async fn send(&self, request: Request<'_>) -> anyhow::Result<HttpResponse> {
        let url = request.url;
        self.requests.lock().unwrap().push(url.clone());
        let query: String = url
            .query_pairs()
            .find(|(k, _)| k == "query")
            .map(|(_, v)| v.into_owned())
            .unwrap_or_default();
        let mut all: Vec<String> = (0..500)
            .map(|n| {
                format!(
                    r#"{{"id": "{}", "level": "warning", "firstSeen": "{}"}}"#,
                    10_000 + n,
                    (Utc::now() - TimeDelta::seconds(n)).to_rfc3339()
                )
            })
            .collect();
        all.push(format!(
            r#"{{"id": "42", "level": "error", "firstSeen": "{}"}}"#,
            (Utc::now() - TimeDelta::minutes(30)).to_rfc3339()
        ));
        let matching: Vec<String> = all
            .into_iter()
            .filter(|issue| !query.contains("level:[error, fatal]") || !issue.contains("warning"))
            .collect();
        let offset: usize = url
            .query_pairs()
            .find(|(k, _)| k == "cursor")
            .and_then(|(_, v)| v.split(':').nth(1).and_then(|o| o.parse().ok()))
            .unwrap_or(0);
        let page: Vec<String> = matching
            .iter()
            .skip(offset)
            .take(PAGE_LIMIT)
            .cloned()
            .collect();
        let more = offset + PAGE_LIMIT < matching.len();
        Ok(to_http(SentryResponse {
            status: 200,
            link: Some(format!(
                "<https://sentry.io/x>; rel=\"next\"; results=\"{more}\"; cursor=\"0:{}:0\"",
                offset + PAGE_LIMIT
            )),
            body: format!("[{}]", page.join(",")),
            ..SentryResponse::default()
        }))
    }
}

#[tokio::test]
async fn many_newer_warnings_do_not_hide_an_older_error() {
    let transport = Arc::new(LevelFilteringTransport {
        requests: Mutex::new(Vec::new()),
    });
    let client = SentryClient::new(transport.clone(), base());
    let mut seen = HashSet::new();
    let picked = poll_watch(
        &client,
        &watch(),
        Utc::now() - TimeDelta::hours(1),
        &mut seen,
    )
    .await
    .unwrap();
    assert_eq!(picked.iter().map(|i| i.id).collect::<Vec<_>>(), vec![42]);
    assert_eq!(transport.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn full_page_without_a_followable_next_link_still_returns_the_page() {
    let page: Vec<String> = (0..PAGE_LIMIT)
        .map(|n| {
            format!(
                r#"{{"id": "{}", "level": "error", "firstSeen": "2026-12-01T00:10:00Z"}}"#,
                n + 1
            )
        })
        .collect();
    let transport = FakeTransport::new(vec![(
        ORG_ISSUES_PATH,
        SentryResponse {
            // A next link whose cursor is not acceptable: not followed.
            link: Some(
                "<https://sentry.io/x?cursor=evil%20x>; rel=\"next\"; results=\"true\"".into(),
            ),
            ..ok(&format!("[{}]", page.join(",")))
        },
    )]);
    let client = SentryClient::new(transport.clone(), base());
    let (issues, warning) = client.fetch_new_issues(&watch(), Utc::now()).await.unwrap();
    assert_eq!(issues.len(), PAGE_LIMIT);
    assert_eq!(transport.requests.lock().unwrap().len(), 1);
    assert!(warning.unwrap().contains("full page"));

    // A short last page gives no warning.
    let transport = FakeTransport::new(vec![(ORG_ISSUES_PATH, ok(ISSUES_FIXTURE))]);
    let client = SentryClient::new(transport, base());
    let (_, warning) = client.fetch_new_issues(&watch(), Utc::now()).await.unwrap();
    assert_eq!(warning, None);
}

#[tokio::test]
async fn latest_event_request_carries_the_watch_environment() {
    let path = "/api/0/organizations/example-org/issues/4507/events/latest/";
    let transport = FakeTransport::new(vec![(path, ok(EVENT_FIXTURE))]);
    let client = SentryClient::new(transport.clone(), base());
    client
        .latest_event("example-org", 4507, Some("production"))
        .await
        .unwrap();
    let requests = transport.requests.lock().unwrap();
    assert_eq!(
        requests[0].query(),
        Some("environment=production"),
        "{}",
        requests[0]
    );
}

#[tokio::test]
async fn http_errors_name_status_and_path_but_never_the_token() {
    let transport = FakeTransport::new(vec![(
        ORG_ISSUES_PATH,
        SentryResponse {
            status: 401,
            body: "{\"detail\": \"Invalid token\"}".into(),
            ..SentryResponse::default()
        },
    )]);
    let client = SentryClient::new(transport, base());
    let err = client
        .list_new_issues(&watch(), Utc::now())
        .await
        .unwrap_err();
    assert_eq!(
        format!("{err:#}"),
        format!("GET {ORG_ISSUES_PATH} returned HTTP 401")
    );

    // The real transport against a closed local port: no Sentry host is
    // contacted, and the error carries neither the token nor the query.
    let token = "sntrys_test-secret-token".to_string();
    let real = real_transport(token.clone()).unwrap();
    let url =
        Url::parse("https://127.0.0.1:9/api/0/organizations/example-org/issues/?query=x").unwrap();
    let err = real.send(Request::get(&url)).await.unwrap_err();
    let text = format!("{err:#} {err:?}");
    assert!(
        text.contains("/api/0/organizations/example-org/issues/"),
        "{text}"
    );
    assert!(!text.contains(&token), "{text}");
    assert!(!text.contains("query=x"), "{text}");
}

#[test]
fn missing_token_is_an_error_naming_the_variable() {
    let err = token_from_env(|_| None).unwrap_err().to_string();
    assert!(err.contains("SENTRY_AUTH_TOKEN"), "{err}");
    assert!(token_from_env(|_| Some("  ".into())).is_err());
    assert_eq!(
        token_from_env(|var| (var == "SENTRY_AUTH_TOKEN").then(|| "t0k".to_string())).unwrap(),
        "t0k"
    );
}
