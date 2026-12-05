use super::*;

#[test]
fn parses_the_documented_page_and_skips_hostile_ids() {
    let page = parse_page(PAGE_FIXTURE).unwrap();
    assert!(!page.has_more);
    assert_eq!(page.next_offset, None);
    assert_eq!(page.issues.len(), 2);
    let a = &page.issues[0];
    assert_eq!(a.id.as_str(), ID_A);
    assert_eq!((a.occurrences, a.users, a.sessions), (140, 2, 9));
    assert_eq!(a.name, "TypeError");
    assert_eq!(a.library, "web");
    assert_eq!(a.first_seen, Some(utc("2026-11-30T08:00:00Z")));
    let b = &page.issues[1];
    // Odd numbers count as 0 and an odd date as unknown.
    assert_eq!((b.occurrences, b.users, b.sessions), (3, 0, 0));
    assert_eq!(b.first_seen, None);
    assert!(parse_page("[]").is_err());
    assert!(
        parse_page("{\"results\": [], \"hasMore\": true, \"nextOffset\": 50}")
            .unwrap()
            .has_more
    );
}

#[tokio::test]
async fn builds_the_documented_request_for_each_ordering() {
    let transport = FakeTransport::new(nothing());
    let client = PosthogClient::new(transport.clone(), base());
    let mut w = watch();
    w.window_hours = 48;
    assert!(client.list_big_issues(&w).await.unwrap().is_empty());
    let requests = transport.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 2);
    for ((url, body), order) in requests.iter().zip(["occurrences", "users"]) {
        assert_eq!(url.as_str(), format!("https://eu.posthog.com{ISSUES_PATH}"));
        assert_eq!(
            body,
            &serde_json::json!({
                "dateRange": {"date_from": "-48h"},
                "status": "active",
                "orderBy": order,
                "orderDirection": "DESC",
                "limit": 50,
                "offset": 0,
                "volumeResolution": 0
            })
        );
    }
}

#[test]
fn the_real_request_carries_a_bearer_key_and_a_json_body() {
    let transport = real_transport("phx_test-secret".into()).unwrap();
    let url = Url::parse(&format!("https://eu.posthog.com{ISSUES_PATH}")).unwrap();
    let body = list_body(&watch(), OrderBy::Users, 0);
    let request = transport
        .request(Request::post_json(&url, &body))
        .build()
        .unwrap();
    assert_eq!(request.method(), reqwest::Method::POST);
    assert_eq!(request.url(), &url);
    assert_eq!(
        request.headers()["authorization"].to_str().unwrap(),
        "Bearer phx_test-secret"
    );
    assert!(request.headers()["authorization"].is_sensitive());
    assert_eq!(request.headers()["content-type"], "application/json");
    let body: serde_json::Value =
        serde_json::from_slice(request.body().unwrap().as_bytes().unwrap()).unwrap();
    assert_eq!(body["orderBy"], "users");
    assert_eq!(body["dateRange"]["date_from"], "-24h");
}

#[tokio::test]
async fn reads_pages_only_while_rows_reach_the_threshold() {
    let page1: Vec<(&str, u64, u64)> = (0..50).map(|_| (ID_A, 100, 1)).collect();
    let transport = FakeTransport::new(vec![
        // By occurrences: a full page still at 100, then a page whose last
        // row is below 25: no third page.
        ok(&page_json(&page1, true, Some(50))),
        ok(&page_json(&[(ID_B, 30, 1), (ID_A, 10, 1)], true, Some(100))),
        // By users: the first row already below 3.
        ok(&page_json(&[(ID_A, 100, 1)], true, Some(50))),
    ]);
    let client = PosthogClient::new(transport.clone(), base());
    let issues = client.list_big_issues(&watch()).await.unwrap();
    assert_eq!(
        transport.asked(),
        vec![
            ("occurrences".into(), 0),
            ("occurrences".into(), 50),
            ("users".into(), 0)
        ]
    );
    let ids: Vec<&str> = issues.iter().map(|i| i.id.as_str()).collect();
    assert_eq!(ids, vec![ID_A, ID_B]);
}

#[tokio::test]
async fn stops_after_max_pages_with_a_warning_and_survives_a_bad_next_offset() {
    let full = |id| page_json(&[(id, 100, 100)], true, Some(0));
    let mut responses: Vec<PosthogResponse> = (0..MAX_PAGES).map(|_| ok(&full(ID_A))).collect();
    responses.extend((0..MAX_PAGES).map(|_| ok(&full(ID_B))));
    let transport = FakeTransport::new(responses);
    let client = PosthogClient::new(transport.clone(), base());
    let (issues, warnings) = client.fetch_big_issues(&watch()).await.unwrap();
    assert_eq!(issues.len(), 2);
    assert_eq!(warnings.len(), 2, "{warnings:?}");
    // A `nextOffset` that does not move forward is ignored: the next
    // offset is the row after the page.
    let offsets: Vec<u64> = transport.asked().iter().map(|(_, o)| *o).collect();
    assert_eq!(offsets, vec![0, 1, 2, 3, 4, 0, 1, 2, 3, 4]);
}

#[test]
fn backs_off_on_429_for_retry_after_capped_at_an_hour() {
    let now = utc("2026-12-01T10:00:00Z");
    let response = |status, retry: Option<&str>| PosthogResponse {
        status,
        retry_after: retry.map(str::to_string),
        body: String::new(),
    };
    assert_eq!(backoff_until(&response(200, Some("30")), now), None);
    assert_eq!(
        backoff_until(&response(429, Some("30")), now),
        Some(now + TimeDelta::seconds(30))
    );
    assert_eq!(
        backoff_until(&response(429, None), now),
        Some(now + TimeDelta::seconds(60))
    );
    assert_eq!(
        backoff_until(&response(429, Some("999999")), now),
        Some(now + TimeDelta::hours(1))
    );
}

#[tokio::test]
async fn client_waits_out_a_rate_limit_without_sending_requests() {
    let transport = FakeTransport::new(vec![PosthogResponse {
        status: 429,
        retry_after: Some("600".into()),
        body: "{\"code\": \"api_queries_budget_exceeded\"}".into(),
    }]);
    let client = PosthogClient::new(transport.clone(), base());
    let err = client.list_big_issues(&watch()).await.unwrap_err();
    assert_eq!(
        format!("{err:#}"),
        format!("POST {ISSUES_PATH} returned HTTP 429")
    );
    let err = client.list_big_issues(&watch()).await.unwrap_err();
    assert!(err.to_string().contains("rate limit"), "{err}");
    assert_eq!(transport.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn http_errors_name_status_and_path_but_never_the_key() {
    let transport = FakeTransport::new(vec![PosthogResponse {
        status: 401,
        body: "{\"detail\": \"Invalid personal API key.\"}".into(),
        ..PosthogResponse::default()
    }]);
    let client = PosthogClient::new(transport, base());
    let err = client.list_big_issues(&watch()).await.unwrap_err();
    assert_eq!(
        format!("{err:#}"),
        format!("POST {ISSUES_PATH} returned HTTP 401")
    );

    // The real transport against a closed local port: no PostHog host is
    // contacted, and the error carries neither the key nor the body.
    let key = "phx_test-secret-key".to_string();
    let real = real_transport(key.clone()).unwrap();
    let url = Url::parse(&format!("https://127.0.0.1:9{ISSUES_PATH}")).unwrap();
    let err = real
        .send(Request::post_json(&url, "{\"orderBy\":\"users\"}"))
        .await
        .unwrap_err();
    let text = format!("{err:#} {err:?}");
    assert!(text.contains(ISSUES_PATH), "{text}");
    assert!(!text.contains(&key), "{text}");
    assert!(!text.contains("orderBy"), "{text}");
}
