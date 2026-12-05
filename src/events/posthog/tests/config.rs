use super::*;

#[test]
fn missing_token_is_an_error_naming_the_variable() {
    let err = token_from_env(|_| None).unwrap_err().to_string();
    assert!(err.contains("POSTHOG_API_KEY"), "{err}");
    assert!(err.contains("error_tracking:read"), "{err}");
    assert!(token_from_env(|_| Some("  ".into())).is_err());
    assert_eq!(
        token_from_env(|var| (var == "POSTHOG_API_KEY").then(|| "phx_k".to_string())).unwrap(),
        "phx_k"
    );
}

#[test]
fn base_urls_for_both_clouds_and_self_hosted() {
    for good in [
        "https://us.posthog.com",
        "https://eu.posthog.com/",
        "https://posthog.example.com",
    ] {
        assert!(validate_base_url(good).is_ok(), "{good}");
    }
    for bad in [
        "http://us.posthog.com",
        "https://us.posthog.com/api",
        "https://u:p@us.posthog.com",
        "https://us.posthog.com?x=1",
    ] {
        assert!(validate_base_url(bad).is_err(), "{bad}");
    }
}

#[test]
fn issue_ids_must_be_uuids_and_round_trip_through_the_store() {
    let id = IssueId::parse("01890000-0000-7000-8000-00000000000A").unwrap();
    assert_eq!(id.as_str(), ID_A);
    assert_eq!(id.to_stored(), format!("ph:{ID_A}"));
    assert_eq!(IssueId::from_stored(&id.to_stored()), Some(id));
    for bad in [
        "",
        "../../etc/passwd",
        "01890000-0000-7000-8000-00000000000",
        "01890000-0000-7000-8000-00000000000g",
        "01890000_0000-7000-8000-00000000000a",
        "01890000-0000-7000-8000-00000000000a/",
    ] {
        assert_eq!(IssueId::parse(bad), None, "{bad}");
    }
    // Another source's id is not a PostHog key.
    assert_eq!(IssueId::from_stored(ID_A), None);
    assert_eq!(
        poll::seen_retention(&format!("ph:{ID_A}")),
        TimeDelta::days(35)
    );
}

#[test]
fn an_issue_qualifies_at_either_threshold_and_not_below_both() {
    let w = watch(); // 25 occurrences or 3 users
    for (occurrences, users, big) in [
        (24, 2, false),
        (0, 0, false),
        (25, 0, true),
        (26, 1, true),
        (1, 3, true),
        (24, 4, true),
        (24, 3, true),
    ] {
        assert_eq!(
            w.qualifies(&issue(ID_A, occurrences, users)),
            big,
            "{occurrences} occurrences, {users} users"
        );
    }
}
