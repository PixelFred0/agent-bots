//! `[posthog]` and its watches.

use super::*;

const POSTHOG: &str = "[posthog]\nbase_url = \"https://eu.posthog.com\"\n";

const POSTHOG_WATCH: &str = "[[posthog.watch]]\nproject_id = 12345\nchannel_id = 1002";

fn with_posthog(body: &str) -> String {
    format!("{}\n{POSTHOG}{body}\n", sample())
}

#[cfg(all(feature = "discord", feature = "posthog"))]
#[test]
fn parses_posthog_watch_with_defaults_and_overrides() {
    let config = Config::parse(&with_posthog(POSTHOG_WATCH)).unwrap();
    let watch = &config.posthog_watches()[0];
    assert_eq!(watch.project_id, 12345);
    assert_eq!(watch.destination(), Destination::Discord(1002));
    assert_eq!(
        (watch.min_occurrences, watch.min_users, watch.window_hours),
        (25, 3, 24)
    );
    assert_eq!((watch.poll_secs, watch.max_runs_per_hour), (300, 3));
    let text = with_posthog(&format!(
        "{POSTHOG_WATCH}\nmin_occurrences = 1\nmin_users = 1\nwindow_hours = 168\npoll_secs = 120\nmax_runs_per_hour = 1"
    ));
    let config = Config::parse(&text).unwrap();
    let watch = &config.posthog_watches()[0];
    assert_eq!(
        (watch.min_occurrences, watch.min_users, watch.window_hours),
        (1, 1, 168)
    );
    // No [posthog] at all: no watches.
    assert!(
        Config::parse(&sample())
            .unwrap()
            .posthog_watches()
            .is_empty()
    );
}

#[cfg(all(feature = "discord", feature = "posthog"))]
#[test]
fn rejects_posthog_watch_on_non_claude_or_non_plan_channel() {
    let t3 = with_posthog(&POSTHOG_WATCH.replace("1002", "1001"));
    let err = Config::parse(&t3).unwrap_err().to_string();
    assert!(err.contains("claude") && err.contains("plan"), "{err}");
    let non_plan = with_posthog(POSTHOG_WATCH).replace(
        "permission_mode = \"plan\"",
        "permission_mode = \"acceptEdits\"",
    );
    let err = Config::parse(&non_plan).unwrap_err().to_string();
    assert!(err.contains("plan"), "{err}");
}

#[cfg(all(feature = "discord", feature = "posthog"))]
#[test]
fn rejects_the_same_posthog_project_watched_twice() {
    let twice = format!("{POSTHOG_WATCH}\n{POSTHOG_WATCH}");
    let err = Config::parse(&with_posthog(&twice))
        .unwrap_err()
        .to_string();
    assert!(err.contains("posthog.watch[1].project_id"), "{err}");
    assert!(err.contains("watched twice"), "{err}");
    let other = format!("{POSTHOG_WATCH}\n{}", POSTHOG_WATCH.replace("12345", "678"));
    Config::parse(&with_posthog(&other)).unwrap();
}

#[test]
fn rejects_malformed_posthog_config_and_token_keys() {
    let secret = "phx_EXAMPLE-SECRET-KEY";
    let base = |url: &str| {
        format!(
            "{}\n[posthog]\nbase_url = \"{url}\"\n{POSTHOG_WATCH}\n",
            sample()
        )
    };
    for (text, why) in [
        (base("http://eu.posthog.com"), "http"),
        (base("https://user:pw@eu.posthog.com"), "credentials"),
        (base("https://eu.posthog.com/api"), "path"),
        (base("ftp://x"), "scheme"),
        (
            format!("{}\n[posthog]\n{POSTHOG_WATCH}\n", sample()),
            "base_url missing",
        ),
        (
            with_posthog(&format!("api_key = \"{secret}\"")),
            "key in [posthog]",
        ),
        (
            with_posthog(&format!("personal_api_key = \"{secret}\"")),
            "key in [posthog]",
        ),
        (
            with_posthog(&format!("{POSTHOG_WATCH}\napi_key = \"{secret}\"")),
            "key in a watch",
        ),
        (
            with_posthog(&format!("{POSTHOG_WATCH}\ntoken = \"{secret}\"")),
            "token in a watch",
        ),
        (
            with_posthog(&POSTHOG_WATCH.replace("12345", "\"12345\"")),
            "id as text",
        ),
        (
            with_posthog(&POSTHOG_WATCH.replace("12345", "\"../1\"")),
            "hostile id",
        ),
        (
            with_posthog(&POSTHOG_WATCH.replace("12345", "0")),
            "id zero",
        ),
        (
            with_posthog(&POSTHOG_WATCH.replace("12345", "-1")),
            "negative id",
        ),
        (
            with_posthog("[[posthog.watch]]\nproject_id = 1"),
            "no target",
        ),
        (
            with_posthog(&format!(
                "{POSTHOG_WATCH}\nslack_channel_id = \"C0EXAMPLE01\""
            )),
            "two targets",
        ),
        (
            with_posthog(&POSTHOG_WATCH.replace("1002", "9999")),
            "unconfigured channel",
        ),
        (
            with_posthog(&format!("{POSTHOG_WATCH}\nmin_occurrences = 0")),
            "min_occurrences 0",
        ),
        (
            with_posthog(&format!("{POSTHOG_WATCH}\nmin_users = 0")),
            "min_users 0",
        ),
        (
            with_posthog(&format!("{POSTHOG_WATCH}\nwindow_hours = 0")),
            "window 0",
        ),
        (
            with_posthog(&format!("{POSTHOG_WATCH}\nwindow_hours = 169")),
            "window 169",
        ),
        (
            with_posthog(&format!("{POSTHOG_WATCH}\npoll_secs = 119")),
            "poll 119",
        ),
        (
            with_posthog(&format!("{POSTHOG_WATCH}\nmax_runs_per_hour = 0")),
            "cap 0",
        ),
        (
            with_posthog(&format!("{POSTHOG_WATCH}\nunknown = 1")),
            "unknown key",
        ),
    ] {
        let err = Config::parse(&text).expect_err(why);
        let shown = format!("{err:#} {err:?}");
        assert!(!shown.contains("SECRET"), "{why}: {shown}");
    }
}
