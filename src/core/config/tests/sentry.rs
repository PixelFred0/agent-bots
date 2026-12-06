//! `[sentry]` and its watches.

use super::*;

fn with_sentry(body: &str) -> String {
    format!("{}\n{body}\n", sample())
}

const SENTRY_WATCH: &str =
    "[[sentry.watch]]\norg = \"example-org\"\nproject = \"example-project\"\nchannel_id = 1002";

#[cfg(all(feature = "discord", feature = "github", feature = "sentry"))]
#[test]
fn rejects_two_watches_with_the_same_store_key() {
    let github = "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = [\"ci_failure\"]\nbranches = [\"main\"]\n\
            [[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = [\"ci_failure\"]\nbranches = [\"release\"]";
    let err = Config::parse(&with_github(github)).unwrap_err().to_string();
    assert!(err.contains("merge them into one entry"), "{err}");
    let sentry = format!("{SENTRY_WATCH}\n{SENTRY_WATCH}");
    let err = Config::parse(&with_sentry(&sentry))
        .unwrap_err()
        .to_string();
    assert!(err.contains("merge them into one entry"), "{err}");
    // Another environment is another watch.
    let other = format!("{SENTRY_WATCH}\n{SENTRY_WATCH}\nenvironment = \"production\"");
    Config::parse(&with_sentry(&other)).unwrap();
}

#[cfg(all(feature = "discord", feature = "sentry"))]
#[test]
fn parses_sentry_watch_with_defaults() {
    let config = Config::parse(&with_sentry(SENTRY_WATCH)).unwrap();
    assert_eq!(config.sentry.base_url, "https://sentry.io");
    let watch = &config.sentry.watch[0];
    assert_eq!(watch.org, "example-org");
    assert_eq!(watch.project, "example-project");
    assert_eq!(watch.environment, None);
    assert_eq!(watch.min_level, crate::events::sentry::SentryLevel::Error);
    assert_eq!(watch.poll_secs, 120);
    assert_eq!(watch.max_runs_per_hour, 6);

    let text = with_sentry(&format!(
        "[sentry]\nbase_url = \"https://de.sentry.io\"\n{SENTRY_WATCH}\nenvironment = \"production\"\nmin_level = \"fatal\"\npoll_secs = 60\nmax_runs_per_hour = 1"
    ));
    let config = Config::parse(&text).unwrap();
    assert_eq!(config.sentry.base_url, "https://de.sentry.io");
    let watch = &config.sentry.watch[0];
    assert_eq!(watch.environment.as_deref(), Some("production"));
    assert_eq!(watch.min_level, crate::events::sentry::SentryLevel::Fatal);
}

#[cfg(all(feature = "discord", feature = "sentry"))]
#[test]
fn rejects_sentry_watch_on_non_claude_or_non_plan_channel() {
    let t3 = with_sentry(&SENTRY_WATCH.replace("1002", "1001"));
    let err = Config::parse(&t3).unwrap_err().to_string();
    assert!(err.contains("claude") && err.contains("plan"), "{err}");

    let non_plan = with_sentry(SENTRY_WATCH).replace(
        "permission_mode = \"plan\"",
        "permission_mode = \"acceptEdits\"",
    );
    let err = Config::parse(&non_plan).unwrap_err().to_string();
    assert!(
        err.contains("plan") && !err.contains("acceptEdits"),
        "{err}"
    );
}

#[test]
fn rejects_malformed_sentry_config_and_token_keys() {
    for (body, why) in [
        (
            "[sentry]\nauth_token = \"sntrys_secret\"".to_string(),
            "token key rejected",
        ),
        ("[sentry]\ntoken = \"x\"".to_string(), "token key rejected"),
        (
            "[sentry]\nbase_url = \"http://sentry.io\"".to_string(),
            "plain http",
        ),
        (
            "[sentry]\nbase_url = \"https://user:pw@sentry.io\"".to_string(),
            "credentials in base_url",
        ),
        (
            "[sentry]\nbase_url = \"https://sentry.io/api\"".to_string(),
            "path in base_url",
        ),
        (
            SENTRY_WATCH.replace("example-org", "Example-Org"),
            "uppercase slug",
        ),
        (
            SENTRY_WATCH.replace("example-project", "../x"),
            "path in slug",
        ),
        (
            SENTRY_WATCH.replace("example-project", "-x"),
            "slug starting with dash",
        ),
        (SENTRY_WATCH.replace("1002", "9999"), "unconfigured channel"),
        (
            format!("{SENTRY_WATCH}\npoll_secs = 59"),
            "poll_secs below 60",
        ),
        (
            format!("{SENTRY_WATCH}\nmax_runs_per_hour = 0"),
            "max_runs_per_hour below 1",
        ),
        (
            format!("{SENTRY_WATCH}\nmin_level = \"info\""),
            "unknown level",
        ),
        (
            format!("{SENTRY_WATCH}\nenvironment = \"prod/eu\""),
            "slash in environment",
        ),
        (
            format!("{SENTRY_WATCH}\nenvironment = \"\""),
            "empty environment",
        ),
        (format!("{SENTRY_WATCH}\nunknown = 1"), "unknown watch key"),
        (
            format!("{SENTRY_WATCH}\nauth_token = \"x\""),
            "token key in watch",
        ),
    ] {
        assert!(Config::parse(&with_sentry(&body)).is_err(), "{why}");
    }
}
