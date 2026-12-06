//! `[github]` and its watches.

use super::*;

#[cfg(all(feature = "discord", feature = "github"))]
#[test]
fn parses_github_watch_with_defaults() {
    let text = with_github(
        r#"
[[github.watch]]
repo = "owner/name"
channel_id = 1002
events = ["ci_failure", "issue_opened"]
"#,
    );
    let config = Config::parse(&text).unwrap();
    assert_eq!(config.github.command, "gh");
    assert_eq!(config.github.watch.len(), 1);
    let watch = &config.github.watch[0];
    assert_eq!(watch.repo, "owner/name");
    assert_eq!(watch.channel_id, Some(1002));
    assert_eq!(watch.poll_secs, 120);
    assert_eq!(watch.max_runs_per_hour, 6);
    assert_eq!(watch.branches, None);
}

#[cfg(all(feature = "discord", feature = "github"))]
#[test]
fn rejects_github_watch_on_non_claude_or_non_plan_channel() {
    // Channel 1001 uses t3, not claude.
    let t3_watch = with_github(
        r#"
[[github.watch]]
repo = "owner/name"
channel_id = 1001
events = ["ci_failure"]
"#,
    );
    let err = Config::parse(&t3_watch).unwrap_err().to_string();
    assert!(err.contains("claude") && err.contains("plan"), "{err}");

    // Channel 1002 uses claude, but permission_mode is acceptEdits.
    let non_plan = with_github(
        r#"
[[github.watch]]
repo = "owner/name"
channel_id = 1002
events = ["ci_failure"]
"#,
    )
    .replace(
        "permission_mode = \"plan\"",
        "permission_mode = \"acceptEdits\"",
    );
    let err = Config::parse(&non_plan).unwrap_err().to_string();
    assert!(err.contains("plan"), "{err}");
}

#[test]
fn rejects_malformed_github_watches_and_unknown_keys() {
    for (body, why) in [
        ("[github]\ntoken = \"ghp_secret\"\n", "token key rejected"),
        (
            "[[github.watch]]\nrepo = \"bad repo\"\nchannel_id = 1002\nevents = [\"ci_failure\"]",
            "invalid repo",
        ),
        (
            "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 9999\nevents = [\"ci_failure\"]",
            "unconfigured channel",
        ),
        (
            "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = []",
            "empty events",
        ),
        (
            "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = [\"ci_failure\", \"ci_failure\"]",
            "duplicate event",
        ),
        (
            "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = [\"ci_failure\"]\npoll_secs = 30",
            "poll_secs below 60",
        ),
        (
            "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = [\"ci_failure\"]\nmax_runs_per_hour = 0",
            "max_runs_per_hour below 1",
        ),
        (
            "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = [\"ci_failure\"]\nbranches = []",
            "empty branches",
        ),
        (
            "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = [\"ci_failure\"]\nbranches = [\"--evil\"]",
            "branch starting with dash",
        ),
        (
            "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = [\"push\"]",
            "unknown event kind",
        ),
        (
            "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = [\"ci_failure\"]\nunknown = 1",
            "unknown watch key",
        ),
    ] {
        assert!(Config::parse(&with_github(body)).is_err(), "{why}");
    }
}
