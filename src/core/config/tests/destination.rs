//! Where schedules and watches post: Discord and Slack targets.

use super::*;

const SLACK: &str = "C0EXAMPLE01";

fn with_slack_channel(executor: &str) -> String {
    format!(
        "{}\n[slack]\n[[slack.channels]]\nchannel_id = \"{SLACK}\"\nproject = \"{}\"\nexecutor = \"{executor}\"\n",
        sample(),
        repo_dir()
    )
}

fn with_auto_register(text: &str) -> String {
    format!(
        "{text}\n[discord.auto_register]\nguild_id = 1\nprojects_root = \"{}\"\nexecutor = \"claude\"\n",
        repo_dir()
    )
}

#[cfg(all(
    feature = "discord",
    feature = "slack",
    feature = "cookout",
    feature = "github",
    feature = "sentry"
))]
#[test]
fn every_entry_takes_exactly_one_of_channel_id_and_slack_channel_id() {
    let schedule = |target: &str| {
        with_slack_channel("claude")
            + &format!("[[schedules]]\nname = \"m\"\n{target}at = \"08:00\"\nprompt = \"x\"\n")
    };
    let github = |target: &str| {
        with_slack_channel("claude")
            + &format!(
                "[[github.watch]]\nrepo = \"owner/name\"\n{target}events = [\"ci_failure\"]\n"
            )
    };
    let sentry = |target: &str| {
        with_slack_channel("claude")
            + &format!(
                "[[sentry.watch]]\norg = \"example-org\"\nproject = \"example-project\"\n{target}"
            )
    };
    let slack = format!("slack_channel_id = \"{SLACK}\"\n");
    let both = format!("channel_id = 1002\n{slack}");

    let config = Config::parse(&schedule(&slack)).unwrap();
    assert_eq!(config.schedules[0].target, Destination::Slack(SLACK.into()));
    let config = Config::parse(&github(&slack)).unwrap();
    assert_eq!(
        config.github.watch[0].destination(),
        Destination::Slack(SLACK.into())
    );
    let config = Config::parse(&sentry(&slack)).unwrap();
    assert_eq!(
        config.sentry.watch[0].destination(),
        Destination::Slack(SLACK.into())
    );
    let config = Config::parse(&sentry("channel_id = 1002\n")).unwrap();
    assert_eq!(
        config.sentry.watch[0].destination(),
        Destination::Discord(1002)
    );

    for (text, entry) in [
        (schedule(""), "[schedules]"),
        (schedule(&both), "[schedules]"),
        (github(""), "github.watch[0]"),
        (github(&both), "github.watch[0]"),
        (sentry(""), "sentry.watch[0]"),
        (sentry(&both), "sentry.watch[0]"),
    ] {
        let err = format!("{:#}", Config::parse(&text).unwrap_err());
        assert!(err.contains(entry), "{err}");
        assert!(
            err.contains(
                "exactly one of `channel_id` (Discord), `slack_channel_id` (Slack) and \
                     `cookout_agent` with `cookout_channel` (cookout)"
            ),
            "{err}"
        );
    }
}

#[cfg(all(
    feature = "discord",
    feature = "slack",
    feature = "github",
    feature = "sentry"
))]
#[test]
fn a_slack_target_needs_slack_its_channel_and_for_events_a_read_only_executor() {
    let entry = "[[schedules]]\nname = \"m\"\nslack_channel_id = \"C0EXAMPLE99\"\nat = \"08:00\"\nprompt = \"x\"\n";
    let err = Config::parse(&format!("{}\n{entry}", sample())).unwrap_err();
    assert!(
        err.to_string()
            .contains("slack_channel_id needs a [slack] table"),
        "{err}"
    );
    let err = Config::parse(&(with_slack_channel("claude") + entry)).unwrap_err();
    assert!(
        err.to_string().contains(
            "schedules[0] (line 27): its slack_channel_id is not listed under slack.channels"
        ),
        "{err}"
    );
    let bad = entry.replace("C0EXAMPLE99", "general");
    let err = Config::parse(&(with_slack_channel("claude") + &bad)).unwrap_err();
    assert!(
        err.to_string().contains("is not a Slack channel id"),
        "{err}"
    );

    // A t3 Slack channel may get check-ins but not event runs.
    let checkin = entry.replace("C0EXAMPLE99", SLACK);
    Config::parse(&(with_slack_channel("t3") + &checkin)).unwrap();
    let watch = format!(
        "[[github.watch]]\nrepo = \"owner/name\"\nslack_channel_id = \"{SLACK}\"\nevents = [\"ci_failure\"]\n"
    );
    let err = Config::parse(&(with_slack_channel("t3") + &watch)).unwrap_err();
    assert!(
        err.to_string().contains(
            "github.watch[0] (line 27): its Slack channel must use the `claude` executor"
        ),
        "{err}"
    );
    let sentry =
        format!("[[sentry.watch]]\norg = \"o\"\nproject = \"p\"\nslack_channel_id = \"{SLACK}\"\n");
    assert!(Config::parse(&(with_slack_channel("t3") + &sentry)).is_err());
    Config::parse(&(with_slack_channel("claude") + &sentry)).unwrap();
}

#[cfg(all(feature = "discord", feature = "github", feature = "sentry"))]
#[test]
fn an_unlisted_discord_channel_is_accepted_only_with_auto_register() {
    let schedule =
        "[[schedules]]\nname = \"m\"\nchannel_id = 9999\nat = \"08:00\"\nprompt = \"x\"\n";
    let github =
        "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 9999\nevents = [\"ci_failure\"]\n";
    let sentry = "[[sentry.watch]]\norg = \"o\"\nproject = \"p\"\nchannel_id = 9999\n";
    for entry in [schedule, github, sentry] {
        let err = Config::parse(&format!("{}\n{entry}", sample())).unwrap_err();
        assert!(
            err.to_string()
                .contains("its channel_id is not listed under discord.channels"),
            "{err}"
        );
        let config = Config::parse(&with_auto_register(&format!("{}\n{entry}", sample()))).unwrap();
        assert!(
            config.discord.route(9999).is_none(),
            "resolved when the daemon runs"
        );
    }
}
