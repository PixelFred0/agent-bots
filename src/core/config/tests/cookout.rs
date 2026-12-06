//! `[cookout]`, its agents, and cookout destinations.

use super::*;

fn cookout_env(var: &str) -> Option<String> {
    (var == "COOKOUT_KEY_SHOP").then(|| "ak_secret".to_string())
}

fn with_cookout(table: &str, agents: &str) -> String {
    format!("{}\n[cookout]\n{table}\n{agents}", sample())
}

fn parse_cookout(text: &str) -> anyhow::Result<Config> {
    Config::parse_with_env(text, &cookout_env)
}

fn cookout_error(text: &str) -> String {
    format!("{:#}", parse_cookout(text).unwrap_err())
}

#[cfg(all(feature = "discord", feature = "cookout"))]
#[test]
fn a_config_without_a_discord_table_runs_without_discord() {
    assert!(parse_cookout(&sample()).unwrap().discord_configured);
    let text = format!(
        "prompt_template = \"{{task}}\"\n[cookout]\nurl = \"http://127.0.0.1:4000\"\n{}",
        cookout_agent("owner/shop", "COOKOUT_KEY_SHOP", "")
    );
    let config = parse_cookout(&text).unwrap();
    assert!(!config.discord_configured);
    assert!(config.discord.channels.is_empty());
    // A Discord destination still needs a route under [discord].
    let schedule = "[[schedules]]\nname = \"m\"\nchannel_id = 1\nat = \"08:00\"\nprompt = \"p\"\n";
    let err = format!(
        "{:#}",
        parse_cookout(&format!("{text}{schedule}")).unwrap_err()
    );
    assert!(err.contains("not listed under discord.channels"), "{err}");
}

#[cfg(all(feature = "discord", feature = "cookout"))]
#[test]
fn no_cookout_table_means_no_cookout() {
    assert!(parse_cookout(&sample()).unwrap().cookout.is_none());
}

#[cfg(all(feature = "discord", feature = "cookout"))]
#[test]
fn a_cookout_table_with_agents_parses() {
    let text = with_cookout(
        "url = \"http://127.0.0.1:4000\"\nallowed_humans = [\"alice\", \"bob-2\"]",
        &cookout_agent(
            "owner/shop",
            "COOKOUT_KEY_SHOP",
            "conversation = \"fresh\"\nworktree = \"main\"",
        ),
    );
    let cookout = parse_cookout(&text).unwrap().cookout.unwrap();
    assert_eq!(cookout.url, "http://127.0.0.1:4000");
    assert_eq!(cookout.allowed_humans, vec!["alice", "bob-2"]);
    let agent = &cookout.agents[0];
    assert_eq!(agent.name, "owner/shop");
    assert_eq!(agent.key_env, "COOKOUT_KEY_SHOP");
    assert_eq!(agent.conversation, ConversationMode::Fresh);
    assert_eq!(agent.executor, ExecutorKind::T3);
    assert_eq!(agent.worktree.as_deref(), Some("main"));
}

#[cfg(feature = "cookout")]
#[cfg(all(feature = "discord", feature = "cookout"))]
#[test]
fn cookout_config_errors_name_the_place_and_no_value() {
    let agent = cookout_agent("owner/shop", "COOKOUT_KEY_SHOP", "");
    let url = |url: &str| format!("url = \"{url}\"");
    let cases = [
        (
            with_cookout(&url("ftp://board.example"), &agent),
            "cookout.url (line ",
            "must be an http or https URL",
        ),
        (
            with_cookout(&url("not a url"), &agent),
            "cookout.url",
            "must be an http or https URL",
        ),
        (
            with_cookout(&url("http://board.example"), ""),
            "cookout (line ",
            "needs at least one [[cookout.agent]]",
        ),
        (
            with_cookout(
                &format!("{}\nallowed_humans = [\"Alice\"]", url("http://b.example")),
                &agent,
            ),
            "cookout.allowed_humans",
            "is not a human's name",
        ),
        (
            with_cookout(
                &format!(
                    "{}\nallowed_humans = [\"owner/bot\"]",
                    url("http://b.example")
                ),
                &agent,
            ),
            "cookout.allowed_humans",
            "is not a human's name",
        ),
        (
            with_cookout(
                &url("http://b.example"),
                &cookout_agent("Owner/Shop", "COOKOUT_KEY_SHOP", ""),
            ),
            "cookout.agent[0].name",
            "is not an agent's name",
        ),
        (
            with_cookout(&url("http://b.example"), &format!("{agent}{agent}")),
            "cookout.agent[1].name",
            "this agent is configured twice",
        ),
        (
            with_cookout(
                &url("http://b.example"),
                &cookout_agent("owner/shop", "SHOP_KEY", ""),
            ),
            "cookout.agent[0].key_env",
            "must be a variable name starting with COOKOUT_KEY_",
        ),
        (
            with_cookout(
                &url("http://b.example"),
                &cookout_agent("owner/shop", "COOKOUT_KEY_", ""),
            ),
            "cookout.agent[0].key_env",
            "must be a variable name starting with COOKOUT_KEY_",
        ),
        (
            with_cookout(
                &url("http://b.example"),
                &cookout_agent("owner/shop", "COOKOUT_KEY_OTHER", ""),
            ),
            "cookout.agent[0].key_env (line ",
            "the environment variable it names is not set",
        ),
        (
            with_cookout(
                &url("http://b.example"),
                &cookout_agent("owner/shop", "COOKOUT_KEY_SHOP", "executor = \"claude\"")
                    .replace("executor = \"t3\"\n", "worktree = \"main\"\n"),
            ),
            "cookout.agent[0].worktree",
            "only supported by the t3 executor",
        ),
        (
            with_cookout(
                &url("http://b.example"),
                &agent.replace(repo_dir(), "/no/such/folder"),
            ),
            "cookout.agent[0].project",
            "not a folder",
        ),
    ];
    for (text, place, why) in cases {
        let err = cookout_error(&text);
        assert!(
            err.contains(place) && err.contains(why),
            "{err}\n--\n{text}"
        );
        assert!(
            !err.contains("ak_secret") && !err.contains("b.example"),
            "{err}"
        );
    }
    // An unknown key in the table is refused like everywhere else.
    let err = cookout_error(&with_cookout(
        &format!("{}\nkey = \"x\"", url("http://b.example")),
        &agent,
    ));
    assert!(
        err.contains("[cookout]") && err.contains("unknown key"),
        "{err}"
    );
}

/// A config with a cookout agent `owner/shop` running `executor`, and
/// `entry` after it.
fn with_cookout_entry(executor: &str, entry: &str) -> String {
    with_cookout(
        "url = \"http://127.0.0.1:4000\"",
        &cookout_agent("owner/shop", "COOKOUT_KEY_SHOP", "")
            .replace("executor = \"t3\"", &format!("executor = \"{executor}\"")),
    ) + entry
}

const COOKOUT_TARGET: &str = "cookout_agent = \"owner/shop\"\ncookout_channel = \"ops-2\"\n";

#[cfg(all(
    feature = "cookout",
    feature = "github",
    feature = "sentry",
    feature = "posthog"
))]
#[test]
fn schedules_and_watches_take_a_cookout_agent_and_channel() {
    let shop = Destination::Cookout {
        agent: "owner/shop".into(),
        channel: "ops-2".into(),
    };
    let schedule =
        format!("[[schedules]]\nname = \"m\"\n{COOKOUT_TARGET}at = \"08:00\"\nprompt = \"x\"\n");
    let config = parse_cookout(&with_cookout_entry("t3", &schedule)).unwrap();
    assert_eq!(config.schedules[0].target, shop);
    assert_eq!(shop.to_string(), "cookout channel ops-2 as owner/shop");

    let watches = format!(
        "[[github.watch]]\nrepo = \"owner/name\"\n{COOKOUT_TARGET}events = [\"ci_failure\"]\n\
             [[sentry.watch]]\norg = \"example-org\"\nproject = \"example-project\"\n{COOKOUT_TARGET}\
             [posthog]\nbase_url = \"https://posthog.example\"\n[[posthog.watch]]\nproject_id = 1\n{COOKOUT_TARGET}"
    );
    let config = parse_cookout(&with_cookout_entry("claude", &watches)).unwrap();
    assert_eq!(config.github.watch[0].destination(), shop);
    assert_eq!(config.sentry.watch[0].destination(), shop);
    assert_eq!(config.posthog_watches()[0].destination(), shop);
}

#[cfg(all(
    feature = "discord",
    feature = "slack",
    feature = "cookout",
    feature = "github",
    feature = "sentry",
    feature = "posthog"
))]
#[test]
fn cookout_destination_errors_name_the_place_and_no_value() {
    let schedule = |target: &str| {
        format!("[[schedules]]\nname = \"m\"\n{target}at = \"08:00\"\nprompt = \"x\"\n")
    };
    let github = |target: &str| {
        format!("[[github.watch]]\nrepo = \"owner/name\"\n{target}events = [\"ci_failure\"]\n")
    };
    let three = "exactly one of `channel_id` (Discord), `slack_channel_id` (Slack) and \
                     `cookout_agent` with `cookout_channel` (cookout)";
    let cases = [
        (
            with_cookout_entry("t3", &schedule("cookout_agent = \"owner/shop\"\n")),
            // A schedule's own checks are reported by the table's rule.
            three,
        ),
        (
            with_cookout_entry("claude", &github("cookout_channel = \"ops\"\n")),
            "github.watch[0] (line 30) needs both `cookout_agent` and `cookout_channel`, or neither",
        ),
        (
            with_cookout_entry(
                "t3",
                &schedule(&format!("channel_id = 1002\n{COOKOUT_TARGET}")),
            ),
            three,
        ),
        (
            with_cookout_entry(
                "claude",
                &github(&format!("channel_id = 1002\n{COOKOUT_TARGET}")),
            ),
            three,
        ),
        (
            format!("{}\n{}", sample(), schedule(COOKOUT_TARGET)),
            "schedules[0] (line 22): cookout_agent needs a [cookout] table",
        ),
        (
            with_cookout_entry(
                "t3",
                &schedule(&COOKOUT_TARGET.replace("owner/shop", "owner/secret-x")),
            ),
            "its cookout_agent is not listed under cookout.agent",
        ),
        (
            with_cookout_entry(
                "t3",
                &schedule(&COOKOUT_TARGET.replace("ops-2", "Ops_Secret")),
            ),
            "cookout_channel is not a channel name on the board (1-80 lowercase letters, \
                 digits or `-`)",
        ),
        (
            with_cookout_entry(
                "t3",
                &schedule(&COOKOUT_TARGET.replace("ops-2", &"a".repeat(81))),
            ),
            "cookout_channel is not a channel name on the board",
        ),
        (
            with_cookout_entry("t3", &github(COOKOUT_TARGET)),
            "github.watch[0] (line 30): its cookout agent must use the `claude` executor",
        ),
    ];
    for (text, want) in cases {
        let err = cookout_error(&text);
        assert!(err.contains(want), "{err}\nwanted: {want}");
        assert!(!err.contains("secret") && !err.contains("Secret"), "{err}");
    }
    // Sentry and PostHog watches keep the read-only rule as well.
    for watch in [
        format!(
            "[[sentry.watch]]\norg = \"example-org\"\nproject = \"example-project\"\n{COOKOUT_TARGET}"
        ),
        format!(
            "[posthog]\nbase_url = \"https://posthog.example\"\n[[posthog.watch]]\nproject_id = 1\n{COOKOUT_TARGET}"
        ),
    ] {
        let err = cookout_error(&with_cookout_entry("t3", &watch));
        assert!(
            err.contains("its cookout agent must use the `claude` executor"),
            "{err}"
        );
    }
}
