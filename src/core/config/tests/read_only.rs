//! The read-only rule for event watches at load: every source's error text,
//! byte for byte, for each kind of destination.

use super::*;

fn key_env(var: &str) -> Option<String> {
    (var == "COOKOUT_KEY_SHOP").then(|| "ak_secret".to_string())
}

/// [`sample`] (channel 1001 on t3, 1002 on claude, plan mode) with a Slack
/// channel `C012ABCDEF` and a cookout agent `owner/shop`, both on
/// `executor`, then `watch`.
fn config_with(executor: &str, watch: &str) -> String {
    format!(
        "{}\n[slack]\nallowed_user_ids = [\"U012ABCDEF\"]\nteam_id = \"T012ABCDEF\"\n{}\
         [cookout]\nurl = \"http://127.0.0.1:4000\"\n{}{watch}\n",
        sample(),
        slack_channel("C012ABCDEF", "").replace("\"t3\"", &format!("\"{executor}\"")),
        cookout_agent("owner/shop", "COOKOUT_KEY_SHOP", "")
            .replace("\"t3\"", &format!("\"{executor}\"")),
    )
}

fn error(text: &str) -> String {
    Config::parse_with_env(text, &key_env)
        .unwrap_err()
        .to_string()
}

const ACCEPT_EDITS: [&str; 2] = [
    "permission_mode = \"plan\"",
    "permission_mode = \"acceptEdits\"",
];

const GITHUB_CHANNEL: &str = "that channel must use the `claude` executor with \
    `executors.claude.permission_mode = \"plan\"`, because issue text and CI logs come from \
    strangers and run unattended";
const GITHUB_MODE: &str = "GitHub event runs require `plan`, because issue text and CI logs \
    come from strangers and run unattended, and plan mode is the only read-only setting";
const ERRORS_CHANNEL: &str = "that channel must use the `claude` executor with \
    `executors.claude.permission_mode = \"plan\"`, because error messages and stack traces \
    contain text chosen by whoever triggers the error and the run is unattended; plan mode is \
    the only read-only setting";

fn route_text(place: &str) -> String {
    format!(
        "its {place} must use the `claude` executor with `executors.claude.permission_mode = \
         \"plan\"`, because the event text comes from strangers and the run is unattended; plan \
         mode is the only read-only setting"
    )
}

const SLACK: &str = "slack_channel_id = \"C012ABCDEF\"\n";
const COOKOUT: &str = "cookout_agent = \"owner/shop\"\ncookout_channel = \"ops\"\n";

fn github(target: &str) -> String {
    format!("[[github.watch]]\nrepo = \"owner/name\"\n{target}events = [\"ci_failure\"]\n")
}

fn sentry(target: &str) -> String {
    format!("[[sentry.watch]]\norg = \"example-org\"\nproject = \"example-project\"\n{target}")
}

fn posthog(target: &str) -> String {
    format!(
        "[posthog]\nbase_url = \"https://eu.posthog.com\"\n[[posthog.watch]]\nproject_id = 1\n{target}"
    )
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
fn each_source_keeps_its_read_only_error_text() {
    let t3 = "channel_id = 1001\n";
    let claude = "channel_id = 1002\n";
    let edits = |text: String| text.replace(ACCEPT_EDITS[0], ACCEPT_EDITS[1]);
    let cases = [
        // GitHub: the channel's executor first, then the mode.
        (
            config_with("t3", &github(t3)),
            format!("github.watch[0].channel_id (line 40): {GITHUB_CHANNEL}"),
        ),
        (
            edits(config_with("t3", &github(t3))),
            format!("github.watch[0].channel_id (line 40): {GITHUB_CHANNEL}"),
        ),
        (
            edits(config_with("t3", &github(claude))),
            format!("executors.claude.permission_mode (line 19): {GITHUB_MODE}"),
        ),
        (
            config_with("t3", &github(SLACK)),
            format!("github.watch[0] (line 38): {}", route_text("Slack channel")),
        ),
        (
            edits(config_with("claude", &github(SLACK))),
            format!("github.watch[0] (line 38): {}", route_text("Slack channel")),
        ),
        (
            config_with("t3", &github(COOKOUT)),
            format!("github.watch[0] (line 38): {}", route_text("cookout agent")),
        ),
        // Sentry: one text for executor and mode.
        (
            config_with("t3", &sentry(t3)),
            format!("sentry.watch[0].channel_id (line 41): {ERRORS_CHANNEL}"),
        ),
        (
            edits(config_with("t3", &sentry(claude))),
            format!("sentry.watch[0].channel_id (line 41): {ERRORS_CHANNEL}"),
        ),
        (
            config_with("t3", &sentry(SLACK)),
            format!("sentry.watch[0] (line 38): {}", route_text("Slack channel")),
        ),
        (
            config_with("t3", &sentry(COOKOUT)),
            format!("sentry.watch[0] (line 38): {}", route_text("cookout agent")),
        ),
        // PostHog: Sentry's text.
        (
            config_with("t3", &posthog(t3)),
            format!("posthog.watch[0].channel_id (line 42): {ERRORS_CHANNEL}"),
        ),
        (
            edits(config_with("t3", &posthog(claude))),
            format!("posthog.watch[0].channel_id (line 42): {ERRORS_CHANNEL}"),
        ),
        (
            config_with("t3", &posthog(SLACK)),
            format!(
                "posthog.watch[0] (line 40): {}",
                route_text("Slack channel")
            ),
        ),
        (
            config_with("t3", &posthog(COOKOUT)),
            format!(
                "posthog.watch[0] (line 40): {}",
                route_text("cookout agent")
            ),
        ),
    ];
    for (text, want) in cases {
        assert_eq!(error(&text), want, "\n{text}");
    }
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
fn read_only_targets_and_registered_channels_pass_at_load() {
    let auto_register = format!(
        "[discord.auto_register]\nguild_id = 5\nprojects_root = \"{}\"\nexecutor = \"claude\"\n",
        repo_dir()
    );
    for watch in [github, sentry, posthog] {
        for target in ["channel_id = 1002\n", SLACK, COOKOUT] {
            Config::parse_with_env(&config_with("claude", &watch(target)), &key_env).unwrap();
        }
        // A channel that registers itself is checked when it is resolved.
        let text = config_with("claude", &watch("channel_id = 9999\n")).replace(
            "[executors.claude]",
            &format!("{auto_register}[executors.claude]"),
        );
        Config::parse_with_env(&text, &key_env).unwrap();
    }
}
