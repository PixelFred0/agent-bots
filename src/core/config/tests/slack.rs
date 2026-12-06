//! `[slack]` and its channels.

use super::*;

#[cfg(all(feature = "discord", feature = "slack"))]
#[test]
fn a_mention_free_slack_channel_needs_the_workspace_id() {
    let channels = format!(
        "{}{}",
        slack_channel("C0EXAMPLE01", ""),
        slack_channel("C0EXAMPLE02", "require_mention = false")
    );
    let without = with_slack(&format!(
        "[slack]\nallowed_user_ids = [\"U0EXAMPLE01\"]\n{channels}"
    ));
    let err = Config::parse(&without).unwrap_err().to_string();
    assert!(err.contains("team_id"), "{err}");
    assert!(err.contains("require_mention = false"), "{err}");
    assert!(!err.contains("C0EXAMPLE02"), "{err}");
    let with = with_slack(&format!(
        "[slack]\nallowed_user_ids = [\"U0EXAMPLE01\"]\nteam_id = \"T0EXAMPLE01\"\n{channels}"
    ));
    assert!(Config::parse(&with).is_ok());
    // Channels that all need a mention do not need it.
    let mentions_only = with_slack(&format!(
        "[slack]\nallowed_user_ids = [\"U0EXAMPLE01\"]\n{}",
        slack_channel("C0EXAMPLE01", "")
    ));
    assert!(Config::parse(&mentions_only).is_ok());
}

#[cfg(all(feature = "discord", feature = "slack"))]
#[test]
fn no_slack_table_means_no_slack() {
    assert!(Config::parse(&sample()).unwrap().slack.is_none());
}

#[cfg(all(feature = "discord", feature = "slack"))]
#[test]
fn parses_slack_with_defaults() {
    let text = with_slack(&format!(
        "[slack]\nallowed_user_ids = [\"U0EXAMPLE01\"]\nteam_id = \"T0EXAMPLE01\"\n{}{}",
        slack_channel("C0EXAMPLE01", "worktree = \"main\""),
        slack_channel("C0EXAMPLE02", "conversation = \"fresh\"")
    ));
    let config = Config::parse(&text).unwrap();
    let slack = config.slack.unwrap();
    assert_eq!(slack.allowed_user_ids, ["U0EXAMPLE01"]);
    assert_eq!(slack.team_id.as_deref(), Some("T0EXAMPLE01"));
    let first = slack.route("C0EXAMPLE01").unwrap();
    assert_eq!(first.conversation, ConversationMode::Continue);
    assert_eq!(first.worktree.as_deref(), Some("main"));
    assert_eq!(
        slack.route("C0EXAMPLE02").unwrap().conversation,
        ConversationMode::Fresh
    );
    assert!(slack.route("C0EXAMPLE03").is_none());
    // A missing allowlist means nobody.
    let empty = Config::parse(&with_slack("[slack]"))
        .unwrap()
        .slack
        .unwrap();
    assert!(empty.allowed_user_ids.is_empty() && empty.channels.is_empty());
}

#[test]
fn rejects_malformed_slack_config_and_token_keys() {
    let dir = repo_dir();
    for (body, why) in [
        (
            "[slack]\nbot_token = \"xoxb-1\"".to_string(),
            "bot token key",
        ),
        (
            "[slack]\napp_token = \"xapp-1\"".to_string(),
            "app token key",
        ),
        ("[slack]\ntoken = \"x\"".to_string(), "token key"),
        (
            format!("[slack]\n{}", slack_channel("C0EXAMPLE01", "token = \"x\"")),
            "token key in a channel",
        ),
        (
            "[slack]\nallowed_user_ids = [123]".to_string(),
            "numeric user id",
        ),
        (
            "[slack]\nallowed_user_ids = [\"<@U0EXAMPLE01>\"]".to_string(),
            "not a user id",
        ),
        (
            "[slack]\nteam_id = \"U0EXAMPLE01\"".to_string(),
            "not a team id",
        ),
        (
            format!("[slack]\n{}", slack_channel("general", "")),
            "channel name instead of id",
        ),
        (
            format!(
                "[slack]\n{}{}",
                slack_channel("C0EXAMPLE01", ""),
                slack_channel("C0EXAMPLE01", "")
            ),
            "duplicate channel",
        ),
        (
            format!(
                "[slack]\n{}",
                slack_channel("C0EXAMPLE01", "worktree = \"main\"").replace("\"t3\"", "\"claude\"")
            ),
            "worktree on claude",
        ),
        (
            format!(
                "[slack]\n{}",
                slack_channel("C0EXAMPLE01", "worktree = \"--upload-pack=x\"")
            ),
            "flag-like worktree",
        ),
        (
            format!("[slack]\n{}", slack_channel("C0EXAMPLE01", ""))
                .replace(dir, "/does/not/exist"),
            "missing project",
        ),
        (
            format!(
                "[slack]\n{}",
                slack_channel("C0EXAMPLE01", "conversation = \"sometimes\"")
            ),
            "unknown conversation mode",
        ),
        ("[slack]\nchannels_x = 1".to_string(), "unknown key"),
    ] {
        assert!(Config::parse(&with_slack(&body)).is_err(), "{why}");
    }
}
