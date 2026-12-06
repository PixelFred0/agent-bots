//! `[discord]`: channels, mentions and auto-registration.

use super::*;

#[cfg(all(feature = "discord", feature = "slack"))]
#[test]
fn require_mention_defaults_by_channel_kind_and_can_be_set_everywhere() {
    let config = Config::parse(&sample()).unwrap();
    let unset = &config.discord.channels[0];
    assert_eq!(unset.require_mention, None);
    // Unset: a text channel needs a mention, a forum does not.
    assert!(unset.needs_mention(ChannelKind::Text));
    assert!(!unset.needs_mention(ChannelKind::Forum));
    let text = sample()
        .replace(
            "channel_id = 1002",
            "channel_id = 1002\nrequire_mention = false",
        )
        .replace(
            "channel_id = 1001",
            "channel_id = 1001\nrequire_mention = true",
        );
    let config = Config::parse(&text).unwrap();
    // Explicit values win in both directions.
    assert!(config.discord.channels[0].needs_mention(ChannelKind::Forum));
    assert!(!config.discord.channels[1].needs_mention(ChannelKind::Text));

    let auto = |extra: &str| {
        sample().replace(
                "[executors.claude]",
                &format!(
                    "[discord.auto_register]\nguild_id = 1\nprojects_root = \"{}\"\nexecutor = \"claude\"\n{extra}\n\n[executors.claude]",
                    repo_dir()
                ),
            )
    };
    let on = Config::parse(&auto(""))
        .unwrap()
        .discord
        .auto_register
        .unwrap();
    assert!(on.require_mention);
    let off = Config::parse(&auto("require_mention = false"))
        .unwrap()
        .discord
        .auto_register
        .unwrap();
    assert!(!off.require_mention);

    let slack = with_slack(&format!(
        "[slack]\nallowed_user_ids = [\"U0EXAMPLE01\"]\nteam_id = \"T0EXAMPLE01\"\n{}{}",
        slack_channel("C0EXAMPLE01", ""),
        slack_channel("C0EXAMPLE02", "require_mention = false")
    ));
    let slack = Config::parse(&slack).unwrap().slack.unwrap();
    assert!(slack.route("C0EXAMPLE01").unwrap().require_mention);
    assert!(!slack.route("C0EXAMPLE02").unwrap().require_mention);

    // A wrong value names the key and what it accepts, never the value.
    let err = Config::parse(&sample().replace(
        "channel_id = 1002",
        "channel_id = 1002\nrequire_mention = \"s3cret-value\"",
    ))
    .unwrap_err()
    .to_string();
    assert!(err.contains("require_mention"), "{err}");
    assert!(err.contains("`true` or `false`"), "{err}");
    assert!(!err.contains("s3cret"), "{err}");
}

#[cfg(feature = "discord")]
#[test]
fn conversation_defaults_and_invalid_modes() {
    let config = Config::parse(&sample()).unwrap();
    assert_eq!(
        config.discord.channels[0].conversation,
        ConversationMode::Continue
    );
    assert!(
        config
            .state_path
            .ends_with("Library/Application Support/agent-bots/state.db")
    );
    let text = sample().replace(
        "channel_id = 1001",
        "channel_id = 1001\nconversation = \"fresh\"",
    );
    assert_eq!(
        Config::parse(&text).unwrap().discord.channels[0].conversation,
        ConversationMode::Fresh
    );
    assert!(Config::parse(&text.replace("\"fresh\"", "\"unknown\"")).is_err());
}

#[cfg(feature = "discord")]
#[test]
fn missing_allowlist_means_nobody() {
    let text = format!(
        "prompt_template = \"{{task}}\"\n[discord]\n[[discord.channels]]\nchannel_id = 1\nproject = \"{}\"\nexecutor = \"t3\"\n",
        repo_dir()
    );
    let config = Config::parse(&text).unwrap();
    assert!(config.discord.allowed_user_ids.is_empty());
}

#[cfg(feature = "discord")]
#[test]
fn rejects_duplicate_channel() {
    let text = sample().replace("channel_id = 1002", "channel_id = 1001");
    assert!(
        Config::parse(&text)
            .unwrap_err()
            .to_string()
            .contains("twice")
    );
}

#[cfg(feature = "discord")]
#[test]
fn rejects_missing_project_folder() {
    let text = sample().replace(
        &format!("project = \"{}\"\nexecutor = \"claude\"", repo_dir()),
        "project = \"/definitely/not/here\"\nexecutor = \"claude\"",
    );
    assert!(
        Config::parse(&text)
            .unwrap_err()
            .to_string()
            .contains("not a folder")
    );
}

#[cfg(feature = "discord")]
#[test]
fn rejects_worktree_on_claude_route() {
    let text = sample().replace(
        "executor = \"claude\"",
        "executor = \"claude\"\nworktree = \"main\"",
    );
    assert!(
        Config::parse(&text)
            .unwrap_err()
            .to_string()
            .contains("worktree")
    );
}

#[cfg(feature = "discord")]
#[test]
fn parses_and_checks_auto_register() {
    let with = |root: &str, executor: &str, extra: &str| {
        sample().replace(
                "[executors.claude]",
                &format!(
                    "[discord.auto_register]\nguild_id = 123456789012345678\nprojects_root = \"{root}\"\nexecutor = \"{executor}\"\n{extra}\n\n[executors.claude]"
                ),
            )
    };
    let dir = repo_dir();
    assert!(
        Config::parse(&sample())
            .unwrap()
            .discord
            .auto_register
            .is_none()
    );
    let auto = Config::parse(&with(dir, "t3", "category_id = 5\nworktree = \"main\""))
        .unwrap()
        .discord
        .auto_register
        .unwrap();
    assert_eq!(auto.guild_id, 123456789012345678);
    assert_eq!(auto.category_id, Some(5));
    assert_eq!(auto.worktree.as_deref(), Some("main"));
    assert!(Config::parse(&with(dir, "claude", "")).is_ok());
    assert!(
        Config::parse(&with(dir, "t3", "unknown = 1")).is_err(),
        "unknown key"
    );
    let err = Config::parse(&with(dir, "claude", "worktree = \"main\""))
        .unwrap_err()
        .to_string();
    assert!(err.contains("worktree"), "{err}");
    let err = Config::parse(&with("/definitely/not/here", "t3", ""))
        .unwrap_err()
        .to_string();
    assert!(err.contains("not a folder"), "{err}");
    assert!(Config::parse(&with(dir, "codex", "")).is_err());
}
