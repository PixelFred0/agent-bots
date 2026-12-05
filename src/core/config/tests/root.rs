//! The top-level keys, the example config and `~` expansion.

use super::*;

#[test]
fn state_path_may_not_sit_in_home_or_a_root() {
    for path in ["~/state.db", "/state.db", "state.db"] {
        // A top-level key after a table belongs to it: put it first.
        let text = format!("state_path = \"{path}\"\n{}", sample());
        let err = Config::parse(&text).unwrap_err().to_string();
        assert!(err.starts_with("state_path (line 1): "), "{path}: {err}");
    }
    let text = format!("state_path = \"~/state/agent-bots.db\"\n{}", sample());
    Config::parse(&text).unwrap();
}

#[test]
fn parses_full_example() {
    let config = Config::parse(&sample()).unwrap();
    assert_eq!(config.discord.allowed_user_ids, vec![111, 222]);
    assert_eq!(config.discord.channels.len(), 2);
    let t3 = &config.discord.channels[0];
    assert_eq!(t3.executor, ExecutorKind::T3);
    assert_eq!(t3.worktree.as_deref(), Some("main"));
    assert_eq!(config.discord.channels[1].executor, ExecutorKind::Claude);
    assert_eq!(
        config.executors.claude.permission_mode,
        PermissionMode::Plan
    );
    assert_eq!(config.executors.claude.model.as_deref(), Some("sonnet"));
    assert_eq!(config.executors.t3.command, "t3");
    assert_eq!(config.executors.t3.timeout_secs, 3600);
    assert_eq!(config.render_prompt("fix it"), "From Discord:\nfix it");
}

#[test]
fn the_shipped_example_config_parses() {
    let text = std::fs::read_to_string(format!("{}/agent-bots.example.toml", repo_dir()))
        .unwrap()
        .replace("~/software-projects/agent-bots", repo_dir());
    let config = Config::parse(&text).unwrap();
    assert!(!config.discord.channels.is_empty());
    assert!(!config.schedules.is_empty());
}

#[test]
fn rejects_template_without_placeholder() {
    let text = sample().replace("{task}", "task");
    let err = Config::parse(&text).unwrap_err().to_string();
    assert!(err.contains("{task}"), "{err}");
}

#[test]
fn rejects_unknown_executor_and_unknown_keys() {
    assert!(
        Config::parse(&sample().replace("\"claude\"\n\n[executors", "\"codex\"\n\n[executors"))
            .is_err()
    );
    assert!(Config::parse(&sample().replace("model = \"sonnet\"", "modle = \"sonnet\"")).is_err());
}

#[test]
fn rejects_token_in_config() {
    let text = sample().replace("[discord]\n", "[discord]\ntoken = \"abc\"\n");
    assert!(Config::parse(&text).is_err());
}

#[test]
fn expands_home() {
    let home = std::env::var("HOME").unwrap();
    assert_eq!(
        expand_home(Path::new("~/x/y")).unwrap(),
        PathBuf::from(home).join("x/y")
    );
    assert_eq!(
        expand_home(Path::new("/abs")).unwrap(),
        PathBuf::from("/abs")
    );
}
