//! The top-level keys, the example config and `~` expansion.

use super::*;

#[cfg(feature = "discord")]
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

#[cfg(feature = "discord")]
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

#[cfg(feature = "discord")]
#[test]
fn the_shipped_example_config_parses() {
    let text = std::fs::read_to_string(format!("{}/agent-bots.example.toml", repo_dir()))
        .unwrap()
        .replace("~/software-projects/agent-bots", repo_dir());
    let config = Config::parse(&text).unwrap();
    assert!(!config.discord.channels.is_empty());
    assert!(!config.schedules.is_empty());
}

#[cfg(feature = "discord")]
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

#[test]
fn a_section_whose_feature_is_not_built_is_refused_by_name() {
    let text = "prompt_template = \"{task}\"\n\n[slack]\napp_id = \"x\"\n\n\
                [[github.watch]]\nrepo = \"owner/name\"\n";
    let table: toml::Table = toml::from_str(text).unwrap();
    let at = Locator::new(text);
    let built = |off: &str| -> Vec<(&str, bool)> {
        FEATURE_SECTIONS
            .iter()
            .map(|&(section, _)| (section, section != off))
            .collect()
    };

    let err = check_features(&table, &at, &built("slack"))
        .unwrap_err()
        .to_string();
    assert_eq!(
        err,
        "slack (line 3): this agent-bots was built without the `slack` feature, so it cannot \
         use [slack]; build it with `--features slack` (on by default) or remove the section"
    );
    let err = check_features(&table, &at, &built("github"))
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("without the `github` feature") && err.contains("[github]"),
        "{err}"
    );
    // A section the config does not use may be left out of the build.
    check_features(&table, &at, &built("discord")).unwrap();
    check_features(&table, &at, &built("")).unwrap();
}

#[test]
fn this_build_refuses_exactly_the_sections_it_leaves_out() {
    for &(section, built) in FEATURE_SECTIONS {
        let text = format!("prompt_template = \"{{task}}\"\n[{section}]\n");
        match Config::parse(&text) {
            Err(err) if !built => {
                let err = format!("{err:#}");
                assert!(
                    err.contains(&format!("without the `{section}` feature")),
                    "{err}"
                );
            }
            // Built: whatever the empty section's own checks say, never
            // the feature error.
            Err(err) => assert!(!format!("{err:#}").contains("feature"), "{err:#}"),
            Ok(_) => assert!(built, "[{section}] was accepted without its feature"),
        }
    }
}
