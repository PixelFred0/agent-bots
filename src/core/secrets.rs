//! The bot's own credentials, and keeping them out of child processes.

use tokio::process::Command;

/// The bot's token; read by `main`, removed from every child's environment.
pub const DISCORD_TOKEN_VAR: &str = "DISCORD_TOKEN";

/// The Sentry API token; read by `main` when Sentry is watched, removed from
/// every child's environment.
pub const SENTRY_AUTH_TOKEN_VAR: &str = "SENTRY_AUTH_TOKEN";

/// The PostHog personal API key; read by `main` when PostHog is watched,
/// removed from every child's environment.
pub const POSTHOG_API_KEY_VAR: &str = "POSTHOG_API_KEY";

/// Slack's app-level token (Socket Mode) and bot token; read by `main` when
/// `[slack]` is configured, removed from every child's environment.
pub const SLACK_APP_TOKEN_VAR: &str = "SLACK_APP_TOKEN";
pub const SLACK_BOT_TOKEN_VAR: &str = "SLACK_BOT_TOKEN";

/// Credentials of the bot itself. No child process (agent, its tools, hooks,
/// the project's scripts, `gh`) may see them.
pub const SECRET_ENV_VARS: &[&str] = &[
    DISCORD_TOKEN_VAR,
    SENTRY_AUTH_TOKEN_VAR,
    POSTHOG_API_KEY_VAR,
    SLACK_APP_TOKEN_VAR,
    SLACK_BOT_TOKEN_VAR,
];

/// Every variable whose name starts with this is the bot's too: cookout's
/// agent keys (`COOKOUT_KEY_…`) and anything else of cookout's.
pub const SECRET_ENV_PREFIX: &str = "COOKOUT_";

/// Removes [`SECRET_ENV_VARS`] and every `COOKOUT_` variable from
/// `command`'s environment.
pub fn without_secrets(command: &mut Command) -> &mut Command {
    for var in SECRET_ENV_VARS {
        command.env_remove(var);
    }
    for (var, _) in std::env::vars_os() {
        if var
            .to_str()
            .is_some_and(|var| var.starts_with(SECRET_ENV_PREFIX))
        {
            command.env_remove(var);
        }
    }
    command
}

#[cfg(test)]
mod env_tests {
    use std::time::Duration;

    use super::*;
    use crate::executors::run_process;

    /// Two `COOKOUT_` variables no list names: an agent key and another.
    const COOKOUT_TEST_VARS: &[&str] = &["COOKOUT_KEY_SHOP", "COOKOUT_URL"];

    /// Runs in a re-executed test binary that has every secret variable set (see below),
    /// so this process never has to call the unsafe `set_var`.
    #[tokio::test]
    #[ignore = "run by child_processes_do_not_see_any_bot_token"]
    async fn probe_child_env() {
        for var in SECRET_ENV_VARS.iter().chain(COOKOUT_TEST_VARS) {
            assert_eq!(std::env::var(var).as_deref(), Ok("secret-token"), "{var}");
        }
        let dir = tempfile::tempdir().unwrap();
        let script = crate::test_support::executor::fake_command(
            dir.path(),
            "probe",
            "printf '%s %s %s %s %s %s %s' \"${DISCORD_TOKEN-unset}\" \"${SENTRY_AUTH_TOKEN-unset}\" \"${POSTHOG_API_KEY-unset}\" \"${SLACK_APP_TOKEN-unset}\" \"${SLACK_BOT_TOKEN-unset}\" \"${COOKOUT_KEY_SHOP-unset}\" \"${COOKOUT_URL-unset}\"",
        );
        let output = run_process(
            &script.to_string_lossy(),
            &[],
            dir.path(),
            "",
            Duration::from_secs(10),
        )
        .await
        .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            "unset unset unset unset unset unset unset"
        );
    }

    #[test]
    fn the_stripped_variables_are_exactly_these() {
        let mut names: Vec<&str> = SECRET_ENV_VARS.to_vec();
        names.sort_unstable();
        assert_eq!(
            names,
            [
                "DISCORD_TOKEN",
                "POSTHOG_API_KEY",
                "SENTRY_AUTH_TOKEN",
                "SLACK_APP_TOKEN",
                "SLACK_BOT_TOKEN"
            ]
        );
        assert_eq!(SECRET_ENV_PREFIX, "COOKOUT_");
    }

    #[test]
    fn child_processes_do_not_see_any_bot_token() {
        let env: Vec<(&str, &str)> = SECRET_ENV_VARS
            .iter()
            .chain(COOKOUT_TEST_VARS)
            .map(|var| (*var, "secret-token"))
            .collect();
        let probe =
            crate::test_support::probe::run("core::secrets::env_tests::probe_child_env", &env);
        assert!(
            probe.passed,
            "a token leaked to a child process\n{}\n{}",
            probe.stdout, probe.stderr
        );
    }
}
