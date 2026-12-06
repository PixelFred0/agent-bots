//! The TOML config file, parsed and checked once at startup.
//!
//! Secrets never live here: the Discord token comes from `DISCORD_TOKEN`, the
//! Sentry token from `SENTRY_AUTH_TOKEN`.

mod checks;
mod destination;
pub(crate) mod locate;
#[cfg(test)]
mod tests;

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use serde::Deserialize;

pub use crate::bridges::mailbox::config::MailboxConfig;
use crate::bridges::mailbox::config::validate_mailbox;
use crate::events::github::{MIN_MAX_RUNS_PER_HOUR, MIN_POLL_SECS, validate_repo};
use crate::executors::claude::config::ClaudeConfig;
use crate::executors::t3::config::T3Config;

use self::checks::check_state_path;
pub(crate) use self::checks::{ReadOnlyReason, check_branch};
pub use self::destination::{Destination, DestinationFields, destination, valid_cookout_channel};
use self::locate::{Locator, toml_error};
pub use crate::events::github::config::GithubConfig;
pub use crate::events::posthog::config::PosthogConfig;
pub use crate::events::schedule::config::Schedule;
pub use crate::events::sentry::config::SentryConfig;
use crate::platforms::cookout::config::validate_cookout;
pub use crate::platforms::cookout::config::{CookoutAgent, CookoutConfig};
pub use crate::platforms::discord::config::{
    AutoRegister, ChannelKind, ChannelRoute, DiscordConfig,
};
pub(crate) use crate::platforms::slack::config::valid_slack_id;
use crate::platforms::slack::config::validate_slack;
pub use crate::platforms::slack::config::{SlackChannel, SlackConfig};

/// Placeholder in `prompt_template` that is replaced by the user's text.
pub const TASK_PLACEHOLDER: &str = "{task}";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default = "default_state_path")]
    pub state_path: PathBuf,
    /// Wrapped around the user's text; must contain `{task}`.
    pub prompt_template: String,
    /// Absent means no Discord connection: no gateway, no `DISCORD_TOKEN`.
    #[serde(default)]
    pub discord: DiscordConfig,
    /// Whether the file has a `[discord]` table; set by [`Config::parse`].
    #[serde(skip)]
    pub discord_configured: bool,
    #[serde(default)]
    pub executors: ExecutorsConfig,
    /// Check-ins the bot starts by itself.
    #[serde(default)]
    pub schedules: Vec<Schedule>,
    /// GitHub repositories to poll for CI failures and new issues.
    #[serde(default)]
    pub github: GithubConfig,
    /// Sentry projects to poll for new issues.
    #[serde(default)]
    pub sentry: SentryConfig,
    /// PostHog projects to poll for error-tracking issues that became big.
    #[serde(default)]
    pub posthog: Option<PosthogConfig>,
    /// Follow-ups the agent schedules for itself; see `followup.rs`.
    #[serde(default)]
    pub follow_ups: crate::core::followup::FollowUpsConfig,
    /// Slack over Socket Mode; absent means no Slack connection.
    #[serde(default)]
    pub slack: Option<SlackConfig>,
    /// A cookout board; absent means no cookout connection.
    #[serde(default)]
    pub cookout: Option<CookoutConfig>,
    /// An assistant's mailbox on loopback; absent means no bridge.
    #[serde(default)]
    pub mailbox: Option<MailboxConfig>,
}

/// The config sections that need a cargo feature, named as the section is,
/// and whether this build has it.
const FEATURE_SECTIONS: &[(&str, bool)] = &[
    ("discord", cfg!(feature = "discord")),
    ("slack", cfg!(feature = "slack")),
    ("cookout", cfg!(feature = "cookout")),
    ("github", cfg!(feature = "github")),
    ("sentry", cfg!(feature = "sentry")),
    ("posthog", cfg!(feature = "posthog")),
    ("mailbox", cfg!(feature = "mailbox")),
];

/// Refuses a section whose platform or event source this build leaves out
/// (`sections`: [`FEATURE_SECTIONS`]), so the config is never quietly
/// ignored.
fn check_features(
    table: &toml::Table,
    at: &Locator,
    sections: &[(&str, bool)],
) -> anyhow::Result<()> {
    for (section, built) in sections {
        if !built && table.contains_key(*section) {
            bail!(
                "{}: this agent-bots was built without the `{section}` feature, so it cannot \
                 use [{section}]; build it with `--features {section}` (on by default) or \
                 remove the section",
                at.at(section, None, "")
            );
        }
    }
    Ok(())
}

pub(crate) fn default_true() -> bool {
    true
}

fn default_state_path() -> PathBuf {
    "~/Library/Application Support/agent-bots/state.db".into()
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConversationMode {
    #[default]
    Continue,
    Fresh,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ExecutorKind {
    T3,
    Claude,
}

impl std::fmt::Display for ExecutorKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            ExecutorKind::T3 => "t3",
            ExecutorKind::Claude => "claude",
        })
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutorsConfig {
    #[serde(default)]
    pub t3: T3Config,
    #[serde(default)]
    pub claude: ClaudeConfig,
}

impl Config {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config {}", path.display()))?;
        Self::parse(&text).with_context(|| format!("in config {}", path.display()))
    }

    /// Parses and validates. Project paths are expanded and must be existing
    /// folders. Errors name the table, key and line, never a value.
    pub fn parse(text: &str) -> anyhow::Result<Self> {
        Self::parse_with_env(text, &|var| std::env::var(var).ok())
    }

    /// [`Config::parse`] with the environment as `env`, which the check of
    /// each cookout agent's `key_env` reads.
    pub fn parse_with_env(
        text: &str,
        env: &dyn Fn(&str) -> Option<String>,
    ) -> anyhow::Result<Self> {
        let at = Locator::new(text);
        // Before the sections are read, so a section this build leaves out
        // is refused by name, however it is written.
        let table = toml::from_str::<toml::Table>(text).ok();
        if let Some(table) = &table {
            check_features(table, &at, FEATURE_SECTIONS)?;
        }
        let mut config: Config = toml::from_str(text).map_err(|err| toml_error(text, &err))?;
        config.discord_configured = table.is_some_and(|table| table.contains_key("discord"));
        config.state_path = expand_home(&config.state_path)?;
        check_state_path(&config.state_path, &at.at("", None, "state_path"))?;

        if !config.prompt_template.contains(TASK_PLACEHOLDER) {
            bail!(
                "{} must contain {TASK_PLACEHOLDER}",
                at.at("", None, "prompt_template")
            );
        }

        let mut seen = HashSet::new();
        for (i, route) in config.discord.channels.iter_mut().enumerate() {
            let here = |key: &str| at.at("discord.channels", Some(i), key);
            if !seen.insert(route.channel_id) {
                bail!("{}: this channel is configured twice", here("channel_id"));
            }
            if route.worktree.is_some() && route.executor != ExecutorKind::T3 {
                bail!(
                    "{}: `worktree` is only supported by the t3 executor",
                    here("worktree")
                );
            }
            if let Some(worktree) = &route.worktree {
                check_branch(worktree, &here("worktree"))?;
            }
            route.project = expand_home(&route.project)?;
            if !route.project.is_dir() {
                bail!("{}: not a folder", here("project"));
            }
        }

        if let Some(auto) = &mut config.discord.auto_register {
            let here = |key: &str| at.at("discord.auto_register", None, key);
            if auto.worktree.is_some() && auto.executor != ExecutorKind::T3 {
                bail!(
                    "{}: `worktree` is only supported by the t3 executor",
                    here("worktree")
                );
            }
            if let Some(worktree) = &auto.worktree {
                check_branch(worktree, &here("worktree"))?;
            }
            auto.projects_root = expand_home(&auto.projects_root)?;
            if !auto.projects_root.is_dir() {
                bail!("{}: not a folder", here("projects_root"));
            }
        }

        if let Some(slack) = &mut config.slack {
            validate_slack(slack, &at)?;
        }
        if let Some(cookout) = &mut config.cookout {
            validate_cookout(cookout, &at, env)?;
        }
        if let Some(mailbox) = &config.mailbox {
            validate_mailbox(mailbox, &at)?;
        }

        let mut names = HashSet::new();
        for (i, schedule) in config.schedules.iter().enumerate() {
            let here = |key: &str| at.at("schedules", Some(i), key);
            if !names.insert(schedule.name.as_str()) {
                bail!("{}: this name is used twice", here("name"));
            }
            config.check_target(&here(""), &schedule.target)?;
        }

        let t3 = &config.executors.t3;
        if t3.provider.is_some() && t3.model.is_none() {
            bail!(
                "{} needs executors.t3.model",
                at.at("executors.t3", None, "provider")
            );
        }
        if t3.timeout_secs == 0 {
            bail!(
                "{} must be greater than 0",
                at.at("executors.t3", None, "timeout_secs")
            );
        }
        if config.executors.claude.timeout_secs == 0 {
            bail!(
                "{} must be greater than 0",
                at.at("executors.claude", None, "timeout_secs")
            );
        }

        if config.github.command.trim().is_empty() {
            bail!("{} must not be empty", at.at("github", None, "command"));
        }
        let mut repos = HashSet::new();
        for (i, watch) in config.github.watch.iter().enumerate() {
            let here = |key: &str| at.at("github.watch", Some(i), key);
            if validate_repo(&watch.repo).is_err() {
                bail!(
                    "{}: not `owner/name` (letters, digits, `_`, `.`, `-`; not starting with `-`)",
                    here("repo")
                );
            }
            // The repo is the watch's key in the state store.
            if !repos.insert(watch.repo.as_str()) {
                bail!(
                    "{}: this repo is watched twice; merge them into one entry (list all \
                     branches and events in it)",
                    here("repo")
                );
            }
            if watch.poll_secs < MIN_POLL_SECS {
                bail!("{} must be at least {MIN_POLL_SECS}", here("poll_secs"));
            }
            if watch.max_runs_per_hour < MIN_MAX_RUNS_PER_HOUR {
                bail!(
                    "{} must be at least {MIN_MAX_RUNS_PER_HOUR}",
                    here("max_runs_per_hour")
                );
            }
            if watch.events.is_empty() {
                bail!("{} must not be empty", here("events"));
            }
            let mut seen_events = HashSet::new();
            if !watch.events.iter().all(|event| seen_events.insert(*event)) {
                bail!("{}: an event is listed twice", here("events"));
            }
            if let Some(branches) = &watch.branches {
                if branches.is_empty() {
                    bail!(
                        "{} must not be empty (omit it to watch the default branch)",
                        here("branches")
                    );
                }
                for branch in branches {
                    check_branch(branch, &here("branches"))?;
                }
            }
            config.check_watch_target(
                &at,
                &here,
                watch.destination_fields(),
                &crate::events::github::READ_ONLY,
            )?;
        }

        config.validate_sentry(&at)?;
        config.validate_posthog(&at)?;

        Ok(config)
    }

    pub fn render_prompt(&self, task: &str) -> String {
        self.prompt_template.replacen(TASK_PLACEHOLDER, task, 1)
    }
}

pub(crate) fn expand_home(path: &Path) -> anyhow::Result<PathBuf> {
    match path.strip_prefix("~") {
        Ok(rest) => {
            let home = std::env::var_os("HOME").context("HOME is not set, cannot expand ~")?;
            Ok(PathBuf::from(home).join(rest))
        }
        Err(_) => Ok(path.to_path_buf()),
    }
}
