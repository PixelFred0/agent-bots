//! The `[posthog]` section, its watches, and their checks.

use std::collections::HashSet;

use anyhow::bail;
use reqwest::Url;
use serde::Deserialize;

use super::api::PosthogIssue;
use crate::config::{Config, Destination, destination};
use crate::core::config::locate::Locator;
use crate::poll;

/// Default polling interval in seconds.
pub const DEFAULT_POLL_SECS: u64 = 300;
/// Minimum allowed polling interval in seconds.
pub const MIN_POLL_SECS: u64 = 120;
/// Default maximum triage runs a watch may start in any rolling hour.
pub const DEFAULT_MAX_RUNS_PER_HOUR: usize = 3;
/// Minimum allowed `max_runs_per_hour`.
pub const MIN_MAX_RUNS_PER_HOUR: usize = 1;
/// Default occurrences inside the window that make an issue big.
pub const DEFAULT_MIN_OCCURRENCES: u64 = 25;
/// Default distinct affected users inside the window that make an issue big.
pub const DEFAULT_MIN_USERS: u64 = 3;
/// Default window, in hours.
pub const DEFAULT_WINDOW_HOURS: u64 = 24;
/// Allowed window, in hours.
pub const WINDOW_HOURS: std::ops::RangeInclusive<u64> = 1..=168;

/// `[posthog]` section of the config file. The key is never here: it comes
/// from `POSTHOG_API_KEY`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PosthogConfig {
    /// `https://us.posthog.com`, `https://eu.posthog.com` or a self-hosted
    /// instance; required.
    pub base_url: String,
    #[serde(default)]
    pub watch: Vec<PosthogWatch>,
}

fn default_poll_secs() -> u64 {
    DEFAULT_POLL_SECS
}

fn default_max_runs_per_hour() -> usize {
    DEFAULT_MAX_RUNS_PER_HOUR
}

fn default_min_occurrences() -> u64 {
    DEFAULT_MIN_OCCURRENCES
}

fn default_min_users() -> u64 {
    DEFAULT_MIN_USERS
}

fn default_window_hours() -> u64 {
    DEFAULT_WINDOW_HOURS
}

/// One `[[posthog.watch]]` entry.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PosthogWatch {
    /// The numeric project id (in the project's URL and settings).
    pub project_id: u64,
    /// A Discord channel (from `discord.channels`, or one that registers
    /// itself). Exactly one of this, `slack_channel_id` and the cookout
    /// pair.
    #[serde(default)]
    pub channel_id: Option<u64>,
    /// A channel from `slack.channels`.
    #[serde(default)]
    pub slack_channel_id: Option<String>,
    /// A `[[cookout.agent]]` that posts to `cookout_channel` on the board.
    #[serde(default)]
    pub cookout_agent: Option<String>,
    #[serde(default)]
    pub cookout_channel: Option<String>,
    /// Occurrences inside the window that make an issue big (default 25).
    #[serde(default = "default_min_occurrences")]
    pub min_occurrences: u64,
    /// Distinct affected users inside the window that make an issue big
    /// (default 3).
    #[serde(default = "default_min_users")]
    pub min_users: u64,
    /// The window, in hours (default 24, 1 to 168).
    #[serde(default = "default_window_hours")]
    pub window_hours: u64,
    /// Polling interval in seconds (default 300, minimum 120).
    #[serde(default = "default_poll_secs")]
    pub poll_secs: u64,
    /// Maximum triage runs in any rolling hour (default 3, minimum 1).
    #[serde(default = "default_max_runs_per_hour")]
    pub max_runs_per_hour: usize,
}

impl PosthogWatch {
    /// Where the watch posts; the config load checked the fields.
    pub fn destination(&self) -> Destination {
        crate::config::destination("", self.destination_fields()).expect("checked at config load")
    }

    pub fn destination_fields(&self) -> crate::config::DestinationFields<'_> {
        crate::config::DestinationFields {
            channel_id: self.channel_id,
            slack_channel_id: self.slack_channel_id.as_deref(),
            cookout_agent: self.cookout_agent.as_deref(),
            cookout_channel: self.cookout_channel.as_deref(),
        }
    }

    pub(super) fn name(&self) -> String {
        format!("project {}", self.project_id)
    }

    /// Whether `issue`'s counts in the window make it big.
    pub fn qualifies(&self, issue: &PosthogIssue) -> bool {
        issue.occurrences >= self.min_occurrences || issue.users >= self.min_users
    }
}

/// Checks a watch's numbers; errors name the key, never a value from the file.
pub fn validate_watch(watch: &PosthogWatch) -> Result<(), (&'static str, String)> {
    if watch.project_id == 0 {
        return Err(("project_id", "must be a positive number".into()));
    }
    if watch.min_occurrences == 0 {
        return Err(("min_occurrences", "must be at least 1".into()));
    }
    if watch.min_users == 0 {
        return Err(("min_users", "must be at least 1".into()));
    }
    if !WINDOW_HOURS.contains(&watch.window_hours) {
        return Err((
            "window_hours",
            format!(
                "must be from {} to {}",
                WINDOW_HOURS.start(),
                WINDOW_HOURS.end()
            ),
        ));
    }
    if watch.poll_secs < MIN_POLL_SECS {
        return Err(("poll_secs", format!("must be at least {MIN_POLL_SECS}")));
    }
    if watch.max_runs_per_hour < MIN_MAX_RUNS_PER_HOUR {
        return Err((
            "max_runs_per_hour",
            format!("must be at least {MIN_MAX_RUNS_PER_HOUR}"),
        ));
    }
    Ok(())
}

/// Parses and checks `posthog.base_url` ([`poll::validate_base_url`]).
pub fn validate_base_url(text: &str) -> anyhow::Result<Url> {
    poll::validate_base_url(text, "posthog.base_url")
}

impl Config {
    /// The `[[posthog.watch]]` entries; none without `[posthog]`.
    pub fn posthog_watches(&self) -> &[crate::posthog::PosthogWatch] {
        self.posthog.as_ref().map_or(&[], |p| p.watch.as_slice())
    }

    pub(crate) fn validate_posthog(&self, at: &Locator) -> anyhow::Result<()> {
        use crate::posthog;
        let Some(config) = &self.posthog else {
            return Ok(());
        };
        if posthog::validate_base_url(&config.base_url).is_err() {
            bail!(
                "{} must be just https://host (no credentials, path or query)",
                at.at("posthog", None, "base_url")
            );
        }
        let mut projects = HashSet::new();
        for (i, watch) in config.watch.iter().enumerate() {
            let here = |key: &str| at.at("posthog.watch", Some(i), key);
            if let Err((key, why)) = posthog::validate_watch(watch) {
                bail!("{} {why}", here(key));
            }
            // The project id is the watch's key in the state store.
            if !projects.insert(watch.project_id) {
                bail!(
                    "{}: this project is watched twice; merge them into one entry",
                    here("project_id")
                );
            }
            let what = here("");
            let target = destination(&what, watch.destination_fields())?;
            self.check_target(&what, &target)?;
            let Destination::Discord(channel_id) = target else {
                self.check_events_route(&what, &target)?;
                continue;
            };
            // A registered channel is checked when it is resolved.
            let Some(route) = self.discord.route(channel_id) else {
                continue;
            };
            if crate::source::read_only_problem(self, route.executor).is_some() {
                bail!(
                    "{}: that channel must use the `claude` executor with \
                     `executors.claude.permission_mode = \"plan\"`, because error messages and \
                     stack traces contain text chosen by whoever triggers the error and the run \
                     is unattended; plan mode is the only read-only setting",
                    here("channel_id")
                );
            }
        }
        Ok(())
    }
}
