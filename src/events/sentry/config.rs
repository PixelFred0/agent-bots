//! The `[sentry]` section, its watches, and their checks.

use std::collections::HashSet;

use anyhow::bail;
use reqwest::Url;
use serde::Deserialize;

use crate::config::{Config, Destination, ExecutorKind, destination};
use crate::core::config::locate::Locator;
use crate::executors::claude::config::PermissionMode;
use crate::poll;

/// Default polling interval in seconds.
pub const DEFAULT_POLL_SECS: u64 = 120;
/// Minimum allowed polling interval in seconds.
pub const MIN_POLL_SECS: u64 = 60;
/// Default maximum triage runs a watch may start in any rolling hour.
pub const DEFAULT_MAX_RUNS_PER_HOUR: usize = 6;
/// Minimum allowed `max_runs_per_hour`.
pub const MIN_MAX_RUNS_PER_HOUR: usize = 1;

/// Default API host (sentry.io, US region).
pub const DEFAULT_BASE_URL: &str = "https://sentry.io";

/// `[sentry]` section of the config file. The token is never here: it comes
/// from `SENTRY_AUTH_TOKEN`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SentryConfig {
    #[serde(default = "default_base_url")]
    pub base_url: String,
    #[serde(default)]
    pub watch: Vec<SentryWatch>,
}

impl Default for SentryConfig {
    fn default() -> Self {
        Self {
            base_url: default_base_url(),
            watch: Vec::new(),
        }
    }
}

fn default_base_url() -> String {
    DEFAULT_BASE_URL.into()
}

fn default_poll_secs() -> u64 {
    DEFAULT_POLL_SECS
}

fn default_max_runs_per_hour() -> usize {
    DEFAULT_MAX_RUNS_PER_HOUR
}

/// One `[[sentry.watch]]` entry.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SentryWatch {
    /// Organization slug.
    pub org: String,
    /// Project slug.
    pub project: String,
    /// A Discord channel (from `discord.channels`, or one that registers
    /// itself): gives project and executor. Exactly one of this,
    /// `slack_channel_id` and the cookout pair.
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
    /// Only issues seen in this environment.
    #[serde(default)]
    pub environment: Option<String>,
    /// Lowest issue level acted on (default `error`).
    #[serde(default)]
    pub min_level: SentryLevel,
    /// Polling interval in seconds (default 120, minimum 60).
    #[serde(default = "default_poll_secs")]
    pub poll_secs: u64,
    /// Maximum triage runs in any rolling hour (default 6, minimum 1).
    #[serde(default = "default_max_runs_per_hour")]
    pub max_runs_per_hour: usize,
}

impl SentryWatch {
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
        format!("{}/{}", self.org, self.project)
    }
}

/// Issue levels a watch can filter on, lowest first.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SentryLevel {
    Warning,
    #[default]
    Error,
    Fatal,
}

impl SentryLevel {
    /// Reads an issue's `level`; `info`, `debug` and anything unknown give `None`.
    pub fn from_issue(level: &str) -> Option<Self> {
        match level {
            "warning" => Some(Self::Warning),
            "error" => Some(Self::Error),
            "fatal" => Some(Self::Fatal),
            _ => None,
        }
    }

    /// The search filter for this level and the ones above it, in Sentry's
    /// `key:[a, b]` list syntax.
    pub fn query_filter(self) -> &'static str {
        match self {
            Self::Warning => "level:[warning, error, fatal]",
            Self::Error => "level:[error, fatal]",
            Self::Fatal => "level:fatal",
        }
    }

    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Warning => "warning",
            Self::Error => "error",
            Self::Fatal => "fatal",
        }
    }
}

/// Checks a Sentry organization or project slug against
/// `^[a-z0-9][a-z0-9_-]{0,99}$` before it goes into a URL path.
pub fn validate_slug(slug: &str) -> anyhow::Result<()> {
    let bytes = slug.as_bytes();
    let valid = (1..=100).contains(&bytes.len())
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'));
    if !valid {
        bail!("invalid Sentry slug `{slug}`: must match ^[a-z0-9][a-z0-9_-]{{0,99}}$");
    }
    Ok(())
}

/// Checks an environment name the way Sentry restricts them: 1 to 64
/// characters, no whitespace, control characters or `/`.
pub fn validate_environment(env: &str) -> anyhow::Result<()> {
    let valid = (1..=64).contains(&env.chars().count())
        && !env
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '/');
    if !valid {
        bail!(
            "invalid Sentry environment `{}`: 1-64 characters, no whitespace or `/`",
            env.escape_debug()
        );
    }
    Ok(())
}

/// Parses and checks `sentry.base_url` ([`poll::validate_base_url`]).
pub fn validate_base_url(text: &str) -> anyhow::Result<Url> {
    poll::validate_base_url(text, "sentry.base_url")
}

impl Config {
    pub(crate) fn validate_sentry(&self, at: &Locator) -> anyhow::Result<()> {
        use crate::sentry;
        if sentry::validate_base_url(&self.sentry.base_url).is_err() {
            bail!(
                "{} must be just https://host (no credentials, path or query)",
                at.at("sentry", None, "base_url")
            );
        }
        let mut keys = HashSet::new();
        for (i, watch) in self.sentry.watch.iter().enumerate() {
            let here = |key: &str| at.at("sentry.watch", Some(i), key);
            for (key, slug) in [("org", &watch.org), ("project", &watch.project)] {
                if sentry::validate_slug(slug).is_err() {
                    bail!(
                        "{}: not a Sentry slug (lowercase letters, digits, `_`, `-`; up to 100)",
                        here(key)
                    );
                }
            }
            if let Some(env) = &watch.environment
                && sentry::validate_environment(env).is_err()
            {
                bail!(
                    "{}: 1-64 characters, no whitespace or `/`",
                    here("environment")
                );
            }
            // Org, project and environment are the watch's key in the state store.
            if !keys.insert((&watch.org, &watch.project, &watch.environment)) {
                bail!(
                    "{}: this org, project and environment are watched twice; merge them \
                     into one entry",
                    here("")
                );
            }
            if watch.poll_secs < sentry::MIN_POLL_SECS {
                bail!(
                    "{} must be at least {}",
                    here("poll_secs"),
                    sentry::MIN_POLL_SECS
                );
            }
            if watch.max_runs_per_hour < sentry::MIN_MAX_RUNS_PER_HOUR {
                bail!(
                    "{} must be at least {}",
                    here("max_runs_per_hour"),
                    sentry::MIN_MAX_RUNS_PER_HOUR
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
            if route.executor != ExecutorKind::Claude
                || self.executors.claude.permission_mode != PermissionMode::Plan
            {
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
