//! The `[github]` section, its watches, and the checks of repository and
//! branch names.

use anyhow::bail;
use serde::Deserialize;

use crate::core::config::{Destination, ReadOnlyReason};

/// Why GitHub's event runs must be read-only, in its config errors.
pub(crate) const READ_ONLY: ReadOnlyReason = ReadOnlyReason {
    channel: "that channel must use the `claude` executor with \
              `executors.claude.permission_mode = \"plan\"`, because issue text and CI logs \
              come from strangers and run unattended",
    mode: Some(
        "GitHub event runs require `plan`, because issue text and CI logs come from strangers \
         and run unattended, and plan mode is the only read-only setting",
    ),
};

/// Default polling interval in seconds.
pub const DEFAULT_POLL_SECS: u64 = 120;

/// Minimum allowed polling interval in seconds.
pub const MIN_POLL_SECS: u64 = 60;

/// Default maximum triage runs a watch may start in any rolling hour.
pub const DEFAULT_MAX_RUNS_PER_HOUR: usize = 6;

/// Minimum allowed `max_runs_per_hour`.
pub const MIN_MAX_RUNS_PER_HOUR: usize = 1;

/// `[github]` section of the config file.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GithubConfig {
    #[serde(default = "default_gh_command")]
    pub command: String,
    #[serde(default)]
    pub watch: Vec<GithubWatch>,
}

impl Default for GithubConfig {
    fn default() -> Self {
        Self {
            command: default_gh_command(),
            watch: Vec::new(),
        }
    }
}

fn default_gh_command() -> String {
    "gh".into()
}

fn default_poll_secs() -> u64 {
    DEFAULT_POLL_SECS
}

fn default_max_runs_per_hour() -> usize {
    DEFAULT_MAX_RUNS_PER_HOUR
}

/// One `[[github.watch]]` entry.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GithubWatch {
    /// Repository in `owner/name` form.
    pub repo: String,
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
    /// Which event kinds to watch.
    pub events: Vec<GithubEventKind>,
    /// Branches to watch for CI failures. Omitted means the repo's default branch.
    #[serde(default)]
    pub branches: Option<Vec<String>>,
    /// Polling interval in seconds (default 120, minimum 60).
    #[serde(default = "default_poll_secs")]
    pub poll_secs: u64,
    /// Maximum triage runs this watch may start in any rolling hour (default 6, minimum 1).
    #[serde(default = "default_max_runs_per_hour")]
    pub max_runs_per_hour: usize,
}

impl GithubWatch {
    /// Where the watch posts; the config load checked the fields.
    pub fn destination(&self) -> Destination {
        crate::core::config::destination("", self.destination_fields())
            .expect("checked at config load")
    }

    pub fn destination_fields(&self) -> crate::core::config::DestinationFields<'_> {
        crate::core::config::DestinationFields {
            channel_id: self.channel_id,
            slack_channel_id: self.slack_channel_id.as_deref(),
            cookout_agent: self.cookout_agent.as_deref(),
            cookout_channel: self.cookout_channel.as_deref(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GithubEventKind {
    CiFailure,
    IssueOpened,
}

/// Checks that `repo` matches `^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$` and cannot
/// act as a CLI flag or relative path segment.
pub fn validate_repo(repo: &str) -> anyhow::Result<()> {
    let Some((owner, name)) = repo.split_once('/') else {
        bail!("invalid GitHub repo `{repo}`: expected `owner/name`");
    };
    let valid_part = |part: &str| {
        !part.is_empty()
            && part != "."
            && part != ".."
            && part
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
    };
    if !valid_part(owner) || !valid_part(name) || owner.starts_with('-') {
        bail!(
            "invalid GitHub repo `{repo}`: must match ^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$ and not start with `-`"
        );
    }
    Ok(())
}

/// Checks that a branch name matches a conservative git ref pattern
/// (`^[A-Za-z0-9_][A-Za-z0-9._/-]*$` without `..`, trailing `.` or `/`, or
/// `.lock`) and never starts with `-` before it is passed to `--branch`.
pub fn validate_branch(branch: &str) -> anyhow::Result<()> {
    let valid = !branch.is_empty()
        && branch.len() <= 255
        && !branch.starts_with('-')
        && !branch.starts_with('.')
        && !branch.starts_with('/')
        && !branch.ends_with('.')
        && !branch.ends_with('/')
        && !branch.ends_with(".lock")
        && !branch.contains("..")
        && !branch.contains("//")
        && branch
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-' | b'/'));
    if !valid {
        bail!(
            "invalid GitHub branch `{branch}`: must use only letters, digits, `_`, `.`, `-`, `/` and not start with `-`"
        );
    }
    Ok(())
}
