//! `[slack]` and its channels.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use anyhow::bail;
use serde::Deserialize;

use crate::core::config::locate::Locator;
use crate::core::config::{
    ConversationMode, ExecutorKind, check_branch, default_true, expand_home,
};

/// `[slack]`. The tokens come from `SLACK_APP_TOKEN` and `SLACK_BOT_TOKEN`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlackConfig {
    /// Slack user ids allowed to start runs. Empty means nobody.
    #[serde(default)]
    pub allowed_user_ids: Vec<String>,
    /// When set, events from any other workspace are ignored.
    #[serde(default)]
    pub team_id: Option<String>,
    #[serde(default)]
    pub channels: Vec<SlackChannel>,
}

impl SlackConfig {
    pub fn route(&self, channel_id: &str) -> Option<&SlackChannel> {
        self.channels.iter().find(|c| c.channel_id == channel_id)
    }
}

/// `[[slack.channels]]`: like a Discord channel, with Slack's string id.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlackChannel {
    pub channel_id: String,
    #[serde(default)]
    pub conversation: ConversationMode,
    pub project: PathBuf,
    pub executor: ExecutorKind,
    #[serde(default)]
    pub worktree: Option<String>,
    /// `false`: every ordinary message from an allowlisted user here (and in
    /// its threads) is a task, without mentioning the bot.
    #[serde(default = "default_true")]
    pub require_mention: bool,
}

impl crate::core::conversation::Route for SlackChannel {
    fn project(&self) -> &Path {
        &self.project
    }
    fn executor(&self) -> ExecutorKind {
        self.executor
    }
    fn worktree(&self) -> Option<&str> {
        self.worktree.as_deref()
    }
    fn conversation(&self) -> ConversationMode {
        self.conversation
    }
}

/// A Slack id: an uppercase letter from `first`, then 2 to 30 uppercase
/// letters or digits.
pub(crate) fn valid_slack_id(id: &str, first: &str) -> bool {
    let mut chars = id.chars();
    chars.next().is_some_and(|c| first.contains(c))
        && (3..=31).contains(&id.len())
        && chars.all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
}

pub(crate) fn validate_slack(slack: &mut SlackConfig, at: &Locator) -> anyhow::Result<()> {
    if !slack
        .allowed_user_ids
        .iter()
        .all(|user| valid_slack_id(user, "UW"))
    {
        bail!(
            "{}: an entry is not a Slack user id (U… or W…)",
            at.at("slack", None, "allowed_user_ids")
        );
    }
    if let Some(team) = &slack.team_id
        && !valid_slack_id(team, "TE")
    {
        bail!(
            "{} is not a Slack workspace id (T…)",
            at.at("slack", None, "team_id")
        );
    }
    // With plain messages as tasks, channel and user ids alone are too
    // loose across workspaces.
    if slack.team_id.is_none() && slack.channels.iter().any(|c| !c.require_mention) {
        bail!(
            "{} must be set when a Slack channel has `require_mention = false`",
            at.at("slack", None, "team_id")
        );
    }
    let mut seen = HashSet::new();
    for (i, route) in slack.channels.iter_mut().enumerate() {
        let here = |key: &str| at.at("slack.channels", Some(i), key);
        if !valid_slack_id(&route.channel_id, "CG") {
            bail!(
                "{} is not a Slack channel id (C… or G…)",
                here("channel_id")
            );
        }
        if !seen.insert(route.channel_id.clone()) {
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
    Ok(())
}
