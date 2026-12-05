//! Checks that read more than one section of the config.

use std::path::{Path, PathBuf};

use anyhow::bail;

use super::{Config, Destination, valid_cookout_channel, valid_slack_id};
use crate::github::validate_branch;

/// [`validate_branch`] without its message, which quotes the value.
pub(super) fn check_branch(branch: &str, place: &str) -> anyhow::Result<()> {
    if validate_branch(branch).is_err() {
        bail!(
            "{place}: not a branch name (letters, digits, `_`, `.`, `-`, `/`; not starting with `-`)"
        );
    }
    Ok(())
}

/// The folder that holds the state file: refuses the home folder itself and
/// a filesystem root, whose permissions the daemon must never touch.
pub(super) fn check_state_path(path: &Path, place: &str) -> anyhow::Result<()> {
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty());
    let home = std::env::var_os("HOME").map(PathBuf::from);
    match parent {
        None => bail!("{place}: must be a file path inside a folder"),
        Some(parent) if parent.parent().is_none() => {
            bail!("{place}: must not be directly in a filesystem root")
        }
        Some(parent) if home.as_deref() == Some(parent) => {
            bail!("{place}: must not be directly in the home folder; use a folder of its own")
        }
        Some(_) => Ok(()),
    }
}

impl Config {
    /// Checks a schedule's or watch's destination at load. A Discord channel
    /// must be under `discord.channels`, unless `[discord.auto_register]` is
    /// set: then it may be a channel that registers itself, resolved when the
    /// daemon runs (issue #17). A Slack channel must be under `slack.channels`.
    pub(super) fn check_target(&self, what: &str, target: &Destination) -> anyhow::Result<()> {
        match target {
            Destination::Discord(id) => {
                if self.discord.route(*id).is_none() && self.discord.auto_register.is_none() {
                    bail!("{what}: its channel_id is not listed under discord.channels");
                }
            }
            Destination::Slack(id) => {
                let Some(slack) = &self.slack else {
                    bail!("{what}: slack_channel_id needs a [slack] table");
                };
                if !valid_slack_id(id, "CG") {
                    bail!("{what}: slack_channel_id is not a Slack channel id (C… or G…)");
                }
                if slack.route(id).is_none() {
                    bail!("{what}: its slack_channel_id is not listed under slack.channels");
                }
            }
            Destination::Cookout { agent, channel } => {
                let Some(cookout) = &self.cookout else {
                    bail!("{what}: cookout_agent needs a [cookout] table");
                };
                if cookout.agent(agent).is_none() {
                    bail!("{what}: its cookout_agent is not listed under cookout.agent");
                }
                if !valid_cookout_channel(channel) {
                    bail!(
                        "{what}: cookout_channel is not a channel name on the board (1-80 \
                         lowercase letters, digits or `-`)"
                    );
                }
            }
        }
        Ok(())
    }

    /// Event runs posting to a Slack channel or as a cookout agent: its
    /// executor must be read-only.
    pub(super) fn check_events_route(
        &self,
        what: &str,
        target: &Destination,
    ) -> anyhow::Result<()> {
        let (place, executor) = match target {
            Destination::Discord(_) => return Ok(()),
            Destination::Slack(id) => (
                "Slack channel",
                self.slack
                    .as_ref()
                    .and_then(|slack| slack.route(id))
                    .map(|route| route.executor),
            ),
            Destination::Cookout { agent, .. } => (
                "cookout agent",
                self.cookout
                    .as_ref()
                    .and_then(|cookout| cookout.agent(agent))
                    .map(|agent| agent.executor),
            ),
        };
        if let Some(executor) = executor
            && crate::source::read_only_problem(self, executor).is_some()
        {
            bail!(
                "{what}: its {place} must use the `claude` executor with \
                 `executors.claude.permission_mode = \"plan\"`, because the event text comes \
                 from strangers and the run is unattended; plan mode is the only read-only setting"
            );
        }
        Ok(())
    }
}
