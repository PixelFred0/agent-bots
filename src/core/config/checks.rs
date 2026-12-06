//! Checks that read more than one section of the config.

use std::path::{Path, PathBuf};

use anyhow::bail;

use super::locate::Locator;
use super::{
    Config, Destination, DestinationFields, ExecutorKind, destination, valid_cookout_channel,
    valid_slack_id,
};
use crate::core::proactive::read_only_problem;
use crate::events::github::validate_branch;

/// [`validate_branch`] without its message, which quotes the value.
pub(crate) fn check_branch(branch: &str, place: &str) -> anyhow::Result<()> {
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
    pub(crate) fn check_target(&self, what: &str, target: &Destination) -> anyhow::Result<()> {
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

    /// Checks an event watch's destination at load (`here("")` names the
    /// watch): it must be one destination ([`destination`]) that exists
    /// ([`Self::check_target`]), and a configured route there must be
    /// read-only ([`read_only_problem`]), with the source's own reason in the
    /// error for a Discord channel. A Discord channel that registers itself
    /// is not known yet; core's watch loop checks every target, configured
    /// or registered, before each run.
    pub(crate) fn check_watch_target(
        &self,
        at: &Locator,
        here: &dyn Fn(&str) -> String,
        fields: DestinationFields,
        why: &ReadOnlyReason,
    ) -> anyhow::Result<()> {
        let what = here("");
        let target = destination(&what, fields)?;
        self.check_target(&what, &target)?;
        let executor = match &target {
            Destination::Discord(id) => self.discord.route(*id).map(|route| route.executor),
            Destination::Slack(id) => self
                .slack
                .as_ref()
                .and_then(|slack| slack.route(id))
                .map(|route| route.executor),
            Destination::Cookout { agent, .. } => self
                .cookout
                .as_ref()
                .and_then(|cookout| cookout.agent(agent))
                .map(|agent| agent.executor),
        };
        let Some(executor) = executor else {
            return Ok(());
        };
        if read_only_problem(self, executor).is_none() {
            return Ok(());
        }
        let place = match &target {
            Destination::Discord(_) => match why.mode {
                Some(mode) if executor == ExecutorKind::Claude => {
                    bail!(
                        "{}: {mode}",
                        at.at("executors.claude", None, "permission_mode")
                    )
                }
                _ => bail!("{}: {}", here("channel_id"), why.channel),
            },
            Destination::Slack(_) => "Slack channel",
            Destination::Cookout { .. } => "cookout agent",
        };
        bail!(
            "{what}: its {place} must use the `claude` executor with \
             `executors.claude.permission_mode = \"plan\"`, because the event text comes from \
             strangers and the run is unattended; plan mode is the only read-only setting"
        )
    }
}

/// Why a source's event runs must be read-only, as its config errors say it
/// for a watch on a configured Discord channel that is not.
pub(crate) struct ReadOnlyReason {
    /// After `<watch>.channel_id: `.
    pub channel: &'static str,
    /// When set, said after `executors.claude.permission_mode: ` instead
    /// when the channel uses `claude` but not in plan mode.
    pub mode: Option<&'static str>,
}
