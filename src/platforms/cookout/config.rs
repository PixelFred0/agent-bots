//! `[cookout]`: the board and its agents.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use anyhow::bail;
use serde::Deserialize;

use crate::core::config::locate::Locator;
use crate::core::config::{ConversationMode, ExecutorKind, check_branch, expand_home};

/// `[cookout]`: one board, and one agent on it per project. Each agent's key
/// comes from the environment variable its `key_env` names.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CookoutConfig {
    /// The board's address, such as `http://board.example:4000`.
    pub url: String,
    /// Names of the human identities whose mentions start runs. Empty means
    /// nobody.
    #[serde(default)]
    pub allowed_humans: Vec<String>,
    #[serde(default, rename = "agent")]
    pub agents: Vec<CookoutAgent>,
}

impl CookoutConfig {
    /// The `[[cookout.agent]]` named `name`.
    pub fn agent(&self, name: &str) -> Option<&CookoutAgent> {
        self.agents.iter().find(|agent| agent.name == name)
    }
}

/// The prefix every `key_env` must have: child processes never see a
/// variable that starts with `COOKOUT_`.
pub const COOKOUT_KEY_PREFIX: &str = "COOKOUT_KEY_";

/// `[[cookout.agent]]`: an agent on the board and the project its mentions
/// run in, with a Slack channel's run settings.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CookoutAgent {
    /// The agent's name on the board, such as `owner/shop`.
    pub name: String,
    /// The environment variable holding the agent's key.
    pub key_env: String,
    #[serde(default)]
    pub conversation: ConversationMode,
    pub project: PathBuf,
    pub executor: ExecutorKind,
    #[serde(default)]
    pub worktree: Option<String>,
}

impl crate::core::conversation::Route for CookoutAgent {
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

/// A cookout name part: 1 to 64 lowercase letters, digits or `-`.
fn valid_cookout_part(part: &str) -> bool {
    (1..=64).contains(&part.len())
        && part
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// An identity name: `name`, or `owner/name` for an agent.
fn valid_cookout_name(name: &str, agent: bool) -> bool {
    match name.split_once('/') {
        Some((owner, rest)) => agent && valid_cookout_part(owner) && valid_cookout_part(rest),
        None => valid_cookout_part(name),
    }
}

pub(crate) fn validate_cookout(
    cookout: &mut CookoutConfig,
    at: &Locator,
    env: &dyn Fn(&str) -> Option<String>,
) -> anyhow::Result<()> {
    let url = reqwest::Url::parse(&cookout.url).ok();
    if !url.is_some_and(|url| matches!(url.scheme(), "http" | "https") && url.has_host()) {
        bail!(
            "{} must be an http or https URL",
            at.at("cookout", None, "url")
        );
    }
    if !cookout
        .allowed_humans
        .iter()
        .all(|name| valid_cookout_name(name, false))
    {
        bail!(
            "{}: an entry is not a human's name on the board (1-64 lowercase letters, digits or `-`)",
            at.at("cookout", None, "allowed_humans")
        );
    }
    if cookout.agents.is_empty() {
        bail!(
            "{} needs at least one [[cookout.agent]]",
            at.at("cookout", None, "")
        );
    }
    let mut seen = HashSet::new();
    for (i, agent) in cookout.agents.iter_mut().enumerate() {
        let here = |key: &str| at.at("cookout.agent", Some(i), key);
        if !valid_cookout_name(&agent.name, true) {
            bail!(
                "{} is not an agent's name on the board (`name` or `owner/name`, 1-64 lowercase letters, digits or `-` each)",
                here("name")
            );
        }
        if !seen.insert(agent.name.clone()) {
            bail!("{}: this agent is configured twice", here("name"));
        }
        let suffix = agent.key_env.strip_prefix(COOKOUT_KEY_PREFIX).unwrap_or("");
        if suffix.is_empty()
            || !suffix
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
        {
            bail!(
                "{} must be a variable name starting with {COOKOUT_KEY_PREFIX} (uppercase letters, digits and `_`)",
                here("key_env")
            );
        }
        if env(&agent.key_env).is_none_or(|key| key.is_empty()) {
            bail!(
                "{}: the environment variable it names is not set",
                here("key_env")
            );
        }
        if agent.worktree.is_some() && agent.executor != ExecutorKind::T3 {
            bail!(
                "{}: `worktree` is only supported by the t3 executor",
                here("worktree")
            );
        }
        if let Some(worktree) = &agent.worktree {
            check_branch(worktree, &here("worktree"))?;
        }
        agent.project = expand_home(&agent.project)?;
        if !agent.project.is_dir() {
            bail!("{}: not a folder", here("project"));
        }
    }
    Ok(())
}
