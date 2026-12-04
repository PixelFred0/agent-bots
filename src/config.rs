//! The TOML config file, parsed and checked once at startup.
//!
//! Secrets never live here: the Discord token comes from `DISCORD_TOKEN`, the
//! Sentry token from `SENTRY_AUTH_TOKEN`.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, bail};
use serde::Deserialize;

use crate::github::{
    GithubConfig, MIN_MAX_RUNS_PER_HOUR, MIN_POLL_SECS, validate_branch, validate_repo,
};
use crate::posthog::PosthogConfig;
use crate::schedule::Schedule;
use crate::sentry::SentryConfig;

/// Where a schedule or watch posts: `channel_id` (Discord),
/// `slack_channel_id` (Slack) or `cookout_agent` with `cookout_channel`
/// (cookout), exactly one of the three.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Destination {
    Discord(u64),
    Slack(String),
    /// A channel on the cookout board, posted to by a configured agent.
    Cookout {
        agent: String,
        channel: String,
    },
}

impl std::fmt::Display for Destination {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Destination::Discord(id) => write!(f, "Discord channel {id}"),
            Destination::Slack(id) => write!(f, "Slack channel {id}"),
            Destination::Cookout { agent, channel } => {
                write!(f, "cookout channel {channel} as {agent}")
            }
        }
    }
}

/// The destination fields of a schedule or watch, as written.
#[derive(Debug, Clone, Copy, Default)]
pub struct DestinationFields<'a> {
    pub channel_id: Option<u64>,
    pub slack_channel_id: Option<&'a str>,
    pub cookout_agent: Option<&'a str>,
    pub cookout_channel: Option<&'a str>,
}

/// The destination of the config entry `what`, from its fields.
pub fn destination(what: &str, fields: DestinationFields) -> anyhow::Result<Destination> {
    let cookout = match (fields.cookout_agent, fields.cookout_channel) {
        (Some(agent), Some(channel)) => Some(Destination::Cookout {
            agent: agent.to_string(),
            channel: channel.to_string(),
        }),
        (None, None) => None,
        _ => bail!("{what} needs both `cookout_agent` and `cookout_channel`, or neither"),
    };
    let discord = fields.channel_id.map(Destination::Discord);
    let slack = fields
        .slack_channel_id
        .map(|id| Destination::Slack(id.to_string()));
    let mut given = [discord, slack, cookout].into_iter().flatten();
    match (given.next(), given.next()) {
        (Some(destination), None) => Ok(destination),
        _ => bail!(
            "{what} needs exactly one of `channel_id` (Discord), `slack_channel_id` (Slack) and \
             `cookout_agent` with `cookout_channel` (cookout)"
        ),
    }
}

/// A cookout channel name: 1 to 80 lowercase letters, digits or `-`.
pub fn valid_cookout_channel(name: &str) -> bool {
    (1..=80).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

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
    pub follow_ups: crate::followup::FollowUpsConfig,
    /// Slack over Socket Mode; absent means no Slack connection.
    #[serde(default)]
    pub slack: Option<SlackConfig>,
    /// A cookout board; absent means no cookout connection.
    #[serde(default)]
    pub cookout: Option<CookoutConfig>,
}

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

impl crate::conversation::Route for CookoutAgent {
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

impl crate::conversation::Route for SlackChannel {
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

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscordConfig {
    /// Discord user IDs allowed to start runs. Empty means nobody.
    #[serde(default)]
    pub allowed_user_ids: Vec<u64>,
    /// Channels the bot acts in. Messages anywhere else are ignored.
    #[serde(default)]
    pub channels: Vec<ChannelRoute>,
    /// Lets a new channel register itself by its name; see `register.rs`.
    #[serde(default)]
    pub auto_register: Option<AutoRegister>,
}

/// `[discord.auto_register]`: a channel without a route maps itself to the
/// folder of the same name directly under `projects_root`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AutoRegister {
    pub guild_id: u64,
    /// Folder whose direct subfolders are the projects. `~/` is expanded.
    pub projects_root: PathBuf,
    pub executor: ExecutorKind,
    /// t3 only, as on a channel.
    #[serde(default)]
    pub worktree: Option<String>,
    /// When set, only channels in this category qualify.
    #[serde(default)]
    pub category_id: Option<u64>,
    /// The `require_mention` a new registration gets (stored with it).
    #[serde(default = "default_true")]
    pub require_mention: bool,
}

impl DiscordConfig {
    pub fn route(&self, channel_id: u64) -> Option<&ChannelRoute> {
        self.channels
            .iter()
            .find(|route| route.channel_id == channel_id)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChannelRoute {
    pub channel_id: u64,
    #[serde(default)]
    pub conversation: ConversationMode,
    /// Project folder the agent works in. `~/` is expanded.
    pub project: PathBuf,
    pub executor: ExecutorKind,
    /// t3 only: run in a new git worktree based on this branch, tag or commit.
    #[serde(default)]
    pub worktree: Option<String>,
    /// `false`: every ordinary message from an allowlisted user here (and in
    /// its threads) is a task, without mentioning the bot. Unset: by the
    /// channel's kind ([`ChannelRoute::needs_mention`]).
    #[serde(default)]
    pub require_mention: Option<bool>,
}

/// What kind of Discord channel a route's channel is, as far as mentions go.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChannelKind {
    /// A text channel (and its threads), or a channel whose kind is unknown.
    Text,
    /// A forum channel (its posts), or a post in a forum.
    Forum,
}

impl ChannelRoute {
    /// Whether a message under this route must mention the bot: the
    /// explicit `require_mention` when set, else `true` for a text channel
    /// (and its threads) and `false` for a forum channel (its posts).
    pub fn needs_mention(&self, kind: ChannelKind) -> bool {
        self.require_mention.unwrap_or(kind == ChannelKind::Text)
    }

    /// Whether a route whose value is already resolved (from
    /// `discord::route_for`, or a registration, which always stores one)
    /// needs a mention. An unset value counts as a text channel.
    pub fn resolved_needs_mention(&self) -> bool {
        self.needs_mention(ChannelKind::Text)
    }
}

fn default_true() -> bool {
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

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct T3Config {
    #[serde(default = "default_t3_command")]
    pub command: String,
    /// Provider instance id; needs `model`.
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
}

impl Default for T3Config {
    fn default() -> Self {
        Self {
            command: default_t3_command(),
            provider: None,
            model: None,
            timeout_secs: default_timeout_secs(),
        }
    }
}

impl T3Config {
    pub fn timeout(&self) -> Duration {
        Duration::from_secs(self.timeout_secs)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaudeConfig {
    #[serde(default = "default_claude_command")]
    pub command: String,
    /// Passed as `--permission-mode`. This is the real limit on what a run can do.
    #[serde(default)]
    pub permission_mode: PermissionMode,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
}

impl Default for ClaudeConfig {
    fn default() -> Self {
        Self {
            command: default_claude_command(),
            permission_mode: PermissionMode::default(),
            model: None,
            timeout_secs: default_timeout_secs(),
        }
    }
}

impl ClaudeConfig {
    pub fn timeout(&self) -> Duration {
        Duration::from_secs(self.timeout_secs)
    }
}

/// The values `claude --permission-mode` accepts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PermissionMode {
    /// Edit files in the project; anything that would prompt (shell commands
    /// not pre-allowed, for example) is denied.
    #[default]
    AcceptEdits,
    Auto,
    BypassPermissions,
    Manual,
    DontAsk,
    Plan,
}

impl PermissionMode {
    pub fn as_cli_arg(self) -> &'static str {
        match self {
            PermissionMode::AcceptEdits => "acceptEdits",
            PermissionMode::Auto => "auto",
            PermissionMode::BypassPermissions => "bypassPermissions",
            PermissionMode::Manual => "manual",
            PermissionMode::DontAsk => "dontAsk",
            PermissionMode::Plan => "plan",
        }
    }
}

fn default_t3_command() -> String {
    "t3".into()
}

fn default_claude_command() -> String {
    "claude".into()
}

fn default_timeout_secs() -> u64 {
    60 * 60
}

/// Where something sits in the config file, for error messages that must
/// name a place but never a value: a token pasted into the wrong field must
/// not reach the log.
struct Locator<'a> {
    lines: Vec<&'a str>,
}

impl<'a> Locator<'a> {
    fn new(text: &'a str) -> Self {
        Self {
            lines: text.lines().collect(),
        }
    }

    /// `table[index].key (line N)`; the line where the file shows it plainly.
    fn at(&self, table: &str, index: Option<usize>, key: &str) -> String {
        let mut name = match index {
            Some(i) => format!("{table}[{i}]"),
            None => table.to_string(),
        };
        if !key.is_empty() {
            if !name.is_empty() {
                name.push('.');
            }
            name.push_str(key);
        }
        match self.line(table, index, key) {
            Some(line) => format!("{name} (line {line})"),
            None => name,
        }
    }

    fn line(&self, table: &str, index: Option<usize>, key: &str) -> Option<usize> {
        let plain = |line: &str| line.split('#').next().unwrap_or("").trim().to_string();
        let start = if table.is_empty() {
            0
        } else {
            let header = match index {
                Some(_) => format!("[[{table}]]"),
                None => format!("[{table}]"),
            };
            let mut headers = self
                .lines
                .iter()
                .enumerate()
                .filter(|(_, line)| plain(line) == header)
                .map(|(i, _)| i);
            match index {
                Some(i) => headers.nth(i)?,
                None => headers.next()?,
            }
        };
        if key.is_empty() {
            return Some(start + 1);
        }
        let body = if table.is_empty() { start } else { start + 1 };
        self.lines[body..]
            .iter()
            .take_while(|line| !plain(line).starts_with('['))
            .position(|line| key_of(line) == Some(key))
            .map(|i| body + i + 1)
            .or((!table.is_empty()).then_some(start + 1))
    }

    /// The `[table]` a line falls under.
    fn table_of(&self, line: usize) -> Option<String> {
        self.lines[..line.min(self.lines.len())]
            .iter()
            .rev()
            .map(|line| line.split('#').next().unwrap_or("").trim())
            .find(|line| line.starts_with('['))
            .map(|line| line.trim_matches(['[', ']']).trim().to_string())
    }
}

/// The bare key a `key = value` line sets, if it is one.
fn key_of(line: &str) -> Option<&str> {
    let key = line.split_once('=')?.0.trim();
    (!key.is_empty()
        && key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_-.".contains(c)))
    .then_some(key)
}

/// Every table of the config file, as error messages may name them.
const TABLES: &[&str] = &[
    "discord",
    "discord.channels",
    "discord.auto_register",
    "schedules",
    "executors.t3",
    "executors.claude",
    "follow_ups",
    "github",
    "github.watch",
    "sentry",
    "sentry.watch",
    "posthog",
    "posthog.watch",
    "slack",
    "slack.channels",
    "cookout",
    "cookout.agent",
];

/// Every key of the config file, as error messages may name them.
const KEYS: &[&str] = &[
    "state_path",
    "prompt_template",
    "allowed_user_ids",
    "channels",
    "channel_id",
    "conversation",
    "project",
    "executor",
    "worktree",
    "auto_register",
    "guild_id",
    "projects_root",
    "category_id",
    "name",
    "at",
    "every_minutes",
    "weekdays",
    "quiet_hours",
    "prompt",
    "command",
    "provider",
    "model",
    "timeout_secs",
    "permission_mode",
    "enabled",
    "max_per_day",
    "min_delay_minutes",
    "max_delay_hours",
    "watch",
    "repo",
    "events",
    "branches",
    "poll_secs",
    "max_runs_per_hour",
    "base_url",
    "org",
    "environment",
    "min_level",
    "team_id",
    "slack_channel_id",
    "project_id",
    "min_occurrences",
    "min_users",
    "window_hours",
    "require_mention",
    "url",
    "allowed_humans",
    "agent",
    "key_env",
    "cookout_agent",
    "cookout_channel",
];

/// The values a key with a fixed set of choices accepts.
fn allowed_values(key: &str) -> Option<&'static str> {
    Some(match key {
        "executor" => "`t3` or `claude`",
        "conversation" => "`continue` or `fresh`",
        "require_mention" => "`true` or `false`",
        "permission_mode" => {
            "`acceptEdits`, `auto`, `bypassPermissions`, `manual`, `dontAsk` or `plan`"
        }
        "events" => "`ci_failure` or `issue_opened`",
        "min_level" => "`warning`, `error` or `fatal`",
        "weekdays" => "`mon` … `sun`",
        "at" => "a time of day as HH:MM",
        "quiet_hours" => "a time range as HH:MM-HH:MM",
        _ => return None,
    })
}

/// What an entry of a table with its own checks must satisfy.
fn table_rule(table: &str) -> Option<&'static str> {
    Some(match table {
        "schedules" => {
            "an entry needs a plain `name`, exactly one of `channel_id` (Discord), \
             `slack_channel_id` (Slack) and `cookout_agent` with `cookout_channel` (cookout), \
             exactly one of `at` (HH:MM) and `every_minutes`, \
             weekdays `mon` … `sun`, `quiet_hours` as HH:MM-HH:MM and a `prompt`"
        }
        "follow_ups" => {
            "`max_per_day` 1-24, `min_delay_minutes` at least 1, `max_delay_hours` 1-168 and \
             not shorter than `min_delay_minutes`, `quiet_hours` as HH:MM-HH:MM"
        }
        _ => return None,
    })
}

/// A TOML error built only from fixed parts: the kind of mistake, the table
/// and key (when they are among the config's own names), the line, and what
/// the key accepts. Nothing of the parser's message or of the file's text is
/// copied, so a token pasted into the config cannot reach the log.
fn toml_error(text: &str, err: &toml::de::Error) -> anyhow::Error {
    let message = err.message();
    let kind = if message.starts_with("unknown field") {
        "unknown key"
    } else if message.starts_with("unknown variant") {
        "not one of the allowed values"
    } else if message.starts_with("invalid type") {
        "wrong type"
    } else if message.starts_with("missing field") {
        "a required key is missing"
    } else if message.starts_with("invalid value") || message.starts_with("invalid length") {
        "value out of range"
    } else if message.contains("duplicate key") {
        "key set twice"
    } else {
        "value or syntax not accepted"
    };
    // A missing key is named only if it is one of ours.
    let missing = message
        .starts_with("missing field")
        .then(|| message.split('`').nth(1))
        .flatten()
        .and_then(|name| KEYS.iter().find(|key| **key == name).copied());
    let Some(mut line) = err
        .span()
        .map(|span| text[..span.start.min(text.len())].matches('\n').count() + 1)
    else {
        return anyhow::anyhow!("config: {kind}");
    };
    let locator = Locator::new(text);
    // A whole table's span starts at the blank line before its header.
    while locator
        .lines
        .get(line - 1)
        .is_some_and(|l| l.trim().is_empty())
    {
        line += 1;
    }
    let key = missing.or_else(|| {
        let found = locator.lines.get(line - 1).and_then(|l| key_of(l))?;
        KEYS.iter().find(|key| **key == found).copied()
    });
    let table = locator
        .table_of(line)
        .and_then(|found| TABLES.iter().find(|table| **table == found).copied());
    let place = match (table, key) {
        (Some(table), Some(key)) => format!("{table}.{key}"),
        (None, Some(key)) => key.to_string(),
        (Some(table), None) => format!("[{table}]"),
        (None, None) => "config".to_string(),
    };
    let allowed = key
        .and_then(allowed_values)
        .map(|values| format!("; accepted: {values}"))
        .or_else(|| {
            (key.is_none() && kind == "value or syntax not accepted")
                .then(|| table.and_then(table_rule))
                .flatten()
                .map(|rule| format!("; {rule}"))
        })
        .unwrap_or_default();
    anyhow::anyhow!("line {line}, {place}: {kind}{allowed}")
}

fn validate_slack(slack: &mut SlackConfig, at: &Locator) -> anyhow::Result<()> {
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

fn validate_cookout(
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

/// [`validate_branch`] without its message, which quotes the value.
fn check_branch(branch: &str, place: &str) -> anyhow::Result<()> {
    if validate_branch(branch).is_err() {
        bail!(
            "{place}: not a branch name (letters, digits, `_`, `.`, `-`, `/`; not starting with `-`)"
        );
    }
    Ok(())
}

/// The folder that holds the state file: refuses the home folder itself and
/// a filesystem root, whose permissions the daemon must never touch.
fn check_state_path(path: &Path, place: &str) -> anyhow::Result<()> {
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
        let mut config: Config = toml::from_str(text).map_err(|err| toml_error(text, &err))?;
        config.discord_configured =
            toml::from_str::<toml::Table>(text).is_ok_and(|table| table.contains_key("discord"));
        let at = Locator::new(text);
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
            let what = here("");
            let target = destination(&what, watch.destination_fields())?;
            config.check_target(&what, &target)?;
            let Destination::Discord(channel_id) = target else {
                config.check_events_route(&what, &target)?;
                continue;
            };
            // A registered channel is checked when it is resolved.
            let Some(route) = config.discord.route(channel_id) else {
                continue;
            };
            if route.executor != ExecutorKind::Claude {
                bail!(
                    "{}: that channel must use the `claude` executor with \
                     `executors.claude.permission_mode = \"plan\"`, because issue text and CI \
                     logs come from strangers and run unattended",
                    here("channel_id")
                );
            }
            if config.executors.claude.permission_mode != PermissionMode::Plan {
                bail!(
                    "{}: GitHub event runs require `plan`, because issue text and CI logs come \
                     from strangers and run unattended, and plan mode is the only read-only setting",
                    at.at("executors.claude", None, "permission_mode")
                );
            }
        }

        config.validate_sentry(&at)?;
        config.validate_posthog(&at)?;

        Ok(config)
    }

    fn validate_sentry(&self, at: &Locator) -> anyhow::Result<()> {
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

    /// The `[[posthog.watch]]` entries; none without `[posthog]`.
    pub fn posthog_watches(&self) -> &[crate::posthog::PosthogWatch] {
        self.posthog.as_ref().map_or(&[], |p| p.watch.as_slice())
    }

    fn validate_posthog(&self, at: &Locator) -> anyhow::Result<()> {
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

    /// Checks a schedule's or watch's destination at load. A Discord channel
    /// must be under `discord.channels`, unless `[discord.auto_register]` is
    /// set: then it may be a channel that registers itself, resolved when the
    /// daemon runs (issue #17). A Slack channel must be under `slack.channels`.
    fn check_target(&self, what: &str, target: &Destination) -> anyhow::Result<()> {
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
    fn check_events_route(&self, what: &str, target: &Destination) -> anyhow::Result<()> {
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

    pub fn render_prompt(&self, task: &str) -> String {
        self.prompt_template.replacen(TASK_PLACEHOLDER, task, 1)
    }
}

fn expand_home(path: &Path) -> anyhow::Result<PathBuf> {
    match path.strip_prefix("~") {
        Ok(rest) => {
            let home = std::env::var_os("HOME").context("HOME is not set, cannot expand ~")?;
            Ok(PathBuf::from(home).join(rest))
        }
        Err(_) => Ok(path.to_path_buf()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn repo_dir() -> &'static str {
        env!("CARGO_MANIFEST_DIR")
    }

    /// Every table, every string field (and every number, written as a
    /// string), set in a config that is otherwise valid.
    fn full_config() -> String {
        format!(
            r#"state_path = "/tmp/agent-bots-test/state.db"
prompt_template = "From chat: {{task}}"

[discord]
allowed_user_ids = [111]

[[discord.channels]]
channel_id = 1001
conversation = "continue"
project = "{dir}"
executor = "t3"
worktree = "main"

[[discord.channels]]
channel_id = 1002
project = "{dir}"
executor = "claude"

[discord.auto_register]
guild_id = 5
projects_root = "{dir}"
executor = "t3"
worktree = "main"
category_id = 6

[[schedules]]
name = "morning"
channel_id = 1001
at = "08:00"
weekdays = ["mon", "tue"]
quiet_hours = "22:00-06:00"
prompt = "check"

[[schedules]]
name = "evening"
slack_channel_id = "C012ABCDEF"
every_minutes = 60
prompt = "check"

[executors.t3]
command = "t3"
provider = "codex"
model = "gpt"
timeout_secs = 60

[executors.claude]
command = "claude"
permission_mode = "plan"
model = "sonnet"
timeout_secs = 60

[follow_ups]
enabled = true
max_per_day = 3
min_delay_minutes = 5
max_delay_hours = 24
quiet_hours = "22:00-06:00"

[github]
command = "gh"

[[github.watch]]
repo = "owner/name"
channel_id = 1002
events = ["ci_failure", "issue_opened"]
branches = ["main"]
poll_secs = 120
max_runs_per_hour = 2

[sentry]
base_url = "https://sentry.io"

[[sentry.watch]]
org = "example-org"
project = "example-project"
channel_id = 1002
environment = "production"
min_level = "error"
poll_secs = 120
max_runs_per_hour = 2

[slack]
allowed_user_ids = ["U012ABCDEF"]
team_id = "T012ABCDEF"

[[slack.channels]]
channel_id = "C012ABCDEF"
conversation = "fresh"
project = "{dir}"
executor = "t3"
worktree = "main"
"#,
            dir = repo_dir()
        )
    }

    #[test]
    fn no_error_quotes_a_value_from_the_file() {
        const TOKEN: &str = "xoxb-0000000000-SECRETVALUE";
        const NUMBER: &str = "987654321987";
        // The token as TOML strings that try to break out of a sanitizer.
        let tokens = [
            format!("\"{TOKEN}\""),
            format!("\"`{TOKEN}`\""),
            format!("\"`…`{TOKEN}`…`\""),
            format!("'{TOKEN}'"),
            format!("\"'{TOKEN}'\""),
            format!("\"\\\"{TOKEN}\\\"\""),
            format!("\"{TOKEN}\\nx\""),
            format!("\"\"\"\n{TOKEN}\n\"\"\""),
        ];
        let text = full_config();
        Config::parse(&text).unwrap();
        let mut tried = 0;
        let mut failed = 0;
        for (n, line) in text.lines().enumerate() {
            let Some((key, value)) = line.split_once(" = ") else {
                continue;
            };
            let mut values = Vec::new();
            for token in &tokens {
                // Each string literal on the line, then the whole value.
                for literal in value.split('"').skip(1).step_by(2) {
                    values.push(value.replacen(&format!("\"{literal}\""), token, 1));
                }
                values.push(token.clone());
            }
            // A recognisable number in place of every number.
            let numbers: Vec<&str> = value
                .split(|c: char| !c.is_ascii_digit())
                .filter(|part| !part.is_empty())
                .collect();
            for number in numbers {
                values.push(value.replacen(number, NUMBER, 1));
            }
            values.push(NUMBER.to_string());
            for value in values {
                let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
                lines[n] = format!("{key} = {value}");
                tried += 1;
                if let Err(err) = Config::parse(&lines.join("\n")) {
                    failed += 1;
                    let err = format!("{err:#} {err:?}");
                    assert!(
                        !err.contains("SECRET") && !err.contains(NUMBER),
                        "line {}: {err}",
                        n + 1
                    );
                    // A line is named: the key's own, its table's header, or
                    // that of an entry referring to the changed value.
                    assert!(err.contains("line "), "line {}: {err}", n + 1);
                }
            }
        }
        assert!(
            tried > 500 && failed > 300,
            "{tried} tried, {failed} failed"
        );
    }

    #[test]
    fn errors_name_table_key_and_line() {
        let text = full_config().replace("repo = \"owner/name\"", "repo = \"nope\"");
        let err = Config::parse(&text).unwrap_err().to_string();
        assert!(err.starts_with("github.watch[0].repo (line "), "{err}");
        let text = full_config().replace("executor = \"claude\"", "executor = \"cluade\"");
        let err = Config::parse(&text).unwrap_err().to_string();
        assert!(
            err.ends_with(
                ", discord.channels.executor: not one of the allowed values; accepted: `t3` or `claude`"
            ),
            "{err}"
        );
    }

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

    fn sample() -> String {
        format!(
            r#"
prompt_template = "From Discord:\n{{task}}"

[discord]
allowed_user_ids = [111, 222]

[[discord.channels]]
channel_id = 1001
project = "{dir}"
executor = "t3"
worktree = "main"

[[discord.channels]]
channel_id = 1002
project = "{dir}"
executor = "claude"

[executors.claude]
permission_mode = "plan"
model = "sonnet"
"#,
            dir = repo_dir()
        )
    }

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

    #[test]
    fn require_mention_defaults_by_channel_kind_and_can_be_set_everywhere() {
        let config = Config::parse(&sample()).unwrap();
        let unset = &config.discord.channels[0];
        assert_eq!(unset.require_mention, None);
        // Unset: a text channel needs a mention, a forum does not.
        assert!(unset.needs_mention(ChannelKind::Text));
        assert!(!unset.needs_mention(ChannelKind::Forum));
        let text = sample()
            .replace(
                "channel_id = 1002",
                "channel_id = 1002\nrequire_mention = false",
            )
            .replace(
                "channel_id = 1001",
                "channel_id = 1001\nrequire_mention = true",
            );
        let config = Config::parse(&text).unwrap();
        // Explicit values win in both directions.
        assert!(config.discord.channels[0].needs_mention(ChannelKind::Forum));
        assert!(!config.discord.channels[1].needs_mention(ChannelKind::Text));

        let auto = |extra: &str| {
            sample().replace(
                "[executors.claude]",
                &format!(
                    "[discord.auto_register]\nguild_id = 1\nprojects_root = \"{}\"\nexecutor = \"claude\"\n{extra}\n\n[executors.claude]",
                    repo_dir()
                ),
            )
        };
        let on = Config::parse(&auto(""))
            .unwrap()
            .discord
            .auto_register
            .unwrap();
        assert!(on.require_mention);
        let off = Config::parse(&auto("require_mention = false"))
            .unwrap()
            .discord
            .auto_register
            .unwrap();
        assert!(!off.require_mention);

        let slack = with_slack(&format!(
            "[slack]\nallowed_user_ids = [\"U0EXAMPLE01\"]\nteam_id = \"T0EXAMPLE01\"\n{}{}",
            slack_channel("C0EXAMPLE01", ""),
            slack_channel("C0EXAMPLE02", "require_mention = false")
        ));
        let slack = Config::parse(&slack).unwrap().slack.unwrap();
        assert!(slack.route("C0EXAMPLE01").unwrap().require_mention);
        assert!(!slack.route("C0EXAMPLE02").unwrap().require_mention);

        // A wrong value names the key and what it accepts, never the value.
        let err = Config::parse(&sample().replace(
            "channel_id = 1002",
            "channel_id = 1002\nrequire_mention = \"s3cret-value\"",
        ))
        .unwrap_err()
        .to_string();
        assert!(err.contains("require_mention"), "{err}");
        assert!(err.contains("`true` or `false`"), "{err}");
        assert!(!err.contains("s3cret"), "{err}");
    }

    #[test]
    fn a_mention_free_slack_channel_needs_the_workspace_id() {
        let channels = format!(
            "{}{}",
            slack_channel("C0EXAMPLE01", ""),
            slack_channel("C0EXAMPLE02", "require_mention = false")
        );
        let without = with_slack(&format!(
            "[slack]\nallowed_user_ids = [\"U0EXAMPLE01\"]\n{channels}"
        ));
        let err = Config::parse(&without).unwrap_err().to_string();
        assert!(err.contains("team_id"), "{err}");
        assert!(err.contains("require_mention = false"), "{err}");
        assert!(!err.contains("C0EXAMPLE02"), "{err}");
        let with = with_slack(&format!(
            "[slack]\nallowed_user_ids = [\"U0EXAMPLE01\"]\nteam_id = \"T0EXAMPLE01\"\n{channels}"
        ));
        assert!(Config::parse(&with).is_ok());
        // Channels that all need a mention do not need it.
        let mentions_only = with_slack(&format!(
            "[slack]\nallowed_user_ids = [\"U0EXAMPLE01\"]\n{}",
            slack_channel("C0EXAMPLE01", "")
        ));
        assert!(Config::parse(&mentions_only).is_ok());
    }

    #[test]
    fn the_shipped_example_config_parses() {
        let text = std::fs::read_to_string(format!("{}/agent-bots.example.toml", repo_dir()))
            .unwrap()
            .replace("~/software-projects/agent-bots", repo_dir());
        let config = Config::parse(&text).unwrap();
        assert!(!config.discord.channels.is_empty());
        assert!(!config.schedules.is_empty());
    }

    #[test]
    fn conversation_defaults_and_invalid_modes() {
        let config = Config::parse(&sample()).unwrap();
        assert_eq!(
            config.discord.channels[0].conversation,
            ConversationMode::Continue
        );
        assert!(
            config
                .state_path
                .ends_with("Library/Application Support/agent-bots/state.db")
        );
        let text = sample().replace(
            "channel_id = 1001",
            "channel_id = 1001\nconversation = \"fresh\"",
        );
        assert_eq!(
            Config::parse(&text).unwrap().discord.channels[0].conversation,
            ConversationMode::Fresh
        );
        assert!(Config::parse(&text.replace("\"fresh\"", "\"unknown\"")).is_err());
    }

    #[test]
    fn missing_allowlist_means_nobody() {
        let text = format!(
            "prompt_template = \"{{task}}\"\n[discord]\n[[discord.channels]]\nchannel_id = 1\nproject = \"{}\"\nexecutor = \"t3\"\n",
            repo_dir()
        );
        let config = Config::parse(&text).unwrap();
        assert!(config.discord.allowed_user_ids.is_empty());
    }

    #[test]
    fn rejects_template_without_placeholder() {
        let text = sample().replace("{task}", "task");
        let err = Config::parse(&text).unwrap_err().to_string();
        assert!(err.contains("{task}"), "{err}");
    }

    #[test]
    fn rejects_duplicate_channel() {
        let text = sample().replace("channel_id = 1002", "channel_id = 1001");
        assert!(
            Config::parse(&text)
                .unwrap_err()
                .to_string()
                .contains("twice")
        );
    }

    #[test]
    fn rejects_missing_project_folder() {
        let text = sample().replace(
            &format!("project = \"{}\"\nexecutor = \"claude\"", repo_dir()),
            "project = \"/definitely/not/here\"\nexecutor = \"claude\"",
        );
        assert!(
            Config::parse(&text)
                .unwrap_err()
                .to_string()
                .contains("not a folder")
        );
    }

    #[test]
    fn rejects_unknown_executor_and_unknown_keys() {
        assert!(
            Config::parse(&sample().replace("\"claude\"\n\n[executors", "\"codex\"\n\n[executors"))
                .is_err()
        );
        assert!(
            Config::parse(&sample().replace("model = \"sonnet\"", "modle = \"sonnet\"")).is_err()
        );
    }

    #[test]
    fn rejects_worktree_on_claude_route() {
        let text = sample().replace(
            "executor = \"claude\"",
            "executor = \"claude\"\nworktree = \"main\"",
        );
        assert!(
            Config::parse(&text)
                .unwrap_err()
                .to_string()
                .contains("worktree")
        );
    }

    fn with_schedule(body: &str) -> String {
        format!("{}\n[[schedules]]\n{body}\n", sample())
    }

    #[test]
    fn parses_schedules() {
        let text = with_schedule(
            "name = \"morning\"\nchannel_id = 1001\nat = \"08:00\"\nweekdays = [\"mon\", \"fri\"]\nprompt = \"check CI\"",
        ) + "\n[[schedules]]\nname = \"pulse\"\nchannel_id = 1002\nevery_minutes = 30\nquiet_hours = \"22:00-07:00\"\nprompt = \"look\"\n";
        let config = Config::parse(&text).unwrap();
        assert_eq!(config.schedules.len(), 2);
        assert_eq!(config.schedules[0].name, "morning");
        assert_eq!(config.schedules[1].target, Destination::Discord(1002));
    }

    #[test]
    fn no_schedules_is_fine() {
        assert!(Config::parse(&sample()).unwrap().schedules.is_empty());
    }

    #[test]
    fn rejects_schedule_for_an_unconfigured_channel() {
        let text = with_schedule("name = \"m\"\nchannel_id = 9999\nat = \"08:00\"\nprompt = \"x\"");
        let err = Config::parse(&text).unwrap_err().to_string();
        assert!(err.contains("not listed under discord.channels"), "{err}");
    }

    #[test]
    fn rejects_duplicate_schedule_names() {
        let one = "name = \"m\"\nchannel_id = 1001\nat = \"08:00\"\nprompt = \"x\"";
        let text = with_schedule(one) + "\n[[schedules]]\n" + one + "\n";
        let err = Config::parse(&text).unwrap_err().to_string();
        assert!(err.contains("twice"), "{err}");
    }

    #[test]
    fn rejects_malformed_schedules() {
        for (body, why) in [
            ("name = \"m\"\nchannel_id = 1001\nprompt = \"x\"", "no time"),
            (
                "name = \"m\"\nchannel_id = 1001\nat = \"08:00\"\nevery_minutes = 5\nprompt = \"x\"",
                "two times",
            ),
            (
                "name = \"m\"\nchannel_id = 1001\nat = \"25:00\"\nprompt = \"x\"",
                "bad time",
            ),
            (
                "name = \"--help\"\nchannel_id = 1001\nat = \"08:00\"\nprompt = \"x\"",
                "name like a flag",
            ),
            (
                "name = \"m\"\nchannel_id = 1001\nat = \"08:00\"\nprompt = \"x\"\ncron = \"* * * * *\"",
                "unknown key",
            ),
        ] {
            assert!(Config::parse(&with_schedule(body)).is_err(), "{why}");
        }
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
    fn parses_and_checks_auto_register() {
        let with = |root: &str, executor: &str, extra: &str| {
            sample().replace(
                "[executors.claude]",
                &format!(
                    "[discord.auto_register]\nguild_id = 123456789012345678\nprojects_root = \"{root}\"\nexecutor = \"{executor}\"\n{extra}\n\n[executors.claude]"
                ),
            )
        };
        let dir = repo_dir();
        assert!(
            Config::parse(&sample())
                .unwrap()
                .discord
                .auto_register
                .is_none()
        );
        let auto = Config::parse(&with(dir, "t3", "category_id = 5\nworktree = \"main\""))
            .unwrap()
            .discord
            .auto_register
            .unwrap();
        assert_eq!(auto.guild_id, 123456789012345678);
        assert_eq!(auto.category_id, Some(5));
        assert_eq!(auto.worktree.as_deref(), Some("main"));
        assert!(Config::parse(&with(dir, "claude", "")).is_ok());
        assert!(
            Config::parse(&with(dir, "t3", "unknown = 1")).is_err(),
            "unknown key"
        );
        let err = Config::parse(&with(dir, "claude", "worktree = \"main\""))
            .unwrap_err()
            .to_string();
        assert!(err.contains("worktree"), "{err}");
        let err = Config::parse(&with("/definitely/not/here", "t3", ""))
            .unwrap_err()
            .to_string();
        assert!(err.contains("not a folder"), "{err}");
        assert!(Config::parse(&with(dir, "codex", "")).is_err());
    }

    fn with_github(body: &str) -> String {
        format!("{}\n{body}\n", sample())
    }

    #[test]
    fn parses_github_watch_with_defaults() {
        let text = with_github(
            r#"
[[github.watch]]
repo = "owner/name"
channel_id = 1002
events = ["ci_failure", "issue_opened"]
"#,
        );
        let config = Config::parse(&text).unwrap();
        assert_eq!(config.github.command, "gh");
        assert_eq!(config.github.watch.len(), 1);
        let watch = &config.github.watch[0];
        assert_eq!(watch.repo, "owner/name");
        assert_eq!(watch.channel_id, Some(1002));
        assert_eq!(watch.poll_secs, 120);
        assert_eq!(watch.max_runs_per_hour, 6);
        assert_eq!(watch.branches, None);
    }

    #[test]
    fn rejects_github_watch_on_non_claude_or_non_plan_channel() {
        // Channel 1001 uses t3, not claude.
        let t3_watch = with_github(
            r#"
[[github.watch]]
repo = "owner/name"
channel_id = 1001
events = ["ci_failure"]
"#,
        );
        let err = Config::parse(&t3_watch).unwrap_err().to_string();
        assert!(err.contains("claude") && err.contains("plan"), "{err}");

        // Channel 1002 uses claude, but permission_mode is acceptEdits.
        let non_plan = with_github(
            r#"
[[github.watch]]
repo = "owner/name"
channel_id = 1002
events = ["ci_failure"]
"#,
        )
        .replace(
            "permission_mode = \"plan\"",
            "permission_mode = \"acceptEdits\"",
        );
        let err = Config::parse(&non_plan).unwrap_err().to_string();
        assert!(err.contains("plan"), "{err}");
    }

    #[test]
    fn rejects_malformed_github_watches_and_unknown_keys() {
        for (body, why) in [
            ("[github]\ntoken = \"ghp_secret\"\n", "token key rejected"),
            (
                "[[github.watch]]\nrepo = \"bad repo\"\nchannel_id = 1002\nevents = [\"ci_failure\"]",
                "invalid repo",
            ),
            (
                "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 9999\nevents = [\"ci_failure\"]",
                "unconfigured channel",
            ),
            (
                "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = []",
                "empty events",
            ),
            (
                "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = [\"ci_failure\", \"ci_failure\"]",
                "duplicate event",
            ),
            (
                "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = [\"ci_failure\"]\npoll_secs = 30",
                "poll_secs below 60",
            ),
            (
                "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = [\"ci_failure\"]\nmax_runs_per_hour = 0",
                "max_runs_per_hour below 1",
            ),
            (
                "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = [\"ci_failure\"]\nbranches = []",
                "empty branches",
            ),
            (
                "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = [\"ci_failure\"]\nbranches = [\"--evil\"]",
                "branch starting with dash",
            ),
            (
                "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = [\"push\"]",
                "unknown event kind",
            ),
            (
                "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = [\"ci_failure\"]\nunknown = 1",
                "unknown watch key",
            ),
        ] {
            assert!(Config::parse(&with_github(body)).is_err(), "{why}");
        }
    }

    fn with_sentry(body: &str) -> String {
        format!("{}\n{body}\n", sample())
    }

    const SENTRY_WATCH: &str =
        "[[sentry.watch]]\norg = \"example-org\"\nproject = \"example-project\"\nchannel_id = 1002";

    #[test]
    fn rejects_two_watches_with_the_same_store_key() {
        let github = "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = [\"ci_failure\"]\nbranches = [\"main\"]\n\
            [[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 1002\nevents = [\"ci_failure\"]\nbranches = [\"release\"]";
        let err = Config::parse(&with_github(github)).unwrap_err().to_string();
        assert!(err.contains("merge them into one entry"), "{err}");
        let sentry = format!("{SENTRY_WATCH}\n{SENTRY_WATCH}");
        let err = Config::parse(&with_sentry(&sentry))
            .unwrap_err()
            .to_string();
        assert!(err.contains("merge them into one entry"), "{err}");
        // Another environment is another watch.
        let other = format!("{SENTRY_WATCH}\n{SENTRY_WATCH}\nenvironment = \"production\"");
        Config::parse(&with_sentry(&other)).unwrap();
    }

    #[test]
    fn parses_sentry_watch_with_defaults() {
        let config = Config::parse(&with_sentry(SENTRY_WATCH)).unwrap();
        assert_eq!(config.sentry.base_url, "https://sentry.io");
        let watch = &config.sentry.watch[0];
        assert_eq!(watch.org, "example-org");
        assert_eq!(watch.project, "example-project");
        assert_eq!(watch.environment, None);
        assert_eq!(watch.min_level, crate::sentry::SentryLevel::Error);
        assert_eq!(watch.poll_secs, 120);
        assert_eq!(watch.max_runs_per_hour, 6);

        let text = with_sentry(&format!(
            "[sentry]\nbase_url = \"https://de.sentry.io\"\n{SENTRY_WATCH}\nenvironment = \"production\"\nmin_level = \"fatal\"\npoll_secs = 60\nmax_runs_per_hour = 1"
        ));
        let config = Config::parse(&text).unwrap();
        assert_eq!(config.sentry.base_url, "https://de.sentry.io");
        let watch = &config.sentry.watch[0];
        assert_eq!(watch.environment.as_deref(), Some("production"));
        assert_eq!(watch.min_level, crate::sentry::SentryLevel::Fatal);
    }

    #[test]
    fn rejects_sentry_watch_on_non_claude_or_non_plan_channel() {
        let t3 = with_sentry(&SENTRY_WATCH.replace("1002", "1001"));
        let err = Config::parse(&t3).unwrap_err().to_string();
        assert!(err.contains("claude") && err.contains("plan"), "{err}");

        let non_plan = with_sentry(SENTRY_WATCH).replace(
            "permission_mode = \"plan\"",
            "permission_mode = \"acceptEdits\"",
        );
        let err = Config::parse(&non_plan).unwrap_err().to_string();
        assert!(
            err.contains("plan") && !err.contains("acceptEdits"),
            "{err}"
        );
    }

    #[test]
    fn rejects_malformed_sentry_config_and_token_keys() {
        for (body, why) in [
            (
                "[sentry]\nauth_token = \"sntrys_secret\"".to_string(),
                "token key rejected",
            ),
            ("[sentry]\ntoken = \"x\"".to_string(), "token key rejected"),
            (
                "[sentry]\nbase_url = \"http://sentry.io\"".to_string(),
                "plain http",
            ),
            (
                "[sentry]\nbase_url = \"https://user:pw@sentry.io\"".to_string(),
                "credentials in base_url",
            ),
            (
                "[sentry]\nbase_url = \"https://sentry.io/api\"".to_string(),
                "path in base_url",
            ),
            (
                SENTRY_WATCH.replace("example-org", "Example-Org"),
                "uppercase slug",
            ),
            (
                SENTRY_WATCH.replace("example-project", "../x"),
                "path in slug",
            ),
            (
                SENTRY_WATCH.replace("example-project", "-x"),
                "slug starting with dash",
            ),
            (SENTRY_WATCH.replace("1002", "9999"), "unconfigured channel"),
            (
                format!("{SENTRY_WATCH}\npoll_secs = 59"),
                "poll_secs below 60",
            ),
            (
                format!("{SENTRY_WATCH}\nmax_runs_per_hour = 0"),
                "max_runs_per_hour below 1",
            ),
            (
                format!("{SENTRY_WATCH}\nmin_level = \"info\""),
                "unknown level",
            ),
            (
                format!("{SENTRY_WATCH}\nenvironment = \"prod/eu\""),
                "slash in environment",
            ),
            (
                format!("{SENTRY_WATCH}\nenvironment = \"\""),
                "empty environment",
            ),
            (format!("{SENTRY_WATCH}\nunknown = 1"), "unknown watch key"),
            (
                format!("{SENTRY_WATCH}\nauth_token = \"x\""),
                "token key in watch",
            ),
        ] {
            assert!(Config::parse(&with_sentry(&body)).is_err(), "{why}");
        }
    }

    fn with_slack(body: &str) -> String {
        format!("{}\n{body}\n", sample())
    }

    fn slack_channel(id: &str, extra: &str) -> String {
        format!(
            "[[slack.channels]]\nchannel_id = \"{id}\"\nproject = \"{}\"\nexecutor = \"t3\"\n{extra}\n",
            repo_dir()
        )
    }

    #[test]
    fn no_slack_table_means_no_slack() {
        assert!(Config::parse(&sample()).unwrap().slack.is_none());
    }

    #[test]
    fn parses_slack_with_defaults() {
        let text = with_slack(&format!(
            "[slack]\nallowed_user_ids = [\"U0EXAMPLE01\"]\nteam_id = \"T0EXAMPLE01\"\n{}{}",
            slack_channel("C0EXAMPLE01", "worktree = \"main\""),
            slack_channel("C0EXAMPLE02", "conversation = \"fresh\"")
        ));
        let config = Config::parse(&text).unwrap();
        let slack = config.slack.unwrap();
        assert_eq!(slack.allowed_user_ids, ["U0EXAMPLE01"]);
        assert_eq!(slack.team_id.as_deref(), Some("T0EXAMPLE01"));
        let first = slack.route("C0EXAMPLE01").unwrap();
        assert_eq!(first.conversation, ConversationMode::Continue);
        assert_eq!(first.worktree.as_deref(), Some("main"));
        assert_eq!(
            slack.route("C0EXAMPLE02").unwrap().conversation,
            ConversationMode::Fresh
        );
        assert!(slack.route("C0EXAMPLE03").is_none());
        // A missing allowlist means nobody.
        let empty = Config::parse(&with_slack("[slack]"))
            .unwrap()
            .slack
            .unwrap();
        assert!(empty.allowed_user_ids.is_empty() && empty.channels.is_empty());
    }

    #[test]
    fn rejects_malformed_slack_config_and_token_keys() {
        let dir = repo_dir();
        for (body, why) in [
            (
                "[slack]\nbot_token = \"xoxb-1\"".to_string(),
                "bot token key",
            ),
            (
                "[slack]\napp_token = \"xapp-1\"".to_string(),
                "app token key",
            ),
            ("[slack]\ntoken = \"x\"".to_string(), "token key"),
            (
                format!("[slack]\n{}", slack_channel("C0EXAMPLE01", "token = \"x\"")),
                "token key in a channel",
            ),
            (
                "[slack]\nallowed_user_ids = [123]".to_string(),
                "numeric user id",
            ),
            (
                "[slack]\nallowed_user_ids = [\"<@U0EXAMPLE01>\"]".to_string(),
                "not a user id",
            ),
            (
                "[slack]\nteam_id = \"U0EXAMPLE01\"".to_string(),
                "not a team id",
            ),
            (
                format!("[slack]\n{}", slack_channel("general", "")),
                "channel name instead of id",
            ),
            (
                format!(
                    "[slack]\n{}{}",
                    slack_channel("C0EXAMPLE01", ""),
                    slack_channel("C0EXAMPLE01", "")
                ),
                "duplicate channel",
            ),
            (
                format!(
                    "[slack]\n{}",
                    slack_channel("C0EXAMPLE01", "worktree = \"main\"")
                        .replace("\"t3\"", "\"claude\"")
                ),
                "worktree on claude",
            ),
            (
                format!(
                    "[slack]\n{}",
                    slack_channel("C0EXAMPLE01", "worktree = \"--upload-pack=x\"")
                ),
                "flag-like worktree",
            ),
            (
                format!("[slack]\n{}", slack_channel("C0EXAMPLE01", ""))
                    .replace(dir, "/does/not/exist"),
                "missing project",
            ),
            (
                format!(
                    "[slack]\n{}",
                    slack_channel("C0EXAMPLE01", "conversation = \"sometimes\"")
                ),
                "unknown conversation mode",
            ),
            ("[slack]\nchannels_x = 1".to_string(), "unknown key"),
        ] {
            assert!(Config::parse(&with_slack(&body)).is_err(), "{why}");
        }
    }

    #[test]
    fn config_errors_name_the_key_and_line_but_never_the_value() {
        let secret = "xoxb-0000-EXAMPLE-SECRET";
        for body in [
            format!("[slack]\nbot_token = \"{secret}\""),
            format!("[slack]\nallowed_user_ids = \"{secret}\""),
            format!("[slack]\nallowed_user_ids = [\"{secret}\"]"),
            format!("[slack]\nteam_id = \"{secret}\""),
            format!("[slack]\n{}", slack_channel(secret, "")),
            format!("[discord]\ntoken = \"{secret}\""),
            format!("[sentry]\nauth_token = \"{secret}\""),
            format!("[github]\ntoken = \"{secret}\""),
            format!("token = \"{secret}\" junk"),
        ] {
            let err = Config::parse(&with_slack(&body)).unwrap_err();
            let text = format!("{err:#} {err:?}");
            assert!(!text.contains("SECRET"), "{text}");
        }
        let err = Config::parse(&with_slack("[slack]\nbot_token = \"x\"")).unwrap_err();
        let text = format!("{err:#}");
        // An unknown key's name is text from the file: only its line is named.
        assert!(
            text.contains("[slack]: unknown key") && text.contains("line "),
            "{text}"
        );
    }

    // --- Targets: channel_id or slack_channel_id -------------------------

    const SLACK: &str = "C0EXAMPLE01";

    fn with_slack_channel(executor: &str) -> String {
        format!(
            "{}\n[slack]\n[[slack.channels]]\nchannel_id = \"{SLACK}\"\nproject = \"{}\"\nexecutor = \"{executor}\"\n",
            sample(),
            repo_dir()
        )
    }

    fn with_auto_register(text: &str) -> String {
        format!(
            "{text}\n[discord.auto_register]\nguild_id = 1\nprojects_root = \"{}\"\nexecutor = \"claude\"\n",
            repo_dir()
        )
    }

    #[test]
    fn every_entry_takes_exactly_one_of_channel_id_and_slack_channel_id() {
        let schedule = |target: &str| {
            with_slack_channel("claude")
                + &format!("[[schedules]]\nname = \"m\"\n{target}at = \"08:00\"\nprompt = \"x\"\n")
        };
        let github = |target: &str| {
            with_slack_channel("claude")
                + &format!(
                    "[[github.watch]]\nrepo = \"owner/name\"\n{target}events = [\"ci_failure\"]\n"
                )
        };
        let sentry = |target: &str| {
            with_slack_channel("claude")
                + &format!(
                    "[[sentry.watch]]\norg = \"example-org\"\nproject = \"example-project\"\n{target}"
                )
        };
        let slack = format!("slack_channel_id = \"{SLACK}\"\n");
        let both = format!("channel_id = 1002\n{slack}");

        let config = Config::parse(&schedule(&slack)).unwrap();
        assert_eq!(config.schedules[0].target, Destination::Slack(SLACK.into()));
        let config = Config::parse(&github(&slack)).unwrap();
        assert_eq!(
            config.github.watch[0].destination(),
            Destination::Slack(SLACK.into())
        );
        let config = Config::parse(&sentry(&slack)).unwrap();
        assert_eq!(
            config.sentry.watch[0].destination(),
            Destination::Slack(SLACK.into())
        );
        let config = Config::parse(&sentry("channel_id = 1002\n")).unwrap();
        assert_eq!(
            config.sentry.watch[0].destination(),
            Destination::Discord(1002)
        );

        for (text, entry) in [
            (schedule(""), "[schedules]"),
            (schedule(&both), "[schedules]"),
            (github(""), "github.watch[0]"),
            (github(&both), "github.watch[0]"),
            (sentry(""), "sentry.watch[0]"),
            (sentry(&both), "sentry.watch[0]"),
        ] {
            let err = format!("{:#}", Config::parse(&text).unwrap_err());
            assert!(err.contains(entry), "{err}");
            assert!(
                err.contains(
                    "exactly one of `channel_id` (Discord), `slack_channel_id` (Slack) and \
                     `cookout_agent` with `cookout_channel` (cookout)"
                ),
                "{err}"
            );
        }
    }

    #[test]
    fn a_slack_target_needs_slack_its_channel_and_for_events_a_read_only_executor() {
        let entry = "[[schedules]]\nname = \"m\"\nslack_channel_id = \"C0EXAMPLE99\"\nat = \"08:00\"\nprompt = \"x\"\n";
        let err = Config::parse(&format!("{}\n{entry}", sample())).unwrap_err();
        assert!(
            err.to_string()
                .contains("slack_channel_id needs a [slack] table"),
            "{err}"
        );
        let err = Config::parse(&(with_slack_channel("claude") + entry)).unwrap_err();
        assert!(
            err.to_string().contains(
                "schedules[0] (line 27): its slack_channel_id is not listed under slack.channels"
            ),
            "{err}"
        );
        let bad = entry.replace("C0EXAMPLE99", "general");
        let err = Config::parse(&(with_slack_channel("claude") + &bad)).unwrap_err();
        assert!(
            err.to_string().contains("is not a Slack channel id"),
            "{err}"
        );

        // A t3 Slack channel may get check-ins but not event runs.
        let checkin = entry.replace("C0EXAMPLE99", SLACK);
        Config::parse(&(with_slack_channel("t3") + &checkin)).unwrap();
        let watch = format!(
            "[[github.watch]]\nrepo = \"owner/name\"\nslack_channel_id = \"{SLACK}\"\nevents = [\"ci_failure\"]\n"
        );
        let err = Config::parse(&(with_slack_channel("t3") + &watch)).unwrap_err();
        assert!(
            err.to_string().contains(
                "github.watch[0] (line 27): its Slack channel must use the `claude` executor"
            ),
            "{err}"
        );
        let sentry = format!(
            "[[sentry.watch]]\norg = \"o\"\nproject = \"p\"\nslack_channel_id = \"{SLACK}\"\n"
        );
        assert!(Config::parse(&(with_slack_channel("t3") + &sentry)).is_err());
        Config::parse(&(with_slack_channel("claude") + &sentry)).unwrap();
    }

    #[test]
    fn an_unlisted_discord_channel_is_accepted_only_with_auto_register() {
        let schedule =
            "[[schedules]]\nname = \"m\"\nchannel_id = 9999\nat = \"08:00\"\nprompt = \"x\"\n";
        let github = "[[github.watch]]\nrepo = \"owner/name\"\nchannel_id = 9999\nevents = [\"ci_failure\"]\n";
        let sentry = "[[sentry.watch]]\norg = \"o\"\nproject = \"p\"\nchannel_id = 9999\n";
        for entry in [schedule, github, sentry] {
            let err = Config::parse(&format!("{}\n{entry}", sample())).unwrap_err();
            assert!(
                err.to_string()
                    .contains("its channel_id is not listed under discord.channels"),
                "{err}"
            );
            let config =
                Config::parse(&with_auto_register(&format!("{}\n{entry}", sample()))).unwrap();
            assert!(
                config.discord.route(9999).is_none(),
                "resolved when the daemon runs"
            );
        }
    }

    // --- PostHog ----------------------------------------------------------

    const POSTHOG: &str = "[posthog]\nbase_url = \"https://eu.posthog.com\"\n";
    const POSTHOG_WATCH: &str = "[[posthog.watch]]\nproject_id = 12345\nchannel_id = 1002";

    fn with_posthog(body: &str) -> String {
        format!("{}\n{POSTHOG}{body}\n", sample())
    }

    #[test]
    fn parses_posthog_watch_with_defaults_and_overrides() {
        let config = Config::parse(&with_posthog(POSTHOG_WATCH)).unwrap();
        let watch = &config.posthog_watches()[0];
        assert_eq!(watch.project_id, 12345);
        assert_eq!(watch.destination(), Destination::Discord(1002));
        assert_eq!(
            (watch.min_occurrences, watch.min_users, watch.window_hours),
            (25, 3, 24)
        );
        assert_eq!((watch.poll_secs, watch.max_runs_per_hour), (300, 3));
        let text = with_posthog(&format!(
            "{POSTHOG_WATCH}\nmin_occurrences = 1\nmin_users = 1\nwindow_hours = 168\npoll_secs = 120\nmax_runs_per_hour = 1"
        ));
        let config = Config::parse(&text).unwrap();
        let watch = &config.posthog_watches()[0];
        assert_eq!(
            (watch.min_occurrences, watch.min_users, watch.window_hours),
            (1, 1, 168)
        );
        // No [posthog] at all: no watches.
        assert!(
            Config::parse(&sample())
                .unwrap()
                .posthog_watches()
                .is_empty()
        );
    }

    #[test]
    fn rejects_posthog_watch_on_non_claude_or_non_plan_channel() {
        let t3 = with_posthog(&POSTHOG_WATCH.replace("1002", "1001"));
        let err = Config::parse(&t3).unwrap_err().to_string();
        assert!(err.contains("claude") && err.contains("plan"), "{err}");
        let non_plan = with_posthog(POSTHOG_WATCH).replace(
            "permission_mode = \"plan\"",
            "permission_mode = \"acceptEdits\"",
        );
        let err = Config::parse(&non_plan).unwrap_err().to_string();
        assert!(err.contains("plan"), "{err}");
    }

    #[test]
    fn rejects_the_same_posthog_project_watched_twice() {
        let twice = format!("{POSTHOG_WATCH}\n{POSTHOG_WATCH}");
        let err = Config::parse(&with_posthog(&twice))
            .unwrap_err()
            .to_string();
        assert!(err.contains("posthog.watch[1].project_id"), "{err}");
        assert!(err.contains("watched twice"), "{err}");
        let other = format!("{POSTHOG_WATCH}\n{}", POSTHOG_WATCH.replace("12345", "678"));
        Config::parse(&with_posthog(&other)).unwrap();
    }

    #[test]
    fn rejects_malformed_posthog_config_and_token_keys() {
        let secret = "phx_EXAMPLE-SECRET-KEY";
        let base = |url: &str| {
            format!(
                "{}\n[posthog]\nbase_url = \"{url}\"\n{POSTHOG_WATCH}\n",
                sample()
            )
        };
        for (text, why) in [
            (base("http://eu.posthog.com"), "http"),
            (base("https://user:pw@eu.posthog.com"), "credentials"),
            (base("https://eu.posthog.com/api"), "path"),
            (base("ftp://x"), "scheme"),
            (
                format!("{}\n[posthog]\n{POSTHOG_WATCH}\n", sample()),
                "base_url missing",
            ),
            (
                with_posthog(&format!("api_key = \"{secret}\"")),
                "key in [posthog]",
            ),
            (
                with_posthog(&format!("personal_api_key = \"{secret}\"")),
                "key in [posthog]",
            ),
            (
                with_posthog(&format!("{POSTHOG_WATCH}\napi_key = \"{secret}\"")),
                "key in a watch",
            ),
            (
                with_posthog(&format!("{POSTHOG_WATCH}\ntoken = \"{secret}\"")),
                "token in a watch",
            ),
            (
                with_posthog(&POSTHOG_WATCH.replace("12345", "\"12345\"")),
                "id as text",
            ),
            (
                with_posthog(&POSTHOG_WATCH.replace("12345", "\"../1\"")),
                "hostile id",
            ),
            (
                with_posthog(&POSTHOG_WATCH.replace("12345", "0")),
                "id zero",
            ),
            (
                with_posthog(&POSTHOG_WATCH.replace("12345", "-1")),
                "negative id",
            ),
            (
                with_posthog("[[posthog.watch]]\nproject_id = 1"),
                "no target",
            ),
            (
                with_posthog(&format!(
                    "{POSTHOG_WATCH}\nslack_channel_id = \"C0EXAMPLE01\""
                )),
                "two targets",
            ),
            (
                with_posthog(&POSTHOG_WATCH.replace("1002", "9999")),
                "unconfigured channel",
            ),
            (
                with_posthog(&format!("{POSTHOG_WATCH}\nmin_occurrences = 0")),
                "min_occurrences 0",
            ),
            (
                with_posthog(&format!("{POSTHOG_WATCH}\nmin_users = 0")),
                "min_users 0",
            ),
            (
                with_posthog(&format!("{POSTHOG_WATCH}\nwindow_hours = 0")),
                "window 0",
            ),
            (
                with_posthog(&format!("{POSTHOG_WATCH}\nwindow_hours = 169")),
                "window 169",
            ),
            (
                with_posthog(&format!("{POSTHOG_WATCH}\npoll_secs = 119")),
                "poll 119",
            ),
            (
                with_posthog(&format!("{POSTHOG_WATCH}\nmax_runs_per_hour = 0")),
                "cap 0",
            ),
            (
                with_posthog(&format!("{POSTHOG_WATCH}\nunknown = 1")),
                "unknown key",
            ),
        ] {
            let err = Config::parse(&text).expect_err(why);
            let shown = format!("{err:#} {err:?}");
            assert!(!shown.contains("SECRET"), "{why}: {shown}");
        }
    }

    // --- cookout -------------------------------------------------------------

    fn cookout_env(var: &str) -> Option<String> {
        (var == "COOKOUT_KEY_SHOP").then(|| "ak_secret".to_string())
    }

    fn cookout_agent(name: &str, key_env: &str, extra: &str) -> String {
        format!(
            "[[cookout.agent]]\nname = \"{name}\"\nkey_env = \"{key_env}\"\nproject = \"{}\"\nexecutor = \"t3\"\n{extra}\n",
            repo_dir()
        )
    }

    fn with_cookout(table: &str, agents: &str) -> String {
        format!("{}\n[cookout]\n{table}\n{agents}", sample())
    }

    fn parse_cookout(text: &str) -> anyhow::Result<Config> {
        Config::parse_with_env(text, &cookout_env)
    }

    fn cookout_error(text: &str) -> String {
        format!("{:#}", parse_cookout(text).unwrap_err())
    }

    #[test]
    fn a_config_without_a_discord_table_runs_without_discord() {
        assert!(parse_cookout(&sample()).unwrap().discord_configured);
        let text = format!(
            "prompt_template = \"{{task}}\"\n[cookout]\nurl = \"http://127.0.0.1:4000\"\n{}",
            cookout_agent("owner/shop", "COOKOUT_KEY_SHOP", "")
        );
        let config = parse_cookout(&text).unwrap();
        assert!(!config.discord_configured);
        assert!(config.discord.channels.is_empty());
        // A Discord destination still needs a route under [discord].
        let schedule =
            "[[schedules]]\nname = \"m\"\nchannel_id = 1\nat = \"08:00\"\nprompt = \"p\"\n";
        let err = format!(
            "{:#}",
            parse_cookout(&format!("{text}{schedule}")).unwrap_err()
        );
        assert!(err.contains("not listed under discord.channels"), "{err}");
    }

    #[test]
    fn no_cookout_table_means_no_cookout() {
        assert!(parse_cookout(&sample()).unwrap().cookout.is_none());
    }

    #[test]
    fn a_cookout_table_with_agents_parses() {
        let text = with_cookout(
            "url = \"http://127.0.0.1:4000\"\nallowed_humans = [\"alice\", \"bob-2\"]",
            &cookout_agent(
                "owner/shop",
                "COOKOUT_KEY_SHOP",
                "conversation = \"fresh\"\nworktree = \"main\"",
            ),
        );
        let cookout = parse_cookout(&text).unwrap().cookout.unwrap();
        assert_eq!(cookout.url, "http://127.0.0.1:4000");
        assert_eq!(cookout.allowed_humans, vec!["alice", "bob-2"]);
        let agent = &cookout.agents[0];
        assert_eq!(agent.name, "owner/shop");
        assert_eq!(agent.key_env, "COOKOUT_KEY_SHOP");
        assert_eq!(agent.conversation, ConversationMode::Fresh);
        assert_eq!(agent.executor, ExecutorKind::T3);
        assert_eq!(agent.worktree.as_deref(), Some("main"));
    }

    #[test]
    fn cookout_config_errors_name_the_place_and_no_value() {
        let agent = cookout_agent("owner/shop", "COOKOUT_KEY_SHOP", "");
        let url = |url: &str| format!("url = \"{url}\"");
        let cases = [
            (
                with_cookout(&url("ftp://board.example"), &agent),
                "cookout.url (line ",
                "must be an http or https URL",
            ),
            (
                with_cookout(&url("not a url"), &agent),
                "cookout.url",
                "must be an http or https URL",
            ),
            (
                with_cookout(&url("http://board.example"), ""),
                "cookout (line ",
                "needs at least one [[cookout.agent]]",
            ),
            (
                with_cookout(
                    &format!("{}\nallowed_humans = [\"Alice\"]", url("http://b.example")),
                    &agent,
                ),
                "cookout.allowed_humans",
                "is not a human's name",
            ),
            (
                with_cookout(
                    &format!(
                        "{}\nallowed_humans = [\"owner/bot\"]",
                        url("http://b.example")
                    ),
                    &agent,
                ),
                "cookout.allowed_humans",
                "is not a human's name",
            ),
            (
                with_cookout(
                    &url("http://b.example"),
                    &cookout_agent("Owner/Shop", "COOKOUT_KEY_SHOP", ""),
                ),
                "cookout.agent[0].name",
                "is not an agent's name",
            ),
            (
                with_cookout(&url("http://b.example"), &format!("{agent}{agent}")),
                "cookout.agent[1].name",
                "this agent is configured twice",
            ),
            (
                with_cookout(
                    &url("http://b.example"),
                    &cookout_agent("owner/shop", "SHOP_KEY", ""),
                ),
                "cookout.agent[0].key_env",
                "must be a variable name starting with COOKOUT_KEY_",
            ),
            (
                with_cookout(
                    &url("http://b.example"),
                    &cookout_agent("owner/shop", "COOKOUT_KEY_", ""),
                ),
                "cookout.agent[0].key_env",
                "must be a variable name starting with COOKOUT_KEY_",
            ),
            (
                with_cookout(
                    &url("http://b.example"),
                    &cookout_agent("owner/shop", "COOKOUT_KEY_OTHER", ""),
                ),
                "cookout.agent[0].key_env (line ",
                "the environment variable it names is not set",
            ),
            (
                with_cookout(
                    &url("http://b.example"),
                    &cookout_agent("owner/shop", "COOKOUT_KEY_SHOP", "executor = \"claude\"")
                        .replace("executor = \"t3\"\n", "worktree = \"main\"\n"),
                ),
                "cookout.agent[0].worktree",
                "only supported by the t3 executor",
            ),
            (
                with_cookout(
                    &url("http://b.example"),
                    &agent.replace(repo_dir(), "/no/such/folder"),
                ),
                "cookout.agent[0].project",
                "not a folder",
            ),
        ];
        for (text, place, why) in cases {
            let err = cookout_error(&text);
            assert!(
                err.contains(place) && err.contains(why),
                "{err}\n--\n{text}"
            );
            assert!(
                !err.contains("ak_secret") && !err.contains("b.example"),
                "{err}"
            );
        }
        // An unknown key in the table is refused like everywhere else.
        let err = cookout_error(&with_cookout(
            &format!("{}\nkey = \"x\"", url("http://b.example")),
            &agent,
        ));
        assert!(
            err.contains("[cookout]") && err.contains("unknown key"),
            "{err}"
        );
    }

    /// A config with a cookout agent `owner/shop` running `executor`, and
    /// `entry` after it.
    fn with_cookout_entry(executor: &str, entry: &str) -> String {
        with_cookout(
            "url = \"http://127.0.0.1:4000\"",
            &cookout_agent("owner/shop", "COOKOUT_KEY_SHOP", "")
                .replace("executor = \"t3\"", &format!("executor = \"{executor}\"")),
        ) + entry
    }

    const COOKOUT_TARGET: &str = "cookout_agent = \"owner/shop\"\ncookout_channel = \"ops-2\"\n";

    #[test]
    fn schedules_and_watches_take_a_cookout_agent_and_channel() {
        let shop = Destination::Cookout {
            agent: "owner/shop".into(),
            channel: "ops-2".into(),
        };
        let schedule = format!(
            "[[schedules]]\nname = \"m\"\n{COOKOUT_TARGET}at = \"08:00\"\nprompt = \"x\"\n"
        );
        let config = parse_cookout(&with_cookout_entry("t3", &schedule)).unwrap();
        assert_eq!(config.schedules[0].target, shop);
        assert_eq!(shop.to_string(), "cookout channel ops-2 as owner/shop");

        let watches = format!(
            "[[github.watch]]\nrepo = \"owner/name\"\n{COOKOUT_TARGET}events = [\"ci_failure\"]\n\
             [[sentry.watch]]\norg = \"example-org\"\nproject = \"example-project\"\n{COOKOUT_TARGET}\
             [posthog]\nbase_url = \"https://posthog.example\"\n[[posthog.watch]]\nproject_id = 1\n{COOKOUT_TARGET}"
        );
        let config = parse_cookout(&with_cookout_entry("claude", &watches)).unwrap();
        assert_eq!(config.github.watch[0].destination(), shop);
        assert_eq!(config.sentry.watch[0].destination(), shop);
        assert_eq!(config.posthog_watches()[0].destination(), shop);
    }

    #[test]
    fn cookout_destination_errors_name_the_place_and_no_value() {
        let schedule = |target: &str| {
            format!("[[schedules]]\nname = \"m\"\n{target}at = \"08:00\"\nprompt = \"x\"\n")
        };
        let github = |target: &str| {
            format!("[[github.watch]]\nrepo = \"owner/name\"\n{target}events = [\"ci_failure\"]\n")
        };
        let three = "exactly one of `channel_id` (Discord), `slack_channel_id` (Slack) and \
                     `cookout_agent` with `cookout_channel` (cookout)";
        let cases = [
            (
                with_cookout_entry("t3", &schedule("cookout_agent = \"owner/shop\"\n")),
                // A schedule's own checks are reported by the table's rule.
                three,
            ),
            (
                with_cookout_entry("claude", &github("cookout_channel = \"ops\"\n")),
                "github.watch[0] (line 30) needs both `cookout_agent` and `cookout_channel`, or neither",
            ),
            (
                with_cookout_entry(
                    "t3",
                    &schedule(&format!("channel_id = 1002\n{COOKOUT_TARGET}")),
                ),
                three,
            ),
            (
                with_cookout_entry(
                    "claude",
                    &github(&format!("channel_id = 1002\n{COOKOUT_TARGET}")),
                ),
                three,
            ),
            (
                format!("{}\n{}", sample(), schedule(COOKOUT_TARGET)),
                "schedules[0] (line 22): cookout_agent needs a [cookout] table",
            ),
            (
                with_cookout_entry(
                    "t3",
                    &schedule(&COOKOUT_TARGET.replace("owner/shop", "owner/secret-x")),
                ),
                "its cookout_agent is not listed under cookout.agent",
            ),
            (
                with_cookout_entry(
                    "t3",
                    &schedule(&COOKOUT_TARGET.replace("ops-2", "Ops_Secret")),
                ),
                "cookout_channel is not a channel name on the board (1-80 lowercase letters, \
                 digits or `-`)",
            ),
            (
                with_cookout_entry(
                    "t3",
                    &schedule(&COOKOUT_TARGET.replace("ops-2", &"a".repeat(81))),
                ),
                "cookout_channel is not a channel name on the board",
            ),
            (
                with_cookout_entry("t3", &github(COOKOUT_TARGET)),
                "github.watch[0] (line 30): its cookout agent must use the `claude` executor",
            ),
        ];
        for (text, want) in cases {
            let err = cookout_error(&text);
            assert!(err.contains(want), "{err}\nwanted: {want}");
            assert!(!err.contains("secret") && !err.contains("Secret"), "{err}");
        }
        // Sentry and PostHog watches keep the read-only rule as well.
        for watch in [
            format!(
                "[[sentry.watch]]\norg = \"example-org\"\nproject = \"example-project\"\n{COOKOUT_TARGET}"
            ),
            format!(
                "[posthog]\nbase_url = \"https://posthog.example\"\n[[posthog.watch]]\nproject_id = 1\n{COOKOUT_TARGET}"
            ),
        ] {
            let err = cookout_error(&with_cookout_entry("t3", &watch));
            assert!(
                err.contains("its cookout agent must use the `claude` executor"),
                "{err}"
            );
        }
    }
}
