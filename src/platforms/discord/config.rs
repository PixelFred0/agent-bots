//! `[discord]`: its channels and `[discord.auto_register]`.

use std::path::PathBuf;

use serde::Deserialize;

use crate::core::config::{ConversationMode, ExecutorKind, default_true};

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
