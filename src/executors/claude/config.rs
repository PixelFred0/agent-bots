//! The `[executors.claude]` table.

use std::time::Duration;

use serde::Deserialize;

use crate::executors::default_timeout_secs;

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

fn default_claude_command() -> String {
    "claude".into()
}
