//! Slack source over Socket Mode: the bot opens an outbound WebSocket, Slack
//! sends events through it, and an app mention from an allowed user in a
//! configured channel starts or continues a run, as on Discord.
//!
//! Shapes and rules come from Slack's documentation (docs.slack.dev):
//! "Using Socket Mode" (hello, envelopes, acknowledgement by `envelope_id`,
//! `disconnect` with `refresh_requested`), the `apps.connections.open`,
//! `auth.test`, `chat.postMessage`, `chat.update` and `chat.delete` method
//! pages, the `app_mention` event page, the `message`, `message.channels` and
//! `message.groups` event pages (plain messages in channels with
//! `require_mention = false`), and "Formatting message text" (escaping `&`,
//! `<` and `>`).
//!
//! `connection` holds the Socket Mode loop, `api` the Web API client and
//! its pacing, `handler` picks the mentions and is Slack's side of the
//! shared answer flow ([`crate::core::conversation::ChatPlatform`]), and `render`
//! writes the text the bot posts.

#[cfg(feature = "slack")]
pub mod api;
pub mod config;
#[cfg(feature = "slack")]
pub mod connection;
#[cfg(feature = "slack")]
mod handler;
#[cfg(feature = "slack")]
pub mod proactive;
#[cfg(feature = "slack")]
mod render;

#[cfg(feature = "slack")]
mod source;
#[cfg(feature = "slack")]
pub use source::*;

use crate::core::conversation::Platform;
use crate::core::secrets::SecretEnv;

/// Slack's app-level token (Socket Mode) and bot token.
pub const APP_TOKEN_VAR: &str = "SLACK_APP_TOKEN";
pub const BOT_TOKEN_VAR: &str = "SLACK_BOT_TOKEN";

/// Slack's credentials come from its two tokens' variables.
pub const SECRET_ENV: SecretEnv = SecretEnv {
    vars: &[APP_TOKEN_VAR, BOT_TOKEN_VAR],
    prefix: None,
};

/// The platform, as core names it (stored rows, log lines).
impl Platform {
    pub const SLACK: Platform = Platform::new("slack", "Slack", true);
}

#[cfg(all(test, feature = "slack"))]
#[path = "tests/source.rs"]
mod tests;
