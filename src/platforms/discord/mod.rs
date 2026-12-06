//! Discord source: a gateway bot that turns a message from an allowed user in
//! a configured or registered channel into a job, and replies with the
//! agent's answer. A text channel (and its threads) needs an @mention; a
//! forum's posts do not, unless `require_mention` says otherwise. The kind of
//! each configured channel is asked of Discord before connecting (and again
//! later while unknown). Proactive posts (check-ins, watches, follow-ups) go
//! through [`post`], which opens a new post when the target is a forum.

#[cfg(feature = "discord")]
pub mod api;
pub mod config;
#[cfg(feature = "discord")]
pub mod connection;
#[cfg(feature = "discord")]
mod handler;
#[cfg(feature = "discord")]
pub mod model;
#[cfg(feature = "discord")]
pub mod proactive;
#[cfg(feature = "discord")]
pub mod register;
#[cfg(feature = "discord")]
mod render;
#[cfg(feature = "discord")]
mod routing;

#[cfg(feature = "discord")]
mod source;
#[cfg(feature = "discord")]
pub use source::*;

use crate::core::conversation::Platform;
use crate::core::secrets::SecretEnv;

/// The bot token's variable.
pub const TOKEN_VAR: &str = "DISCORD_TOKEN";

/// Discord's credentials come from [`TOKEN_VAR`].
pub const SECRET_ENV: SecretEnv = SecretEnv {
    vars: &[TOKEN_VAR],
    prefix: None,
};

/// The platform, as core names it (stored rows, log lines).
impl Platform {
    pub const DISCORD: Platform = Platform::new("discord", "Discord", true);
}
