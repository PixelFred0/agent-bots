//! The chat platforms: where messages come from and answers go.
//!
//! A platform implements [`ChatPlatform`] (it lives in core, beside the
//! answer flow that drives it, so core never depends on a platform) and runs
//! its connection as a [`crate::core::proactive::Source`]. Slack does; cookout and
//! Discord still run their own copy of the flow.

pub mod cookout;
pub mod discord;
pub mod slack;

pub use crate::core::conversation::ChatPlatform;

use crate::core::secrets::SecretEnv;

/// What each platform reads its credentials from. One entry per platform.
pub const SECRET_ENV: &[SecretEnv] = &[discord::SECRET_ENV, slack::SECRET_ENV, cookout::SECRET_ENV];
