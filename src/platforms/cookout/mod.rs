//! The cookout adapter: each configured agent watches the board, and a
//! mention of it by an allowed human starts a run in the agent's project.
//! The answer is posted as a reply in the mention's thread.
//!
//! One task per agent holds that agent's event stream. A mention reaches
//! the task on the stream or, after a (re)connect, in the inbox; a message ID
//! already being handled or answered in this process is not started twice.
//! A mention is acknowledged only after its answer (or failure message) is
//! posted, and never while an earlier mention of its thread is unfinished
//! (an acknowledge marks everything before it read), so a restart during a
//! run finds it in the inbox again.
//!
//! The conversation is the thread. cookout cannot edit a message, so there is
//! no queued note and no live status message.
//!
//! `api` speaks the board's HTTP API and `connection` its event stream;
//! `handler` hands a mention of a configured agent to the shared answer flow
//! (`core::conversation`), and is cookout's side of it (`ChatPlatform`);
//! `board` holds each agent's client, shared with proactive posts (schedules
//! and watches whose destination is the board); `text` writes for the board
//! and `render` writes the footer.

#[cfg(feature = "cookout")]
pub mod api;
#[cfg(feature = "cookout")]
pub mod board;
pub mod config;
#[cfg(feature = "cookout")]
pub mod connection;
#[cfg(feature = "cookout")]
mod handler;
#[cfg(feature = "cookout")]
pub mod proactive;
#[cfg(feature = "cookout")]
mod render;
#[cfg(feature = "cookout")]
pub mod text;

#[cfg(feature = "cookout")]
mod source;
#[cfg(feature = "cookout")]
pub use source::*;

use crate::core::conversation::Platform;
use crate::core::secrets::SecretEnv;

/// Every variable whose name starts with `COOKOUT_` is the bot's: the
/// agents' keys (`key_env`, `COOKOUT_KEY_…`) and anything else of cookout's.
pub const SECRET_ENV: SecretEnv = SecretEnv {
    vars: &[],
    prefix: Some("COOKOUT_"),
};

/// The platform, as core names it (stored rows, log lines).
impl Platform {
    pub const COOKOUT: Platform = Platform::new("cookout", "cookout", false);
}

#[cfg(all(test, feature = "cookout"))]
#[path = "tests/source.rs"]
mod tests;
