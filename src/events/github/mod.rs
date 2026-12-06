//! GitHub event source: polls watched repositories through the `gh` CLI for
//! failed CI runs and newly opened issues, runs a read-only triage agent, and
//! posts the result to the watch's Discord channel.
//!
//! `config` holds the `[github]` section and the checks of repository and
//! branch names, `api` the parsed GitHub types and the `gh` CLI client, and
//! `handler` selects new events and renders headers, prompts and the skipped
//! notice ([`crate::events::EventSource`]). The source and the
//! `--poll-github-once` hook are here; core runs the watches.

#[cfg(feature = "github")]
pub mod api;
pub mod config;
#[cfg(feature = "github")]
mod handler;

#[cfg(feature = "github")]
mod source;
pub use config::*;
#[cfg(feature = "github")]
pub use source::*;

/// Reads no credentials from the environment: `gh` brings its own sign-in.
pub const SECRET_ENV: crate::core::secrets::SecretEnv = crate::core::secrets::SecretEnv::NONE;

#[cfg(all(test, feature = "github"))]
mod tests;
