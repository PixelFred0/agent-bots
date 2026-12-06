//! Sentry event source: polls watched Sentry projects through Sentry's REST
//! API for new unresolved issues, runs a read-only triage agent, and posts the
//! result to the watch's Discord channel.
//!
//! API shapes come from Sentry's docs: "List an Organization's Issues"
//! (`GET /api/0/organizations/{org}/issues/`), "Retrieve an Issue Event"
//! (`.../issues/{issue_id}/events/latest/`), "Pagination" (cursors in the
//! `Link` header) and "Rate Limits" (`X-Sentry-Rate-Limit-*` headers).
//!
//! `config` holds the `[sentry]` section and its checks, `api` the parsed
//! Sentry types, the rate-limit backoff and the HTTP client, and `handler`
//! selects new issues and renders headers, prompts and the skipped notice
//! ([`crate::events::EventSource`]). The token, the source and the
//! `--poll-sentry-once` hook are here; core runs the watches. All HTTP goes
//! through [`Transport`], so tests feed fixture responses and never reach
//! Sentry.
//!
//! [`Transport`]: crate::core::http::Transport

#[cfg(feature = "sentry")]
pub mod api;
pub mod config;
#[cfg(feature = "sentry")]
mod handler;

#[cfg(feature = "sentry")]
mod source;
pub use config::*;
#[cfg(feature = "sentry")]
pub use source::*;

use crate::core::secrets::SecretEnv;

/// The Sentry API token's variable.
pub const TOKEN_VAR: &str = "SENTRY_AUTH_TOKEN";

/// Sentry's credentials come from [`TOKEN_VAR`].
pub const SECRET_ENV: SecretEnv = SecretEnv {
    vars: &[TOKEN_VAR],
    prefix: None,
};

#[cfg(all(test, feature = "sentry"))]
mod tests;
