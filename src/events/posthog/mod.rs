//! PostHog event source: polls watched PostHog projects for error-tracking
//! issues that have become big (enough occurrences or affected users inside a
//! time window), runs a read-only triage agent once per such issue, and posts
//! the result to the watch's channel.
//!
//! API shapes come from PostHog's docs: "Error tracking API Reference",
//! `POST /api/projects/:project_id/error_tracking/query/issues/` ("List error
//! tracking issues with typed filters and compact aggregate counts", scope
//! `error_tracking:read`, paged with `limit`, `offset`, `hasMore` and
//! `nextOffset`), and "API: Rate limiting" (`429` with `Retry-After`).
//!
//! The list endpoint has no "at least N" filter, so each poll asks for the
//! issues ordered by occurrences, then by users, both descending, and reads
//! pages only while the last row still reaches the threshold: everything
//! after it is smaller. All HTTP goes through [`Transport`], so tests feed
//! fixture responses and never reach PostHog.
//!
//! [`Transport`]: crate::core::http::Transport
//!
//! `config` holds the `[posthog]` section and its checks, `api` the parsed
//! PostHog types, the rate-limit backoff and the HTTP client, `handler`
//! renders headers, prompts and the skipped notice
//! ([`crate::events::EventSource`]), and `dry_run` is the
//! `--poll-posthog-once` hook. The token and the source are here; core runs
//! the watches.

#[cfg(feature = "posthog")]
pub mod api;
pub mod config;
#[cfg(feature = "posthog")]
mod dry_run;
#[cfg(feature = "posthog")]
mod handler;

#[cfg(feature = "posthog")]
mod source;
pub use config::*;
#[cfg(feature = "posthog")]
pub use source::*;

use crate::core::secrets::SecretEnv;

/// The PostHog personal API key's variable.
pub const TOKEN_VAR: &str = "POSTHOG_API_KEY";

/// PostHog's credentials come from [`TOKEN_VAR`].
pub const SECRET_ENV: SecretEnv = SecretEnv {
    vars: &[TOKEN_VAR],
    prefix: None,
};

#[cfg(all(test, feature = "posthog"))]
mod tests;
