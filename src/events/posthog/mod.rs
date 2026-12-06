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

pub mod api;
pub mod config;
mod dry_run;
mod handler;

use std::sync::Arc;

use anyhow::{Context, bail};

use crate::core::config::Config;
use crate::core::secrets::SecretEnv;

pub use api::*;
pub use config::*;
pub use dry_run::*;
pub use handler::*;

/// The PostHog personal API key's variable.
pub const TOKEN_VAR: &str = "POSTHOG_API_KEY";

/// PostHog's credentials come from [`TOKEN_VAR`].
pub const SECRET_ENV: SecretEnv = SecretEnv {
    vars: &[TOKEN_VAR],
    prefix: None,
};

/// The key from `POSTHOG_API_KEY`, through `lookup` so tests need not touch
/// the process environment.
pub fn token_from_env(lookup: impl Fn(&str) -> Option<String>) -> anyhow::Result<String> {
    match lookup(TOKEN_VAR) {
        Some(token) if !token.trim().is_empty() => Ok(token.trim().to_string()),
        _ => bail!(
            "[[posthog.watch]] is configured but {} is not set; export a PostHog personal API \
             key with the read-only scope error_tracking:read in that variable (it is never read \
             from the config file)",
            TOKEN_VAR
        ),
    }
}

/// The source that polls every `[[posthog.watch]]` entry; core runs it
/// ([`crate::core::poll::WatchLoop`]).
pub struct PosthogSource {
    client: PosthogClient,
    watches: Vec<PosthogWatch>,
}

impl PosthogSource {
    pub fn new(config: &Config, token: String) -> anyhow::Result<Self> {
        Ok(Self::with_client(
            client_for(config, token)?,
            config.posthog_watches().to_vec(),
        ))
    }

    fn with_client(client: PosthogClient, watches: Vec<PosthogWatch>) -> Self {
        Self { client, watches }
    }
}

fn client_for(config: &Config, token: String) -> anyhow::Result<PosthogClient> {
    let base_url = config
        .posthog
        .as_ref()
        .map(|p| p.base_url.as_str())
        .context("[posthog] is not configured")?;
    let base = validate_base_url(base_url)?;
    Ok(PosthogClient::new(Arc::new(real_transport(token)?), base))
}

#[cfg(test)]
mod tests;
