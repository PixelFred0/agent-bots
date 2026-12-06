//! The PostHog source and its key (built with the `posthog` feature).

use std::sync::Arc;

use anyhow::{Context, bail};

use super::*; // the module's submodules, config and credential variables
use crate::core::config::Config;

pub use super::api::*;
pub use super::dry_run::*;
pub use super::handler::*;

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
    pub(super) client: PosthogClient,
    pub(super) watches: Vec<PosthogWatch>,
}

impl PosthogSource {
    pub fn new(config: &Config, token: String) -> anyhow::Result<Self> {
        Ok(Self::with_client(
            client_for(config, token)?,
            config.posthog_watches().to_vec(),
        ))
    }

    pub(super) fn with_client(client: PosthogClient, watches: Vec<PosthogWatch>) -> Self {
        Self { client, watches }
    }
}

pub(super) fn client_for(config: &Config, token: String) -> anyhow::Result<PosthogClient> {
    let base_url = config
        .posthog
        .as_ref()
        .map(|p| p.base_url.as_str())
        .context("[posthog] is not configured")?;
    let base = validate_base_url(base_url)?;
    Ok(PosthogClient::new(Arc::new(real_transport(token)?), base))
}
