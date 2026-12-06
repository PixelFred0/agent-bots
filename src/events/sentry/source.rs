//! The Sentry source, its token and the `--poll-sentry-once` hook (built
//! with the `sentry` feature).

use std::collections::HashSet;
use std::sync::Arc;

use anyhow::{Context, bail};
use chrono::{TimeDelta, Utc};

use super::*; // the module's submodules, config and credential variables
use crate::core::config::Config;

pub use super::api::*;
pub use super::handler::*;

/// The token from `SENTRY_AUTH_TOKEN`, through `lookup` so tests need not
/// touch the process environment.
pub fn token_from_env(lookup: impl Fn(&str) -> Option<String>) -> anyhow::Result<String> {
    match lookup(TOKEN_VAR) {
        Some(token) if !token.trim().is_empty() => Ok(token.trim().to_string()),
        _ => bail!(
            "[[sentry.watch]] is configured but {} is not set; export a read-only Sentry \
             token in that variable (it is never read from the config file)",
            TOKEN_VAR
        ),
    }
}

/// The source that polls every `[[sentry.watch]]` entry; core runs it
/// ([`crate::core::poll::WatchLoop`]).
pub struct SentrySource {
    pub(super) client: SentryClient,
    pub(super) watches: Vec<SentryWatch>,
}

impl SentrySource {
    pub fn new(config: &Config, sentry_token: String) -> anyhow::Result<Self> {
        Ok(Self::with_client(
            client_for(config, sentry_token)?,
            config.sentry.watch.clone(),
        ))
    }

    pub(super) fn with_client(client: SentryClient, watches: Vec<SentryWatch>) -> Self {
        Self { client, watches }
    }
}

pub(super) fn client_for(config: &Config, token: String) -> anyhow::Result<SentryClient> {
    let base = validate_base_url(&config.sentry.base_url)?;
    Ok(SentryClient::new(Arc::new(real_transport(token)?), base))
}

/// Manual test hook (`--poll-sentry-once`): polls every watch once, treating
/// daemon start as 24 hours ago, prints what it would act on, starts no agent
/// runs and posts nothing.
pub async fn poll_once(config: &Config, token: String) -> anyhow::Result<()> {
    if config.sentry.watch.is_empty() {
        println!("No [[sentry.watch]] entries configured.");
        return Ok(());
    }
    let client = client_for(config, token)?;
    poll_once_with(config, &client).await
}

/// [`poll_once`] with the client given. It never opens the state store.
pub(super) async fn poll_once_with(config: &Config, client: &SentryClient) -> anyhow::Result<()> {
    let since = Utc::now() - TimeDelta::hours(24);
    for watch in &config.sentry.watch {
        let mut seen = HashSet::new();
        let issues = poll_watch(client, watch, since, &mut seen)
            .await
            .with_context(|| format!("polling {}", watch.name()))?;
        println!(
            "Watch {} -> {} (issues first seen since {}):",
            watch.name(),
            watch.destination(),
            since.to_rfc3339()
        );
        if issues.is_empty() {
            println!("  (no matching issues)");
        }
        for issue in &issues {
            println!(
                "  would act on: {}",
                issue_header(watch, issue, client.base())
            );
        }
    }
    Ok(())
}
