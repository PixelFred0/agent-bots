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
//! selects new issues, renders headers, prompts and the skipped notice, and
//! runs triage. The token, the source loop and the `--poll-sentry-once` hook
//! are here. All HTTP goes through [`Transport`], so tests feed fixture
//! responses and never reach Sentry.
//!
//! [`Transport`]: crate::core::http::Transport

pub mod api;
pub mod config;
mod handler;

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use async_trait::async_trait;
use chrono::{TimeDelta, Utc};
use tokio::task::JoinSet;

use crate::config::Config;
use crate::conversation::Route;
use crate::executor;
use crate::poll::{PollHealth, WatchState, WatchStore};
use crate::source::{self, Presence, ProactiveRunner, Source};
use crate::store::Store;

pub use api::*;
pub use config::*;
pub use handler::*;

/// The token from `SENTRY_AUTH_TOKEN`, through `lookup` so tests need not
/// touch the process environment.
pub fn token_from_env(lookup: impl Fn(&str) -> Option<String>) -> anyhow::Result<String> {
    match lookup(executor::SENTRY_AUTH_TOKEN_VAR) {
        Some(token) if !token.trim().is_empty() => Ok(token.trim().to_string()),
        _ => bail!(
            "[[sentry.watch]] is configured but {} is not set; export a read-only Sentry \
             token in that variable (it is never read from the config file)",
            executor::SENTRY_AUTH_TOKEN_VAR
        ),
    }
}

/// The source that polls every `[[sentry.watch]]` entry.
pub struct SentrySource {
    proactive: Arc<ProactiveRunner>,
    client: Arc<SentryClient>,
    store: Arc<Store>,
}

impl SentrySource {
    pub fn new(
        proactive: Arc<ProactiveRunner>,
        sentry_token: String,
        store: Arc<Store>,
    ) -> anyhow::Result<Self> {
        let client = Arc::new(client_for(&proactive.config, sentry_token)?);
        Ok(Self {
            proactive,
            client,
            store,
        })
    }

    async fn follow_watch(
        proactive: Arc<ProactiveRunner>,
        client: Arc<SentryClient>,
        store: Arc<Store>,
        watch: SentryWatch,
    ) -> anyhow::Result<()> {
        let label = format!("sentry {}", watch.name());
        let store = WatchStore::new(store, "sentry", watch_key(&watch), label.clone());
        let mut state = WatchState::start(Some(store), watch.max_runs_per_hour, Utc::now()).await;
        let mut health = PollHealth::default();
        let interval = Duration::from_secs(watch.poll_secs);

        eprintln!(
            "{label}: polling every {}s for new issues at level {} or above (cap {} runs/hour), \
             issues since {}",
            watch.poll_secs,
            watch.min_level.as_str(),
            watch.max_runs_per_hour,
            state.since(Utc::now()).to_rfc3339()
        );

        let destination = watch.destination();
        let mut presence = Presence::default();
        // Says at startup when the target is not there yet (issue #17).
        proactive
            .target_for(&destination, &label, true, &mut presence)
            .await;
        loop {
            tokio::time::sleep(interval).await;
            // Idle while the target is missing or refused: nothing is polled,
            // so the watch resumes from its cutoff once the channel is back.
            let Some(target) = proactive
                .target_for(&destination, &label, true, &mut presence)
                .await
            else {
                continue;
            };
            let executor = proactive.executor(target.route.executor())?.clone();
            poll_and_act(
                &client,
                &watch,
                &mut state,
                &mut health,
                &Utc::now,
                || Ok((&target.route as &(dyn Route + Sync), executor.as_ref())),
                proactive.as_ref(),
                &destination,
                Some(&source::TargetRecheck {
                    runner: proactive.as_ref(),
                    destination: &destination,
                    label: &label,
                }),
            )
            .await?;
        }
    }
}

#[async_trait]
impl Source for SentrySource {
    fn name(&self) -> &'static str {
        "sentry"
    }

    async fn run(self: Box<Self>) -> anyhow::Result<()> {
        let mut loops = JoinSet::new();
        for watch in self.proactive.config.sentry.watch.clone() {
            let proactive = self.proactive.clone();
            let client = self.client.clone();
            let store = self.store.clone();
            loops.spawn(async move { Self::follow_watch(proactive, client, store, watch).await });
        }
        match loops.join_next().await {
            Some(ended) => ended.context("a sentry watch loop crashed")?,
            None => std::future::pending().await,
        }
    }
}

fn client_for(config: &Config, token: String) -> anyhow::Result<SentryClient> {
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
async fn poll_once_with(config: &Config, client: &SentryClient) -> anyhow::Result<()> {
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

#[cfg(test)]
mod tests;
