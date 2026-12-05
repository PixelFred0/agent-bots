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
//! selects new issues, renders headers, prompts and the skipped notice, and
//! runs triage, and `dry_run` is the `--poll-posthog-once` hook. The token and
//! the source loop are here.

pub mod api;
pub mod config;
mod dry_run;
mod handler;

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use async_trait::async_trait;
use chrono::Utc;
use tokio::task::JoinSet;

use crate::config::Config;
use crate::conversation::Route;
use crate::executor;
use crate::poll::{PollHealth, WatchState, WatchStore};
use crate::source::{self, Presence, ProactiveRunner, Source};
use crate::store::Store;

pub use api::*;
pub use config::*;
pub use dry_run::*;
pub use handler::*;

/// The key from `POSTHOG_API_KEY`, through `lookup` so tests need not touch
/// the process environment.
pub fn token_from_env(lookup: impl Fn(&str) -> Option<String>) -> anyhow::Result<String> {
    match lookup(executor::POSTHOG_API_KEY_VAR) {
        Some(token) if !token.trim().is_empty() => Ok(token.trim().to_string()),
        _ => bail!(
            "[[posthog.watch]] is configured but {} is not set; export a PostHog personal API \
             key with the read-only scope error_tracking:read in that variable (it is never read \
             from the config file)",
            executor::POSTHOG_API_KEY_VAR
        ),
    }
}

/// The source that polls every `[[posthog.watch]]` entry.
pub struct PosthogSource {
    proactive: Arc<ProactiveRunner>,
    client: Arc<PosthogClient>,
    store: Arc<Store>,
}

impl PosthogSource {
    pub fn new(
        proactive: Arc<ProactiveRunner>,
        token: String,
        store: Arc<Store>,
    ) -> anyhow::Result<Self> {
        let client = Arc::new(client_for(&proactive.config, token)?);
        Ok(Self {
            proactive,
            client,
            store,
        })
    }

    async fn follow_watch(
        proactive: Arc<ProactiveRunner>,
        client: Arc<PosthogClient>,
        store: Arc<Store>,
        watch: PosthogWatch,
    ) -> anyhow::Result<()> {
        let label = format!("posthog {}", watch.name());
        let store = WatchStore::new(store, "posthog", watch_key(&watch), label.clone());
        let mut state =
            WatchState::start_lazy(Some(store), watch.max_runs_per_hour, Utc::now()).await;
        let mut health = PollHealth::default();
        let interval = Duration::from_secs(watch.poll_secs);

        eprintln!(
            "{label}: polling every {}s for issues with {} occurrences or {} users in {}h \
             (cap {} runs/hour){}",
            watch.poll_secs,
            watch.min_occurrences,
            watch.min_users,
            watch.window_hours,
            watch.max_runs_per_hour,
            if state.has_polled() {
                ""
            } else {
                "; the first poll records issues already that big without a run"
            }
        );

        let destination = watch.destination();
        let mut presence = Presence::default();
        proactive
            .target_for(&destination, &label, true, &mut presence)
            .await;
        loop {
            tokio::time::sleep(interval).await;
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
impl Source for PosthogSource {
    fn name(&self) -> &'static str {
        "posthog"
    }

    async fn run(self: Box<Self>) -> anyhow::Result<()> {
        let mut loops = JoinSet::new();
        for watch in self.proactive.config.posthog_watches().to_vec() {
            let proactive = self.proactive.clone();
            let client = self.client.clone();
            let store = self.store.clone();
            loops.spawn(async move { Self::follow_watch(proactive, client, store, watch).await });
        }
        match loops.join_next().await {
            Some(ended) => ended.context("a posthog watch loop crashed")?,
            None => std::future::pending().await,
        }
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
