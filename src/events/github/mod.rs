//! GitHub event source: polls watched repositories through the `gh` CLI for
//! failed CI runs and newly opened issues, runs a read-only triage agent, and
//! posts the result to the watch's Discord channel.
//!
//! `config` holds the `[github]` section and the checks of repository and
//! branch names, `api` the parsed GitHub types and the `gh` CLI client, and
//! `handler` selects new events, renders headers, prompts and the skipped
//! notice, and runs triage. The source loop and the `--poll-github-once` hook
//! are here.

pub mod api;
pub mod config;
mod handler;

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use async_trait::async_trait;
use chrono::{TimeDelta, Utc};
use tokio::task::JoinSet;

use crate::config::Config;
use crate::conversation::Route;
use crate::poll::{PollHealth, WatchState, WatchStore};
use crate::source::{self, Presence, ProactiveRunner, Source};
use crate::store::Store;

pub use api::*;
pub use config::*;
pub use handler::*;

/// The source that polls every `[[github.watch]]` entry.
pub struct GithubSource {
    proactive: Arc<ProactiveRunner>,
    gh: Arc<dyn GhClient>,
    store: Arc<Store>,
}

impl GithubSource {
    pub fn new(proactive: Arc<ProactiveRunner>, store: Arc<Store>) -> Self {
        let gh = Arc::new(GhCli::new(proactive.config.github.command.clone()));
        Self {
            proactive,
            gh,
            store,
        }
    }

    async fn follow_watch(
        proactive: Arc<ProactiveRunner>,
        gh: Arc<dyn GhClient>,
        store: Arc<Store>,
        watch: GithubWatch,
    ) -> anyhow::Result<()> {
        let label = format!("github {}", watch.repo);
        // The repo is validated config, never response text.
        let store = WatchStore::new(store, "github", watch.repo.clone(), label.clone());
        let mut state = WatchState::start(Some(store), watch.max_runs_per_hour, Utc::now()).await;
        let mut health = PollHealth::default();
        let mut cached_default_branch = None;
        let interval = Duration::from_secs(watch.poll_secs);

        eprintln!(
            "{label}: polling every {}s for {:?} (cap {} runs/hour), events since {}",
            watch.poll_secs,
            watch.events,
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
                gh.as_ref(),
                &watch,
                &mut state,
                &mut health,
                &mut cached_default_branch,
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
impl Source for GithubSource {
    fn name(&self) -> &'static str {
        "github"
    }

    async fn run(self: Box<Self>) -> anyhow::Result<()> {
        let mut loops = JoinSet::new();
        for watch in self.proactive.config.github.watch.clone() {
            let proactive = self.proactive.clone();
            let gh = self.gh.clone();
            let store = self.store.clone();
            loops.spawn(async move { Self::follow_watch(proactive, gh, store, watch).await });
        }
        match loops.join_next().await {
            Some(ended) => ended.context("a github watch loop crashed")?,
            None => std::future::pending().await,
        }
    }
}

/// Manual test hook (`--poll-github-once`): polls every watch once using a
/// 24-hour lookback window, prints what it would act on, starts no agent runs
/// and posts nothing.
pub async fn poll_once(config: &Config) -> anyhow::Result<()> {
    if config.github.watch.is_empty() {
        println!("No [[github.watch]] entries configured.");
        return Ok(());
    }
    let since = Utc::now() - TimeDelta::hours(24);
    let gh = GhCli::new(config.github.command.clone());

    for watch in &config.github.watch {
        let mut seen = HashSet::new();
        let mut cached_default_branch = None;
        let events = poll_watch_events(&gh, watch, since, &mut seen, &mut cached_default_branch)
            .await
            .with_context(|| format!("polling {}", watch.repo))?;

        println!(
            "Watch {} -> {} (events since {}):",
            watch.repo,
            watch.destination(),
            since.to_rfc3339()
        );
        if events.is_empty() {
            println!("  (no matching events)");
        } else {
            for event in &events {
                match event {
                    GithubEvent::CiFailure(run) => {
                        println!("  would act on: {}", ci_failure_header(&watch.repo, run));
                    }
                    GithubEvent::IssueOpened(issue) => {
                        println!(
                            "  would act on: {}",
                            issue_opened_header(&watch.repo, issue)
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
