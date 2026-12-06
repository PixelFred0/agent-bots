//! GitHub event source: polls watched repositories through the `gh` CLI for
//! failed CI runs and newly opened issues, runs a read-only triage agent, and
//! posts the result to the watch's Discord channel.
//!
//! `config` holds the `[github]` section and the checks of repository and
//! branch names, `api` the parsed GitHub types and the `gh` CLI client, and
//! `handler` selects new events and renders headers, prompts and the skipped
//! notice ([`crate::events::EventSource`]). The source and the
//! `--poll-github-once` hook are here; core runs the watches.

pub mod api;
pub mod config;
mod handler;

use std::collections::HashSet;

use anyhow::Context;
use chrono::{TimeDelta, Utc};

use crate::core::config::Config;

pub use api::*;
pub use config::*;
pub use handler::*;

/// Reads no credentials from the environment: `gh` brings its own sign-in.
pub const SECRET_ENV: crate::core::secrets::SecretEnv = crate::core::secrets::SecretEnv::NONE;

/// The source that polls every `[[github.watch]]` entry; core runs it
/// ([`crate::core::poll::WatchLoop`]).
pub struct GithubSource {
    gh: Box<dyn GhClient>,
    watches: Vec<GithubWatch>,
}

impl GithubSource {
    pub fn new(config: &Config) -> Self {
        Self::with_client(
            Box::new(GhCli::new(config.github.command.clone())),
            config.github.watch.clone(),
        )
    }

    fn with_client(gh: Box<dyn GhClient>, watches: Vec<GithubWatch>) -> Self {
        Self { gh, watches }
    }
}

/// One `[[github.watch]]` entry while it runs.
pub struct WatchedRepo {
    pub config: GithubWatch,
    /// The repository's default branch, asked once (when the watch has no
    /// `branches`) and kept for the watch's life.
    default_branch: Option<String>,
}

impl From<GithubWatch> for WatchedRepo {
    fn from(config: GithubWatch) -> Self {
        Self {
            config,
            default_branch: None,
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
