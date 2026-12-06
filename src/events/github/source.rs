//! The GitHub source and the `--poll-github-once` hook (built with the
//! `github` feature).

use std::collections::HashSet;

use anyhow::Context;
use chrono::{TimeDelta, Utc};

use super::*; // the module's submodules, config and credential variables
use crate::core::config::Config;

pub use super::api::*;
pub use super::handler::*;

/// The source that polls every `[[github.watch]]` entry; core runs it
/// ([`crate::core::poll::WatchLoop`]).
pub struct GithubSource {
    pub(super) gh: Box<dyn GhClient>,
    pub(super) watches: Vec<GithubWatch>,
}

impl GithubSource {
    pub fn new(config: &Config) -> Self {
        Self::with_client(
            Box::new(GhCli::new(config.github.command.clone())),
            config.github.watch.clone(),
        )
    }

    pub(super) fn with_client(gh: Box<dyn GhClient>, watches: Vec<GithubWatch>) -> Self {
        Self { gh, watches }
    }
}

/// One `[[github.watch]]` entry while it runs.
pub struct WatchedRepo {
    pub config: GithubWatch,
    /// The repository's default branch, asked once (when the watch has no
    /// `branches`) and kept for the watch's life.
    pub(super) default_branch: Option<String>,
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
