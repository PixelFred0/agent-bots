//! What a polling event source implements ([`EventSource`]): it polls its
//! service and words what it found. Core runs it ([`super::WatchLoop`]).

use std::hash::Hash;

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use super::StoredKey;
use crate::core::config::Destination;
use crate::core::proactive::Rich;

/// One polling event source (GitHub, Sentry, PostHog).
///
/// A source never sees an executor, a route or the read-only check. Core
/// owns the loop: the per-watch timer, the seen events and their store, the
/// run budget and the skipped-events notice, resolving the watch's target
/// for an event run (read-only, checked again before each run), and the
/// job, which runs in the route's project with no worktree and no
/// conversation to continue.
#[async_trait]
pub trait EventSource: Send + Sync + 'static {
    /// The store namespace and the first word of the log label
    /// (`"sentry"`).
    const NAME: &'static str;
    /// The source in the poll-failure notice (`"Sentry"`).
    const TITLE: &'static str;
    /// Whether a watch's first poll ever only records what it finds, with
    /// no runs: for a source whose events are not new things but things that
    /// became big, so a new watch does not report everything already big in
    /// bulk. Such a source may ignore `since` in [`Self::poll`].
    const BASELINE_FIRST_POLL: bool = false;

    /// One watch from the source's config section.
    type Watch: Send + Sync + 'static;
    /// Cloned only for the skipped-events notice.
    type Event: Clone + Send + Sync + 'static;
    /// What makes an event the same one in a later poll or after a restart.
    type Key: StoredKey + Hash + Eq + Clone + Send + Sync + 'static;

    /// The watches in the source's config section.
    fn watches(&self) -> Vec<Self::Watch>;

    /// What core needs to run `watch`.
    fn settings(&self, watch: &Self::Watch) -> WatchSettings;

    /// The watch's events that are new at `since`, in the order to run
    /// them.
    ///
    /// Which events are eligible and their order are the source's: core
    /// neither filters by time nor sorts. It drops the events already seen
    /// and those listed twice (keeping the first), then runs the rest in the
    /// order given until the run budget is spent, so the budget goes to the
    /// first ones. Sentry lists issues first seen after `since`, oldest
    /// first; GitHub failed CI attempts by when they failed, then opened
    /// issues, each oldest first; PostHog every issue big now, biggest first
    /// ([`Self::BASELINE_FIRST_POLL`]). `watch` may keep what the source
    /// caches between polls.
    async fn poll(
        &self,
        watch: &mut Self::Watch,
        since: DateTime<Utc>,
    ) -> anyhow::Result<Vec<Self::Event>>;

    fn key(event: &Self::Event) -> Self::Key;

    /// One event for the log, such as `issue 42`.
    fn describe(event: &Self::Event) -> String;

    /// What to ask the agent about `event` and how to head its answer.
    async fn job(&self, watch: &Self::Watch, event: &Self::Event) -> EventJob;

    /// The notice for the events the run budget skipped.
    fn skipped_notice(&self, watch: &Self::Watch, skipped: &[Self::Event]) -> Rich;
}

/// What core needs to know about one watch.
#[derive(Debug, Clone)]
pub struct WatchSettings {
    /// The watch in logs and notices, such as `org/project`.
    pub name: String,
    /// The watch's key in the store, built from validated config values
    /// only, never from response text.
    pub store_key: String,
    /// Where the results go, and so which route runs the jobs.
    pub destination: Destination,
    pub poll_secs: u64,
    pub max_runs_per_hour: usize,
    /// What the watch looks for, for the startup log line.
    pub looks_for: String,
}

/// The source's part of one event's run. It holds no project, executor,
/// worktree or conversation: core takes those from the resolved route.
#[derive(Debug, Clone)]
pub struct EventJob {
    /// The prompt; text from the event (strangers' text) sits only inside
    /// the source's untrusted-data delimiters, escaped by
    /// [`crate::core::untrusted::UntrustedBlock`].
    pub prompt: String,
    /// The run's title.
    pub title: String,
    /// Heads the posted answer.
    pub header: Rich,
    /// Heads the posted error when the run fails.
    pub failed_header: Rich,
}
