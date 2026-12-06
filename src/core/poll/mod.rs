//! Shared pieces of the polling event sources (GitHub, Sentry, PostHog): the
//! after-start/seen-once selection, the rolling-hour run budget, the
//! poll-health notice, the loop body that starts each event's run and posts
//! the result, and the state a watch keeps in the store across restarts
//! ([`WatchState`]).
//!
//! `event_source` holds the trait a source implements ([`EventSource`]),
//! `watch_loop` the loop core runs it on ([`WatchLoop`]), `budget` the run
//! budget, and `watch_store` the seen events and the state a watch keeps in
//! the store.

mod budget;
mod event_source;
mod watch_loop;
mod watch_store;

use std::collections::HashSet;
use std::hash::Hash;

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};

use crate::core::config::Destination;
use crate::core::conversation::Route;
use crate::core::proactive::{Message, Outcome, ProactiveRunner, Rich};
use crate::core::untrusted::defuse_bot_markers;

pub use budget::*;
pub use event_source::*;
pub use watch_loop::*;
pub use watch_store::*;

/// How long consecutive poll failures must persist before one notice is posted.
pub const FAILURE_NOTICE_AFTER: TimeDelta = TimeDelta::minutes(30);

/// Maximum skipped events listed in a single rate-limit notice.
pub const MAX_SKIPPED_LINKS: usize = 10;

/// Parses and checks a source's `base_url` (named `key` in errors):
/// `https://` with a host and nothing else (no credentials, path, query or
/// fragment).
pub fn validate_base_url(text: &str, key: &str) -> anyhow::Result<reqwest::Url> {
    use anyhow::{Context, bail};
    let url = reqwest::Url::parse(text.trim_end_matches('/'))
        .with_context(|| format!("{key} `{text}` is not a URL"))?;
    if url.scheme() != "https" {
        bail!("{key} `{text}` must start with https://");
    }
    if url.host_str().is_none_or(str::is_empty)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        bail!("{key} `{text}` must be just https://host (no credentials, path or query)");
    }
    Ok(url)
}

/// Selects items created strictly after `started_at` that pass `keep` and
/// have not been seen yet, oldest first, and marks them seen.
pub fn select_new<T: Clone, K: Hash + Eq + Ord + Copy>(
    items: &[T],
    started_at: DateTime<Utc>,
    seen: &mut HashSet<K>,
    created_at: impl Fn(&T) -> DateTime<Utc>,
    key: impl Fn(&T) -> K,
    keep: impl Fn(&T) -> bool,
) -> Vec<T> {
    let mut selected: Vec<T> = items
        .iter()
        .filter(|item| created_at(item) > started_at && keep(item) && !seen.contains(&key(item)))
        .cloned()
        .collect();
    selected.sort_by_key(|item| (created_at(item), key(item)));
    // The same item listed twice in one poll is still acted on once.
    selected.retain(|item| seen.insert(key(item)));
    selected
}

/// Tracks consecutive poll failures for one watch so the channel gets at most
/// one notice after polling has been failing for more than 30 minutes, and not
/// again until a poll succeeds.
#[derive(Debug, Default)]
pub struct PollHealth {
    failing_since: Option<DateTime<Utc>>,
    notified: bool,
}

impl PollHealth {
    pub fn on_success(&mut self) {
        self.failing_since = None;
        self.notified = false;
    }

    /// Records a poll failure at `now`. Returns `true` if a failure notice
    /// should be posted to the channel now.
    pub fn on_failure(&mut self, now: DateTime<Utc>) -> bool {
        let since = *self.failing_since.get_or_insert(now);
        if !self.notified && now - since > FAILURE_NOTICE_AFTER {
            self.notified = true;
            true
        } else {
            false
        }
    }
}

/// Renders one summary message for skipped events: the first line, up to
/// [`MAX_SKIPPED_LINKS`] item lines (already sanitized by the caller), and a
/// count of the rest.
pub fn skipped_events_message(first_line: Rich, items: &[Rich]) -> Rich {
    let mut message = first_line;
    for item in items.iter().take(MAX_SKIPPED_LINKS) {
        message = message.text("\n").append(item.clone());
    }
    if items.len() > MAX_SKIPPED_LINKS {
        message = message.text(format!("\n…and {} more.", items.len() - MAX_SKIPPED_LINKS));
    }
    message
}

/// Where a polling source posts its messages; the Discord and Slack clients
/// in the daemon, a recorder in tests.
#[async_trait]
pub trait Poster: Send + Sync {
    async fn post(&self, destination: &Destination, label: &str, message: &Message);
}

#[async_trait]
impl Poster for ProactiveRunner {
    async fn post(&self, destination: &Destination, label: &str, message: &Message) {
        ProactiveRunner::post(self, destination, label, message).await;
    }
}

/// What a polling source does with its events: name one for the log, run
/// its triage, and render the notice for events the cap skipped.
#[async_trait]
pub trait EventHandler<E: Sync>: Sync {
    fn describe(&self, event: &E) -> String;
    async fn triage(&self, event: &E) -> Outcome;
    fn skipped_notice(&self, skipped: &[E]) -> Rich;
    /// Whether the target still resolves to the route the batch started
    /// with, asked right before each run.
    async fn ready(&self) -> bool {
        true
    }
}

/// Resolves a watch's target again before each event's run: a registered
/// channel can be removed or re-registered while earlier runs execute.
#[async_trait]
pub trait Recheck: Sync {
    async fn still_valid(&self, route: &(dyn Route + Sync)) -> bool;
}

/// Starts one run per event (charging `budget` at the moment each run
/// starts), posts each result unless it is silent, and posts one notice for
/// the events the cap skipped.
#[cfg(test)]
pub async fn act_on_events<E: Send + Sync>(
    events: Vec<E>,
    budget: &mut RunBudget,
    max_runs_per_hour: usize,
    handler: &dyn EventHandler<E>,
    poster: &dyn Poster,
    destination: &Destination,
    label: &str,
) {
    let _ = act_on_events_at(
        events,
        budget,
        None,
        &|_| String::new(),
        &Utc::now,
        max_runs_per_hour,
        handler,
        poster,
        destination,
        label,
    )
    .await;
}

/// [`act_on_events`] with the clock given and, when there is a `store`, each
/// event written to it as seen (by `stored_key`): together with its charge at
/// the moment its run starts, and for the skipped ones once their notice is
/// posted. A crash part-way leaves the events not yet started unseen.
/// Returns the events not run because the target no longer resolved
/// ([`EventHandler::ready`]): neither run, stored as seen nor listed.
#[allow(clippy::too_many_arguments)]
pub async fn act_on_events_at<E: Send + Sync>(
    events: Vec<E>,
    budget: &mut RunBudget,
    store: Option<&WatchStore>,
    stored_key: &(dyn Fn(&E) -> String + Sync),
    now: &(dyn Fn() -> DateTime<Utc> + Sync),
    max_runs_per_hour: usize,
    handler: &dyn EventHandler<E>,
    poster: &dyn Poster,
    destination: &Destination,
    label: &str,
) -> Vec<E> {
    let mut unrun = Vec::new();
    let (to_run, mut skipped) = partition_by_budget(events, budget, now());
    for event in to_run {
        // Re-check and charge the rolling-hour budget at the moment each run
        // actually starts, so earlier runs' durations do not let more than
        // max_runs_per_hour starts fall into a single rolling hour.
        if !unrun.is_empty() || !handler.ready().await {
            unrun.push(event);
            continue;
        }
        let started = now();
        if !budget.try_acquire(started) {
            skipped.push(event);
            continue;
        }
        if let Some(store) = store {
            store.record_start(stored_key(&event), started).await;
        }
        eprintln!("{label}: acting on {}", handler.describe(&event));
        match handler.triage(&event).await {
            Outcome::Silent => eprintln!("{label}: nothing to report"),
            Outcome::Report(message) | Outcome::Failed(message) => {
                poster.post(destination, label, &message).await;
            }
        }
    }
    if !skipped.is_empty() {
        eprintln!(
            "{label}: skipped {} event(s) after hitting cap of {max_runs_per_hour} runs/hour",
            skipped.len(),
        );
        let notice = Message::notice(&handler.skipped_notice(&skipped));
        poster.post(destination, label, &notice).await;
        if let Some(store) = store {
            let ids = skipped.iter().map(stored_key).collect();
            store.record_seen_ids(ids, now()).await;
        }
    }
    if !unrun.is_empty() {
        eprintln!(
            "{label}: the target changed; {} event(s) left for a later poll",
            unrun.len()
        );
    }
    unrun
}

/// Logs a failed poll and, once it has been failing for over 30 minutes,
/// posts one notice saying `what` (for example "GitHub polling for `o/n`")
/// is failing.
pub async fn report_poll_failure(
    health: &mut PollHealth,
    poster: &dyn Poster,
    destination: &Destination,
    label: &str,
    what: Rich,
    err: &anyhow::Error,
) {
    eprintln!("{label}: poll failed: {err:#}");
    if health.on_failure(Utc::now()) {
        let notice = Rich::new()
            .text("⚠️ ")
            .append(what)
            .text(" has been failing for over 30 minutes:\n")
            .text(defuse_bot_markers(&err.to_string()));
        poster
            .post(destination, label, &Message::notice(&notice))
            .await;
    }
}

/// How an event key is written to and read back from the store.
pub trait StoredKey: Sized {
    fn to_stored(&self) -> String;
    fn from_stored(text: &str) -> Option<Self>;
}

impl StoredKey for u64 {
    fn to_stored(&self) -> String {
        self.to_string()
    }
    fn from_stored(text: &str) -> Option<Self> {
        text.parse().ok()
    }
}

#[cfg(test)]
#[path = "tests/events.rs"]
mod tests;
