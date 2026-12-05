//! The one loop every [`EventSource`] runs on: a task per watch that polls on
//! its timer, drops events already seen, records the rest, resolves the
//! watch's target for an event run, and runs each new event's job there
//! under the run budget, checking the target again before each run.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::task::JoinSet;

use super::{
    EventHandler, EventSource, PollHealth, Poster, Recheck, StoredKey, WatchSettings, WatchState,
    WatchStore, act_on_events_at, report_poll_failure,
};
use crate::conversation::Route;
use crate::executor::{Executor, Job};
use crate::source::{
    Outcome, Presence, ProactiveRunner, Rich, Source, Target, TargetRecheck, TargetRoute,
    run_proactive_job,
};
use crate::store::Store;

/// Runs every watch of one event source, each in its own task.
pub struct WatchLoop<S> {
    source: Arc<S>,
    proactive: Arc<ProactiveRunner>,
    store: Arc<Store>,
}

impl<S: EventSource> WatchLoop<S> {
    pub fn new(source: S, proactive: Arc<ProactiveRunner>, store: Arc<Store>) -> Self {
        Self {
            source: Arc::new(source),
            proactive,
            store,
        }
    }
}

#[async_trait]
impl<S: EventSource> Source for WatchLoop<S> {
    fn name(&self) -> &'static str {
        S::NAME
    }

    async fn run(self: Box<Self>) -> anyhow::Result<()> {
        let mut loops = JoinSet::new();
        for watch in self.source.watches() {
            let source = self.source.clone();
            let proactive = self.proactive.clone();
            let store = self.store.clone();
            loops.spawn(async move { follow_watch(source, proactive, store, watch).await });
        }
        match loops.join_next().await {
            Some(ended) => ended.with_context(|| format!("a {} watch loop crashed", S::NAME))?,
            None => std::future::pending().await,
        }
    }
}

async fn follow_watch<S: EventSource>(
    source: Arc<S>,
    proactive: Arc<ProactiveRunner>,
    store: Arc<Store>,
    watch: S::Watch,
) -> anyhow::Result<()> {
    let mut watcher = Watcher::start(source.as_ref(), watch, Some(store), Utc::now()).await;
    // Says at startup when the target is not there yet (issue #17).
    watcher.target(&proactive).await;
    let interval = Duration::from_secs(watcher.settings.poll_secs);
    loop {
        tokio::time::sleep(interval).await;
        watcher
            .tick(source.as_ref(), &proactive, proactive.as_ref(), &Utc::now)
            .await?;
    }
}

/// One watch between polls: what it has seen, its budget, its poll health
/// and what it last knew about its target.
pub struct Watcher<S: EventSource> {
    watch: S::Watch,
    settings: WatchSettings,
    label: String,
    state: WatchState<S::Key>,
    health: PollHealth,
    presence: Presence,
}

impl<S: EventSource> Watcher<S> {
    /// Loads the watch's state from `store` (none: in memory only) and logs
    /// what it polls for.
    pub async fn start(
        source: &S,
        watch: S::Watch,
        store: Option<Arc<Store>>,
        now: DateTime<Utc>,
    ) -> Self {
        let settings = source.settings(&watch);
        let label = format!("{} {}", S::NAME, settings.name);
        let store = store.map(|store| {
            WatchStore::new(store, S::NAME, settings.store_key.clone(), label.clone())
        });
        let max = settings.max_runs_per_hour;
        let state = WatchState::start_with(store, max, now, !S::BASELINE_FIRST_POLL).await;
        let from = match (S::BASELINE_FIRST_POLL, state.has_polled()) {
            (false, _) => format!(", events since {}", state.since(now).to_rfc3339()),
            (true, true) => String::new(),
            (true, false) => "; the first poll records what is there without a run".into(),
        };
        eprintln!(
            "{label}: polling every {}s for {} (cap {max} runs/hour){from}",
            settings.poll_secs, settings.looks_for,
        );
        Self {
            watch,
            settings,
            label,
            state,
            health: PollHealth::default(),
            presence: Presence::default(),
        }
    }

    /// The target as an event run may use it: missing, or registered with
    /// an executor that is not read-only, is `None`.
    async fn target(&mut self, runner: &ProactiveRunner) -> Option<Target> {
        runner
            .target_for(
                &self.settings.destination,
                &self.label,
                true,
                &mut self.presence,
            )
            .await
    }

    /// One poll at the clock's time: selects the new events, records them as
    /// seen, and starts their runs under the cap. A failed poll is reported
    /// through the watch's poll health; only a missing executor is an error.
    pub async fn tick(
        &mut self,
        source: &S,
        runner: &ProactiveRunner,
        poster: &dyn Poster,
        now: &(dyn Fn() -> DateTime<Utc> + Sync),
    ) -> anyhow::Result<()> {
        // Idle while the target is missing or refused: nothing is polled,
        // so the watch resumes from its cutoff once the channel is back.
        let Some(target) = self.target(runner).await else {
            return Ok(());
        };
        let executor = runner
            .executor(target.route.executor())
            .with_context(|| format!("{} watch for {}", S::NAME, self.settings.name))?
            .clone();
        let destination = &self.settings.destination;
        let polled_at = now();
        let since = self.state.since(polled_at);
        let events = match source.poll(&mut self.watch, since).await {
            Ok(events) => events,
            Err(err) => {
                let what = Rich::new()
                    .text(format!("{} polling for ", S::TITLE))
                    .code(&self.settings.name);
                report_poll_failure(
                    &mut self.health,
                    poster,
                    destination,
                    &self.label,
                    what,
                    &err,
                )
                .await;
                return Ok(());
            }
        };
        self.health.on_success();
        // A baseline poll takes everything it finds as seen; otherwise each
        // event once: neither seen by an earlier poll nor listed twice in
        // this one.
        let baseline = S::BASELINE_FIRST_POLL && !self.state.has_polled();
        let seen = self.state.seen.keys_mut();
        let events: Vec<S::Event> = events
            .into_iter()
            .filter(|event| seen.insert(S::key(event)) || baseline)
            .collect();
        let keys: Vec<S::Key> = events.iter().map(S::key).collect();
        if baseline && let Some(store) = self.state.store() {
            let ids = keys.iter().map(StoredKey::to_stored).collect();
            store.record_seen_ids(ids, polled_at).await;
        }
        self.state.after_poll(&keys, polled_at).await;
        if baseline {
            eprintln!(
                "{}: first poll: {} event(s) already there, recorded as seen without a run",
                self.label,
                keys.len()
            );
            self.state.finish_first_poll(polled_at).await;
            return Ok(());
        }
        if events.is_empty() {
            self.state.finish_poll(polled_at).await;
            return Ok(());
        }
        let handler = Handler {
            source,
            watch: &self.watch,
            route: &target.route,
            executor: executor.as_ref(),
            recheck: TargetRecheck {
                runner,
                destination,
                label: &self.label,
            },
        };
        let store = self.state.store().cloned();
        let unrun = act_on_events_at(
            events,
            &mut self.state.budget,
            store.as_ref(),
            &|event: &S::Event| S::key(event).to_stored(),
            now,
            self.settings.max_runs_per_hour,
            &handler,
            poster,
            destination,
            &self.label,
        )
        .await;
        if unrun.is_empty() {
            self.state.finish_poll(polled_at).await;
        } else {
            // Picked up again once the target resolves (within the catch-up
            // window); the cutoff stays where it was.
            let keys: Vec<S::Key> = unrun.iter().map(S::key).collect();
            self.state.seen.forget(&keys);
        }
        Ok(())
    }
}

/// Runs one watch's events in the resolved route.
struct Handler<'a, S: EventSource> {
    source: &'a S,
    watch: &'a S::Watch,
    route: &'a TargetRoute,
    executor: &'a dyn Executor,
    recheck: TargetRecheck<'a>,
}

#[async_trait]
impl<S: EventSource> EventHandler<S::Event> for Handler<'_, S> {
    fn describe(&self, event: &S::Event) -> String {
        format!(
            "{} in {}",
            S::describe(event),
            self.route.project().display()
        )
    }

    async fn triage(&self, event: &S::Event) -> Outcome {
        let job = self.source.job(self.watch, event).await;
        // An event run works in the route's project, never in a worktree or
        // an earlier conversation.
        let run = Job {
            project: self.route.project().to_path_buf(),
            prompt: job.prompt,
            title: job.title,
            worktree: None,
            continue_from: None,
        };
        run_proactive_job(
            &run,
            self.route.executor(),
            self.executor,
            &job.header,
            &job.failed_header,
        )
        .await
    }

    fn skipped_notice(&self, skipped: &[S::Event]) -> Rich {
        self.source.skipped_notice(self.watch, skipped)
    }

    async fn ready(&self) -> bool {
        self.recheck.still_valid(self.route).await
    }
}

#[cfg(test)]
#[path = "tests/watch_loop.rs"]
mod tests;
