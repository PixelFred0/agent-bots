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
    EventHandler, EventJob, EventSource, PollHealth, Poster, Recheck, StoredKey, WatchSettings,
    WatchState, WatchStore, act_on_events_at, report_poll_failure,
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
    watcher.core.target(&proactive).await;
    let interval = Duration::from_secs(watcher.core.settings.poll_secs);
    loop {
        tokio::time::sleep(interval).await;
        watcher
            .tick(source.as_ref(), &proactive, proactive.as_ref(), &Utc::now)
            .await?;
    }
}

/// One watch between polls: what it has seen, its budget, and (in
/// [`WatchCore`]) its poll health and what it last knew about its target.
pub struct Watcher<S: EventSource> {
    watch: S::Watch,
    state: WatchState<S::Key>,
    core: WatchCore,
}

/// The part of a watch that is the same for every source, so its code is
/// there once rather than once per source.
struct WatchCore {
    settings: WatchSettings,
    label: String,
    health: PollHealth,
    presence: Presence,
}

impl WatchCore {
    /// The target as an event run may use it: missing, or on an executor
    /// that is not read-only (configured or registered), is `None`.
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

    /// The target and its executor; `None` while the target is missing or
    /// refused. Only a missing executor is an error.
    async fn ready(
        &mut self,
        runner: &ProactiveRunner,
        source: &str,
    ) -> anyhow::Result<Option<(Target, Arc<dyn Executor>)>> {
        let Some(target) = self.target(runner).await else {
            return Ok(None);
        };
        let executor = runner
            .executor(target.route.executor())
            .with_context(|| format!("{source} watch for {}", self.settings.name))?
            .clone();
        Ok(Some((target, executor)))
    }

    /// Reports a failed poll through the watch's poll health.
    async fn poll_failed(&mut self, poster: &dyn Poster, title: &str, err: &anyhow::Error) {
        let what = Rich::new()
            .text(format!("{title} polling for "))
            .code(&self.settings.name);
        report_poll_failure(
            &mut self.health,
            poster,
            &self.settings.destination,
            &self.label,
            what,
            err,
        )
        .await;
    }
}

/// The startup line: what the watch polls for, and from when.
fn log_start(core: &WatchCore, baseline: bool, polled: bool, since: DateTime<Utc>) {
    let from = match (baseline, polled) {
        (false, _) => format!(", events since {}", since.to_rfc3339()),
        (true, true) => String::new(),
        (true, false) => "; the first poll records what is there without a run".into(),
    };
    let settings = &core.settings;
    eprintln!(
        "{}: polling every {}s for {} (cap {} runs/hour){from}",
        core.label, settings.poll_secs, settings.looks_for, settings.max_runs_per_hour,
    );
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
        let state = WatchState::start(store, max, now, !S::BASELINE_FIRST_POLL).await;
        let core = WatchCore {
            settings,
            label,
            health: PollHealth::default(),
            presence: Presence::default(),
        };
        log_start(
            &core,
            S::BASELINE_FIRST_POLL,
            state.has_polled(),
            state.since(now),
        );
        Self { watch, state, core }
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
        let Some((target, executor)) = self.core.ready(runner, S::NAME).await? else {
            return Ok(());
        };
        let polled_at = now();
        let since = self.state.since(polled_at);
        let events = match source.poll(&mut self.watch, since).await {
            Ok(events) => events,
            Err(err) => {
                self.core.poll_failed(poster, S::TITLE, &err).await;
                return Ok(());
            }
        };
        self.core.health.on_success();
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
                self.core.label,
                keys.len()
            );
            self.state.finish_first_poll(polled_at).await;
            return Ok(());
        }
        if events.is_empty() {
            self.state.finish_poll(polled_at).await;
            return Ok(());
        }
        let destination = &self.core.settings.destination;
        let handler = Handler {
            source,
            watch: &self.watch,
            events: &events,
            route: &target.route,
            executor: executor.as_ref(),
            recheck: TargetRecheck {
                runner,
                destination,
                label: &self.core.label,
            },
        };
        // The shared loop body runs on positions in `events`, so its code is
        // there once for every source.
        let store = self.state.store().cloned();
        let unrun = act_on_events_at(
            (0..events.len()).collect(),
            &mut self.state.budget,
            store.as_ref(),
            &|i: &usize| S::key(&events[*i]).to_stored(),
            now,
            self.core.settings.max_runs_per_hour,
            &handler,
            poster,
            destination,
            &self.core.label,
        )
        .await;
        if unrun.is_empty() {
            self.state.finish_poll(polled_at).await;
        } else {
            // Picked up again once the target resolves (within the catch-up
            // window); the cutoff stays where it was.
            let keys: Vec<S::Key> = unrun.iter().map(|i| S::key(&events[*i])).collect();
            self.state.seen.forget(&keys);
        }
        Ok(())
    }
}

#[cfg(test)]
impl<S: EventSource> Watcher<S> {
    /// What the watch keeps between polls.
    pub fn state(&mut self) -> &mut WatchState<S::Key> {
        &mut self.state
    }

    /// The watch, with what its source caches in it.
    pub fn watch(&mut self) -> &mut S::Watch {
        &mut self.watch
    }
}

/// Runs one watch's events (by their position in `events`) in the resolved
/// route.
struct Handler<'a, S: EventSource> {
    source: &'a S,
    watch: &'a S::Watch,
    events: &'a [S::Event],
    route: &'a TargetRoute,
    executor: &'a dyn Executor,
    recheck: TargetRecheck<'a>,
}

#[async_trait]
impl<S: EventSource> EventHandler<usize> for Handler<'_, S> {
    fn describe(&self, event: &usize) -> String {
        format!(
            "{} in {}",
            S::describe(&self.events[*event]),
            self.route.project().display()
        )
    }

    async fn triage(&self, event: &usize) -> Outcome {
        let job = self.source.job(self.watch, &self.events[*event]).await;
        run_event_job(job, self.route, self.executor).await
    }

    fn skipped_notice(&self, skipped: &[usize]) -> Rich {
        let skipped: Vec<S::Event> = skipped.iter().map(|i| self.events[*i].clone()).collect();
        self.source.skipped_notice(self.watch, &skipped)
    }

    async fn ready(&self) -> bool {
        self.recheck.still_valid(self.route).await
    }
}

/// Runs one event's job in `route`: in the route's project, never in a
/// worktree or an earlier conversation.
async fn run_event_job(job: EventJob, route: &TargetRoute, executor: &dyn Executor) -> Outcome {
    let run = Job {
        project: route.project().to_path_buf(),
        prompt: job.prompt,
        title: job.title,
        worktree: None,
        continue_from: None,
    };
    run_proactive_job(
        &run,
        route.executor(),
        executor,
        &job.header,
        &job.failed_header,
    )
    .await
}

#[cfg(test)]
#[path = "tests/watch_loop.rs"]
mod tests;
