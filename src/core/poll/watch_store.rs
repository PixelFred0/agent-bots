//! What a watch remembers: the events it has seen ([`SeenEvents`]) and,
//! through [`WatchStore`], the state it keeps in the store across restarts
//! ([`WatchState`]).

use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use std::sync::Arc;

use chrono::{DateTime, TimeDelta, Utc};

use super::{CHARGE_RETENTION, RunBudget, StoredKey};
use crate::store::Store;

/// How far back a watch looks: at startup it resumes from its stored cutoff
/// but never from further back than this, so a long outage is not replayed in
/// bulk; while running, events created longer ago than this are ignored.
pub const CATCH_UP_LIMIT: TimeDelta = TimeDelta::hours(24);

/// A restarted watch looks this far back before its stored cutoff, for
/// events the provider lists late: one stamped in the cutoff's own second, or
/// listed a little after its timestamp. Seen events drop what was handled.
pub const RESUME_OVERLAP: TimeDelta = TimeDelta::minutes(10);

/// Seen events are kept this long after they were first seen: longer than
/// the window above plus [`RESUME_OVERLAP`] (24h10m), with the rest as margin
/// for clock skew between this Mac and the provider. Any event older than
/// that is outside the window anyway.
pub const SEEN_RETENTION: TimeDelta = TimeDelta::hours(25);

/// Seen failed CI attempts are kept this long instead: GitHub lets a run be
/// re-run (and so updated) for about 30 days, and an update to an attempt
/// already reported must not report it again. Only failed attempts on
/// watched branches are stored, so these are few small rows.
pub const CI_SEEN_RETENTION: TimeDelta = TimeDelta::days(35);

/// Stored ids with this prefix (failed CI attempts, `ci:<run>:<attempt>`)
/// are kept [`CI_SEEN_RETENTION`]; every other seen id [`SEEN_RETENTION`].
pub const CI_KEY_PREFIX: &str = "ci:";

/// Stored ids with this prefix (PostHog error-tracking issues that crossed a
/// threshold, `ph:<uuid>`) are kept [`CI_SEEN_RETENTION`] too: a long-lived
/// issue stays big for days and must not be reported again every day.
pub const POSTHOG_KEY_PREFIX: &str = "ph:";

/// Every prefix whose stored ids are kept [`CI_SEEN_RETENTION`].
pub const LONG_KEY_PREFIXES: &[&str] = &[CI_KEY_PREFIX, POSTHOG_KEY_PREFIX];

/// How long a seen event with this stored id is kept.
pub fn seen_retention(stored_id: &str) -> TimeDelta {
    if LONG_KEY_PREFIXES
        .iter()
        .any(|prefix| stored_id.starts_with(prefix))
    {
        CI_SEEN_RETENTION
    } else {
        SEEN_RETENTION
    }
}

/// How often a running watch deletes state older than the above.
pub const CLEANUP_EVERY: TimeDelta = TimeDelta::hours(1);

/// The events a watch has already selected, with the time each was first
/// seen so old ones can be forgotten. Pure: the caller persists.
#[derive(Debug)]
pub struct SeenEvents<K> {
    keys: HashSet<K>,
    first_seen: HashMap<K, DateTime<Utc>>,
}

impl<K: Hash + Eq + Clone> Default for SeenEvents<K> {
    fn default() -> Self {
        Self {
            keys: HashSet::new(),
            first_seen: HashMap::new(),
        }
    }
}

impl<K: Hash + Eq + Clone + StoredKey> SeenEvents<K> {
    /// Forgets keys first seen longer ago than their retention at `now`
    /// ([`seen_retention`]); returns how many.
    pub fn forget_old(&mut self, now: DateTime<Utc>) -> usize {
        let old: Vec<K> = self
            .first_seen
            .iter()
            .filter(|(key, at)| **at < now - seen_retention(&key.to_stored()))
            .map(|(key, _)| key.clone())
            .collect();
        for key in &old {
            self.first_seen.remove(key);
            self.keys.remove(key);
        }
        old.len()
    }
}

impl<K: Hash + Eq + Clone> SeenEvents<K> {
    /// Rebuilds the set from stored `(key, first seen)` rows.
    pub fn from_rows(rows: impl IntoIterator<Item = (K, DateTime<Utc>)>) -> Self {
        let mut seen = Self::default();
        for (key, at) in rows {
            seen.keys.insert(key.clone());
            seen.first_seen.entry(key).or_insert(at);
        }
        seen
    }

    /// The set the selection functions read and add to ([`select_new`]).
    pub fn keys_mut(&mut self) -> &mut HashSet<K> {
        &mut self.keys
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.keys.len()
    }

    /// Forgets keys whose events were not acted on, so a later poll selects
    /// them again.
    pub fn forget(&mut self, keys: &[K]) {
        for key in keys {
            self.keys.remove(key);
            self.first_seen.remove(key);
        }
    }

    /// Notes `now` as the first-seen time of keys just selected.
    pub fn record(&mut self, keys: &[K], now: DateTime<Utc>) {
        for key in keys {
            self.keys.insert(key.clone());
            self.first_seen.entry(key.clone()).or_insert(now);
        }
    }
}

/// Where a watch starts looking at startup: [`RESUME_OVERLAP`] before its
/// stored cutoff, but not from further back than [`CATCH_UP_LIMIT`]; a watch
/// without one (first start, or a store that could not be read) starts from
/// `now`.
pub fn resume_from(stored_cutoff: Option<DateTime<Utc>>, now: DateTime<Utc>) -> DateTime<Utc> {
    match stored_cutoff {
        Some(cutoff) => (cutoff - RESUME_OVERLAP).clamp(now - CATCH_UP_LIMIT, now),
        None => now,
    }
}

fn millis(at: DateTime<Utc>) -> i64 {
    at.timestamp_millis()
}

fn from_millis(ms: i64) -> Option<DateTime<Utc>> {
    DateTime::from_timestamp_millis(ms)
}

/// One watch's rows in the store. Every call runs on a blocking worker, and a
/// failure is logged, never returned: the in-memory state stays the working
/// copy and the source keeps going. While the store is not open (it could
/// not be opened at startup, which was logged once) calls do nothing, so the
/// watch runs on its in-memory state; once it opens, they write again.
#[derive(Clone)]
pub struct WatchStore {
    store: Arc<Store>,
    source: &'static str,
    /// Built from validated config values only.
    watch: String,
    label: String,
}

impl WatchStore {
    pub fn new(store: Arc<Store>, source: &'static str, watch: String, label: String) -> Self {
        Self {
            store,
            source,
            watch,
            label,
        }
    }

    async fn blocking<T: Send + 'static>(
        &self,
        what: &str,
        work: impl FnOnce(&Store, &'static str, &str) -> anyhow::Result<T> + Send + 'static,
    ) -> Option<T> {
        if !self.store.is_open() {
            return None;
        }
        let store = self.store.clone();
        let (source, watch) = (self.source, self.watch.clone());
        let result = tokio::task::spawn_blocking(move || work(&store, source, &watch))
            .await
            .map_err(anyhow::Error::from)
            .and_then(|r| r);
        match result {
            Ok(value) => Some(value),
            Err(err) => {
                eprintln!(
                    "{}: could not {what} in the state store: {err:#}",
                    self.label
                );
                None
            }
        }
    }

    #[cfg(test)]
    pub async fn record_seen<K: StoredKey>(&self, keys: &[K], at: DateTime<Utc>) {
        self.record_seen_ids(keys.iter().map(StoredKey::to_stored).collect(), at)
            .await;
    }

    pub async fn record_seen_ids(&self, ids: Vec<String>, at: DateTime<Utc>) {
        if ids.is_empty() {
            return;
        }
        self.blocking("record seen events", move |s, source, watch| {
            s.record_seen(source, watch, &ids, millis(at))
        })
        .await;
    }

    #[cfg(test)]
    pub async fn record_charge(&self, at: DateTime<Utc>) {
        self.blocking("record a run", move |s, source, watch| {
            s.record_charge(source, watch, millis(at))
        })
        .await;
    }

    /// One run starting at `at`: its event is seen and its charge counts.
    pub async fn record_start(&self, id: String, at: DateTime<Utc>) {
        self.blocking("record a run", move |s, source, watch| {
            s.record_start(source, watch, &id, millis(at))
        })
        .await;
    }

    /// Replaces the cutoff even with an earlier time (a stored cutoff in the
    /// future, from a clock that was ahead).
    pub async fn reset_cutoff(&self, at: DateTime<Utc>) {
        self.blocking("save the cutoff", move |s, source, watch| {
            s.reset_cutoff(source, watch, millis(at))
        })
        .await;
    }

    pub async fn set_cutoff(&self, at: DateTime<Utc>) {
        self.blocking("save the cutoff", move |s, source, watch| {
            s.set_cutoff(source, watch, millis(at))
        })
        .await;
    }

    /// Deletes rows no decision needs any more (for every watch).
    pub async fn clean_up(&self, now: DateTime<Utc>) {
        self.blocking("clean up", move |s, _, _| {
            s.delete_event_state_before(
                millis(now - SEEN_RETENTION),
                millis(now - CHARGE_RETENTION),
                LONG_KEY_PREFIXES,
                millis(now - CI_SEEN_RETENTION),
            )
        })
        .await;
    }

    /// Seen events, charges of the last hour and the cutoff; `None` when the
    /// store cannot be read.
    #[allow(clippy::type_complexity)]
    async fn load<K: StoredKey + Send + 'static>(
        &self,
        now: DateTime<Utc>,
    ) -> Option<(
        Vec<(K, DateTime<Utc>)>,
        Vec<DateTime<Utc>>,
        Option<DateTime<Utc>>,
    )> {
        let label = self.label.clone();
        self.blocking("load state", move |s, source, watch| {
            let seen = s
                .seen_since(source, watch, millis(now - CI_SEEN_RETENTION))?
                .into_iter()
                .filter(|(id, at)| *at >= millis(now - seen_retention(id)))
                .filter_map(|(id, at)| {
                    let key = K::from_stored(&id).zip(from_millis(at));
                    if key.is_none() {
                        eprintln!("{label}: ignoring an unreadable stored event");
                    }
                    key
                })
                .collect();
            let charges = s
                .charges_since(source, watch, millis(now - CHARGE_RETENTION))?
                .into_iter()
                .filter_map(from_millis)
                .collect();
            let cutoff = s.cutoff(source, watch)?.and_then(from_millis);
            Ok((seen, charges, cutoff))
        })
        .await
    }
}

/// Everything one watch keeps between polls: the seen events, the run budget,
/// the time it resumed from, and (in the daemon) the store behind them.
pub struct WatchState<K> {
    pub seen: SeenEvents<K>,
    pub budget: RunBudget,
    resumed_from: DateTime<Utc>,
    last_cleanup: DateTime<Utc>,
    store: Option<WatchStore>,
    /// Whether a cutoff was stored (by any completed poll) when it started,
    /// or [`Self::finish_first_poll`] ran since.
    polled: bool,
}

impl<K: StoredKey + Hash + Eq + Clone + Send + 'static> WatchState<K> {
    /// Loads the watch's stored state (after deleting old rows) or, without
    /// a store or when it cannot be read, starts empty from `now`.
    pub async fn start(store: Option<WatchStore>, max_per_hour: usize, now: DateTime<Utc>) -> Self {
        Self::start_with(store, max_per_hour, now, true).await
    }

    /// [`Self::start`] for a watch that must know whether it has ever
    /// completed a poll ([`Self::has_polled`]): a new watch stores no cutoff
    /// until its first poll is done ([`Self::finish_first_poll`]), so a
    /// restart before that still counts as never polled.
    pub async fn start_lazy(
        store: Option<WatchStore>,
        max_per_hour: usize,
        now: DateTime<Utc>,
    ) -> Self {
        Self::start_with(store, max_per_hour, now, false).await
    }

    /// [`Self::start`] when `first_cutoff`, else [`Self::start_lazy`].
    pub async fn start_with(
        store: Option<WatchStore>,
        max_per_hour: usize,
        now: DateTime<Utc>,
        first_cutoff: bool,
    ) -> Self {
        let loaded = match &store {
            Some(store) => {
                store.clean_up(now).await;
                store.load::<K>(now).await
            }
            None => None,
        };
        let (seen, charges, mut cutoff) = loaded.unwrap_or_default();
        if let Some(future) = cutoff.filter(|cutoff| *cutoff > now) {
            // The clock was ahead when it was stored: resume from now, and
            // store that, or no restart would catch up until real time
            // passes it.
            eprintln!(
                "watch: the stored cutoff {} is in the future; resuming from now",
                future.to_rfc3339()
            );
            cutoff = Some(now);
            if let Some(store) = &store {
                store.reset_cutoff(now).await;
            }
        }
        let polled = cutoff.is_some();
        if first_cutoff
            && cutoff.is_none()
            && let Some(store) = &store
        {
            // A new watch: its first start is where a restart resumes if no
            // poll completes before it.
            store.set_cutoff(now).await;
        }
        Self {
            seen: SeenEvents::from_rows(seen),
            budget: RunBudget::from_charges(max_per_hour, charges, now),
            resumed_from: resume_from(cutoff, now),
            last_cleanup: now,
            store,
            polled,
        }
    }

    /// Events created after this time count as new at `now`: the time the
    /// watch resumed from, moving forward so nothing older than
    /// [`CATCH_UP_LIMIT`] is taken (its seen entry may be gone by then).
    pub fn since(&self, now: DateTime<Utc>) -> DateTime<Utc> {
        self.resumed_from.max(now - CATCH_UP_LIMIT)
    }

    pub fn store(&self) -> Option<&WatchStore> {
        self.store.as_ref()
    }

    /// After a successful poll that began at `polled_at`: notes the newly
    /// selected keys in memory (the store learns each one when its run starts
    /// or it is skipped, [`act_on_events_at`]) and cleans up at most once per
    /// [`CLEANUP_EVERY`].
    pub async fn after_poll(&mut self, new_keys: &[K], polled_at: DateTime<Utc>) {
        self.seen.record(new_keys, polled_at);
        if polled_at - self.last_cleanup >= CLEANUP_EVERY {
            self.last_cleanup = polled_at;
            self.seen.forget_old(polled_at);
            self.budget.charges(polled_at);
            if let Some(store) = &self.store {
                store.clean_up(polled_at).await;
            }
        }
    }

    /// Whether the watch has completed a poll before, here or before a
    /// restart (only meaningful after [`Self::start_lazy`]).
    pub fn has_polled(&self) -> bool {
        self.polled
    }

    /// Ends a watch's first poll: stores `polled_at` as the cutoff, which
    /// later starts read as "polled before".
    pub async fn finish_first_poll(&mut self, polled_at: DateTime<Utc>) {
        self.polled = true;
        self.finish_poll(polled_at).await;
    }

    /// Once every event selected by the poll that began at `polled_at` has
    /// been started or skipped: stores that time as the cutoff.
    pub async fn finish_poll(&self, polled_at: DateTime<Utc>) {
        if let Some(store) = &self.store {
            store.set_cutoff(polled_at).await;
        }
    }
}

#[cfg(test)]
#[path = "tests/watch_store.rs"]
mod tests;
