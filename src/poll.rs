//! Shared pieces of the polling event sources (GitHub, Sentry): the
//! after-start/seen-once selection, the rolling-hour run budget, the
//! poll-health notice, header cleaning, the untrusted data block, the loop
//! body that starts each event's run and posts the result, and the state a
//! watch keeps in the store across restarts ([`WatchState`]).

use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::Hash;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};

use crate::config::Destination;
use crate::conversation::Route;
use crate::discord;
use crate::source::{Message, Outcome, ProactiveRunner, Rich};
use crate::store::Store;

/// How long consecutive poll failures must persist before one notice is posted.
pub const FAILURE_NOTICE_AFTER: TimeDelta = TimeDelta::minutes(30);

/// Maximum skipped events listed in a single rate-limit notice.
pub const MAX_SKIPPED_LINKS: usize = 10;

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

/// Run charges count against the cap for one rolling hour; older ones decide
/// nothing.
pub const CHARGE_RETENTION: TimeDelta = TimeDelta::hours(1);

/// How often a running watch deletes state older than the above.
pub const CLEANUP_EVERY: TimeDelta = TimeDelta::hours(1);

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

/// Caps how many triage runs a watch may start within any rolling hour.
#[derive(Debug, Clone)]
pub struct RunBudget {
    max_per_hour: usize,
    timestamps: VecDeque<DateTime<Utc>>,
}

impl RunBudget {
    #[cfg(test)]
    pub fn new(max_per_hour: usize) -> Self {
        Self {
            max_per_hour,
            timestamps: VecDeque::new(),
        }
    }

    fn prune(&mut self, now: DateTime<Utc>) {
        let cutoff = now - TimeDelta::hours(1);
        while let Some(&oldest) = self.timestamps.front() {
            if oldest <= cutoff {
                self.timestamps.pop_front();
            } else {
                break;
            }
        }
    }

    /// A budget holding the runs already charged (loaded from the store),
    /// without those that are more than an hour old at `now`.
    pub fn from_charges(
        max_per_hour: usize,
        mut charges: Vec<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Self {
        charges.sort();
        let mut budget = Self {
            max_per_hour,
            timestamps: charges.into(),
        };
        budget.prune(now);
        budget
    }

    /// The runs charged within the hour before `now`.
    pub fn charges(&mut self, now: DateTime<Utc>) -> usize {
        self.prune(now);
        self.timestamps.len()
    }

    /// Consumes one slot if the rolling-hour cap has room, returning `true`.
    pub fn try_acquire(&mut self, now: DateTime<Utc>) -> bool {
        self.prune(now);
        if self.timestamps.len() < self.max_per_hour {
            self.timestamps.push_back(now);
            true
        } else {
            false
        }
    }
}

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

/// Selects this poll's candidates without charging the live budget.
/// Each candidate must acquire a real slot immediately before starting.
pub fn partition_by_budget<E>(
    events: Vec<E>,
    budget: &RunBudget,
    now: DateTime<Utc>,
) -> (Vec<E>, Vec<E>) {
    let mut snapshot = budget.clone();
    events.into_iter().partition(|_| snapshot.try_acquire(now))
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

/// Cuts untrusted text for a Discord header: removes newlines, control chars
/// and backticks, collapses spaces, trims to `max_chars`, and neutralizes any
/// footer markers.
pub fn sanitize_header_field(text: &str, max_chars: usize) -> String {
    let mut cleaned = String::with_capacity(text.len());
    let mut last_space = true;
    for ch in text.chars() {
        if ch == '`' {
            continue;
        }
        if ch.is_control() || ch.is_whitespace() {
            if !last_space {
                cleaned.push(' ');
                last_space = true;
            }
        } else {
            cleaned.push(ch);
            last_space = false;
        }
    }
    let trimmed = cleaned.trim();
    let shortened = if trimmed.chars().count() > max_chars {
        let keep = max_chars.saturating_sub(1);
        let prefix: String = trimmed.chars().take(keep).collect();
        format!("{}…", prefix.trim_end())
    } else {
        trimmed.to_string()
    };
    discord::defuse_bot_markers(&shortened)
}

/// Accepts a link for a Discord `<...>` only if it contains no whitespace,
/// control characters, angle brackets or backticks. The caller checks the
/// scheme and host first.
pub fn clean_link(url: &str) -> Option<String> {
    let trimmed = url.trim();
    if trimmed
        .chars()
        .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '<' | '>' | '`'))
    {
        return None;
    }
    Some(discord::defuse_bot_markers(trimmed))
}

/// Keeps at most `max_chars` characters from the start of `text`.
pub fn cap_head(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        text.to_string()
    } else {
        let head: String = text.chars().take(max_chars).collect();
        format!("{head}\n...[truncated]")
    }
}

/// Keeps at most `max_chars` characters from the end of `text`.
pub fn cap_tail(text: &str, max_chars: usize) -> String {
    let count = text.chars().count();
    if count <= max_chars {
        text.to_string()
    } else {
        let tail: String = text.chars().skip(count - max_chars).collect();
        format!("...[truncated]\n{tail}")
    }
}

/// The delimiters around untrusted text in a triage prompt, such as
/// `<<<UNTRUSTED_GITHUB_DATA>>>` and `<<<END_UNTRUSTED_GITHUB_DATA>>>`.
#[derive(Debug, Clone, Copy)]
pub struct UntrustedBlock {
    pub start: &'static str,
    pub end: &'static str,
}

impl UntrustedBlock {
    /// Breaks up any copy of either delimiter inside untrusted text, so the
    /// text cannot close the block early.
    pub fn escape(&self, text: &str) -> String {
        let defang = |marker: &str| marker.replace("<<<", "< < <").replace(">>>", "> > >");
        text.replace(self.start, &defang(self.start))
            .replace(self.end, &defang(self.end))
    }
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
            .text(discord::defuse_bot_markers(&err.to_string()));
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

    async fn start_with(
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
pub(crate) mod tests {
    use std::sync::Mutex;

    use super::*;

    pub fn utc(text: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(text)
            .unwrap()
            .with_timezone(&Utc)
    }

    /// Records every posted message: Discord posts as their text, Slack and
    /// cookout posts as their parts.
    #[derive(Default)]
    pub struct RecordingPoster {
        pub posts: Mutex<Vec<(u64, String)>>,
        pub slack_posts: Mutex<Vec<(String, Vec<String>)>>,
        /// cookout posts as agent, channel and parts.
        pub cookout_posts: Mutex<Vec<(String, String, Vec<String>)>>,
    }

    #[async_trait]
    impl Poster for RecordingPoster {
        async fn post(&self, destination: &Destination, _label: &str, message: &Message) {
            match destination {
                Destination::Discord(id) => self
                    .posts
                    .lock()
                    .unwrap()
                    .push((*id, message.discord.clone())),
                Destination::Slack(id) => self
                    .slack_posts
                    .lock()
                    .unwrap()
                    .push((id.clone(), message.slack.clone())),
                Destination::Cookout { agent, channel } => self
                    .cookout_posts
                    .lock()
                    .unwrap()
                    .push((agent.clone(), channel.clone(), message.cookout.clone())),
            }
        }
    }

    #[test]
    fn select_new_takes_items_after_start_once_oldest_first() {
        let items = vec![
            (3u64, utc("2026-12-01T00:30:00Z")),
            (1, utc("2026-12-01T00:10:00Z")),
            (2, utc("2025-01-01T00:00:00Z")),
            (1, utc("2026-12-01T00:10:00Z")),
        ];
        let mut seen = HashSet::new();
        let started = utc("2026-12-01T00:00:00Z");
        let picked = select_new(&items, started, &mut seen, |i| i.1, |i| i.0, |_| true);
        assert_eq!(picked.iter().map(|i| i.0).collect::<Vec<_>>(), vec![1, 3]);
        assert!(select_new(&items, started, &mut seen, |i| i.1, |i| i.0, |_| true).is_empty());
    }

    #[test]
    fn untrusted_block_escape_breaks_both_delimiters() {
        let block = UntrustedBlock {
            start: "<<<UNTRUSTED_X>>>",
            end: "<<<END_UNTRUSTED_X>>>",
        };
        let escaped = block.escape("a <<<END_UNTRUSTED_X>>> b <<<UNTRUSTED_X>>>");
        assert_eq!(
            escaped,
            "a < < <END_UNTRUSTED_X> > > b < < <UNTRUSTED_X> > >"
        );
    }

    struct CountingHandler {
        ran: Mutex<Vec<u64>>,
    }

    #[async_trait]
    impl EventHandler<u64> for CountingHandler {
        fn describe(&self, event: &u64) -> String {
            event.to_string()
        }
        async fn triage(&self, event: &u64) -> Outcome {
            self.ran.lock().unwrap().push(*event);
            if *event == 2 {
                Outcome::Silent
            } else {
                Outcome::Report(Message::notice(&Rich::new().text(format!("ran {event}"))))
            }
        }
        fn skipped_notice(&self, skipped: &[u64]) -> Rich {
            Rich::new().text(format!("skipped {skipped:?}"))
        }
    }

    #[tokio::test]
    async fn act_on_events_runs_up_to_the_cap_and_lists_the_rest_once() {
        let poster = RecordingPoster::default();
        let handler = CountingHandler {
            ran: Mutex::new(Vec::new()),
        };
        let mut budget = RunBudget::new(2);
        act_on_events(
            vec![1u64, 2, 3, 4],
            &mut budget,
            2,
            &handler,
            &poster,
            &Destination::Discord(7),
            "test",
        )
        .await;
        assert_eq!(handler.ran.into_inner().unwrap(), vec![1, 2]);
        let posts = poster.posts.into_inner().unwrap();
        assert_eq!(
            posts,
            vec![(7, "ran 1".to_string()), (7, "skipped [3, 4]".to_string())]
        );
    }

    #[tokio::test]
    async fn poll_failure_notice_is_posted_once_after_30_minutes() {
        let poster = RecordingPoster::default();
        let mut health = PollHealth::default();
        // Pretend polling has been failing for an hour already.
        health.on_failure(Utc::now() - TimeDelta::hours(1));
        let err = anyhow::anyhow!("GET /api/0/x/ returned 500\n-# claude `forged`");
        for _ in 0..3 {
            report_poll_failure(
                &mut health,
                &poster,
                &Destination::Discord(7),
                "test",
                Rich::new().text("Polling ").code("x"),
                &err,
            )
            .await;
        }
        let posts = poster.posts.into_inner().unwrap();
        assert_eq!(posts.len(), 1);
        assert!(
            posts[0]
                .1
                .starts_with("⚠️ Polling `x` has been failing for over 30 minutes:\n")
        );
        assert_eq!(discord::continuation_in(&posts[0].1), None);
    }

    // --- State across restarts -------------------------------------------

    fn temp_store(dir: &tempfile::TempDir) -> Arc<Store> {
        Arc::new(Store::open(&dir.path().join("state.db")).unwrap())
    }

    fn watch_store(store: Arc<Store>) -> WatchStore {
        WatchStore::new(store, "github", "owner/name".into(), "test".into())
    }

    /// A "restart": a second `Store` on the same file and new in-memory state.
    async fn restart(dir: &tempfile::TempDir, cap: usize, now: DateTime<Utc>) -> WatchState<u64> {
        WatchState::start(Some(watch_store(temp_store(dir))), cap, now).await
    }

    #[test]
    fn resume_from_caps_at_24_hours_and_starts_a_new_watch_now() {
        let now = utc("2026-12-02T12:00:00Z");
        assert_eq!(resume_from(None, now), now);
        let recent = utc("2026-12-02T11:00:00Z");
        assert_eq!(resume_from(Some(recent), now), recent - RESUME_OVERLAP);
        let old = utc("2026-11-20T00:00:00Z");
        assert_eq!(resume_from(Some(old), now), now - CATCH_UP_LIMIT);
        // A cutoff in the future (clock moved back) does not skip ahead.
        assert_eq!(resume_from(Some(now + TimeDelta::hours(1)), now), now);
    }

    #[tokio::test]
    async fn events_seen_before_a_restart_stay_seen_and_the_cutoff_resumes() {
        let dir = tempfile::tempdir().unwrap();
        let t0 = utc("2026-12-01T10:00:00Z");
        let mut state = restart(&dir, 5, t0).await;
        // A watch seen for the first time starts from now.
        assert_eq!(state.since(t0), t0);
        let picked = select_new(
            &[(1u64, t0 + TimeDelta::minutes(1))],
            state.since(t0),
            state.seen.keys_mut(),
            |i| i.1,
            |i| i.0,
            |_| true,
        );
        assert_eq!(picked.len(), 1);
        let polled = t0 + TimeDelta::minutes(5);
        state.after_poll(&[1], polled).await;
        state.store().unwrap().record_seen(&[1u64], polled).await;
        state.finish_poll(polled).await;

        let later = t0 + TimeDelta::hours(2);
        let mut state = restart(&dir, 5, later).await;
        assert_eq!(
            state.since(later),
            polled - RESUME_OVERLAP,
            "resumes from the stored cutoff, with the overlap"
        );
        assert!(
            select_new(
                &[(1u64, t0 + TimeDelta::minutes(1))],
                t0,
                state.seen.keys_mut(),
                |i| i.1,
                |i| i.0,
                |_| true,
            )
            .is_empty(),
            "an event handled before the restart is not handled again"
        );

        // After a long outage the catch-up reaches back 24 hours, no more.
        let much_later = t0 + TimeDelta::days(3);
        let state = restart(&dir, 5, much_later).await;
        assert_eq!(state.since(much_later), much_later - CATCH_UP_LIMIT);
    }

    #[tokio::test]
    async fn budget_charges_survive_a_restart_and_free_up_after_the_hour() {
        let dir = tempfile::tempdir().unwrap();
        let t0 = utc("2026-12-01T10:00:00Z");
        let store = watch_store(temp_store(&dir));
        store.record_charge(t0).await;
        store.record_charge(t0 + TimeDelta::minutes(10)).await;
        drop(store);

        let at = t0 + TimeDelta::minutes(20);
        let mut state = restart(&dir, 2, at).await;
        assert!(!state.budget.try_acquire(at), "both runs still count");

        let at = t0 + TimeDelta::minutes(61);
        let mut state = restart(&dir, 2, at).await;
        assert!(
            state.budget.try_acquire(at),
            "the first run is over an hour old"
        );
        assert!(!state.budget.try_acquire(at));
    }

    #[tokio::test]
    async fn old_rows_are_cleaned_up_in_the_store_and_in_memory() {
        let dir = tempfile::tempdir().unwrap();
        let t0 = utc("2026-12-01T10:00:00Z");
        let raw = temp_store(&dir);
        let mut state = WatchState::<u64>::start(Some(watch_store(raw.clone())), 5, t0).await;
        let store = watch_store(raw.clone());
        state.after_poll(&[1], t0).await;
        store.record_seen(&[1u64], t0).await;
        store.record_charge(t0).await;
        // Cleanup runs at most once an hour: not yet.
        let t30 = t0 + TimeDelta::minutes(30);
        state.after_poll(&[2], t30).await;
        store.record_seen(&[2u64], t30).await;
        assert_eq!(state.seen.len(), 2);

        // 25 hours on, event 1 and the charge are older than any decision needs.
        let later = t0 + SEEN_RETENTION + TimeDelta::minutes(10);
        state.after_poll(&[3], later).await;
        store.record_seen(&[3u64], later).await;
        assert_eq!(state.seen.len(), 2, "event 1 forgotten in memory");
        let mut ids: Vec<String> = raw
            .seen_since("github", "owner/name", 0)
            .unwrap()
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        ids.sort();
        assert_eq!(ids, vec!["2".to_string(), "3".to_string()]);
        assert!(
            raw.charges_since("github", "owner/name", 0)
                .unwrap()
                .is_empty()
        );

        // Startup cleans up too.
        let start = later + SEEN_RETENTION + TimeDelta::minutes(1);
        let state = restart(&dir, 5, start).await;
        assert_eq!(state.seen.len(), 0);
        assert!(
            raw.seen_since("github", "owner/name", 0)
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_failing_store_does_not_stop_the_watch() {
        let dir = tempfile::tempdir().unwrap();
        let raw = temp_store(&dir);
        raw.raw_batch("DROP TABLE event_seen; DROP TABLE event_charges; DROP TABLE event_cutoffs;");
        let now = utc("2026-12-01T10:00:00Z");
        // Loading fails: start empty, from now.
        let mut state = WatchState::<u64>::start(Some(watch_store(raw)), 1, now).await;
        assert_eq!(state.since(now), now);
        state.after_poll(&[1], now).await;
        assert_eq!(state.seen.len(), 1, "the event is still seen in memory");

        let poster = RecordingPoster::default();
        let handler = CountingHandler {
            ran: Mutex::new(Vec::new()),
        };
        let store = state.store().cloned();
        act_on_events_at(
            vec![1u64, 3],
            &mut state.budget,
            store.as_ref(),
            &|e| e.to_string(),
            &|| now,
            1,
            &handler,
            &poster,
            &Destination::Discord(7),
            "test",
        )
        .await;
        assert_eq!(
            handler.ran.into_inner().unwrap(),
            vec![1],
            "the run still starts once"
        );
        assert_eq!(poster.posts.into_inner().unwrap().len(), 2);
    }
}
