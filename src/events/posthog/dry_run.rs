//! The `--poll-posthog-once` dry run: what a running watch would do with
//! each big issue, read from the state store without changing it.

use std::collections::HashSet;
use std::time::Duration;

use anyhow::Context;
use chrono::{DateTime, Utc};

use crate::core::config::Config;
use crate::core::poll::{self, StoredKey};

use super::api::{IssueId, PosthogClient, PosthogIssue};
use super::client_for;
use super::config::PosthogWatch;
use super::{issue_header, watch_key};

/// What a running watch would do with a big issue on its next poll.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// The watch has never completed a poll: recorded as seen, no run.
    Baseline,
    /// Already reported (or skipped) earlier.
    AlreadySeen,
    /// Would start a run.
    WouldRun,
    /// Would be listed in the skipped notice: the hourly cap is used up.
    WouldSkip,
}

impl Verdict {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Baseline => "baseline (first poll: recorded without a run)",
            Self::AlreadySeen => "already seen",
            Self::WouldRun => "would run",
            Self::WouldSkip => "would be skipped by the hourly cap",
        }
    }
}

/// A watch's stored state, as read for `--poll-posthog-once`.
pub struct StoredState {
    pub polled: bool,
    pub seen: HashSet<IssueId>,
    pub charges: Vec<DateTime<Utc>>,
    /// Stored ids that do not parse; the daemon logs and ignores each.
    pub unreadable: usize,
}

/// What the next poll would do with each big issue (biggest first), from
/// the stored state, without changing it. Pure.
pub fn classify(
    watch: &PosthogWatch,
    issues: &[PosthogIssue],
    state: &StoredState,
    now: DateTime<Utc>,
) -> Vec<Verdict> {
    if !state.polled {
        return vec![Verdict::Baseline; issues.len()];
    }
    let mut budget =
        poll::RunBudget::from_charges(watch.max_runs_per_hour, state.charges.clone(), now);
    issues
        .iter()
        .map(|issue| {
            if state.seen.contains(&issue.id) {
                Verdict::AlreadySeen
            } else if budget.try_acquire(now) {
                Verdict::WouldRun
            } else {
                Verdict::WouldSkip
            }
        })
        .collect()
}

/// Manual test hook (`--poll-posthog-once`): polls every watch once, prints
/// which issues are big and what a running watch would do with each, starts
/// no agent runs, posts nothing and changes nothing in the state store (it
/// only reads it, when the file exists).
pub async fn poll_once(config: &Config, token: String) -> anyhow::Result<()> {
    if config.posthog_watches().is_empty() {
        println!("No [[posthog.watch]] entries configured.");
        return Ok(());
    }
    let client = client_for(config, token)?;
    poll_once_with(config, &client).await
}

/// Opens the state file read-only: no create, no migration, no write. A
/// file of another schema version is not read. The error says what went
/// wrong (missing, no permission, not a database) and names no path but
/// the configured one.
pub(super) fn open_read_only(path: &std::path::Path) -> Result<rusqlite::Connection, String> {
    use rusqlite::OpenFlags;
    use std::io::ErrorKind;
    let shown = path.display();
    let io_reason = |err: std::io::Error| match err.kind() {
        ErrorKind::NotFound => format!("{shown} does not exist"),
        ErrorKind::PermissionDenied => format!("no permission to read {shown}"),
        kind => format!("cannot read {shown} ({kind})"),
    };
    // Checked first: SQLite reports these all as "unable to open".
    std::fs::File::open(path).map_err(io_reason)?;
    let connection = rusqlite::Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|err| format!("cannot open {shown} read-only ({})", sqlite_reason(&err)))?;
    // Waits for a daemon's write to finish instead of failing at once.
    connection
        .busy_timeout(Duration::from_secs(5))
        .map_err(|err| format!("cannot read the state store: {err}"))?;
    let version: u32 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(|err| match err.sqlite_error_code() {
            Some(rusqlite::ErrorCode::NotADatabase) => {
                format!("{shown} is not an SQLite database")
            }
            _ => format!("cannot read the state store: {}", sqlite_reason(&err)),
        })?;
    if version != crate::core::store::SCHEMA_VERSION {
        return Err(format!(
            "the state file has schema {version} while this build reads {}",
            crate::core::store::SCHEMA_VERSION
        ));
    }
    Ok(connection)
}

/// SQLite's error code as words, without the message (which may name
/// another path, such as a journal file).
fn sqlite_reason(err: &rusqlite::Error) -> String {
    match err.sqlite_error_code() {
        Some(code) => format!("{code:?}"),
        None => "unknown error".into(),
    }
}

pub(super) fn ms(at: DateTime<Utc>) -> i64 {
    at.timestamp_millis()
}

/// One watch's stored state, as the watch loop would load it at start,
/// through the read-only connection.
pub(super) fn read_state(
    connection: &rusqlite::Connection,
    watch: &PosthogWatch,
    now: DateTime<Utc>,
) -> rusqlite::Result<StoredState> {
    use rusqlite::{OptionalExtension, params};
    let key = watch_key(watch);
    let mut seen_rows = connection.prepare(
        "SELECT event_id, first_seen FROM event_seen WHERE source = 'posthog' AND watch = ?1",
    )?;
    let seen = seen_rows
        .query_map(params![key], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
        .into_iter()
        .filter(|(id, at)| *at >= ms(now - poll::seen_retention(id)))
        .map(|(id, _)| IssueId::from_stored(&id))
        .collect::<Vec<_>>();
    let unreadable = seen.iter().filter(|id| id.is_none()).count();
    let seen = seen.into_iter().flatten().collect();
    let mut charge_rows = connection.prepare(
        "SELECT charged_at FROM event_charges WHERE source = 'posthog' AND watch = ?1 \
         AND charged_at > ?2",
    )?;
    let charges = charge_rows
        .query_map(params![key, ms(now - poll::CHARGE_RETENTION)], |row| {
            row.get::<_, i64>(0)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
        .into_iter()
        .filter_map(DateTime::from_timestamp_millis)
        .collect();
    let cutoff: Option<i64> = connection
        .query_row(
            "SELECT cutoff FROM event_cutoffs WHERE source = 'posthog' AND watch = ?1",
            params![key],
            |row| row.get(0),
        )
        .optional()?;
    Ok(StoredState {
        polled: cutoff.is_some(),
        seen,
        charges,
        unreadable,
    })
}

/// [`poll_once`] with the client given.
pub(super) async fn poll_once_with(config: &Config, client: &PosthogClient) -> anyhow::Result<()> {
    let connection = open_read_only(&config.state_path);
    if let Err(why) = &connection {
        println!("State store: {why}; printing which issues qualify only.");
    }
    let now = Utc::now();
    for watch in config.posthog_watches() {
        let issues = client
            .list_big_issues(watch)
            .await
            .with_context(|| format!("polling {}", watch.name()))?;
        println!(
            "Watch {} -> {} ({} occurrences or {} users in the last {}h):",
            watch.name(),
            watch.destination(),
            watch.min_occurrences,
            watch.min_users,
            watch.window_hours
        );
        if issues.is_empty() {
            println!("  (no issue is that big)");
            continue;
        }
        let state = match &connection {
            Ok(connection) => match read_state(connection, watch, now) {
                Ok(state) => {
                    // As the daemon logs it when it loads the watch.
                    for _ in 0..state.unreadable {
                        println!(
                            "  posthog {}: ignoring an unreadable stored event",
                            watch.name()
                        );
                    }
                    Some(state)
                }
                Err(err) => {
                    println!(
                        "  Could not read this watch's state ({err}); printing which issues \
                         qualify only."
                    );
                    None
                }
            },
            Err(_) => None,
        };
        let verdicts = state
            .as_ref()
            .map(|state| classify(watch, &issues, state, now));
        for (i, issue) in issues.iter().enumerate() {
            let verdict = verdicts
                .as_ref()
                .map(|v| v[i].label())
                .unwrap_or("qualifies");
            println!(
                "  {verdict} ({} occurrences, {} users): {}",
                issue.occurrences,
                issue.users,
                issue_header(watch, issue, client.base())
            );
        }
    }
    Ok(())
}
