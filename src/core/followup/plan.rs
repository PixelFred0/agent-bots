//! When a stored follow-up stands ([`timing`], by the wall [`Clock`]) and
//! what to do with it ([`plan_on`]).

use std::sync::Arc;

use chrono::{NaiveDateTime, TimeDelta};

use super::{DAY_SECS, fired_prompt};
#[cfg(test)]
use crate::core::config::ChannelRoute;
use crate::core::config::Config;
use crate::core::conversation::Route;
use crate::core::store::{FollowUp, valid_reference};
use crate::events::schedule::QuietHours;
use crate::executors::Job;

/// When a follow-up stands, by local wall-clock time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Timing {
    /// Not yet, or inside quiet hours.
    Wait,
    /// Run it once.
    Due,
    /// Found more than a day after its time (the Mac was off): drop it.
    Overdue,
}

/// Whether a follow-up due at `due` stands at `now` (both unix seconds). Due
/// and late are decided on instants, so a clock change cannot fire one early;
/// local time only says whether an instant is inside quiet hours and when that
/// quiet period ends. A follow-up due inside quiet hours is deferred to their
/// end, and lateness is counted from then.
pub fn timing(due: i64, now: i64, quiet: Option<QuietHours>, clock: &Clock) -> Timing {
    let in_quiet = |unix: i64| quiet.is_some_and(|q| q.contains_time((clock.local)(unix).time()));
    if now < due || in_quiet(now) {
        return Timing::Wait;
    }
    let effective = match quiet {
        Some(q) if in_quiet(due) => {
            let local_due = (clock.local)(due);
            let mut end = local_due.date().and_time(q.ends_at());
            if end <= local_due {
                end += TimeDelta::days(1);
            }
            clock.instant(end).max(due)
        }
        _ => due,
    };
    if now - effective > DAY_SECS {
        Timing::Overdue
    } else {
        Timing::Due
    }
}

/// What to do with a stored follow-up now.
#[derive(Debug)]
pub enum Action {
    Wait,
    /// Delete it without running; the reason goes to the log.
    Drop(String),
    Fire(Job),
}

/// Decides one follow-up. `route` is the current route of the channel the
/// conversation ran under; `fired_last_day` the follow-ups the conversation
/// fired in the last 24 hours.
#[cfg(test)]
pub fn plan(
    config: &Config,
    follow_up: &FollowUp,
    route: Option<&ChannelRoute>,
    fired_last_day: u32,
    now: i64,
    clock: &Clock,
) -> Action {
    let route = route.map(|route| route as &dyn Route);
    plan_on(config, follow_up, route, fired_last_day, now, clock)
}

/// [`plan`] under the route the conversation runs under now (a Discord
/// channel's route, or a Slack channel's).
pub fn plan_on(
    config: &Config,
    follow_up: &FollowUp,
    route: Option<&dyn Route>,
    fired_last_day: u32,
    now: i64,
    clock: &Clock,
) -> Action {
    match timing(follow_up.due_at, now, config.follow_ups.quiet_hours, clock) {
        Timing::Wait => return Action::Wait,
        Timing::Overdue => return Action::Drop("more than 24 hours overdue".into()),
        Timing::Due => {}
    }
    let Some(route) = route else {
        return Action::Drop("its channel no longer has a route".into());
    };
    if route.project() != follow_up.project || route.executor() != follow_up.run.executor {
        return Action::Drop("its channel now routes to another project or executor".into());
    }
    if !valid_reference(&follow_up.run.reference) {
        return Action::Drop("invalid run reference".into());
    }
    if fired_last_day >= config.follow_ups.max_per_day {
        return Action::Drop("daily limit".into());
    }
    // A continued run, as `conversation::job_for` builds it: the bare
    // prompt, no worktree.
    Action::Fire(Job {
        project: route.project().to_path_buf(),
        prompt: fired_prompt(&follow_up.note),
        title: format!(
            "Follow-up: {}",
            follow_up.note.chars().take(60).collect::<String>()
        ),
        worktree: None,
        continue_from: Some(follow_up.run.reference.clone()),
    })
}

/// The wall clock, injected so tests never sleep.
#[derive(Clone)]
pub struct Clock {
    /// Unix seconds.
    pub now: Arc<dyn Fn() -> i64 + Send + Sync>,
    /// Unix seconds as local wall-clock time.
    pub local: fn(i64) -> NaiveDateTime,
    /// Local wall-clock time as unix seconds: the earlier instant when the
    /// time occurs twice (autumn), none when it does not occur (spring).
    pub from_local: fn(NaiveDateTime) -> Option<i64>,
}

impl Clock {
    pub fn system() -> Self {
        use chrono::TimeZone;
        Self {
            now: Arc::new(|| chrono::Utc::now().timestamp()),
            local: |unix| {
                chrono::Local
                    .timestamp_opt(unix, 0)
                    .earliest()
                    .map(|time| time.naive_local())
                    .unwrap_or_default()
            },
            from_local: |local| {
                chrono::Local
                    .from_local_datetime(&local)
                    .earliest()
                    .map(|time| time.timestamp())
            },
        }
    }

    /// The instant of a local time. A time skipped by the spring change is
    /// read with the offset from before the change, as clocks show it after:
    /// 02:30 that never happened is the instant shown as 03:30.
    fn instant(&self, local: NaiveDateTime) -> i64 {
        (self.from_local)(local)
            .or_else(|| (self.from_local)(local - TimeDelta::hours(1)).map(|t| t + 3600))
            .unwrap_or_else(|| local.and_utc().timestamp())
    }
}
