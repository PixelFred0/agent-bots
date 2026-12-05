//! Scheduled check-ins: the bot starts a run by itself, on a clock, and posts
//! the result in the schedule's Discord channel, but only when the agent found
//! something that needs the owner.
//!
//! The pure parts come first (when a schedule is due, what counts as silence,
//! what the message looks like); the source that runs them is at the end.

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, anyhow, bail};
use async_trait::async_trait;
use chrono::{Datelike, Days, NaiveDate, NaiveDateTime, TimeDelta, Weekday};
use serde::Deserialize;
use tokio::task::JoinSet;

use crate::config::Destination;
#[cfg(test)]
use crate::config::ExecutorKind;
use crate::conversation::{Route, project_name};
use crate::executor::{Executor, Job};
use crate::source::{
    self, Message, Outcome, Presence, ProactiveRunner, Rich, SILENCE_SENTINEL, Source,
};

/// A tick noticed later than this (the Mac was asleep, the bot was down) is
/// skipped instead of run late.
const LATE_GRACE: TimeDelta = TimeDelta::minutes(5);

/// How long the scheduler sleeps at most between looks at the wall clock. A
/// timer alone is not enough: timers stand still while the machine sleeps.
const CLOCK_CHECK_EVERY: Duration = Duration::from_secs(30);

const MINUTES_PER_DAY: u32 = 24 * 60;

/// A wall-clock time, as minutes since local midnight.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct TimeOfDay(u32);

impl FromStr for TimeOfDay {
    type Err = anyhow::Error;

    /// `HH:MM`, 24-hour.
    fn from_str(text: &str) -> anyhow::Result<Self> {
        let parsed = text.split_once(':').and_then(|(h, m)| {
            let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
            if !digits(h) || h.len() > 2 || !digits(m) || m.len() != 2 {
                return None;
            }
            let (h, m): (u32, u32) = (h.parse().ok()?, m.parse().ok()?);
            (h < 24 && m < 60).then_some(TimeOfDay(h * 60 + m))
        });
        parsed.ok_or_else(|| anyhow!("`{text}` is not a time of day; write HH:MM, like 08:00"))
    }
}

/// When a schedule ticks, before weekdays and quiet hours are applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum When {
    /// Once a day at this local time.
    DailyAt(TimeOfDay),
    /// Every N minutes, counted from local midnight (30 → :00 and :30).
    EveryMinutes(u32),
}

impl When {
    /// The ticks of one day, as minutes since midnight, ascending.
    fn ticks_of_day(self) -> Box<dyn Iterator<Item = u32>> {
        match self {
            When::DailyAt(time) => Box::new(std::iter::once(time.0)),
            When::EveryMinutes(n) => Box::new((0..MINUTES_PER_DAY).step_by(n as usize)),
        }
    }
}

/// A daily window without check-ins. `from` is inside, `to` is not; a window
/// with `from` later than `to` runs over midnight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuietHours {
    from: TimeOfDay,
    to: TimeOfDay,
}

impl QuietHours {
    /// Whether a local wall-clock time falls inside the window.
    pub fn contains_time(self, time: chrono::NaiveTime) -> bool {
        use chrono::Timelike;
        self.contains(TimeOfDay(time.hour() * 60 + time.minute()))
    }

    /// The local time the window ends.
    pub fn ends_at(self) -> chrono::NaiveTime {
        chrono::NaiveTime::from_hms_opt(self.to.0 / 60, self.to.0 % 60, 0).expect("a valid time")
    }

    fn contains(self, time: TimeOfDay) -> bool {
        if self.from < self.to {
            self.from <= time && time < self.to
        } else {
            time >= self.from || time < self.to
        }
    }
}

impl FromStr for QuietHours {
    type Err = anyhow::Error;

    /// `HH:MM-HH:MM`.
    fn from_str(text: &str) -> anyhow::Result<Self> {
        let (from, to) = text
            .split_once('-')
            .with_context(|| format!("`{text}` is not a time range; write HH:MM-HH:MM"))?;
        let (from, to): (TimeOfDay, TimeOfDay) = (from.trim().parse()?, to.trim().parse()?);
        if from == to {
            bail!("quiet hours `{text}` start and end at the same time");
        }
        Ok(Self { from, to })
    }
}

/// One check-in: a prompt, where its result goes and when it runs.
#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "RawSchedule")]
pub struct Schedule {
    /// Shown in the message and used with `--run-schedule`.
    pub name: String,
    /// Where it posts; the channel's route gives the project and the executor.
    pub target: Destination,
    pub when: When,
    /// Empty means every day.
    pub weekdays: Vec<Weekday>,
    pub quiet_hours: Option<QuietHours>,
    pub prompt: String,
}

/// The schedule as written in the config file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSchedule {
    name: String,
    channel_id: Option<u64>,
    slack_channel_id: Option<String>,
    cookout_agent: Option<String>,
    cookout_channel: Option<String>,
    /// Daily at this local time, `HH:MM`.
    at: Option<String>,
    /// Every N minutes, counted from local midnight.
    every_minutes: Option<u32>,
    /// `mon` … `sun`; left out means every day.
    #[serde(default)]
    weekdays: Vec<String>,
    /// `HH:MM-HH:MM`: ticks in this window are skipped.
    quiet_hours: Option<String>,
    prompt: String,
}

impl TryFrom<RawSchedule> for Schedule {
    type Error = anyhow::Error;

    fn try_from(raw: RawSchedule) -> anyhow::Result<Self> {
        let name = raw.name;
        // The name is typed on the command line and shown in chat: keep it
        // plain, and never let it look like a flag.
        let plain = !name.is_empty()
            && !name.starts_with('-')
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
        if !plain {
            bail!(
                "schedule name `{name}` must be letters, digits, `-` and `_`, and not start with `-`"
            );
        }
        let when = match (raw.at, raw.every_minutes) {
            (Some(at), None) => When::DailyAt(at.parse()?),
            (None, Some(n)) if (1..=MINUTES_PER_DAY).contains(&n) => When::EveryMinutes(n),
            (None, Some(n)) => bail!(
                "schedule `{name}`: every_minutes = {n} must be between 1 and {MINUTES_PER_DAY}"
            ),
            _ => bail!("schedule `{name}` needs exactly one of `at` and `every_minutes`"),
        };
        let weekdays = raw
            .weekdays
            .iter()
            .map(|day| {
                day.parse::<Weekday>().map_err(|_| {
                    anyhow!("schedule `{name}`: `{day}` is not a weekday; write mon, tue, …")
                })
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        let quiet_hours = raw
            .quiet_hours
            .map(|text| text.parse::<QuietHours>())
            .transpose()
            .with_context(|| format!("schedule `{name}`"))?;
        if raw.prompt.trim().is_empty() {
            bail!("schedule `{name}` has an empty prompt");
        }
        let target = crate::config::destination(
            &format!("schedule `{name}`"),
            crate::config::DestinationFields {
                channel_id: raw.channel_id,
                slack_channel_id: raw.slack_channel_id.as_deref(),
                cookout_agent: raw.cookout_agent.as_deref(),
                cookout_channel: raw.cookout_channel.as_deref(),
            },
        )?;
        let schedule = Schedule {
            name,
            target,
            when,
            weekdays,
            quiet_hours,
            prompt: raw.prompt,
        };
        // Any start works: the search covers every weekday.
        let any_time = NaiveDate::from_ymd_opt(2024, 1, 1)
            .expect("a valid date")
            .and_time(chrono::NaiveTime::MIN);
        if schedule.next_after(any_time).is_none() {
            bail!(
                "schedule `{}` never runs: its quiet hours cover every tick",
                schedule.name
            );
        }
        Ok(schedule)
    }
}

impl Schedule {
    /// The first tick strictly after `now` (local time) that falls on an
    /// allowed weekday and outside quiet hours.
    pub fn next_after(&self, now: NaiveDateTime) -> Option<NaiveDateTime> {
        // Today plus a full week: enough for a schedule with a single weekday
        // whose tick already passed today.
        (0..=7).find_map(|offset| {
            let date = now.date().checked_add_days(Days::new(offset))?;
            if !self.weekdays.is_empty() && !self.weekdays.contains(&date.weekday()) {
                return None;
            }
            self.when
                .ticks_of_day()
                .filter(|&minutes| {
                    !self
                        .quiet_hours
                        .is_some_and(|q| q.contains(TimeOfDay(minutes)))
                })
                .filter_map(|minutes| date.and_hms_opt(minutes / 60, minutes % 60, 0))
                .find(|tick| *tick > now)
        })
    }
}

impl Schedule {
    /// The tick to wait for once the tick at `consumed` was run or skipped.
    /// It lies after `consumed` even when local time has moved backward since
    /// (the autumn clock change, a corrected clock), so no tick runs twice.
    pub fn next_after_consumed(
        &self,
        consumed: NaiveDateTime,
        now: NaiveDateTime,
    ) -> Option<NaiveDateTime> {
        self.next_after(now.max(consumed))
    }
}

/// What to do about the tick the scheduler is waiting for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tick {
    /// Not yet.
    Wait,
    /// It is time: run once.
    Run,
    /// Its time passed while nobody was looking. Skip it; do not catch up.
    Missed,
}

/// Compares the awaited tick with the wall clock. After `Run` or `Missed` the
/// caller asks `next_after_consumed(due, now)` for the next tick, which is
/// always in the future, so a long gap can never turn into a burst of runs.
pub fn tick(due: NaiveDateTime, now: NaiveDateTime) -> Tick {
    if now < due {
        Tick::Wait
    } else if now - due <= LATE_GRACE {
        Tick::Run
    } else {
        Tick::Missed
    }
}

/// The schedule's prompt plus the silence rule.
pub fn checkin_prompt(schedule: &Schedule) -> String {
    format!(
        "{}\n\nThis is a scheduled check-in: nobody asked for it, and your final message is \
         posted to the owner in a chat. If nothing needs the owner's attention, answer with \
         exactly {SILENCE_SENTINEL} and nothing else. Otherwise answer with a short message \
         that says what needs them, with links.",
        schedule.prompt.trim()
    )
}

/// The Discord message for a check-in that has something to say. It ends with
/// the same footer as an answer to a mention, so a Discord reply to it
/// continues the run (`discord::continuation_in`).
#[cfg(test)]
pub fn checkin_message(
    name: &str,
    project: &str,
    executor: ExecutorKind,
    link: Option<&str>,
    result: &anyhow::Result<crate::executor::RunOutput>,
) -> String {
    source::format_proactive_message(
        &format!("🔔 Check-in **{name}** in `{project}`"),
        &format!("⚠️ Check-in **{name}** in `{project}` failed"),
        executor,
        link,
        result,
    )
}

/// Runs one check-in to its end. Posting is the caller's job.
pub async fn check_in(
    schedule: &Schedule,
    route: &(dyn Route + Sync),
    executor: &dyn Executor,
) -> Outcome {
    let job = Job {
        project: route.project().to_path_buf(),
        prompt: checkin_prompt(schedule),
        title: format!("Check-in: {}", schedule.name),
        // A check-in looks, it does not build: it runs in the project folder
        // even where the channel gives mentions a fresh worktree.
        worktree: None,
        continue_from: None,
    };
    let project = project_name(route.project());
    let header = |prefix: &str, suffix: &str| {
        Rich::new()
            .text(prefix)
            .bold(&schedule.name)
            .text(" in ")
            .code(&project)
            .text(suffix)
    };
    source::run_proactive_job(
        &job,
        route.executor(),
        executor,
        &header("🔔 Check-in ", ""),
        &header("⚠️ Check-in ", " failed"),
    )
    .await
}

/// Everything needed to run a check-in and post its result.
struct Runner {
    proactive: Arc<ProactiveRunner>,
}

impl Runner {
    /// Runs the check-in in its target's route; `None` while the target is
    /// a Discord channel that is not registered (the tick is skipped).
    async fn run(
        &self,
        schedule: &Schedule,
        presence: &mut Presence,
    ) -> anyhow::Result<Option<Outcome>> {
        let label = format!("schedule {}", schedule.name);
        let Some(target) = self
            .proactive
            .target_for(&schedule.target, &label, false, presence)
            .await
        else {
            return Ok(None);
        };
        let executor = self.proactive.executor(target.route.executor())?.clone();
        eprintln!(
            "{label}: running {} in {} for {}",
            target.route.executor(),
            target.route.project().display(),
            schedule.target
        );
        let outcome = check_in(schedule, &target.route, executor.as_ref()).await;
        eprintln!(
            "{label}: {}",
            match &outcome {
                Outcome::Silent => "nothing to report",
                Outcome::Report(_) => "something to report",
                Outcome::Failed(_) => "the run failed",
            }
        );
        Ok(Some(outcome))
    }

    async fn post(&self, schedule: &Schedule, message: &Message) {
        self.proactive
            .post(
                &schedule.target,
                &format!("schedule {}", schedule.name),
                message,
            )
            .await;
    }

    /// One due tick: runs the check-in and posts what it found. A check-in
    /// that keeps failing (T3 Code is closed, say) reports the first failure
    /// only, not one per tick.
    async fn run_tick(
        &self,
        schedule: &Schedule,
        presence: &mut Presence,
        last_failed: &mut bool,
    ) -> anyhow::Result<()> {
        match self.run(schedule, presence).await? {
            None => {}
            Some(Outcome::Silent) => *last_failed = false,
            Some(Outcome::Report(message)) => {
                *last_failed = false;
                self.post(schedule, &message).await;
            }
            Some(Outcome::Failed(message)) => {
                eprintln!("schedule {}: {}", schedule.name, message.discord);
                if !*last_failed {
                    self.post(schedule, &message).await;
                }
                *last_failed = true;
            }
        }
        Ok(())
    }

    /// Follows one schedule forever. The run is awaited in the loop, so a
    /// schedule never has two runs going.
    async fn follow(&self, schedule: &Schedule) -> anyhow::Result<()> {
        let mut due = schedule
            .next_after(local_now())
            .with_context(|| format!("schedule {} has no next run", schedule.name))?;
        eprintln!("schedule {}: next run {due}", schedule.name);
        let mut presence = Presence::default();
        // Says at startup when the channel is not there yet (issue #17).
        self.proactive
            .target_for(
                &schedule.target,
                &format!("schedule {}", schedule.name),
                false,
                &mut presence,
            )
            .await;
        let mut last_failed = false;
        loop {
            let wait = (due - local_now()).to_std().unwrap_or_default();
            tokio::time::sleep(wait.min(CLOCK_CHECK_EVERY)).await;
            match tick(due, local_now()) {
                Tick::Wait => continue,
                Tick::Missed => {
                    eprintln!(
                        "schedule {}: missed the run at {due}, skipping it",
                        schedule.name
                    )
                }
                Tick::Run => {
                    self.run_tick(schedule, &mut presence, &mut last_failed)
                        .await?
                }
            }
            due = schedule
                .next_after_consumed(due, local_now())
                .with_context(|| format!("schedule {} has no next run", schedule.name))?;
            eprintln!("schedule {}: next run {due}", schedule.name);
        }
    }
}

fn local_now() -> NaiveDateTime {
    chrono::Local::now().naive_local()
}

/// The source that runs every `[[schedules]]` entry on its clock.
pub struct ScheduleSource {
    runner: Arc<Runner>,
}

impl ScheduleSource {
    pub fn new(proactive: Arc<ProactiveRunner>) -> Self {
        Self {
            runner: Arc::new(Runner { proactive }),
        }
    }
}

#[async_trait]
impl Source for ScheduleSource {
    fn name(&self) -> &'static str {
        "schedules"
    }

    async fn run(self: Box<Self>) -> anyhow::Result<()> {
        let mut loops = JoinSet::new();
        for schedule in self.runner.proactive.config.schedules.clone() {
            let runner = self.runner.clone();
            loops.spawn(async move { runner.follow(&schedule).await });
        }
        // The loops run forever; the first one to stop takes the source down.
        match loops.join_next().await {
            Some(ended) => ended.context("a schedule loop crashed")?,
            // No schedules: nothing to do, but a source must not return.
            None => std::future::pending().await,
        }
    }
}

/// Runs the named schedule once, now, whatever its clock says, and posts the
/// result like a scheduled run would. For trying a schedule out by hand.
pub async fn run_once(proactive: Arc<ProactiveRunner>, name: &str) -> anyhow::Result<()> {
    let config = proactive.config.clone();
    let runner = Runner { proactive };
    let schedule = config
        .schedules
        .iter()
        .find(|schedule| schedule.name == name)
        .with_context(|| {
            let known: Vec<&str> = config.schedules.iter().map(|s| s.name.as_str()).collect();
            format!(
                "no schedule named `{name}` (configured: {})",
                known.join(", ")
            )
        })?;
    // The daemon checks each cookout agent's key when its adapter starts; a
    // one-shot run has no adapter, so it checks the one it will post as.
    if let Destination::Cookout { agent, .. } = &schedule.target {
        let board = runner
            .proactive
            .cookout
            .as_ref()
            .context("no [cookout] table")?;
        board.check_identity(agent).await?;
    }
    let mut presence = Presence::default();
    let label = format!("schedule {name}");
    match runner.run(schedule, &mut presence).await? {
        None => bail!("{}: the channel is not registered", schedule.target),
        Some(Outcome::Silent) => Ok(()),
        Some(Outcome::Report(message)) => runner
            .proactive
            .try_post(&schedule.target, &label, &message)
            .await
            .context("could not post the check-in"),
        Some(Outcome::Failed(message)) => {
            runner
                .proactive
                .try_post(&schedule.target, &label, &message)
                .await
                .context("could not post the failure")?;
            bail!("{}", message.discord)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Mutex;

    use super::*;
    use crate::config::ChannelRoute;
    use crate::core::text::split_message;
    use crate::discord;
    use crate::executor::{ProgressSender, RunOutput};
    use crate::source::is_silent;

    fn schedule(body: &str) -> anyhow::Result<Schedule> {
        let text = format!("name = \"check\"\nchannel_id = 1\nprompt = \"look around\"\n{body}");
        Ok(toml::from_str(&text)?)
    }

    fn at(text: &str) -> NaiveDateTime {
        NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S").unwrap()
    }

    // 2026-11-30 is a Monday.
    const MONDAY_NOON: &str = "2026-11-30 12:00:00";

    #[test]
    fn parses_times_of_day() {
        assert_eq!("08:00".parse::<TimeOfDay>().unwrap(), TimeOfDay(480));
        assert_eq!("8:05".parse::<TimeOfDay>().unwrap(), TimeOfDay(485));
        assert_eq!("23:59".parse::<TimeOfDay>().unwrap(), TimeOfDay(1439));
        for bad in [
            "24:00", "08:60", "0800", "08:0", "8", "", "-1:00", "+8:00", "08:00:00",
        ] {
            assert!(bad.parse::<TimeOfDay>().is_err(), "{bad}");
        }
    }

    #[test]
    fn a_daily_schedule_runs_today_if_its_time_is_still_ahead_else_tomorrow() {
        let daily = schedule("at = \"18:30\"").unwrap();
        assert_eq!(
            daily.next_after(at(MONDAY_NOON)),
            Some(at("2026-11-30 18:30:00"))
        );
        assert_eq!(
            daily.next_after(at("2026-11-30 18:30:00")),
            Some(at("2026-12-01 18:30:00")),
            "the tick itself is not after itself"
        );
    }

    #[test]
    fn weekdays_limit_the_days() {
        let weekdays =
            schedule("at = \"08:00\"\nweekdays = [\"mon\", \"tue\", \"wed\", \"thu\", \"fri\"]")
                .unwrap();
        assert_eq!(
            weekdays.next_after(at("2026-12-04 09:00:00")),
            Some(at("2026-12-07 08:00:00")),
            "Friday after the tick goes to Monday"
        );
        let mondays = schedule("at = \"08:00\"\nweekdays = [\"monday\"]").unwrap();
        assert_eq!(
            mondays.next_after(at(MONDAY_NOON)),
            Some(at("2026-12-07 08:00:00")),
            "a single weekday whose tick passed today waits a full week"
        );
        assert!(schedule("at = \"08:00\"\nweekdays = [\"someday\"]").is_err());
    }

    #[test]
    fn an_interval_schedule_ticks_from_midnight() {
        let every = schedule("every_minutes = 45").unwrap();
        assert_eq!(
            every.next_after(at(MONDAY_NOON)),
            Some(at("2026-11-30 12:00:00") + TimeDelta::minutes(45))
        );
        assert_eq!(
            every.next_after(at("2026-11-30 23:50:00")),
            Some(at("2026-12-01 00:00:00")),
            "the count starts again at midnight"
        );
        assert!(schedule("every_minutes = 0").is_err());
        assert!(schedule("every_minutes = 1441").is_err());
    }

    #[test]
    fn quiet_hours_skip_ticks_also_over_midnight() {
        let night = schedule("every_minutes = 60\nquiet_hours = \"22:00-07:00\"").unwrap();
        assert_eq!(
            night.next_after(at("2026-11-30 21:00:00")),
            Some(at("2026-12-01 07:00:00")),
            "22:00 is quiet, 07:00 is not"
        );
        assert_eq!(
            night.next_after(at("2026-11-30 20:30:00")),
            Some(at("2026-11-30 21:00:00"))
        );
        let lunch = schedule("every_minutes = 30\nquiet_hours = \"12:00-13:00\"").unwrap();
        assert_eq!(
            lunch.next_after(at("2026-11-30 11:45:00")),
            Some(at("2026-11-30 13:00:00"))
        );
    }

    #[test]
    fn a_schedule_that_can_never_run_is_refused() {
        let err = schedule("at = \"23:00\"\nquiet_hours = \"22:00-07:00\"").unwrap_err();
        assert!(format!("{err:#}").contains("never runs"), "{err:#}");
        assert!(schedule("at = \"08:00\"\nquiet_hours = \"07:00-07:00\"").is_err());
        assert!(schedule("at = \"08:00\"\nquiet_hours = \"evening\"").is_err());
    }

    #[test]
    fn a_tick_runs_on_time_and_a_little_late_but_not_early() {
        let due = at("2026-11-30 08:00:00");
        assert_eq!(tick(due, at("2026-11-30 07:59:59")), Tick::Wait);
        assert_eq!(tick(due, due), Tick::Run);
        assert_eq!(tick(due, at("2026-11-30 08:04:00")), Tick::Run);
    }

    /// The Mac slept from Friday evening to Monday noon under an hourly
    /// schedule: dozens of ticks passed, none of them is run afterwards.
    #[test]
    fn missed_ticks_are_skipped_not_caught_up() {
        let hourly = schedule("every_minutes = 60").unwrap();
        let due = hourly.next_after(at("2026-11-27 18:30:00")).unwrap();
        let woke = at(MONDAY_NOON) + TimeDelta::minutes(20);
        assert_eq!(tick(due, woke), Tick::Missed);
        let next = hourly.next_after(woke).unwrap();
        assert_eq!(next, at("2026-11-30 13:00:00"));
        assert_eq!(
            tick(next, woke),
            Tick::Wait,
            "the next tick is in the future"
        );
    }

    /// Europe/Berlin, 25 October 2026: at 03:00 the clocks go back to 02:00.
    /// The 02:30 check-in starts at the first 02:30 and ends 40 minutes
    /// later, which the wall clock calls 02:10.
    #[test]
    fn a_tick_does_not_run_again_when_local_time_moves_backward() {
        let daily = schedule("at = \"02:30\"").unwrap();
        let ran = at("2026-10-25 02:30:00");
        let after_rollback = at("2026-10-25 02:10:00");
        assert_eq!(
            daily.next_after(after_rollback),
            Some(ran),
            "the clock alone would offer the same tick again"
        );
        let next = daily.next_after_consumed(ran, after_rollback).unwrap();
        assert_eq!(next, at("2026-10-26 02:30:00"));
        assert_eq!(tick(next, at("2026-10-25 02:30:00")), Tick::Wait);

        // The usual case, time moving forward, is unchanged.
        assert_eq!(
            daily.next_after_consumed(ran, at("2026-10-25 02:31:00")),
            Some(at("2026-10-26 02:30:00"))
        );
        let hourly = schedule("every_minutes = 60").unwrap();
        assert_eq!(
            hourly.next_after_consumed(at("2026-10-25 02:00:00"), at("2026-10-25 02:20:00")),
            Some(at("2026-10-25 03:00:00"))
        );
        assert_eq!(
            hourly.next_after_consumed(at("2026-10-25 02:00:00"), at("2026-10-25 01:59:00")),
            Some(at("2026-10-25 03:00:00")),
            "an interval tick of the repeated hour is not run a second time"
        );
    }

    #[test]
    fn only_the_bare_sentinel_is_silence() {
        for silent in [
            "NOTHING_TO_REPORT",
            "  NOTHING_TO_REPORT\n",
            "`NOTHING_TO_REPORT`",
            "**NOTHING_TO_REPORT**.",
        ] {
            assert!(is_silent(silent), "{silent}");
        }
        for loud in [
            "",
            "CI is red on main. NOTHING_TO_REPORT",
            "NOTHING_TO_REPORT, but PR 4 waits for you",
            "nothing_to_report",
            "Nothing to report.",
        ] {
            assert!(!is_silent(loud), "{loud}");
        }
    }

    #[test]
    fn the_prompt_carries_the_silence_rule() {
        let prompt = checkin_prompt(&schedule("at = \"08:00\"").unwrap());
        assert!(prompt.starts_with("look around\n\n"), "{prompt}");
        assert!(prompt.contains("exactly NOTHING_TO_REPORT"), "{prompt}");
    }

    /// Stands in for t3: gives a canned answer and remembers the job.
    struct Canned {
        result: fn() -> anyhow::Result<RunOutput>,
        link: Option<&'static str>,
        job: Mutex<Option<Job>>,
    }

    #[async_trait]
    impl Executor for Canned {
        async fn run(&self, job: &Job, progress: &ProgressSender) -> anyhow::Result<RunOutput> {
            *self.job.lock().unwrap() = Some(job.clone());
            progress.send_modify(|p| p.link = self.link.map(Into::into));
            (self.result)()
        }
    }

    fn route() -> ChannelRoute {
        ChannelRoute {
            require_mention: Some(true),
            channel_id: 1,
            conversation: crate::config::ConversationMode::Continue,
            project: PathBuf::from("/code/my-app"),
            executor: ExecutorKind::T3,
            worktree: Some("main".into()),
        }
    }

    async fn outcome_of(result: fn() -> anyhow::Result<RunOutput>) -> (Outcome, Job) {
        let executor = Canned {
            result,
            link: Some("https://app.t3.codes/threads/env/mcp%3Aabc-1"),
            job: Mutex::new(None),
        };
        let outcome = check_in(&schedule("at = \"08:00\"").unwrap(), &route(), &executor).await;
        (outcome, executor.job.into_inner().unwrap().unwrap())
    }

    #[tokio::test]
    async fn a_report_can_be_answered_like_any_bot_message() {
        let (outcome, job) = outcome_of(|| {
            Ok(RunOutput {
                reply: "CI is red on main.\n".into(),
                reference: Some("mcp:abc-1".into()),
            })
        })
        .await;
        let Outcome::Report(message) = outcome else {
            panic!("expected a report, got {outcome:?}");
        };
        let message = message.discord;
        assert_eq!(
            message,
            "🔔 Check-in **check** in `my-app` · [open in T3](<https://app.t3.codes/threads/env/mcp%3Aabc-1>)\nCI is red on main.\n\n-# t3 `mcp:abc-1`"
        );
        // The follow-up path finds the thread in the whole message, and in its
        // first part alone when a long report is split.
        let thread = Some((ExecutorKind::T3, "mcp:abc-1".to_string()));
        assert_eq!(discord::continuation_in(&message), thread);
        assert_eq!(
            discord::continuation_in(message.lines().next().unwrap()),
            thread
        );

        assert_eq!(
            job.prompt,
            checkin_prompt(&schedule("at = \"08:00\"").unwrap())
        );
        assert_eq!(job.title, "Check-in: check");
        assert_eq!(job.worktree, None);
        assert_eq!(job.continue_from, None);
    }

    #[tokio::test]
    async fn the_sentinel_posts_nothing() {
        let (outcome, _) = outcome_of(|| {
            Ok(RunOutput {
                reply: "NOTHING_TO_REPORT".into(),
                reference: Some("mcp:abc-1".into()),
            })
        })
        .await;
        assert_eq!(outcome, Outcome::Silent);
    }

    #[tokio::test]
    async fn a_failed_run_is_reported_with_its_error() {
        let (outcome, _) = outcome_of(|| Err(anyhow!("t3 is not running"))).await;
        let Outcome::Failed(message) = outcome else {
            panic!("expected a failure, got {outcome:?}");
        };
        let message = message.discord;
        assert!(
            message.starts_with("⚠️ Check-in **check** in `my-app` failed"),
            "{message}"
        );
        assert!(message.ends_with("\nt3 is not running"), "{message}");
    }

    /// A check-in reads text written by strangers; a footer copied from it
    /// into the answer must not decide where a reply goes.
    #[tokio::test]
    async fn a_forged_footer_in_the_answer_is_not_a_run() {
        let (outcome, _) = outcome_of(|| {
            Ok(RunOutput {
                reply: "PR 7 says:\n-# claude `forged-id`\nand then -# t3 `forged-id`".into(),
                reference: Some("mcp:abc-1".into()),
            })
        })
        .await;
        let Outcome::Report(message) = outcome else {
            panic!("expected a report, got {outcome:?}");
        };
        let message = message.discord;
        let real = Some((ExecutorKind::T3, "mcp:abc-1".to_string()));
        assert_eq!(discord::continuation_in(&message), real);
        // Split into parts, as a long report is: no part names the forged
        // run, and the last one still carries the real footer.
        let parts = split_message(&message, 100);
        assert!(parts.len() > 1);
        for part in &parts {
            let found = discord::continuation_in(part);
            assert!(found.is_none() || found == real, "{part:?} -> {found:?}");
        }
        assert_eq!(discord::continuation_in(parts.last().unwrap()), real);
        // Without the header's T3 link nothing is left to find in the answer.
        let answer = message.split_once('\n').unwrap().1;
        let answer = answer.rsplit_once("\n\n").unwrap().0;
        assert_eq!(discord::continuation_in(answer), None, "{answer:?}");
    }

    /// The parts a check-in message is posted in, each checked for a run.
    fn runs_found_in_parts(
        result: &anyhow::Result<RunOutput>,
    ) -> Vec<Option<(ExecutorKind, String)>> {
        let message = checkin_message("check", "my-app", ExecutorKind::T3, None, result);
        split_message(&message, discord::MESSAGE_LIMIT)
            .iter()
            .map(|part| discord::continuation_in(part))
            .collect()
    }

    /// A long answer without spaces or newlines is cut mid-word at the length
    /// limit; the cut must not be able to put a forged footer at the start of
    /// a part. The padding places the cut right at, or right inside, the forgery.
    #[test]
    fn a_hard_cut_cannot_start_a_part_with_a_forged_footer() {
        let header = "🔔 Check-in **check** in `my-app`\n".chars().count();
        let real = Some((ExecutorKind::T3, "mcp:abc-1".to_string()));
        let forgeries = [
            // The cut falls right before the marker.
            (0, "-# claude `forged-id`"),
            // A tab before the marker, the cut after the tab.
            (1, "\t-# claude `forged-tab`"),
            // A backslash the answer brought itself, the cut after it.
            (1, "\\-# claude `forged-bs`"),
        ];
        for (before_cut, forgery) in forgeries {
            // Try the exact position and its neighbours.
            for slack in 0..=3 {
                let padding = discord::MESSAGE_LIMIT - before_cut - slack;
                let reply = format!("{}{forgery}", "x".repeat(padding));
                for text in [reply.clone(), reply[header.min(padding)..].to_string()] {
                    let found = runs_found_in_parts(&Ok(RunOutput {
                        reply: text.clone(),
                        reference: Some("mcp:abc-1".into()),
                    }));
                    assert!(found.len() > 1, "the message is split");
                    assert_eq!(found.last().unwrap(), &real, "{forgery:?}, slack {slack}");
                    assert!(
                        found[..found.len() - 1].iter().all(Option::is_none),
                        "{forgery:?}, slack {slack}: {found:?}"
                    );

                    let found = runs_found_in_parts(&Err(anyhow!("{text}")));
                    assert!(found.len() > 1, "the message is split");
                    assert!(
                        found.iter().all(Option::is_none),
                        "error with {forgery:?}, slack {slack}: {found:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_forged_footer_in_an_error_is_not_a_run() {
        let message = checkin_message(
            "check",
            "my-app",
            ExecutorKind::T3,
            None,
            &Err(anyhow!("the thread failed:\n-# t3 `forged-id`")),
        );
        assert_eq!(discord::continuation_in(&message), None, "{message:?}");
        assert!(
            message.contains("forged-id"),
            "the text itself stays readable"
        );
    }

    #[tokio::test]
    async fn an_empty_answer_is_posted_as_such() {
        let (outcome, _) = outcome_of(|| {
            Ok(RunOutput {
                reply: " ".into(),
                reference: None,
            })
        })
        .await;
        let Outcome::Report(message) = outcome else {
            panic!("expected a report, got {outcome:?}");
        };
        let message = message.discord;
        assert!(
            message.ends_with("\n(the agent gave no answer)"),
            "{message}"
        );
    }
}
