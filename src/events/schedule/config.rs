//! A `[[schedules]]` entry: times of day, quiet hours, and when it is due.

use std::str::FromStr;

use anyhow::{Context, anyhow, bail};
use chrono::{Datelike, Days, NaiveDate, NaiveDateTime, Weekday};
use serde::Deserialize;

use crate::core::config::Destination;

const MINUTES_PER_DAY: u32 = 24 * 60;

/// A wall-clock time, as minutes since local midnight.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct TimeOfDay(pub(super) u32);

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
        let target = crate::core::config::destination(
            &format!("schedule `{name}`"),
            crate::core::config::DestinationFields {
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
