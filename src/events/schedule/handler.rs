//! The tick decision, the check-in prompt and message, and the clock loop.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use chrono::{NaiveDateTime, TimeDelta};

#[cfg(test)]
use crate::config::ExecutorKind;
use crate::conversation::{Route, project_name};
use crate::executor::{Executor, Job};
use crate::source::{self, Message, Outcome, Presence, ProactiveRunner, Rich, SILENCE_SENTINEL};

use super::config::Schedule;

/// A tick noticed later than this (the Mac was asleep, the bot was down) is
/// skipped instead of run late.
const LATE_GRACE: TimeDelta = TimeDelta::minutes(5);

/// How long the scheduler sleeps at most between looks at the wall clock. A
/// timer alone is not enough: timers stand still while the machine sleeps.
const CLOCK_CHECK_EVERY: Duration = Duration::from_secs(30);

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
pub(super) struct Runner {
    pub(super) proactive: Arc<ProactiveRunner>,
}

impl Runner {
    /// Runs the check-in in its target's route; `None` while the target is
    /// a Discord channel that is not registered (the tick is skipped).
    pub(super) async fn run(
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
    pub(super) async fn follow(&self, schedule: &Schedule) -> anyhow::Result<()> {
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
