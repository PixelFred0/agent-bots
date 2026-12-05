//! Scheduled check-ins: the bot starts a run by itself, on a clock, and posts
//! the result in the schedule's Discord channel, but only when the agent found
//! something that needs the owner.
//!
//! `config` holds a `[[schedules]]` entry and when it is due, and `handler`
//! the tick decision, the check-in prompt and message, and the clock loop.
//! The source that runs them and the `--run-schedule` hook are here.

pub mod config;
mod handler;

use std::sync::Arc;

use anyhow::{Context, bail};
use async_trait::async_trait;
use tokio::task::JoinSet;

use crate::config::Destination;
use crate::source::{Outcome, Presence, ProactiveRunner, Source};

pub use config::*;
pub use handler::*;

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
mod tests;
