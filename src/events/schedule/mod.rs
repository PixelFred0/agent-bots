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

use crate::core::proactive::{Outcome, Presence, ProactiveRunner, Source};

pub use config::*;
pub use handler::*;

/// Reads no credentials: a schedule is a clock.
pub const SECRET_ENV: crate::core::secrets::SecretEnv = crate::core::secrets::SecretEnv::NONE;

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
    // The daemon checks who it posts as when an adapter starts (cookout's
    // agent keys); a one-shot run has no adapter, so it checks here.
    if let Some(platform) = runner.proactive.platform_for(&schedule.target) {
        platform.check_identity(&schedule.target).await?;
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
            bail!("{}", message.text())
        }
    }
}

#[cfg(test)]
mod tests;
