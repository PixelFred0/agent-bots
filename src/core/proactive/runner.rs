//! Running one proactive job ([`run_proactive_job`]) and posting messages
//! where they belong, through the platform that owns the destination.

use std::time::Instant;

use tokio::sync::watch;

use super::is_silent;
use super::{
    Body, Message, Outcome, PostContext, ProactivePosting, ProactiveRunner, Rich, RunReport,
};
use crate::core::config::{Destination, ExecutorKind};
use crate::core::store::{Conversation, valid_reference};
use crate::executors::{Executor, Job, Progress};

/// Runs one proactive job to its end and builds the message. Posting is the
/// caller's job.
pub async fn run_proactive_job(
    job: &Job,
    executor_kind: ExecutorKind,
    executor: &dyn Executor,
    header: &Rich,
    failed_header: &Rich,
) -> Outcome {
    let (progress_tx, progress_rx) = watch::channel(Progress::default());
    let started = Instant::now();
    let result = executor.run(job, &progress_tx).await;
    if let Ok(out) = &result
        && is_silent(&out.reply)
    {
        return Outcome::Silent;
    }
    let progress = progress_rx.borrow().clone();
    let run = result
        .as_ref()
        .ok()
        .and_then(|out| out.reference.clone())
        .filter(|reference| valid_reference(reference))
        .map(|reference| {
            (
                Conversation {
                    executor: executor_kind,
                    reference,
                },
                job.project.clone(),
            )
        });
    let failed = result.is_err();
    let message = Message {
        body: Body::Run(RunReport {
            header: header.clone(),
            failed_header: failed_header.clone(),
            executor: executor_kind,
            project: job.project.clone(),
            progress,
            elapsed: started.elapsed(),
            result: result.map_err(|err| err.to_string()),
        }),
        run,
    };
    if failed {
        Outcome::Failed(message)
    } else {
        Outcome::Report(message)
    }
}

impl ProactiveRunner {
    /// What the platforms may use.
    pub fn context(&self) -> PostContext<'_> {
        PostContext {
            config: &self.config,
            store: self.store.as_ref(),
            locks: &self.locks,
        }
    }

    /// The platform that owns `destination`.
    pub fn platform_for(&self, destination: &Destination) -> Option<&dyn ProactivePosting> {
        self.platforms
            .iter()
            .find(|platform| platform.owns(destination))
            .map(|platform| &**platform)
    }

    /// Posts a message where it belongs and logs a failure.
    pub async fn post(&self, destination: &Destination, label: &str, message: &Message) {
        if let Err(err) = self.try_post(destination, label, message).await {
            eprintln!("{label}: could not post in {destination}: {err:#}");
        }
    }

    /// Posts a message where it belongs, rendered by the platform that owns
    /// the destination.
    pub async fn try_post(
        &self,
        destination: &Destination,
        label: &str,
        message: &Message,
    ) -> anyhow::Result<()> {
        let platform = self
            .platform_for(destination)
            .ok_or_else(|| anyhow::anyhow!("no platform posts to {destination}"))?;
        platform
            .post_message(&self.context(), destination, label, message)
            .await
    }
}
