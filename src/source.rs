//! Event sources turn something from the outside world (a chat mention, a
//! clock, GitHub polling, later a webhook) into executor jobs, and report the
//! result back where it came from.

use std::sync::Arc;

use anyhow::Context;
use async_trait::async_trait;
use serenity::all::Http;
use tokio::sync::watch;

use crate::config::{ChannelRoute, Config, ExecutorKind};
use crate::discord;
use crate::executor::{Executor, Executors, Job, Progress, RunOutput};

#[async_trait]
pub trait Source: Send {
    /// Short name for logs.
    fn name(&self) -> &'static str;

    /// Receives events until the source stops or fails. Each accepted event is
    /// handed to an executor and its outcome reported back to the origin.
    async fn run(self: Box<Self>) -> anyhow::Result<()>;
}

/// The agent answers with exactly this when nothing needs the owner; the bot
/// then posts nothing.
pub const SILENCE_SENTINEL: &str = "NOTHING_TO_REPORT";

/// Whether the agent's answer is the silence sentinel. Only an answer that is
/// nothing but the sentinel counts (code quotes, bold and a full stop around it
/// are forgiven); when in doubt the answer is posted.
pub fn is_silent(reply: &str) -> bool {
    reply
        .trim_matches(|c: char| c.is_whitespace() || "`*.\"'".contains(c))
        .eq(SILENCE_SENTINEL)
}

/// How one proactive run (scheduled check-in or external event) ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// Nothing needs the owner: post nothing.
    Silent,
    /// The message to post.
    Report(String),
    /// The run failed; the message says how.
    Failed(String),
}

/// Formats a proactive message (check-in or external event) with its header,
/// neutralized answer (or error) and continuation footer so a Discord reply
/// resumes the same run (`discord::continuation_in`).
pub fn format_proactive_message(
    header: &str,
    failed_header: &str,
    executor: ExecutorKind,
    link: Option<&str>,
    result: &anyhow::Result<RunOutput>,
) -> String {
    let link = link
        .map(|link| format!(" · [open in T3](<{link}>)"))
        .unwrap_or_default();
    match result {
        Ok(out) => {
            // The answer can repeat text the agent read; only the footer
            // added below may name the run.
            let reply = match out.reply.trim() {
                "" => "(the agent gave no answer)".to_string(),
                reply => discord::neutralize_footers(reply),
            };
            let footer = out
                .reference
                .as_deref()
                .map(|reference| format!("\n\n-# {executor} `{reference}`"))
                .unwrap_or_default();
            format!("{header}{link}\n{reply}{footer}")
        }
        Err(err) => format!(
            "{failed_header}{link}\n{}",
            discord::neutralize_footers(&err.to_string())
        ),
    }
}

/// Runs one proactive job to its end and formats the message. Posting is the
/// caller's job.
pub async fn run_proactive_job(
    job: &Job,
    executor_kind: ExecutorKind,
    executor: &dyn Executor,
    header: &str,
    failed_header: &str,
) -> Outcome {
    let (progress_tx, progress_rx) = watch::channel(Progress::default());
    let result = executor.run(job, &progress_tx).await;
    if let Ok(out) = &result
        && is_silent(&out.reply)
    {
        return Outcome::Silent;
    }
    let message = format_proactive_message(
        header,
        failed_header,
        executor_kind,
        progress_rx.borrow().link.as_deref(),
        &result,
    );
    match result {
        Ok(_) => Outcome::Report(message),
        Err(_) => Outcome::Failed(message),
    }
}

/// Shared Discord REST client and executor lookup for proactive sources
/// (schedules, GitHub events, and future external sources).
pub struct ProactiveRunner {
    pub http: Http,
    pub config: Arc<Config>,
    pub executors: Arc<Executors>,
}

impl ProactiveRunner {
    pub fn new(token: &str, config: Arc<Config>, executors: Arc<Executors>) -> Self {
        Self {
            // Posting needs only Discord's REST API, so proactive sources have
            // their own client and do not depend on the gateway connection.
            http: Http::new(token),
            config,
            executors,
        }
    }

    pub fn route_and_executor(
        &self,
        channel_id: u64,
    ) -> anyhow::Result<(&ChannelRoute, &Arc<dyn Executor>)> {
        let route = self
            .config
            .discord
            .route(channel_id)
            .with_context(|| format!("channel {channel_id} is not configured"))?;
        let executor = self
            .executors
            .get(&route.executor)
            .with_context(|| format!("no `{}` executor is available", route.executor))?;
        Ok((route, executor))
    }

    pub async fn post(&self, channel_id: u64, label: &str, message: &str) {
        if let Err(err) = discord::post(&self.http, channel_id, message).await {
            eprintln!("{label}: could not post in {channel_id}: {err:#}");
        }
    }
}
