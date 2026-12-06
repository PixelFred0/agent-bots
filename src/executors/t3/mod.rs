//! Runs a task as a T3 Code thread.
//!
//! `t3 thread start <project> - --json` starts the thread and returns its id at
//! once; `t3 thread show <id> --json` is then read every few seconds, which
//! gives the live link, the latest intermediate answer and the final state.

pub mod config;

use std::time::Duration;

use anyhow::{Context, anyhow};
use async_trait::async_trait;
use serde::Deserialize;
use tokio::time::Instant;

use self::config::T3Config;
use super::{Executor, Job, Progress, ProgressSender, RunOutput, run_process, stderr_tail};

/// Reads no credentials from the environment: the CLI brings its own
/// sign-in.
pub const SECRET_ENV: crate::core::secrets::SecretEnv = crate::core::secrets::SecretEnv::NONE;

/// How often the thread is read while it runs.
const POLL_INTERVAL: Duration = Duration::from_secs(3);
/// Upper bound for one `t3 thread show` call.
const SHOW_TIMEOUT: Duration = Duration::from_secs(30);
/// Consecutive failed reads after which the run is reported as lost.
const MAX_READ_FAILURES: u32 = 3;

pub struct T3Executor {
    config: T3Config,
    poll_interval: Duration,
}

impl T3Executor {
    pub fn new(config: T3Config) -> Self {
        Self {
            config,
            poll_interval: POLL_INTERVAL,
        }
    }

    fn start_args(&self, job: &Job) -> Vec<String> {
        let mut args: Vec<String> = vec![
            "thread".into(),
            "start".into(),
            job.project.to_string_lossy().into_owned(),
            // The message is read from stdin.
            "-".into(),
            "--title".into(),
            job.title.clone(),
            "--json".into(),
        ];
        if let Some(provider) = &self.config.provider {
            args.extend(["--provider".into(), provider.clone()]);
        }
        if let Some(model) = &self.config.model {
            args.extend(["--model".into(), model.clone()]);
        }
        if let Some(base) = &job.worktree {
            args.extend(["--worktree".into(), base.clone()]);
        }
        args
    }

    fn send_args(thread_id: &str) -> Vec<String> {
        vec![
            "thread".into(),
            "send".into(),
            thread_id.into(),
            // The message is read from stdin.
            "-".into(),
            "--json".into(),
        ]
    }

    /// Starts a new thread, or sends a follow-up to an existing one, and
    /// returns the thread and the run to follow.
    async fn start(&self, job: &Job) -> anyhow::Result<(String, String)> {
        let args = match &job.continue_from {
            Some(thread_id) => Self::send_args(thread_id),
            None => self.start_args(job),
        };
        let output = run_process(
            &self.config.command,
            &args,
            &job.project,
            &job.prompt,
            self.config.timeout(),
        )
        .await?;
        let started = serde_json::from_slice::<Started>(&output.stdout).map_err(|_| {
            // Errors before a run exists (unknown project or thread, server down) are plain text.
            anyhow!("t3 failed ({}): {}", output.status, stderr_tail(&output))
        })?;
        match started.run_id {
            Some(run_id) => Ok((started.thread_id, run_id)),
            // A busy thread takes the message as its next turn, with no run to follow yet.
            None => Err(anyhow!(
                "T3 thread {} is busy; your message was {} as its next turn. Follow it in T3 Code.",
                started.thread_id,
                started.delivery.as_deref().unwrap_or("queued")
            )),
        }
    }

    async fn show(&self, job: &Job, thread_id: &str, limit: Duration) -> anyhow::Result<Show> {
        let args: Vec<String> = vec![
            "thread".into(),
            "show".into(),
            thread_id.into(),
            "--json".into(),
            "--messages".into(),
            "3".into(),
        ];
        let output = run_process(
            &self.config.command,
            &args,
            &job.project,
            "",
            limit.min(SHOW_TIMEOUT),
        )
        .await?;
        serde_json::from_slice::<Show>(&output.stdout).map_err(|_| {
            anyhow!(
                "t3 thread show failed ({}): {}",
                output.status,
                stderr_tail(&output)
            )
        })
    }
}

#[async_trait]
impl Executor for T3Executor {
    async fn run(&self, job: &Job, progress: &ProgressSender) -> anyhow::Result<RunOutput> {
        let deadline = Instant::now() + self.config.timeout();
        let (thread_id, run_id) = self.start(job).await?;
        let mut link = None;
        let mut failures = 0;
        let reference = Some(thread_id.clone());
        publish(
            progress,
            Progress {
                reference: reference.clone(),
                ..Progress::default()
            },
        );

        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                // The t3 CLI has no cancel command, so the thread keeps going.
                return Err(anyhow!(
                    "Stopped waiting for T3 after {}s. Thread {} may still be running in T3 Code; \
                     stop it there if needed.",
                    self.config.timeout_secs,
                    thread_id
                ));
            }

            match self.show(job, &thread_id, remaining).await {
                Ok(show) => {
                    failures = 0;
                    if show.thread.link.is_some() {
                        link.clone_from(&show.thread.link);
                    }
                    match step(&show, &run_id) {
                        Step::Running { latest, waiting } => {
                            publish(
                                progress,
                                Progress {
                                    link: link.clone(),
                                    latest,
                                    waiting_for_input: waiting,
                                    reference: reference.clone(),
                                },
                            );
                        }
                        Step::Done(reply) => {
                            publish(
                                progress,
                                Progress {
                                    link,
                                    reference: reference.clone(),
                                    ..Progress::default()
                                },
                            );
                            return Ok(RunOutput {
                                reply,
                                reference: Some(thread_id),
                            });
                        }
                        Step::Failed { status, detail } => {
                            publish(
                                progress,
                                Progress {
                                    link,
                                    reference: reference.clone(),
                                    ..Progress::default()
                                },
                            );
                            return Err(anyhow!(
                                "T3 thread {} ended `{status}`: {detail}",
                                thread_id
                            ));
                        }
                    }
                }
                Err(err) => {
                    failures += 1;
                    if failures >= MAX_READ_FAILURES {
                        return Err(err)
                            .with_context(|| format!("lost track of T3 thread {}", thread_id));
                    }
                }
            }

            tokio::time::sleep(self.poll_interval.min(remaining)).await;
        }
    }
}

/// Sends `next` only when it differs from what was last sent.
fn publish(progress: &ProgressSender, next: Progress) {
    progress.send_if_modified(|current| {
        let changed = *current != next;
        *current = next;
        changed
    });
}

/// What `t3 thread start --json` (without `--wait`) and `t3 thread send --json`
/// print, e.g. `{"threadId":"mcp:…","runId":"run:…"}`; `send` adds `"link"`,
/// `"status":"starting"` and `"delivery":"started"`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Started {
    thread_id: String,
    #[serde(default)]
    run_id: Option<String>,
    #[serde(default)]
    delivery: Option<String>,
}

/// The fields used from `t3 thread show <id> --json`.
#[derive(Debug, Deserialize)]
struct Show {
    thread: ShowThread,
    #[serde(default)]
    messages: Vec<ShowMessage>,
    #[serde(default)]
    error: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ShowThread {
    status: String,
    #[serde(default)]
    link: Option<String>,
    #[serde(default)]
    pending_request_count: u32,
    #[serde(default)]
    latest_run_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ShowMessage {
    role: String,
    #[serde(default)]
    run_id: Option<String>,
    #[serde(default)]
    text: String,
}

#[derive(Debug, PartialEq, Eq)]
enum Step {
    Running {
        latest: Option<String>,
        waiting: bool,
    },
    Done(String),
    Failed {
        status: String,
        detail: String,
    },
}

/// Thread statuses after which the run will not continue on its own.
const FAILED_STATUSES: &[&str] = &[
    "failed",
    "errored",
    "cancelled",
    "canceled",
    "interrupted",
    "stopped",
];

/// Where our run stands. Statuses other than `completed` and the failed ones
/// (`running`, `queued`, `starting`, `waiting`, anything new) count as running.
fn step(show: &Show, run_id: &str) -> Step {
    let latest = show
        .messages
        .iter()
        .rev()
        .find(|m| m.role == "assistant" && m.run_id.as_deref() == Some(run_id))
        .map(|m| m.text.clone());
    // Right after a follow-up is sent, the thread can still report the end of
    // the previous run; only the state of our own run counts.
    if show
        .thread
        .latest_run_id
        .as_deref()
        .is_some_and(|latest_run| latest_run != run_id)
    {
        return Step::Running {
            latest,
            waiting: false,
        };
    }
    let status = show.thread.status.as_str();
    if status == "completed" {
        return Step::Done(latest.unwrap_or_default());
    }
    if FAILED_STATUSES.contains(&status) {
        let detail = match &show.error {
            Some(serde_json::Value::String(text)) => text.clone(),
            Some(serde_json::Value::Null) | None => "no error message".into(),
            Some(other) => other.to_string(),
        };
        return Step::Failed {
            status: status.into(),
            detail,
        };
    }
    Step::Running {
        latest,
        waiting: show.thread.pending_request_count > 0 || status == "waiting",
    }
}

#[cfg(test)]
mod tests;
