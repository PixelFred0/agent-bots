//! Executors run one task in a project with a coding agent and return its answer.
//!
//! The task always reaches the child process on stdin, never through a shell.

pub mod claude;
pub mod t3;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use async_trait::async_trait;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

pub use claude::ClaudeExecutor;
pub use t3::T3Executor;

use crate::core::config::{Config, ExecutorKind};

// Old path for what moved into core/secrets.rs, so `crate::executors::without_secrets`
// still resolves. The last slice of stage 2 removes it.
use crate::core::secrets::SecretEnv;
pub use crate::core::secrets::without_secrets;

/// What each executor reads its credentials from: none of them reads any
/// from the environment (claude and t3 bring their own sign-in). One entry
/// per executor.
pub const SECRET_ENV: &[SecretEnv] = &[claude::SECRET_ENV, t3::SECRET_ENV];

/// One unit of work for an agent.
#[derive(Debug, Clone)]
pub struct Job {
    pub project: PathBuf,
    /// The full prompt, already wrapped in the config's template.
    pub prompt: String,
    /// Short human-readable title, used where the executor supports one.
    pub title: String,
    /// Base ref for a fresh git worktree, where the executor supports one.
    pub worktree: Option<String>,
    /// Continue this earlier run (a T3 thread id or Claude session id, as
    /// returned in `RunOutput::reference`) instead of starting a new one.
    pub continue_from: Option<String>,
}

/// The agent's final answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunOutput {
    pub reply: String,
    /// Where to follow up: a T3 thread id or a Claude session id.
    pub reference: Option<String>,
}

/// What a run is doing right now. Executors report what they can; the source
/// decides how and how often to show it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Progress {
    /// Where to watch the run live, e.g. the T3 Code thread link.
    pub link: Option<String>,
    /// The latest thing the agent said during this run.
    pub latest: Option<String>,
    /// The agent is blocked on an approval or a question.
    pub waiting_for_input: bool,
    /// The run's reference (as in `RunOutput::reference`) as soon as the
    /// executor knows it, so the conversation can be saved before the run
    /// ends. The T3 executor knows its thread id at once; the Claude
    /// executor learns its session id only from the final answer.
    pub reference: Option<String>,
}

pub type ProgressSender = tokio::sync::watch::Sender<Progress>;

#[async_trait]
pub trait Executor: Send + Sync {
    /// Runs the job to completion, publishing progress on `progress` as it goes.
    /// An `Err` carries a message fit to show the user.
    async fn run(&self, job: &Job, progress: &ProgressSender) -> anyhow::Result<RunOutput>;
}

pub type Executors = HashMap<ExecutorKind, Arc<dyn Executor>>;

pub fn from_config(config: &Config) -> Executors {
    let mut executors: Executors = HashMap::new();
    executors.insert(
        ExecutorKind::T3,
        Arc::new(T3Executor::new(config.executors.t3.clone())),
    );
    executors.insert(
        ExecutorKind::Claude,
        Arc::new(ClaudeExecutor::new(config.executors.claude.clone())),
    );
    executors
}

fn default_timeout_secs() -> u64 {
    60 * 60
}

/// Runs `program args...` in `cwd` with `stdin` piped in, killing it after `timeout`.
pub(crate) async fn run_process(
    program: &str,
    args: &[String],
    cwd: &Path,
    stdin: &str,
    timeout: Duration,
) -> anyhow::Result<Output> {
    // The agent, its tools, hooks and the project's scripts all inherit this
    // environment; the bot's own credentials must not reach them.
    let mut child = without_secrets(&mut Command::new(program))
        .args(args)
        .current_dir(cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .with_context(|| format!("could not start `{program}`"))?;

    // Write stdin in its own task so a child that writes a lot before reading
    // its input cannot deadlock against us.
    let mut pipe = child.stdin.take().context("child stdin was not piped")?;
    let input = stdin.to_owned();
    let writer = tokio::spawn(async move {
        let result = pipe.write_all(input.as_bytes()).await;
        drop(pipe);
        result
    });

    let output = match tokio::time::timeout(timeout, child.wait_with_output()).await {
        Ok(output) => output.with_context(|| format!("waiting for `{program}`"))?,
        // Dropping the future drops the child, which kills it (kill_on_drop).
        Err(_) => {
            return Err(TimedOut {
                program: program.to_owned(),
                secs: timeout.as_secs(),
            }
            .into());
        }
    };
    // A child that exits without reading stdin closes the pipe; that is not our error.
    let _ = writer.await;
    Ok(output)
}

/// The child ran past its timeout and was killed. Only the local process is
/// killed: work it started elsewhere (a T3 server run) may carry on.
#[derive(Debug)]
struct TimedOut {
    program: String,
    secs: u64,
}

impl std::fmt::Display for TimedOut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "`{}` did not finish within {}s and was stopped",
            self.program, self.secs
        )
    }
}

impl std::error::Error for TimedOut {}

/// The last part of stderr, for error messages.
fn stderr_tail(output: &Output) -> String {
    const MAX: usize = 500;
    let text = String::from_utf8_lossy(&output.stderr);
    let text = text.trim();
    let start = text
        .char_indices()
        .rev()
        .nth(MAX - 1)
        .map(|(i, _)| i)
        .unwrap_or(0);
    let tail = &text[start..];
    if tail.is_empty() {
        "no error output".into()
    } else {
        tail.into()
    }
}

/// Real runs against the installed `t3` and `claude` CLIs, in this repo.
/// They cost a model call each: `cargo test -- --ignored --nocapture`.
#[cfg(test)]
mod live_tests;
