//! Executors run one task in a project with a coding agent and return its answer.
//!
//! The task always reaches the child process on stdin, never through a shell.

mod claude;
mod t3;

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

use crate::config::{Config, ExecutorKind};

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

/// The bot's token; read by `main`, removed from every child's environment.
pub const DISCORD_TOKEN_VAR: &str = "DISCORD_TOKEN";

/// The Sentry API token; read by `main` when Sentry is watched, removed from
/// every child's environment.
pub const SENTRY_AUTH_TOKEN_VAR: &str = "SENTRY_AUTH_TOKEN";

/// The PostHog personal API key; read by `main` when PostHog is watched,
/// removed from every child's environment.
pub const POSTHOG_API_KEY_VAR: &str = "POSTHOG_API_KEY";

/// Slack's app-level token (Socket Mode) and bot token; read by `main` when
/// `[slack]` is configured, removed from every child's environment.
pub const SLACK_APP_TOKEN_VAR: &str = "SLACK_APP_TOKEN";
pub const SLACK_BOT_TOKEN_VAR: &str = "SLACK_BOT_TOKEN";

/// Credentials of the bot itself. No child process (agent, its tools, hooks,
/// the project's scripts, `gh`) may see them.
pub const SECRET_ENV_VARS: &[&str] = &[
    DISCORD_TOKEN_VAR,
    SENTRY_AUTH_TOKEN_VAR,
    POSTHOG_API_KEY_VAR,
    SLACK_APP_TOKEN_VAR,
    SLACK_BOT_TOKEN_VAR,
];

/// Every variable whose name starts with this is the bot's too: cookout's
/// agent keys (`COOKOUT_KEY_…`) and anything else of cookout's.
pub const SECRET_ENV_PREFIX: &str = "COOKOUT_";

/// Removes [`SECRET_ENV_VARS`] and every `COOKOUT_` variable from
/// `command`'s environment.
pub fn without_secrets(command: &mut Command) -> &mut Command {
    for var in SECRET_ENV_VARS {
        command.env_remove(var);
    }
    for (var, _) in std::env::vars_os() {
        if var
            .to_str()
            .is_some_and(|var| var.starts_with(SECRET_ENV_PREFIX))
        {
            command.env_remove(var);
        }
    }
    command
}

/// Runs `program args...` in `cwd` with `stdin` piped in, killing it after `timeout`.
async fn run_process(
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

#[cfg(test)]
pub(crate) mod test_support {
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};

    /// Writes an executable `/bin/sh` script standing in for a real CLI.
    pub fn fake_command(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    /// A task full of shell metacharacters; if it ever reaches a shell, `pwned` appears.
    pub const HOSTILE_TASK: &str = "hi $(touch pwned) `touch pwned`; touch pwned && echo 'x' \"y\"";

    /// A progress channel nobody reads.
    pub fn progress() -> super::ProgressSender {
        tokio::sync::watch::channel(super::Progress::default()).0
    }
}

#[cfg(test)]
mod env_tests {
    use super::*;

    /// Two `COOKOUT_` variables no list names: an agent key and another.
    const COOKOUT_TEST_VARS: &[&str] = &["COOKOUT_KEY_SHOP", "COOKOUT_URL"];

    /// Runs in a re-executed test binary that has every secret variable set (see below),
    /// so this process never has to call the unsafe `set_var`.
    #[tokio::test]
    #[ignore = "run by child_processes_do_not_see_any_bot_token"]
    async fn probe_child_env() {
        for var in SECRET_ENV_VARS.iter().chain(COOKOUT_TEST_VARS) {
            assert_eq!(std::env::var(var).as_deref(), Ok("secret-token"), "{var}");
        }
        let dir = tempfile::tempdir().unwrap();
        let script = test_support::fake_command(
            dir.path(),
            "probe",
            "printf '%s %s %s %s %s %s %s' \"${DISCORD_TOKEN-unset}\" \"${SENTRY_AUTH_TOKEN-unset}\" \"${POSTHOG_API_KEY-unset}\" \"${SLACK_APP_TOKEN-unset}\" \"${SLACK_BOT_TOKEN-unset}\" \"${COOKOUT_KEY_SHOP-unset}\" \"${COOKOUT_URL-unset}\"",
        );
        let output = run_process(
            &script.to_string_lossy(),
            &[],
            dir.path(),
            "",
            Duration::from_secs(10),
        )
        .await
        .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            "unset unset unset unset unset unset unset"
        );
    }

    #[test]
    fn child_processes_do_not_see_any_bot_token() {
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command.args([
            "--exact",
            "executor::env_tests::probe_child_env",
            "--ignored",
            "--quiet",
        ]);
        for var in SECRET_ENV_VARS.iter().chain(COOKOUT_TEST_VARS) {
            command.env(var, "secret-token");
        }
        let status = command.status().unwrap();
        assert!(status.success(), "a token leaked to a child process");
    }
}

/// Real runs against the installed `t3` and `claude` CLIs, in this repo.
/// They cost a model call each: `cargo test -- --ignored --nocapture`.
#[cfg(test)]
mod live_tests {
    use super::*;
    use crate::config::{ClaudeConfig, PermissionMode, T3Config};

    fn pong_job() -> Job {
        Job {
            project: PathBuf::from(env!("CARGO_MANIFEST_DIR")),
            prompt: "Reply with the word pong and nothing else.".into(),
            title: "agent-bots live test: pong".into(),
            worktree: None,
            continue_from: None,
        }
    }

    #[tokio::test]
    #[ignore = "runs the real t3 CLI"]
    async fn real_t3_replies_pong() {
        let (tx, rx) = tokio::sync::watch::channel(Progress::default());
        let out = T3Executor::new(T3Config::default())
            .run(&pong_job(), &tx)
            .await
            .unwrap();
        println!("t3 result: {out:?}");
        println!("t3 last progress: {:?}", *rx.borrow());
        assert!(
            rx.borrow()
                .link
                .as_deref()
                .is_some_and(|l| l.starts_with("https://"))
        );
        assert_eq!(
            out.reply.trim().trim_end_matches('.').to_lowercase(),
            "pong"
        );
        assert!(out.reference.is_some_and(|id| !id.is_empty()));
    }

    #[tokio::test]
    #[ignore = "runs the real t3 CLI"]
    async fn real_t3_follow_up_continues_the_thread() {
        let executor = T3Executor::new(T3Config::default());
        let first = executor
            .run(&pong_job(), &test_support::progress())
            .await
            .unwrap();
        let mut follow_up = pong_job();
        follow_up.prompt = "Now reply with the word ping and nothing else.".into();
        follow_up.continue_from = first.reference.clone();
        let second = executor
            .run(&follow_up, &test_support::progress())
            .await
            .unwrap();
        println!("t3 follow-up: {first:?} -> {second:?}");
        assert_eq!(second.reference, first.reference);
        assert_eq!(
            second.reply.trim().trim_end_matches('.').to_lowercase(),
            "ping"
        );
    }

    #[tokio::test]
    #[ignore = "runs the real claude CLI"]
    async fn real_claude_replies_pong() {
        let config = ClaudeConfig {
            permission_mode: PermissionMode::Plan,
            ..ClaudeConfig::default()
        };
        let out = ClaudeExecutor::new(config)
            .run(&pong_job(), &test_support::progress())
            .await
            .unwrap();
        println!("claude result: {out:?}");
        assert_eq!(
            out.reply.trim().trim_end_matches('.').to_lowercase(),
            "pong"
        );
        assert!(out.reference.is_some_and(|id| !id.is_empty()));
    }
}
