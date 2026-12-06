//! Runs a task with Claude Code headless: `claude -p --output-format json` in the project folder.

pub mod config;

use std::process::Output;

use anyhow::anyhow;
use async_trait::async_trait;
use serde::Deserialize;

use self::config::ClaudeConfig;
use super::{Executor, Job, ProgressSender, RunOutput, run_process, stderr_tail};

/// Reads no credentials from the environment: the CLI brings its own
/// sign-in.
pub const SECRET_ENV: crate::core::secrets::SecretEnv = crate::core::secrets::SecretEnv::NONE;

pub struct ClaudeExecutor {
    config: ClaudeConfig,
}

impl ClaudeExecutor {
    pub fn new(config: ClaudeConfig) -> Self {
        Self { config }
    }

    fn args(&self, job: &Job) -> Vec<String> {
        // No prompt argument: with -p, Claude reads the prompt from stdin.
        let mut args: Vec<String> = vec![
            "-p".into(),
            "--output-format".into(),
            "json".into(),
            "--permission-mode".into(),
            self.config.permission_mode.as_cli_arg().into(),
            // Nobody is there to answer a prompt: deny anything that would ask.
            "--permission-prompts".into(),
            "none".into(),
        ];
        if let Some(model) = &self.config.model {
            args.extend(["--model".into(), model.clone()]);
        }
        if let Some(session) = &job.continue_from {
            args.extend(["--resume".into(), session.clone()]);
        }
        args
    }
}

#[async_trait]
impl Executor for ClaudeExecutor {
    async fn run(&self, job: &Job, _progress: &ProgressSender) -> anyhow::Result<RunOutput> {
        let output = run_process(
            &self.config.command,
            &self.args(job),
            &job.project,
            &job.prompt,
            self.config.timeout(),
        )
        .await?;
        interpret(&output)
    }
}

/// The fields we use from `claude -p --output-format json`.
#[derive(Debug, Deserialize)]
struct ResultMessage {
    #[serde(default)]
    subtype: Option<String>,
    #[serde(default)]
    is_error: bool,
    #[serde(default)]
    result: Option<String>,
    #[serde(default)]
    session_id: Option<String>,
}

fn interpret(output: &Output) -> anyhow::Result<RunOutput> {
    let Ok(message) = serde_json::from_slice::<ResultMessage>(&output.stdout) else {
        return Err(anyhow!(
            "claude failed ({}): {}",
            output.status,
            stderr_tail(output)
        ));
    };
    let subtype = message.subtype.as_deref().unwrap_or("unknown");
    if message.is_error || subtype != "success" {
        let detail = message.result.filter(|r| !r.trim().is_empty());
        return Err(anyhow!(
            "Claude run ended `{subtype}`: {}",
            detail.unwrap_or_else(|| "no error message".into())
        ));
    }
    Ok(RunOutput {
        reply: message.result.unwrap_or_default(),
        reference: message.session_id,
    })
}

#[cfg(test)]
mod tests;
