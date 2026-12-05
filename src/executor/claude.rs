//! Runs a task with Claude Code headless: `claude -p --output-format json` in the project folder.

use std::process::Output;

use anyhow::anyhow;
use async_trait::async_trait;
use serde::Deserialize;

use super::{Executor, Job, ProgressSender, RunOutput, run_process, stderr_tail};
use crate::config::ClaudeConfig;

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
mod tests {
    use super::*;
    use crate::config::PermissionMode;
    use crate::test_support::executor::{HOSTILE_TASK, fake_command, progress};

    fn job(dir: &std::path::Path) -> Job {
        Job {
            project: dir.to_path_buf(),
            prompt: HOSTILE_TASK.into(),
            title: "ignored".into(),
            worktree: None,
            continue_from: None,
        }
    }

    fn executor(command: std::path::PathBuf) -> ClaudeExecutor {
        ClaudeExecutor::new(ClaudeConfig {
            command: command.to_string_lossy().into_owned(),
            permission_mode: PermissionMode::Plan,
            model: Some("sonnet".into()),
            timeout_secs: 10,
        })
    }

    #[tokio::test]
    async fn success_runs_in_project_with_task_on_stdin() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path().display();
        let cmd = fake_command(
            dir.path(),
            "claude",
            &format!(
                r#"printf '%s\n' "$@" > {d}/args
pwd > {d}/cwd
cat > {d}/stdin
echo '{{"type":"result","subtype":"success","is_error":false,"result":"pong","session_id":"s-1"}}'"#
            ),
        );
        let out = executor(cmd)
            .run(&job(dir.path()), &progress())
            .await
            .unwrap();
        assert_eq!(
            out,
            RunOutput {
                reply: "pong".into(),
                reference: Some("s-1".into())
            }
        );

        let args = std::fs::read_to_string(dir.path().join("args")).unwrap();
        assert_eq!(
            args,
            "-p\n--output-format\njson\n--permission-mode\nplan\n--permission-prompts\nnone\n--model\nsonnet\n"
        );
        let cwd = std::fs::read_to_string(dir.path().join("cwd")).unwrap();
        assert_eq!(
            std::fs::canonicalize(cwd.trim()).unwrap(),
            std::fs::canonicalize(dir.path()).unwrap()
        );
        assert_eq!(
            std::fs::read_to_string(dir.path().join("stdin")).unwrap(),
            HOSTILE_TASK
        );
        assert!(!dir.path().join("pwned").exists(), "task reached a shell");
    }

    #[tokio::test]
    async fn follow_up_resumes_the_session() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path().display();
        let cmd = fake_command(
            dir.path(),
            "claude",
            &format!(
                r#"printf '%s\n' "$@" > {d}/args
cat > /dev/null
echo '{{"type":"result","subtype":"success","is_error":false,"result":"again","session_id":"s-1"}}'"#
            ),
        );
        let mut job = job(dir.path());
        job.continue_from = Some("s-1".into());
        let out = executor(cmd).run(&job, &progress()).await.unwrap();
        assert_eq!(out.reply, "again");
        let args = std::fs::read_to_string(dir.path().join("args")).unwrap();
        assert!(args.ends_with("--model\nsonnet\n--resume\ns-1\n"), "{args}");
    }

    #[tokio::test]
    async fn error_result_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        let cmd = fake_command(
            dir.path(),
            "claude",
            r#"cat > /dev/null
echo '{"type":"result","subtype":"error_max_turns","is_error":true,"session_id":"s-2"}'
exit 1"#,
        );
        let err = executor(cmd)
            .run(&job(dir.path()), &progress())
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(err, "Claude run ended `error_max_turns`: no error message");
    }

    #[tokio::test]
    async fn plain_text_failure_reports_stderr() {
        let dir = tempfile::tempdir().unwrap();
        let cmd = fake_command(dir.path(), "claude", "echo 'Invalid API key' >&2\nexit 1");
        let err = executor(cmd)
            .run(&job(dir.path()), &progress())
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("Invalid API key"), "{err}");
    }
}
