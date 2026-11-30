//! Runs a task as a T3 Code thread: `t3 thread start <project> - --wait --json`.

use std::process::Output;

use anyhow::anyhow;
use async_trait::async_trait;
use serde::Deserialize;

use super::{Executor, Job, RunOutput, TimedOut, run_process, stderr_tail};
use crate::config::T3Config;

pub struct T3Executor {
    config: T3Config,
}

impl T3Executor {
    pub fn new(config: T3Config) -> Self {
        Self { config }
    }

    fn args(&self, job: &Job) -> Vec<String> {
        let mut args: Vec<String> = vec![
            "thread".into(),
            "start".into(),
            job.project.to_string_lossy().into_owned(),
            // The message is read from stdin.
            "-".into(),
            "--title".into(),
            job.title.clone(),
            "--wait".into(),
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
}

#[async_trait]
impl Executor for T3Executor {
    async fn run(&self, job: &Job) -> anyhow::Result<RunOutput> {
        let output = run_process(
            &self.config.command,
            &self.args(job),
            &job.project,
            &job.prompt,
            self.config.timeout(),
        )
        .await
        .map_err(|err| match err.downcast_ref::<TimedOut>() {
            // Killing `t3 --wait` stops only the wait; the t3 CLI has no cancel command.
            Some(timed_out) => anyhow!(
                "Stopped waiting for T3 after {}s. The thread may still be running in T3 Code; \
                 stop it there if needed.",
                timed_out.secs
            ),
            None => err,
        })?;
        interpret(&output)
    }
}

/// What `t3 thread start --wait --json` prints, e.g.
/// `{"threadId":"mcp:…","runId":"run:…","status":"completed","reply":"pong","error":null}`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StartResult {
    thread_id: String,
    status: String,
    #[serde(default)]
    reply: Option<String>,
    #[serde(default)]
    error: Option<String>,
}

fn interpret(output: &Output) -> anyhow::Result<RunOutput> {
    let Ok(result) = serde_json::from_slice::<StartResult>(&output.stdout) else {
        // Errors before a thread exists (unknown project, server down) are plain text.
        return Err(anyhow!(
            "t3 failed ({}): {}",
            output.status,
            stderr_tail(output)
        ));
    };
    match result.status.as_str() {
        "completed" => Ok(RunOutput {
            reply: result.reply.unwrap_or_default(),
            reference: Some(result.thread_id),
        }),
        status => {
            let detail = result.error.unwrap_or_else(|| match output.status.code() {
                Some(2) => "the agent is waiting for an answer; reply in T3 Code".into(),
                _ => "no error message".into(),
            });
            Err(anyhow!(
                "T3 thread {} ended `{status}`: {detail}",
                result.thread_id
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::executor::test_support::{HOSTILE_TASK, fake_command};

    fn job(dir: &std::path::Path, worktree: Option<&str>) -> Job {
        Job {
            project: dir.to_path_buf(),
            prompt: HOSTILE_TASK.into(),
            title: "Discord: hi".into(),
            worktree: worktree.map(Into::into),
        }
    }

    fn executor(command: std::path::PathBuf, timeout_secs: u64) -> T3Executor {
        T3Executor::new(T3Config {
            command: command.to_string_lossy().into_owned(),
            provider: Some("codex".into()),
            model: Some("gpt-5".into()),
            timeout_secs,
        })
    }

    #[tokio::test]
    async fn success_passes_task_on_stdin_and_parses_reply() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path().display();
        let cmd = fake_command(
            dir.path(),
            "t3",
            &format!(
                r#"printf '%s\n' "$@" > {d}/args
cat > {d}/stdin
echo '{{"threadId":"mcp:abc","runId":"run:1","status":"completed","reply":"pong","error":null}}'"#
            ),
        );
        let out = executor(cmd, 10)
            .run(&job(dir.path(), Some("main")))
            .await
            .unwrap();
        assert_eq!(
            out,
            RunOutput {
                reply: "pong".into(),
                reference: Some("mcp:abc".into())
            }
        );

        let args = std::fs::read_to_string(dir.path().join("args")).unwrap();
        let expected = format!(
            "thread\nstart\n{}\n-\n--title\nDiscord: hi\n--wait\n--json\n--provider\ncodex\n--model\ngpt-5\n--worktree\nmain\n",
            dir.path().display()
        );
        assert_eq!(args, expected);
        assert_eq!(
            std::fs::read_to_string(dir.path().join("stdin")).unwrap(),
            HOSTILE_TASK
        );
        assert!(!dir.path().join("pwned").exists(), "task reached a shell");
    }

    #[tokio::test]
    async fn failed_thread_reports_its_error() {
        let dir = tempfile::tempdir().unwrap();
        let cmd = fake_command(
            dir.path(),
            "t3",
            r#"cat > /dev/null
echo '{"threadId":"mcp:x","runId":"run:1","status":"failed","reply":null,"error":"model refused"}'
exit 1"#,
        );
        let err = executor(cmd, 10)
            .run(&job(dir.path(), None))
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(err, "T3 thread mcp:x ended `failed`: model refused");
    }

    #[tokio::test]
    async fn waiting_thread_says_so() {
        let dir = tempfile::tempdir().unwrap();
        let cmd = fake_command(
            dir.path(),
            "t3",
            r#"echo '{"threadId":"mcp:x","runId":"run:1","status":"waiting","reply":null,"error":null}'
exit 2"#,
        );
        let err = executor(cmd, 10)
            .run(&job(dir.path(), None))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("waiting for an answer"), "{err}");
    }

    #[tokio::test]
    async fn plain_text_failure_reports_stderr() {
        let dir = tempfile::tempdir().unwrap();
        let cmd = fake_command(
            dir.path(),
            "t3",
            "echo \"No T3 Code project matches '/x'.\" >&2\nexit 1",
        );
        let err = executor(cmd, 10)
            .run(&job(dir.path(), None))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("No T3 Code project matches"), "{err}");
    }

    #[tokio::test]
    async fn missing_command_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let err = executor(dir.path().join("nope"), 10)
            .run(&job(dir.path(), None))
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("could not start"), "{err:#}");
    }

    #[tokio::test]
    async fn slow_run_is_stopped() {
        let dir = tempfile::tempdir().unwrap();
        let cmd = fake_command(dir.path(), "t3", "sleep 30");
        let mut executor = executor(cmd, 1);
        executor.config.timeout_secs = 1;
        let started = std::time::Instant::now();
        let err = executor
            .run(&job(dir.path(), None))
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("Stopped waiting") && err.contains("may still be running"),
            "{err}"
        );
        assert!(started.elapsed() < Duration::from_secs(10));
    }
}
