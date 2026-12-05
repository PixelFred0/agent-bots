//! Runs a task as a T3 Code thread.
//!
//! `t3 thread start <project> - --json` starts the thread and returns its id at
//! once; `t3 thread show <id> --json` is then read every few seconds, which
//! gives the live link, the latest intermediate answer and the final state.

use std::time::Duration;

use anyhow::{Context, anyhow};
use async_trait::async_trait;
use serde::Deserialize;
use tokio::time::Instant;

use super::{Executor, Job, Progress, ProgressSender, RunOutput, run_process, stderr_tail};
use crate::config::T3Config;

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
mod tests {
    use std::path::{Path, PathBuf};

    use super::*;
    use crate::test_support::executor::{HOSTILE_TASK, fake_command, progress};

    const STARTED: &str = r#"{"threadId":"mcp:abc","projectId":"p","runId":"run:1"}"#;
    const SENT: &str = r#"{"threadId":"mcp:abc","link":"https://app.t3.codes/threads/x/mcp%3Aabc","runId":"run:2","status":"starting","delivery":"started"}"#;

    /// `show_json` for a thread whose latest run is `latest_run`.
    fn show_for_run(status: &str, latest_run: &str, messages: &str) -> String {
        show_json(status, 0, messages, "null").replacen(
            r#""pendingRequestCount":0"#,
            &format!(r#""pendingRequestCount":0,"latestRunId":"{latest_run}""#),
            1,
        )
    }

    fn show_json(status: &str, pending: u32, messages: &str, error: &str) -> String {
        format!(
            r#"{{"thread":{{"threadId":"mcp:abc","status":"{status}","link":"https://app.t3.codes/threads/x/mcp%3Aabc","activeRunId":null,"pendingRequestCount":{pending}}},"messages":[{messages}],"error":{error}}}"#
        )
    }

    fn msg(role: &str, run: &str, text: &str) -> String {
        format!(r#"{{"role":"{role}","runId":"{run}","text":"{text}"}}"#)
    }

    /// A fake `t3`: `start` records its args and stdin and prints `STARTED`;
    /// the n-th `show` prints `shows[n]`, repeating the last one.
    fn fake_t3(dir: &Path, shows: &[String]) -> PathBuf {
        for (i, show) in shows.iter().enumerate() {
            std::fs::write(dir.join(format!("show{}", i + 1)), show).unwrap();
        }
        std::fs::write(dir.join("show_last"), shows.last().unwrap()).unwrap();
        let d = dir.display();
        fake_command(
            dir,
            "t3",
            &format!(
                r#"case "$2" in
start) printf '%s\n' "$@" > {d}/args; cat > {d}/stdin; echo '{STARTED}' ;;
send) printf '%s\n' "$@" > {d}/args; cat > {d}/stdin; echo '{SENT}' ;;
show) n=$(cat {d}/n 2>/dev/null || echo 0); n=$((n+1)); echo $n > {d}/n
  printf '%s\n' "$@" > {d}/show_args
  if [ -f {d}/show$n ]; then cat {d}/show$n; else cat {d}/show_last; fi ;;
esac"#
            ),
        )
    }

    fn job(dir: &Path, worktree: Option<&str>) -> Job {
        Job {
            project: dir.to_path_buf(),
            prompt: HOSTILE_TASK.into(),
            title: "Discord: hi".into(),
            worktree: worktree.map(Into::into),
            continue_from: None,
        }
    }

    fn executor(command: PathBuf, timeout_secs: u64) -> T3Executor {
        T3Executor {
            config: T3Config {
                command: command.to_string_lossy().into_owned(),
                provider: Some("codex".into()),
                model: Some("gpt-5".into()),
                timeout_secs,
            },
            poll_interval: Duration::from_millis(10),
        }
    }

    #[tokio::test]
    async fn reports_progress_then_the_final_answer_of_its_own_run() {
        let dir = tempfile::tempdir().unwrap();
        let cmd = fake_t3(
            dir.path(),
            &[
                show_json("running", 0, &msg("user", "run:1", "task"), "null"),
                show_json(
                    "running",
                    0,
                    &[
                        msg("user", "run:1", "task"),
                        msg("assistant", "run:1", "Reading src/"),
                    ]
                    .join(","),
                    "null",
                ),
                show_json(
                    "completed",
                    0,
                    &[
                        msg("assistant", "run:0", "old answer"),
                        msg("assistant", "run:1", "Reading src/"),
                        msg("assistant", "run:1", "pong"),
                    ]
                    .join(","),
                    "null",
                ),
            ],
        );
        let (tx, mut rx) = tokio::sync::watch::channel(Progress::default());
        let seen = tokio::spawn(async move {
            let mut seen = Vec::new();
            while rx.changed().await.is_ok() {
                seen.push(rx.borrow().clone());
            }
            seen
        });

        let out = executor(cmd, 10)
            .run(&job(dir.path(), Some("main")), &tx)
            .await
            .unwrap();
        drop(tx);
        assert_eq!(
            out,
            RunOutput {
                reply: "pong".into(),
                reference: Some("mcp:abc".into())
            }
        );

        let seen = seen.await.unwrap();
        let link = Some("https://app.t3.codes/threads/x/mcp%3Aabc".to_string());
        assert!(seen.contains(&Progress {
            link: link.clone(),
            latest: Some("Reading src/".into()),
            waiting_for_input: false,
            reference: Some("mcp:abc".into()),
        }));
        assert_eq!(seen.last().unwrap().link, link);
        // The thread id is known before the first look at the thread.
        assert_eq!(
            seen[0],
            Progress {
                reference: Some("mcp:abc".into()),
                ..Progress::default()
            }
        );

        let args = std::fs::read_to_string(dir.path().join("args")).unwrap();
        let expected = format!(
            "thread\nstart\n{}\n-\n--title\nDiscord: hi\n--json\n--provider\ncodex\n--model\ngpt-5\n--worktree\nmain\n",
            dir.path().display()
        );
        assert_eq!(args, expected);
        let show_args = std::fs::read_to_string(dir.path().join("show_args")).unwrap();
        assert_eq!(show_args, "thread\nshow\nmcp:abc\n--json\n--messages\n3\n");
        assert_eq!(
            std::fs::read_to_string(dir.path().join("stdin")).unwrap(),
            HOSTILE_TASK
        );
        assert!(!dir.path().join("pwned").exists(), "task reached a shell");
    }

    #[tokio::test]
    async fn follow_up_is_sent_to_the_thread_and_waits_for_its_own_run() {
        let dir = tempfile::tempdir().unwrap();
        let cmd = fake_t3(
            dir.path(),
            &[
                // Just after sending, the thread still shows the previous run as completed.
                show_for_run(
                    "completed",
                    "run:1",
                    &msg("assistant", "run:1", "old answer"),
                ),
                show_for_run("running", "run:2", &msg("assistant", "run:1", "old answer")),
                show_for_run(
                    "completed",
                    "run:2",
                    &[
                        msg("assistant", "run:1", "old answer"),
                        msg("assistant", "run:2", "new answer"),
                    ]
                    .join(","),
                ),
            ],
        );
        let mut job = job(dir.path(), Some("main"));
        job.continue_from = Some("mcp:abc".into());
        let out = executor(cmd, 10).run(&job, &progress()).await.unwrap();
        assert_eq!(
            out,
            RunOutput {
                reply: "new answer".into(),
                reference: Some("mcp:abc".into())
            }
        );
        // `send` takes no title or worktree: the thread already has both.
        let args = std::fs::read_to_string(dir.path().join("args")).unwrap();
        assert_eq!(args, "thread\nsend\nmcp:abc\n-\n--json\n");
        assert_eq!(
            std::fs::read_to_string(dir.path().join("stdin")).unwrap(),
            HOSTILE_TASK
        );
        assert!(!dir.path().join("pwned").exists(), "task reached a shell");
    }

    #[tokio::test]
    async fn follow_up_to_a_busy_thread_says_it_was_queued() {
        let dir = tempfile::tempdir().unwrap();
        let cmd = fake_command(
            dir.path(),
            "t3",
            r#"cat > /dev/null
echo '{"threadId":"mcp:abc","delivery":"queued"}'"#,
        );
        let mut job = job(dir.path(), None);
        job.continue_from = Some("mcp:abc".into());
        let err = executor(cmd, 10)
            .run(&job, &progress())
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("is busy") && err.contains("queued"), "{err}");
    }

    #[tokio::test]
    async fn pending_request_is_reported_as_waiting() {
        let dir = tempfile::tempdir().unwrap();
        let cmd = fake_t3(
            dir.path(),
            &[
                show_json("running", 1, "", "null"),
                show_json("completed", 0, &msg("assistant", "run:1", "done"), "null"),
            ],
        );
        let (tx, mut rx) = tokio::sync::watch::channel(Progress::default());
        let waited = tokio::spawn(async move {
            while rx.changed().await.is_ok() {
                if rx.borrow().waiting_for_input {
                    return true;
                }
            }
            false
        });
        let out = executor(cmd, 10)
            .run(&job(dir.path(), None), &tx)
            .await
            .unwrap();
        drop(tx);
        assert_eq!(out.reply, "done");
        assert!(waited.await.unwrap());
    }

    #[tokio::test]
    async fn failed_thread_reports_its_error() {
        let dir = tempfile::tempdir().unwrap();
        let cmd = fake_t3(
            dir.path(),
            &[show_json(
                "failed",
                0,
                "",
                r#""Claude could not authenticate.""#,
            )],
        );
        let err = executor(cmd, 10)
            .run(&job(dir.path(), None), &progress())
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "T3 thread mcp:abc ended `failed`: Claude could not authenticate."
        );
    }

    #[tokio::test]
    async fn plain_text_start_failure_reports_stderr() {
        let dir = tempfile::tempdir().unwrap();
        let cmd = fake_command(
            dir.path(),
            "t3",
            "echo \"No T3 Code project matches '/x'.\" >&2\nexit 1",
        );
        let err = executor(cmd, 10)
            .run(&job(dir.path(), None), &progress())
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("No T3 Code project matches"), "{err}");
    }

    #[tokio::test]
    async fn unreadable_thread_fails_after_retries() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path().display();
        let cmd = fake_command(
            dir.path(),
            "t3",
            &format!(
                r#"case "$2" in
start) cat > /dev/null; echo '{STARTED}' ;;
show) echo x >> {d}/reads; echo 'server unreachable' >&2; exit 1 ;;
esac"#
            ),
        );
        let err = executor(cmd, 10)
            .run(&job(dir.path(), None), &progress())
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("lost track of T3 thread mcp:abc"),
            "{err:#}"
        );
        assert!(format!("{err:#}").contains("server unreachable"), "{err:#}");
        let reads = std::fs::read_to_string(dir.path().join("reads")).unwrap();
        assert_eq!(reads.lines().count(), MAX_READ_FAILURES as usize);
    }

    #[tokio::test]
    async fn missing_command_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let err = executor(dir.path().join("nope"), 10)
            .run(&job(dir.path(), None), &progress())
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("could not start"), "{err:#}");
    }

    #[tokio::test]
    async fn slow_run_is_given_up_with_an_honest_message() {
        let dir = tempfile::tempdir().unwrap();
        let cmd = fake_t3(dir.path(), &[show_json("running", 0, "", "null")]);
        let started = std::time::Instant::now();
        let err = executor(cmd, 1)
            .run(&job(dir.path(), None), &progress())
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("Stopped waiting") && err.contains("mcp:abc may still be running"),
            "{err}"
        );
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn unknown_status_counts_as_running() {
        let show: Show = serde_json::from_str(&show_json("thinking-hard", 0, "", "null")).unwrap();
        assert_eq!(
            step(&show, "run:1"),
            Step::Running {
                latest: None,
                waiting: false
            }
        );
    }
}
