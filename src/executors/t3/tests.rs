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
