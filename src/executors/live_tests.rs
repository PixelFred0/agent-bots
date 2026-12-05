use super::claude::config::{ClaudeConfig, PermissionMode};
use super::t3::config::T3Config;
use super::*;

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
        .run(&pong_job(), &crate::test_support::executor::progress())
        .await
        .unwrap();
    let mut follow_up = pong_job();
    follow_up.prompt = "Now reply with the word ping and nothing else.".into();
    follow_up.continue_from = first.reference.clone();
    let second = executor
        .run(&follow_up, &crate::test_support::executor::progress())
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
        .run(&pong_job(), &crate::test_support::executor::progress())
        .await
        .unwrap();
    println!("claude result: {out:?}");
    assert_eq!(
        out.reply.trim().trim_end_matches('.').to_lowercase(),
        "pong"
    );
    assert!(out.reference.is_some_and(|id| !id.is_empty()));
}
