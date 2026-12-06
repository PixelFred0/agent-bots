//! The real binary at startup, with a config that has `[mailbox]`.

use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// Runs the binary with `config` and returns its exit success and stderr.
/// A binary still running after ten seconds started serving: it is stopped
/// and the test fails.
fn start_with(config: &str) -> (bool, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("agent-bots.toml");
    let state = dir.path().join("state").join("state.db");
    std::fs::write(
        &path,
        format!("state_path = \"{}\"\n{config}", state.display()),
    )
    .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_agent-bots"))
        .arg(&path)
        .env_remove("MAILBOX_TOKEN")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if started.elapsed() > Duration::from_secs(10) {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("agent-bots started serving with this config:\n{config}");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let mut stderr = String::new();
    std::io::Read::read_to_string(&mut child.stderr.take().unwrap(), &mut stderr).unwrap();
    (status.success(), stderr)
}

const MAILBOX: &str = "prompt_template = \"{task}\"\n\n[mailbox]\nurl = \"http://127.0.0.1:8700\"\n\
                       conversations = [\"owner\"]\n";

#[cfg(feature = "mailbox")]
#[test]
fn a_mailbox_is_refused_at_startup_while_no_chat_platform_supports_it() {
    let (success, stderr) = start_with(MAILBOX);
    assert!(!success);
    assert!(
        stderr.contains("no chat platform supports the assistant mailbox yet"),
        "{stderr}"
    );
}

#[cfg(not(feature = "mailbox"))]
#[test]
fn a_mailbox_is_refused_at_startup_without_the_feature() {
    let (success, stderr) = start_with(MAILBOX);
    assert!(!success);
    assert!(stderr.contains("without the `mailbox` feature"), "{stderr}");
}
