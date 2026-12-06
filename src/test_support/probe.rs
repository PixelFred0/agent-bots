//! Re-runs this test binary to execute one `#[ignore]`d probe test in a
//! child process, for tests that need an environment or a log the parent
//! cannot set or read itself.
//!
//! A filter that matches no test makes the child run zero tests and exit
//! successfully, so a probe that moved would silently stop testing. [`run`]
//! panics unless the child ran exactly the named probe.

use std::process::Command;

pub struct ProbeOutput {
    /// Whether the probe passed.
    pub passed: bool,
    pub stdout: String,
    pub stderr: String,
}

/// Runs the ignored test at `path` (its full path, as `--list` prints it)
/// in a child process with `env` added to its environment.
pub fn run(path: &str, env: &[(&str, &str)]) -> ProbeOutput {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.args([
        "--exact",
        path,
        "--ignored",
        "--nocapture",
        "--test-threads=1",
    ]);
    for (name, value) in env {
        command.env(name, value);
    }
    let output = command.output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    // libtest prints "running 1 test" and one "test <path> ... ok|FAILED"
    // line; the result line may follow the probe's own output.
    let ran_it = stdout.contains("\nrunning 1 test\n")
        && stdout
            .lines()
            .any(|line| line.starts_with(&format!("test {path} ... ")));
    assert!(
        ran_it,
        "the child did not run the probe {path}; did it move?\n{stdout}\n{stderr}"
    );
    let passed = output.status.success();
    assert_eq!(
        passed,
        stdout.contains("1 passed; 0 failed"),
        "exit status and test summary disagree\n{stdout}\n{stderr}"
    );
    ProbeOutput {
        passed,
        stdout,
        stderr,
    }
}

#[test]
#[should_panic(expected = "the child did not run the probe")]
fn a_probe_path_that_matches_no_test_fails() {
    run("no::such::probe", &[]);
}
