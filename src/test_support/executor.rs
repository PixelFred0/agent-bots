//! Stand-ins for the executors' CLIs and progress channel.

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
pub fn progress() -> crate::executors::ProgressSender {
    tokio::sync::watch::channel(crate::executors::Progress::default()).0
}
