//! The `[executors.t3]` table.

use std::time::Duration;

use serde::Deserialize;

use crate::executors::default_timeout_secs;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct T3Config {
    #[serde(default = "default_t3_command")]
    pub command: String,
    /// Provider instance id; needs `model`.
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
}

impl Default for T3Config {
    fn default() -> Self {
        Self {
            command: default_t3_command(),
            provider: None,
            model: None,
            timeout_secs: default_timeout_secs(),
        }
    }
}

impl T3Config {
    pub fn timeout(&self) -> Duration {
        Duration::from_secs(self.timeout_secs)
    }
}

fn default_t3_command() -> String {
    "t3".into()
}
