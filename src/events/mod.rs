//! The event sources: outside services the bot polls, and schedules it keeps.

pub mod github;
pub mod posthog;
pub mod schedule;
pub mod sentry;

/// What a polling source implements; it lives in core, which runs it.
pub use crate::core::poll::{EventJob, EventSource, WatchSettings};

use crate::core::secrets::SecretEnv;

/// What each event source reads its credentials from. One entry per source.
pub const SECRET_ENV: &[SecretEnv] = &[
    github::SECRET_ENV,
    posthog::SECRET_ENV,
    schedule::SECRET_ENV,
    sentry::SECRET_ENV,
];
