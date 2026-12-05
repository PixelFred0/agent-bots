//! The event sources: outside services the bot polls, and schedules it keeps.

pub mod github;
pub mod posthog;
pub mod schedule;
pub mod sentry;

/// What a polling source implements; it lives in core, which runs it.
pub use crate::core::poll::{EventJob, EventSource, WatchSettings};
