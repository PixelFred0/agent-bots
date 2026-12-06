//! Bridges: long-running links to another program on this machine that
//! carry a chat conversation in both directions, neither a request-and-answer
//! chat platform nor a polling event source (docs/architecture.md). Each
//! runs as a [`crate::core::proactive::Source`].

pub mod mailbox;

use crate::core::secrets::SecretEnv;

/// What each bridge reads its credentials from. One entry per bridge.
pub const SECRET_ENV: &[SecretEnv] = &[mailbox::SECRET_ENV];
