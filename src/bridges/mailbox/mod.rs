//! The assistant mailbox: carries chat conversations to an assistant, a
//! separate program on this machine that serves a mailbox on loopback HTTP
//! (docs/mailbox.md). Not request-and-answer: a chat message goes into the
//! assistant's inbox, and whatever the assistant writes (replies, reminders,
//! later other messages nobody asked for) comes out of its outbox on its own
//! time. So it is neither an executor nor a chat platform's answer flow.
//!
//! Into the assistant, effectively once: a chat platform calls
//! [`Inbox::post`] with each message and the message's own id, which the
//! mailbox stores once however often it is posted. Out of it, at least once
//! and in order per conversation: [`OutboxLoop`] long-polls the outbox,
//! hands each item to the platform's [`MailboxChat`] and acknowledges it
//! only after the chat took it. Delivery marks in the state store
//! (`core::store::mailbox`) tell, after a restart, which items the chat may
//! have already.
//!
//! No chat platform implements [`MailboxChat`] yet, so a `[mailbox]` config
//! is refused at startup ([`NO_CHAT`]).
//!
//! `config` reads `[mailbox]`, `api` speaks the three routes, `inbox` posts,
//! `outbox` delivers, and `chat` is the platform's side.

pub mod config;

#[cfg(feature = "mailbox")]
mod api;
#[cfg(feature = "mailbox")]
mod chat;
#[cfg(feature = "mailbox")]
#[allow(
    dead_code,
    reason = "the entry point a chat platform calls with what it receives (docs/mailbox.md); none does yet"
)]
mod inbox;
#[cfg(feature = "mailbox")]
mod outbox;

#[cfg(feature = "mailbox")]
#[allow(
    unused_imports,
    reason = "the seam a chat platform implements and calls; none does yet"
)]
pub use self::{
    api::{Posted, Timing},
    chat::{Delivery, MailboxChat, Outgoing},
    inbox::{ChatMessage, Inbox, PostError},
    outbox::OutboxLoop,
};

use crate::core::secrets::SecretEnv;

/// Every variable whose name starts with `MAILBOX_` is the bridge's: the
/// token (`[mailbox] token_env`) and anything else of the mailbox's.
pub const SECRET_ENV: SecretEnv = SecretEnv {
    vars: &[],
    prefix: Some(config::TOKEN_ENV_PREFIX),
};

#[cfg(feature = "mailbox")]
pub use self::running::*;

#[cfg(feature = "mailbox")]
mod running {
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    use anyhow::{Context, bail};

    use super::api::{Client, Timing};
    use super::config::MailboxConfig;
    use super::{Inbox, MailboxChat, OutboxLoop};
    use crate::core::store::Store;

    /// Why a `[mailbox]` config is refused while no chat platform can
    /// deliver what the assistant writes.
    pub const NO_CHAT: &str = "[mailbox] is configured, but no chat platform supports the \
                               assistant mailbox yet, so the assistant's replies and reminders \
                               could not be delivered; remove the [mailbox] section";

    /// The bearer token from the variable `[mailbox] token_env` names, or
    /// none when it names none. Errors name the variable, never its value.
    pub fn token_from_env(
        config: &MailboxConfig,
        lookup: impl Fn(&str) -> Option<String>,
    ) -> anyhow::Result<Option<String>> {
        let Some(var) = &config.token_env else {
            return Ok(None);
        };
        let token = lookup(var)
            .filter(|token| !token.is_empty())
            .with_context(|| format!("mailbox.token_env: {var} is not set"))?;
        if !token.bytes().all(|b| b.is_ascii_graphic()) {
            bail!("mailbox.token_env: the token in {var} is not visible ASCII");
        }
        Ok(Some(token))
    }

    /// The bridge to one mailbox: the inbox a chat platform posts to, and
    /// the outbox loop that delivers to it.
    pub struct Mailbox {
        client: Arc<Client>,
        conversations: Arc<HashSet<String>>,
    }

    impl Mailbox {
        pub fn new(
            config: &MailboxConfig,
            token: Option<String>,
            timing: Timing,
        ) -> anyhow::Result<Self> {
            let client = Client::new(config.address()?, token, timing)?;
            Ok(Self {
                client: Arc::new(client),
                conversations: Arc::new(config.conversations.iter().cloned().collect()),
            })
        }

        pub fn inbox(&self) -> Inbox {
            Inbox::new(self.client.clone(), self.conversations.clone())
        }

        pub fn outbox(&self, chat: Arc<dyn MailboxChat>, store: Arc<Store>) -> OutboxLoop {
            OutboxLoop::new(self.client.clone(), self.conversations.clone(), chat, store)
        }
    }

    /// At startup: the mailbox for `config`, delivering to `chat`, the chat
    /// platform that carries its conversations. Refused without one
    /// ([`NO_CHAT`]), before the token is read.
    pub fn start(
        config: &MailboxConfig,
        chat: Option<Arc<dyn MailboxChat>>,
        store: Arc<Store>,
        lookup: impl Fn(&str) -> Option<String>,
    ) -> anyhow::Result<(Inbox, OutboxLoop)> {
        let Some(chat) = chat else {
            bail!(NO_CHAT);
        };
        let token = token_from_env(config, lookup)?;
        let mailbox = Mailbox::new(config, token, Timing::default())?;
        Ok((mailbox.inbox(), mailbox.outbox(chat, store)))
    }

    /// Up to 1 (exclusive) for a backoff's jitter.
    pub(super) fn jitter() -> f64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| f64::from(d.subsec_nanos()) / 1e9)
            .unwrap_or(0.5)
    }
}

#[cfg(all(test, feature = "mailbox"))]
mod tests;
