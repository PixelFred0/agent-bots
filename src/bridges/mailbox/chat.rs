//! The chat side of the bridge: what a chat platform that carries assistant
//! conversations implements. No platform does yet.

use std::time::SystemTime;

use async_trait::async_trait;

/// A chat platform's side of the assistant mailbox. The outbox loop calls
/// it with each item, one at a time and in order per conversation, and
/// acknowledges the item only after [`MailboxChat::deliver`] returned `Ok`.
///
/// Errors must not carry the message's text: they are logged.
#[async_trait]
pub trait MailboxChat: Send + Sync {
    /// Sends `message` to its conversation's chat. `Ok` means the chat has
    /// it; an error leaves the item in the mailbox, and it is offered again
    /// later with [`Outgoing::earlier_attempt`] set.
    async fn deliver(&self, message: &Outgoing<'_>) -> anyhow::Result<()>;

    /// Whether the chat already shows `text` in `conversation`, sent by the
    /// bot at or after `since`. Asked before an item an earlier attempt may
    /// have delivered (the bot stopped, or the chat failed, between handing
    /// it over and the acknowledgement): `true` acknowledges it without
    /// sending it again. The default cannot tell and answers `false`, so the
    /// item is sent again: a message twice is better than a reminder never.
    async fn already_sent(
        &self,
        conversation: &str,
        text: &str,
        since: SystemTime,
    ) -> anyhow::Result<bool> {
        let _ = (conversation, text, since);
        Ok(false)
    }
}

/// One outbox item, as the chat side gets it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Outgoing<'a> {
    /// The conversation's name, one of `[mailbox] conversations`.
    pub conversation: &'a str,
    /// The assistant's text, unescaped: the platform escapes it as it
    /// escapes any text it posts.
    pub text: &'a str,
    pub delivery: Delivery,
    /// The assistant was stopped while working on this message and took it
    /// up again; the owner saw nothing of the turn before the stop.
    pub recovered: bool,
    /// When an earlier attempt handed this item to the chat without it
    /// being acknowledged: the chat may show it already.
    pub earlier_attempt: Option<SystemTime>,
}

/// How the chat shows an item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    /// The answer to the message the inbox stored under this id (the id
    /// [`super::Inbox::post`] returned).
    Reply { to: i64 },
    /// A message of its own that nobody asked for just now, such as a
    /// reminder: never a reply to anything.
    NewMessage,
}
