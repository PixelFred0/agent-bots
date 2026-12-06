//! Into the assistant: a chat message posted under its own id, again and
//! again until the mailbox has stored it.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use super::api::{Answer, Client, Posted};
use super::jitter;
use crate::core::http::backoff;

/// What a chat platform calls with each message it receives for an
/// assistant conversation. Cheap to clone.
#[derive(Clone)]
pub struct Inbox {
    client: Arc<Client>,
    conversations: Arc<HashSet<String>>,
}

/// A chat message for the assistant.
#[derive(Debug, Clone, Copy)]
pub struct ChatMessage<'a> {
    /// The chat's own id of the message, the same on every retry: the
    /// mailbox stores a message once per conversation and id. 1 to 256
    /// visible ASCII characters (no space).
    pub id: &'a str,
    pub text: &'a str,
    /// Up to 16 images, each a `data:image/<type>;base64,...` or an
    /// http(s) URL.
    pub images: &'a [String],
}

/// Why a message was not stored. None of these is worth another post with
/// the same message: each is logged and dropped. The text names no message
/// text and no token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PostError {
    /// The bridge does not carry this conversation (`[mailbox] conversations`).
    UnknownConversation,
    /// The message id is not 1 to 256 visible ASCII characters.
    BadId,
    /// Neither text nor an image.
    Empty,
    /// The mailbox refused it: `400` (not such a message), `409` (the id
    /// was used for another message of this conversation), `401` (the
    /// token), or another status that says the request itself is wrong.
    Refused(u16),
}

impl fmt::Display for PostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownConversation => f.write_str("the bridge does not carry this conversation"),
            Self::BadId => f.write_str("the message id is not 1 to 256 visible ASCII characters"),
            Self::Empty => f.write_str("the message has neither text nor an image"),
            Self::Refused(409) => {
                f.write_str("the mailbox refused it (409): this id was used for another message")
            }
            Self::Refused(401) => {
                f.write_str("the mailbox refused it (401): the token is missing or wrong")
            }
            Self::Refused(status) => write!(f, "the mailbox refused it ({status})"),
        }
    }
}

impl std::error::Error for PostError {}

/// An `Idempotency-Key` the mailbox takes.
fn valid_id(id: &str) -> bool {
    (1..=256).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_graphic())
}

/// Whether a status is worth posting the same message again: the mailbox is
/// busy (`503`: too many unanswered messages, or stopping) or failed
/// (`5xx`), or the request timed out on its way (`408`, `429`).
fn retry(status: u16) -> bool {
    status >= 500 || status == 408 || status == 429
}

impl Inbox {
    pub(super) fn new(client: Arc<Client>, conversations: Arc<HashSet<String>>) -> Self {
        Self {
            client,
            conversations,
        }
    }

    /// Posts `message` to `conversation`'s inbox and returns once the
    /// mailbox has stored it. A lost connection, a timeout, `503` or
    /// another `5xx` posts it again, under the same id, after a capped
    /// backoff with jitter; the mailbox then answers `duplicate: true` for
    /// one it had stored. It keeps trying until the mailbox answers; a
    /// caller that wants to give up drops the future.
    pub async fn post(
        &self,
        conversation: &str,
        message: &ChatMessage<'_>,
    ) -> Result<Posted, PostError> {
        if !self.conversations.contains(conversation) {
            return Err(PostError::UnknownConversation);
        }
        if !valid_id(message.id) {
            return Err(PostError::BadId);
        }
        if message.text.is_empty() && message.images.is_empty() {
            return Err(PostError::Empty);
        }
        let mut body = serde_json::Map::new();
        if !message.text.is_empty() {
            body.insert("text".into(), message.text.into());
        }
        if !message.images.is_empty() {
            body.insert("images".into(), message.images.into());
        }
        let body = serde_json::Value::Object(body).to_string();
        let timing = self.client.timing;
        let mut failures = 0u32;
        loop {
            let why = match self.client.post(conversation, message.id, &body).await {
                Ok(Answer::Done(posted)) => return Ok(posted),
                Ok(Answer::Status(status)) if retry(status) => format!("status {status}"),
                Ok(Answer::Status(status)) => {
                    let err = PostError::Refused(status);
                    eprintln!(
                        "mailbox: message {} for {conversation} not posted: {err}",
                        message.id
                    );
                    return Err(err);
                }
                Err(err) => format!("{err:#}"),
            };
            failures = failures.saturating_add(1);
            let wait = backoff(failures, timing.backoff_base, timing.backoff_max, jitter());
            eprintln!(
                "mailbox: posting message {} for {conversation} failed ({why}); posting it \
                 again in {} ms",
                message.id,
                wait.as_millis()
            );
            tokio::time::sleep(wait).await;
        }
    }
}
