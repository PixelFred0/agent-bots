//! The board as the rest of the daemon sees it: one client per configured
//! agent, built once and shared by the adapter (which holds each agent's
//! event stream) and the proactive runner (which posts reports). A second
//! event stream for an agent would end the first with `watch_replaced`, so
//! this handle can post but never open one.

use super::client::{Client, Error as ClientError, MessageId, NewMessage, PostOutcome};
use crate::config::CookoutConfig;

/// How often one reply is sent again after `thread_moved` before giving up.
const MAX_THREAD_MOVES: usize = 5;

/// The stored conversation of an agent's thread: `<agent>:<thread>`. Two
/// agents in one thread each keep their own run.
pub fn conversation_key(agent: &str, thread: MessageId) -> String {
    format!("{agent}:{thread}")
}

pub struct Board {
    clients: Vec<(String, Client)>,
}

impl Board {
    /// One client per `[[cookout.agent]]`, with the keys in the same order
    /// (`source::keys_from_env`).
    pub fn new(cookout: &CookoutConfig, keys: Vec<String>) -> anyhow::Result<Self> {
        let clients = cookout
            .agents
            .iter()
            .zip(keys)
            .map(|(agent, key)| {
                Client::new(&cookout.url, key)
                    .map(|client| (agent.name.clone(), client))
                    .map_err(|err| anyhow::anyhow!("cookout agent {}: {err}", agent.name))
            })
            .collect::<anyhow::Result<_>>()?;
        Ok(Self { clients })
    }

    #[cfg(test)]
    pub fn from_clients(clients: Vec<(String, Client)>) -> Self {
        Self { clients }
    }

    /// The agent's client, for the adapter only.
    pub(super) fn client(&self, agent: &str) -> Option<&Client> {
        self.clients
            .iter()
            .find(|(name, _)| name == agent)
            .map(|(_, client)| client)
    }

    fn client_or_err(&self, agent: &str) -> Result<&Client, ClientError> {
        self.client(agent)
            .ok_or_else(|| ClientError::Config(format!("{agent} is not a configured agent")))
    }

    /// Posts `text` as a new thread in `channel`, written by `agent`; returns
    /// the new message's ID (the thread's ID). Sent once, never retried.
    pub async fn post_thread(
        &self,
        agent: &str,
        channel: &str,
        text: &str,
    ) -> Result<MessageId, ClientError> {
        let message = NewMessage {
            channel: channel.to_string(),
            text: text.to_string(),
            ..NewMessage::default()
        };
        match self.client_or_err(agent)?.post(&message).await? {
            PostOutcome::Posted { message, .. } => Ok(message.id),
            PostOutcome::ThreadMoved { .. } => Err(ClientError::BadResponse(
                "thread_moved for a new thread".into(),
            )),
        }
    }

    /// Posts each part as a reply in `thread`, as `agent`, in order. Every part
    /// is tried; the last failure is returned.
    pub async fn post_replies(
        &self,
        agent: &str,
        channel: &str,
        thread: MessageId,
        parts: &[String],
    ) -> Result<(), ClientError> {
        let client = self.client_or_err(agent)?;
        let mut seen = None;
        let mut failed = None;
        for part in parts {
            if let Err(err) = reply(client, channel, thread, &mut seen, part).await {
                failed = Some(err);
            }
        }
        failed.map_or(Ok(()), Err)
    }
}

/// One reply in `thread`. When others replied in the meantime
/// (`thread_moved`), it is sent again having seen them; `seen` then holds the
/// newest message the agent has seen, its own reply included.
pub(super) async fn reply(
    client: &Client,
    channel: &str,
    thread: MessageId,
    seen: &mut Option<MessageId>,
    text: &str,
) -> Result<(), ClientError> {
    for _ in 0..MAX_THREAD_MOVES {
        let message = NewMessage {
            channel: channel.to_string(),
            text: text.to_string(),
            reply_to: Some(thread),
            seen: *seen,
            ..NewMessage::default()
        };
        match client.post(&message).await? {
            PostOutcome::Posted { message, .. } => {
                *seen = Some(message.id);
                return Ok(());
            }
            PostOutcome::ThreadMoved { replies } => {
                let newest = replies.iter().map(|reply| reply.id).max();
                match newest {
                    Some(newest) if Some(newest) > *seen => *seen = Some(newest),
                    _ => {
                        return Err(ClientError::BadResponse(
                            "thread_moved without newer replies".into(),
                        ));
                    }
                }
            }
        }
    }
    Err(ClientError::BadResponse(format!(
        "the thread moved {MAX_THREAD_MOVES} times in a row"
    )))
}
