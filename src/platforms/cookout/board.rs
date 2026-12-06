//! The board as the rest of the daemon sees it: one client per configured
//! agent, built once and shared by the adapter (which holds each agent's
//! event stream) and the proactive runner (which posts reports). A second
//! event stream for an agent would end the first with `watch_replaced`, so
//! this handle can post but never open one.
//!
//! Every post goes out with its mentions defused ([`text::defuse_mentions`]):
//! an answer may quote text from outside (an issue, an error report) and must
//! not wake the identities named there. Agents therefore cannot mention one
//! another through the bot.

use super::api::{Client, Error as ClientError, IdentityKind, MessageId, NewMessage, PostOutcome};
use super::text;
use crate::core::config::CookoutConfig;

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

    /// Asks the board once who `agent`'s key belongs to; it must be that
    /// agent. A one-shot `--run-schedule` posts without the adapter's start-up
    /// check, so it asks here before the run. The board's own values stay out
    /// of the error, as in the adapter's check.
    pub async fn check_identity(&self, agent: &str) -> anyhow::Result<()> {
        match self.client_or_err(agent)?.whoami().await {
            Ok(identity) if identity.kind != IdentityKind::Agent => {
                anyhow::bail!("cookout agent {agent}: its key does not belong to an agent identity")
            }
            Ok(identity) if identity.name != agent => {
                anyhow::bail!(
                    "cookout agent {agent}: its key belongs to another agent, not to {agent}"
                )
            }
            Ok(_) => Ok(()),
            Err(ClientError::Refused { status, code, .. }) => {
                anyhow::bail!("cookout agent {agent}: the board refused its key ({status} {code})")
            }
            Err(err) => anyhow::bail!(
                "cookout agent {agent}: could not ask the board who the key is ({err})"
            ),
        }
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
            text: text::defuse_mentions(text),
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
    pub async fn post_replies<T: AsRef<str> + Sync>(
        &self,
        agent: &str,
        channel: &str,
        thread: MessageId,
        parts: &[T],
    ) -> Result<(), ClientError> {
        let client = self.client_or_err(agent)?;
        let mut seen = None;
        let mut failed = None;
        for part in parts {
            if let Err(err) = reply(client, channel, thread, &mut seen, part.as_ref()).await {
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
    let text = text::defuse_mentions(text);
    for _ in 0..MAX_THREAD_MOVES {
        let message = NewMessage {
            channel: channel.to_string(),
            text: text.clone(),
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
