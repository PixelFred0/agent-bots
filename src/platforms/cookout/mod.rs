//! The cookout adapter: each configured agent watches the board, and a
//! mention of it by an allowed human starts a run in the agent's project.
//! The answer is posted as a reply in the mention's thread.
//!
//! One task per agent holds that agent's event stream. A mention reaches
//! the task on the stream or, after a (re)connect, in the inbox; a message ID
//! already being handled or answered in this process is not started twice.
//! A mention is acknowledged only after its answer (or failure message) is
//! posted, and never while an earlier mention of its thread is unfinished
//! (an acknowledge marks everything before it read), so a restart during a
//! run finds it in the inbox again.
//!
//! The conversation is the thread. cookout cannot edit a message, so there is
//! no queued note and no live status message.
//!
//! `api` speaks the board's HTTP API and `connection` its event stream;
//! `handler` hands a mention of a configured agent to the shared answer flow
//! (`core::conversation`), and is cookout's side of it (`ChatPlatform`);
//! `board` holds each agent's client, shared with proactive posts (schedules
//! and watches whose destination is the board); `text` writes for the board
//! and `render` writes the footer.

pub mod api;
pub mod board;
pub mod config;
pub mod connection;
mod handler;
pub mod proactive;
mod render;
pub mod text;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, bail};
use async_trait::async_trait;
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::core::config::{Config, CookoutConfig};
use crate::core::conversation::{Batches, ConversationLocks};
use crate::core::proactive::Source;
use crate::core::secrets::SecretEnv;
use crate::core::store::Store;
use crate::executors::Executors;
use api::{Client, Error as ClientError, IdentityKind};
use board::Board;
use connection::StreamConfig;
use handler::{AgentBot, Cookout, Ledger};

pub use proactive::CookoutPosts;
/// Every variable whose name starts with `COOKOUT_` is the bot's: the
/// agents' keys (`key_env`, `COOKOUT_KEY_…`) and anything else of cookout's.
pub const SECRET_ENV: SecretEnv = SecretEnv {
    vars: &[],
    prefix: Some("COOKOUT_"),
};

/// Each agent's key, in `[[cookout.agent]]` order, from the variables their
/// `key_env` names. The config check already made sure they are set.
pub fn keys_from_env(
    cookout: &CookoutConfig,
    env: impl Fn(&str) -> Option<String>,
) -> anyhow::Result<Vec<String>> {
    cookout
        .agents
        .iter()
        .map(|agent| {
            env(&agent.key_env)
                .filter(|key| !key.is_empty())
                .with_context(|| format!("cookout agent {}: its key_env is not set", agent.name))
        })
        .collect()
}

pub struct CookoutSource {
    config: Arc<Config>,
    executors: Arc<Executors>,
    store: Arc<Store>,
    locks: Arc<ConversationLocks>,
    /// Each agent's client, shared with the proactive runner.
    board: Arc<Board>,
    stream: StreamConfig,
    /// Turns `true` at shutdown: every stream is then closed cleanly.
    shutdown: watch::Receiver<bool>,
}

impl CookoutSource {
    pub fn new(
        config: Arc<Config>,
        executors: Arc<Executors>,
        store: Arc<Store>,
        locks: Arc<ConversationLocks>,
        board: Arc<Board>,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        Self {
            config,
            executors,
            store,
            locks,
            board,
            stream: StreamConfig {
                as_runner: true,
                ..StreamConfig::default()
            },
            shutdown,
        }
    }

    /// Checks every agent's key and builds its bot. Refuses to start when a
    /// key belongs to another identity or to a human.
    async fn bots(&self) -> anyhow::Result<Vec<Arc<AgentBot>>> {
        let cookout = self.config.cookout.as_ref().context("no [cookout] table")?;
        let allowed = Arc::new(cookout.allowed_humans.clone());
        let mut bots = Vec::new();
        for agent in &cookout.agents {
            let client = self
                .board
                .client(&agent.name)
                .with_context(|| format!("cookout agent {}: no client", agent.name))?
                .clone();
            check_identity(&client, &agent.name).await?;
            bots.push(Arc::new(AgentBot {
                config: self.config.clone(),
                executors: self.executors.clone(),
                store: self.store.clone(),
                batches: Batches::new(self.locks.clone()),
                platform: Cookout {
                    agent: agent.clone(),
                    allowed: allowed.clone(),
                    client,
                    ledger: Mutex::new(Ledger::default()),
                },
            }));
        }
        Ok(bots)
    }
}

/// `whoami` with the agent's key: the board must report this agent. A board
/// that cannot be reached is asked again, with backoff.
async fn check_identity(client: &Client, name: &str) -> anyhow::Result<()> {
    let mut wait = Duration::from_secs(1);
    loop {
        match client.whoami().await {
            // The board's own values stay out of these messages: an echoed
            // key would end up in the log.
            Ok(identity) if identity.kind != IdentityKind::Agent => {
                bail!("cookout agent {name}: its key does not belong to an agent identity")
            }
            Ok(identity) if identity.name != name => {
                bail!("cookout agent {name}: its key belongs to another agent, not to {name}")
            }
            Ok(_) => return Ok(()),
            Err(ClientError::Refused { status, code, .. })
                if (400..500).contains(&status) && status != 429 =>
            {
                bail!("cookout agent {name}: the board refused its key ({status} {code})")
            }
            Err(err) => {
                eprintln!(
                    "cookout {name}: could not ask the board who the key is ({err}); trying again"
                );
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(Duration::from_secs(30));
            }
        }
    }
}

#[async_trait]
impl Source for CookoutSource {
    fn name(&self) -> &'static str {
        "cookout"
    }

    async fn run(self: Box<Self>) -> anyhow::Result<()> {
        let bots = self.bots().await?;
        eprintln!("cookout: watching the board as {} agent(s)", bots.len());
        let mut running = JoinSet::new();
        for bot in bots {
            running.spawn(bot.watch(self.shutdown.clone(), self.stream));
        }
        // Only the agents hold the shutdown signal now, so the daemon knows
        // when every stream is closed.
        drop(self);
        while running.join_next().await.is_some() {}
        // Every agent stopped; Discord, Slack and the rest keep running.
        std::future::pending().await
    }
}

#[cfg(test)]
#[path = "tests/source.rs"]
mod tests;
