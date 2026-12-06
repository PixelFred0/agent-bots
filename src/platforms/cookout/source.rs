//! The cookout connection as a source, and its agents' keys (built with the
//! `cookout` feature).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, bail};
use async_trait::async_trait;
use tokio::sync::watch;
use tokio::task::JoinSet;

use super::api::{Client, Error as ClientError, IdentityKind};
use super::board::Board;
use super::connection::StreamConfig;
use super::handler::{AgentBot, Cookout, Ledger};
use crate::core::config::{Config, CookoutConfig};
use crate::core::conversation::{Batches, ConversationLocks};
use crate::core::proactive::Source;
use crate::core::store::Store;
use crate::executors::Executors;

pub use super::proactive::CookoutPosts;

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
    pub(super) stream: StreamConfig,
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
    pub(super) async fn bots(&self) -> anyhow::Result<Vec<Arc<AgentBot>>> {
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
