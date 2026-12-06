//! Discord source: a gateway bot that turns a message from an allowed user in
//! a configured or registered channel into a job, and replies with the
//! agent's answer. A text channel (and its threads) needs an @mention; a
//! forum's posts do not, unless `require_mention` says otherwise. The kind of
//! each configured channel is asked of Discord before connecting (and again
//! later while unknown). Proactive posts (check-ins, watches, follow-ups) go
//! through [`post`], which opens a new post when the target is a forum.

pub mod api;
pub mod config;
pub mod connection;
mod handler;
pub mod model;
pub mod proactive;
pub mod register;
mod render;
mod routing;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use async_trait::async_trait;

use anyhow::Context as _;

use crate::core::config::Config;
use crate::core::conversation::{Batches, ConversationLocks, Platform};
use crate::core::proactive::Source;
use crate::core::secrets::SecretEnv;
use crate::core::store::Store;
use crate::executors::Executors;
use api::{KIND_LOOKUP_TIMEOUT, KIND_LOOKUPS_TIMEOUT, KindState, fetch_kinds, kind_dependent};
use connection::{Event, Fatal, Gateway};
use handler::{Discord, Handler};
use model::GatewayIntents;
use routing::{configured_forums, effective_registrations, intents};

pub use api::Http;
pub use proactive::DiscordPosts;
// Reached from outside only by tests (follow-up jobs, forgery checks).
#[cfg(test)]
pub(crate) use handler::job_for;
#[cfg(test)]
pub use routing::continuation_in;

/// The bot token's variable.
pub const TOKEN_VAR: &str = "DISCORD_TOKEN";

/// Discord's credentials come from [`TOKEN_VAR`].
pub const SECRET_ENV: SecretEnv = SecretEnv {
    vars: &[TOKEN_VAR],
    prefix: None,
};

/// The bot token, through `lookup` so tests need not touch the process
/// environment.
pub fn token_from_env(lookup: impl Fn(&str) -> Option<String>) -> anyhow::Result<String> {
    lookup(TOKEN_VAR).context("DISCORD_TOKEN is not set")
}

/// Logged once when Discord refuses the Message Content intent.
pub const INTENT_REFUSED: &str = "discord: Discord refused the connection because the Message Content intent is not enabled for this application, which a forum channel or `require_mention = false` needs. Turn it on in the Discord Developer Portal: your application, Bot, Privileged Gateway Intents, Message Content Intent. Then restart agent-bots. Discord stays off until then; everything else keeps running.";

/// What to do when the gateway client stops: a refused privileged intent
/// (close code 4014) keeps the source parked (logged once, no retry) so the
/// rest of the daemon runs on; anything else (an invalid token, close code
/// 4004; the other fatal close codes) stops the source as before.
pub async fn after_client_stopped(result: Result<(), Fatal>) -> anyhow::Result<()> {
    match result {
        Err(Fatal::DisallowedIntents) => {
            eprintln!("{INTENT_REFUSED}");
            std::future::pending::<()>().await;
            Ok(())
        }
        other => Ok(other?),
    }
}

pub struct DiscordSource {
    token: String,
    config: Arc<Config>,
    executors: Arc<Executors>,
    store: Arc<Store>,
    locks: Arc<ConversationLocks>,
}

impl DiscordSource {
    pub fn new(
        token: String,
        config: Arc<Config>,
        executors: Arc<Executors>,
        store: Arc<Store>,
        locks: Arc<ConversationLocks>,
    ) -> Self {
        Self {
            token,
            config,
            executors,
            store,
            locks,
        }
    }
}

#[async_trait]
impl Source for DiscordSource {
    fn name(&self) -> &'static str {
        "discord"
    }

    async fn run(self: Box<Self>) -> anyhow::Result<()> {
        // Registrations in effect (valid, not overridden by the config)
        // without a mention need the intent too. Loaded here once, so the
        // handler starts with them. Without an open store only the config
        // counts, and the handler loads them once the store opens.
        let loaded = if self.store.is_open() {
            let (store, config) = (self.store.clone(), self.config.clone());
            tokio::task::spawn_blocking(move || {
                let stored = store.registrations_with_mention(Platform::DISCORD.store_name())?;
                anyhow::Ok(effective_registrations(
                    &config.discord,
                    register::load_routes_with_mention(&config.discord, &stored),
                ))
            })
            .await
            .map_err(anyhow::Error::from)
            .and_then(|loaded| loaded)
            .inspect_err(|err| eprintln!("discord: could not load registered channels: {err:#}"))
            .ok()
        } else {
            eprintln!(
                "discord: the state store is not open, so registered channels without a mention do not count toward the Message Content intent; restart agent-bots once the store opens"
            );
            None
        };
        let stored: Vec<bool> = loaded
            .iter()
            .flat_map(|routes| routes.values().map(|route| route.resolved_needs_mention()))
            .collect();
        let http = Arc::new(Http::new(&self.token));
        let kinds = fetch_kinds(
            http.as_ref(),
            &kind_dependent(&self.config.discord),
            KIND_LOOKUP_TIMEOUT,
            KIND_LOOKUPS_TIMEOUT,
            true,
        )
        .await;
        let forums = configured_forums(&self.config.discord, &kinds.known);
        let intents = intents(&self.config.discord, &forums, &stored);
        let handler = Arc::new(Handler {
            config: self.config,
            executors: self.executors,
            store: self.store,
            batches: Batches::new(self.locks),
            platform: Discord {
                http: http.clone(),
                bot_id: OnceLock::new(),
                parents: Mutex::new(HashMap::new()),
                registered: Mutex::new(loaded),
                kinds: Arc::new(KindState {
                    forums: Mutex::new(forums),
                    unknown: Mutex::new(kinds.unknown),
                }),
                retrying: std::sync::Once::new(),
                mention_free: intents.contains(GatewayIntents::MESSAGE_CONTENT),
            },
        });
        let gateway = Gateway::new(&self.token, intents, http);
        let on_event = move |event: Event| handler.clone().dispatch(event);
        after_client_stopped(gateway.run(&on_event).await).await
    }
}
