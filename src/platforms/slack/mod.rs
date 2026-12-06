//! Slack source over Socket Mode: the bot opens an outbound WebSocket, Slack
//! sends events through it, and an app mention from an allowed user in a
//! configured channel starts or continues a run, as on Discord.
//!
//! Shapes and rules come from Slack's documentation (docs.slack.dev):
//! "Using Socket Mode" (hello, envelopes, acknowledgement by `envelope_id`,
//! `disconnect` with `refresh_requested`), the `apps.connections.open`,
//! `auth.test`, `chat.postMessage`, `chat.update` and `chat.delete` method
//! pages, the `app_mention` event page, the `message`, `message.channels` and
//! `message.groups` event pages (plain messages in channels with
//! `require_mention = false`), and "Formatting message text" (escaping `&`,
//! `<` and `>`).
//!
//! `connection` holds the Socket Mode loop, `api` the Web API client and
//! its pacing, `handler` picks the mentions and is Slack's side of the
//! shared answer flow ([`crate::core::conversation::ChatPlatform`]), and `render`
//! writes the text the bot posts.

pub mod api;
pub mod config;
pub mod connection;
mod handler;
pub mod proactive;
mod render;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, bail};
use async_trait::async_trait;

use crate::core::config::Config;
use crate::core::conversation::{Batches, ConversationLocks};
use crate::core::proactive::Source;
use crate::core::secrets::SecretEnv;
use crate::core::store::Store;
use crate::executors::Executors;
use api::{Paced, TokioClock, WebApi};
use connection::{SocketMode, TlsConnector};
use handler::{SeenEvents, Slack, SlackBot};

pub use api::SlackApi;
pub use connection::backoff;
pub(crate) use handler::valid_ts;
pub use proactive::SlackPosts;
#[cfg(test)]
pub use render::MESSAGE_LIMIT;
const BACKOFF_BASE: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(60);

/// Slack's app-level token (Socket Mode) and bot token.
pub const APP_TOKEN_VAR: &str = "SLACK_APP_TOKEN";
pub const BOT_TOKEN_VAR: &str = "SLACK_BOT_TOKEN";

/// Slack's credentials come from its two tokens' variables.
pub const SECRET_ENV: SecretEnv = SecretEnv {
    vars: &[APP_TOKEN_VAR, BOT_TOKEN_VAR],
    prefix: None,
};

/// The two tokens, held only here and in the client; no `Debug`.
pub struct Tokens {
    pub app: String,
    pub bot: String,
}

/// Both tokens from the environment, through `lookup` so tests need not
/// touch the process environment. The error names the variables only.
pub fn tokens_from_env(lookup: impl Fn(&str) -> Option<String>) -> anyhow::Result<Tokens> {
    let get = |var: &str| {
        lookup(var)
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };
    match (get(APP_TOKEN_VAR), get(BOT_TOKEN_VAR)) {
        (Some(app), Some(bot)) => Ok(Tokens { app, bot }),
        _ => bail!(
            "[slack] is configured but {} and {} are not both set; export the app-level token \
             and the bot token in them (they are never read from the config file)",
            APP_TOKEN_VAR,
            BOT_TOKEN_VAR
        ),
    }
}

pub struct SlackSource {
    config: Arc<Config>,
    executors: Arc<Executors>,
    store: Arc<Store>,
    locks: Arc<ConversationLocks>,
    api: Arc<WebApi>,
    /// The same paced client proactive posts use, so both share the pace.
    paced: Arc<dyn SlackApi>,
}

impl SlackSource {
    pub fn new(
        api: Arc<WebApi>,
        paced: Arc<dyn SlackApi>,
        config: Arc<Config>,
        executors: Arc<Executors>,
        store: Arc<Store>,
        locks: Arc<ConversationLocks>,
    ) -> Self {
        Self {
            config,
            executors,
            store,
            locks,
            api,
            paced,
        }
    }
}

/// The Web API client and its paced wrapper, for the socket and for every
/// post (mentions and proactive messages alike).
pub fn web_api(tokens: Tokens) -> anyhow::Result<(Arc<WebApi>, Arc<dyn SlackApi>)> {
    let api = Arc::new(WebApi::new(tokens)?);
    let paced: Arc<dyn SlackApi> =
        Arc::new(Paced::new(api.clone(), Arc::new(TokioClock::default())));
    Ok((api, paced))
}

#[async_trait]
impl Source for SlackSource {
    fn name(&self) -> &'static str {
        "slack"
    }

    async fn run(self: Box<Self>) -> anyhow::Result<()> {
        let slack = Arc::new(
            self.config
                .slack
                .as_ref()
                .context("no [slack] table")?
                .clone(),
        );
        let bot_user = self.api.bot_user_id().await?;
        eprintln!(
            "slack: watching {} channel(s) as {bot_user}",
            slack.channels.len()
        );
        let bot = SlackBot {
            config: self.config.clone(),
            executors: self.executors,
            store: self.store,
            batches: Batches::new(self.locks),
            platform: Slack { api: self.paced },
        };
        SocketMode {
            api: self.api,
            connector: Arc::new(TlsConnector),
            config: slack,
            bot_user,
            handler: Arc::new(bot),
            seen: Mutex::new(SeenEvents::default()),
            backoff_base: BACKOFF_BASE,
            backoff_max: BACKOFF_MAX,
        }
        .run()
        .await
    }
}

#[cfg(test)]
#[path = "tests/source.rs"]
mod tests;
