//! The Slack connection as a source, and its tokens (built with the `slack`
//! feature).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, bail};
use async_trait::async_trait;

use super::api::{Paced, TokioClock, WebApi};
use super::connection::{SocketMode, TlsConnector};
use super::handler::{SeenEvents, Slack, SlackBot};
use super::*; // the module's submodules, config and credential variables
use crate::core::config::Config;
use crate::core::conversation::{Batches, ConversationLocks};
use crate::core::proactive::Source;
use crate::core::store::Store;
use crate::executors::Executors;

pub use super::api::SlackApi;
pub(crate) use super::handler::valid_ts;
pub use super::proactive::SlackPosts;
#[cfg(test)]
pub use super::render::MESSAGE_LIMIT;
const BACKOFF_BASE: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(60);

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
