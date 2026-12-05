//! Where a proactive source posts ([`Target`], [`Place`]) and whether an
//! event run may use it ([`read_only_problem`], [`TargetRecheck`]).

use std::path::Path;

use async_trait::async_trait;

use super::ProactiveRunner;
use crate::config::{
    ChannelRoute, Config, ConversationMode, CookoutAgent, Destination, ExecutorKind, SlackChannel,
};
use crate::conversation::{Platform, Route};
use crate::executors::claude::config::PermissionMode;
use crate::register;
use crate::store::Registration;

/// The route a target runs under.
#[derive(Debug, Clone)]
pub enum TargetRoute {
    Discord(ChannelRoute),
    Slack(SlackChannel),
    Cookout(CookoutAgent),
}

impl Route for TargetRoute {
    fn project(&self) -> &Path {
        match self {
            TargetRoute::Discord(route) => &route.project,
            TargetRoute::Slack(route) => &route.project,
            TargetRoute::Cookout(route) => &route.project,
        }
    }
    fn executor(&self) -> ExecutorKind {
        match self {
            TargetRoute::Discord(route) => route.executor,
            TargetRoute::Slack(route) => route.executor,
            TargetRoute::Cookout(route) => route.executor,
        }
    }
    fn worktree(&self) -> Option<&str> {
        match self {
            TargetRoute::Discord(route) => route.worktree.as_deref(),
            TargetRoute::Slack(route) => route.worktree.as_deref(),
            TargetRoute::Cookout(route) => route.worktree.as_deref(),
        }
    }
    fn conversation(&self) -> ConversationMode {
        match self {
            TargetRoute::Discord(route) => route.conversation,
            TargetRoute::Slack(route) => route.conversation,
            TargetRoute::Cookout(route) => route.conversation,
        }
    }
}

/// A place the bot may post on its own, with the route that runs its jobs.
#[derive(Debug, Clone)]
pub struct Target {
    pub route: TargetRoute,
    /// A Discord channel that registered itself (`[discord.auto_register]`):
    /// its executor comes from there, so it is checked at each use.
    pub registered: bool,
}

/// Resolves a destination as things stand: a Discord channel from the config
/// (which wins over a registration for the same id), else a registration that
/// still passes every check (`register::load_routes`); a Slack channel from
/// `[[slack.channels]]`; a cookout agent from `[[cookout.agent]]`. `None`
/// means the Discord channel is not (or no longer) registered.
pub fn resolve_target(
    config: &Config,
    destination: &Destination,
    registrations: &[Registration],
) -> Option<Target> {
    let (route, registered) = match destination {
        Destination::Discord(id) => match config.discord.route(*id) {
            Some(route) => (TargetRoute::Discord(route.clone()), false),
            None => {
                config.discord.auto_register.as_ref()?;
                let route = register::load_routes(&config.discord, registrations)
                    .into_iter()
                    .find(|route| route.channel_id == *id)?;
                (TargetRoute::Discord(route), true)
            }
        },
        Destination::Slack(id) => (
            TargetRoute::Slack(config.slack.as_ref()?.route(id)?.clone()),
            false,
        ),
        Destination::Cookout { agent, .. } => (
            TargetRoute::Cookout(config.cookout.as_ref()?.agent(agent)?.clone()),
            false,
        ),
    };
    Some(Target { route, registered })
}

/// Why event runs (GitHub, Sentry: text from strangers, run unattended) may
/// not use an executor, if they may not: only `claude` in plan mode is
/// read-only.
pub fn read_only_problem(config: &Config, executor: ExecutorKind) -> Option<String> {
    let mode = config.executors.claude.permission_mode;
    (executor != ExecutorKind::Claude || mode != PermissionMode::Plan).then(|| {
        format!(
            "event runs must use the `claude` executor with `executors.claude.permission_mode = \
             \"plan\"` (this target uses `{executor}` with `{}`)",
            mode.as_cli_arg()
        )
    })
}

/// Resolves a watch's target again right before each event's run
/// ([`crate::poll::Recheck`]): the route must still be there, pass the
/// read-only rule and name the same project and executor.
pub struct TargetRecheck<'a> {
    pub runner: &'a ProactiveRunner,
    pub destination: &'a Destination,
    pub label: &'a str,
}

#[async_trait]
impl crate::poll::Recheck for TargetRecheck<'_> {
    async fn still_valid(&self, route: &(dyn Route + Sync)) -> bool {
        let mut presence = Presence::Ready;
        self.runner
            .target_for(self.destination, self.label, true, &mut presence)
            .await
            .is_some_and(|target| {
                target.route.project() == route.project()
                    && target.route.executor() == route.executor()
            })
    }
}

/// Where one conversation's messages go: a Discord channel or thread, or a
/// Slack channel with the thread, if any.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Place {
    Discord(u64),
    Slack {
        channel: String,
        thread_ts: Option<String>,
    },
}

/// What a source last knew about its target, so the log says once when the
/// target goes idle and once when it comes back.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Presence {
    #[default]
    Unknown,
    Ready,
    /// Not configured and not registered: idle.
    Missing,
    /// Registered with an executor event runs may not use: idle.
    Refused,
}

impl ProactiveRunner {
    /// The destination's target now; reads the registrations only when the
    /// config does not settle it.
    pub async fn resolve(&self, destination: &Destination) -> anyhow::Result<Option<Target>> {
        if let Some(target) = resolve_target(&self.config, destination, &[]) {
            return Ok(Some(target));
        }
        let needs_store = matches!(destination, Destination::Discord(_))
            && self.config.discord.auto_register.is_some();
        // Without an open store there are no registrations (logged once).
        let Some(store) = self
            .store
            .clone()
            .filter(|store| needs_store && store.is_open())
        else {
            return Ok(None);
        };
        let registrations = tokio::task::spawn_blocking(move || {
            store.registrations(Platform::Discord.store_name())
        })
        .await??;
        Ok(resolve_target(&self.config, destination, &registrations))
    }

    /// Resolves the target before a run and logs once when it goes idle or
    /// comes back. `events`: the run is an event run, so a registered
    /// target must pass [`read_only_problem`] (a config target was checked
    /// at startup).
    pub async fn target_for(
        &self,
        destination: &Destination,
        label: &str,
        events: bool,
        presence: &mut Presence,
    ) -> Option<Target> {
        let (now, target) = match self.resolve(destination).await {
            Err(err) => {
                eprintln!("{label}: could not read the channel registrations: {err:#}");
                return None;
            }
            Ok(None) => (Presence::Missing, None),
            Ok(Some(target)) => {
                let problem = (events && target.registered)
                    .then(|| read_only_problem(&self.config, target.route.executor()))
                    .flatten();
                match problem {
                    Some(problem) => {
                        if *presence != Presence::Refused {
                            eprintln!("{label}: idle, {destination}: {problem}");
                        }
                        (Presence::Refused, None)
                    }
                    None => (Presence::Ready, Some(target)),
                }
            }
        };
        if now != *presence {
            match (now, *presence) {
                (Presence::Missing, Presence::Ready) => eprintln!(
                    "{label}: {destination} is no longer registered; skipping runs until it \
                     registers again"
                ),
                (Presence::Missing, _) => eprintln!(
                    "{label}: {destination} is neither under discord.channels nor registered; \
                     idle until it registers"
                ),
                (Presence::Ready, Presence::Missing | Presence::Refused) => {
                    eprintln!("{label}: {destination} is usable now; resuming")
                }
                _ => {}
            }
            *presence = now;
        }
        target
    }
}

#[cfg(test)]
#[path = "tests/target.rs"]
mod tests;
