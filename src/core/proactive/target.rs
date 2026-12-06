//! Where a proactive source posts ([`Target`]) and whether an
//! event run may use it ([`read_only_problem`], [`TargetRecheck`]).

use std::sync::Arc;

use async_trait::async_trait;

use super::ProactiveRunner;
use crate::core::config::{Config, Destination, ExecutorKind};
use crate::core::conversation::Route;
use crate::executors::claude::config::PermissionMode;

/// The route a target runs under, as the platform that owns the
/// destination resolved it.
pub type TargetRoute = Arc<dyn Route + Send + Sync>;

/// A place the bot may post on its own, with the route that runs its jobs.
#[derive(Clone)]
pub struct Target {
    pub route: TargetRoute,
}

impl std::fmt::Debug for Target {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Target")
            .field("project", &self.route.project())
            .field("executor", &self.route.executor())
            .finish()
    }
}

/// Why event runs (GitHub, Sentry, PostHog: text from strangers, run
/// unattended) may not use an executor, if they may not: only `claude` in
/// plan mode is read-only. The one rule: core's watch loop asks it for every
/// event run's target ([`ProactiveRunner::target_for`]), and the config load
/// for every configured one.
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
/// ([`crate::core::poll::Recheck`]): the route must still be there, pass the
/// read-only rule and name the same project and executor.
pub struct TargetRecheck<'a> {
    pub runner: &'a ProactiveRunner,
    pub destination: &'a Destination,
    pub label: &'a str,
}

#[async_trait]
impl crate::core::poll::Recheck for TargetRecheck<'_> {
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

/// What a source last knew about its target, so the log says once when the
/// target goes idle and once when it comes back.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Presence {
    #[default]
    Unknown,
    Ready,
    /// Not configured and not registered: idle.
    Missing,
    /// An event run's target whose executor is not read-only: idle.
    Refused,
}

impl ProactiveRunner {
    /// The destination's target now, from the platform that owns it; the
    /// platform reads the registrations only when the config does not
    /// settle it.
    pub async fn resolve(&self, destination: &Destination) -> anyhow::Result<Option<Target>> {
        let Some(platform) = self.platform_for(destination) else {
            return Ok(None);
        };
        Ok(platform
            .route(&self.context(), destination)
            .await?
            .map(|route| Target { route }))
    }

    /// Resolves the target before a run and logs once when it goes idle or
    /// comes back. `events`: the run is an event run, so the target must
    /// pass [`read_only_problem`], whether it is registered or in the config
    /// (which the config load checked as well).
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
                let problem = events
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
