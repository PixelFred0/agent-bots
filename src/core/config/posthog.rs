//! The checks of `[posthog]` and its watches.

use std::collections::HashSet;

use anyhow::bail;

use super::locate::Locator;
use super::{Config, Destination, destination};

impl Config {
    /// The `[[posthog.watch]]` entries; none without `[posthog]`.
    pub fn posthog_watches(&self) -> &[crate::posthog::PosthogWatch] {
        self.posthog.as_ref().map_or(&[], |p| p.watch.as_slice())
    }

    pub(super) fn validate_posthog(&self, at: &Locator) -> anyhow::Result<()> {
        use crate::posthog;
        let Some(config) = &self.posthog else {
            return Ok(());
        };
        if posthog::validate_base_url(&config.base_url).is_err() {
            bail!(
                "{} must be just https://host (no credentials, path or query)",
                at.at("posthog", None, "base_url")
            );
        }
        let mut projects = HashSet::new();
        for (i, watch) in config.watch.iter().enumerate() {
            let here = |key: &str| at.at("posthog.watch", Some(i), key);
            if let Err((key, why)) = posthog::validate_watch(watch) {
                bail!("{} {why}", here(key));
            }
            // The project id is the watch's key in the state store.
            if !projects.insert(watch.project_id) {
                bail!(
                    "{}: this project is watched twice; merge them into one entry",
                    here("project_id")
                );
            }
            let what = here("");
            let target = destination(&what, watch.destination_fields())?;
            self.check_target(&what, &target)?;
            let Destination::Discord(channel_id) = target else {
                self.check_events_route(&what, &target)?;
                continue;
            };
            // A registered channel is checked when it is resolved.
            let Some(route) = self.discord.route(channel_id) else {
                continue;
            };
            if crate::source::read_only_problem(self, route.executor).is_some() {
                bail!(
                    "{}: that channel must use the `claude` executor with \
                     `executors.claude.permission_mode = \"plan\"`, because error messages and \
                     stack traces contain text chosen by whoever triggers the error and the run \
                     is unattended; plan mode is the only read-only setting",
                    here("channel_id")
                );
            }
        }
        Ok(())
    }
}
