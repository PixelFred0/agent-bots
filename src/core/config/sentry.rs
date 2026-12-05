//! The checks of `[sentry]` and its watches.

use std::collections::HashSet;

use anyhow::bail;

use super::locate::Locator;
use super::{Config, Destination, ExecutorKind, PermissionMode, destination};

impl Config {
    pub(super) fn validate_sentry(&self, at: &Locator) -> anyhow::Result<()> {
        use crate::sentry;
        if sentry::validate_base_url(&self.sentry.base_url).is_err() {
            bail!(
                "{} must be just https://host (no credentials, path or query)",
                at.at("sentry", None, "base_url")
            );
        }
        let mut keys = HashSet::new();
        for (i, watch) in self.sentry.watch.iter().enumerate() {
            let here = |key: &str| at.at("sentry.watch", Some(i), key);
            for (key, slug) in [("org", &watch.org), ("project", &watch.project)] {
                if sentry::validate_slug(slug).is_err() {
                    bail!(
                        "{}: not a Sentry slug (lowercase letters, digits, `_`, `-`; up to 100)",
                        here(key)
                    );
                }
            }
            if let Some(env) = &watch.environment
                && sentry::validate_environment(env).is_err()
            {
                bail!(
                    "{}: 1-64 characters, no whitespace or `/`",
                    here("environment")
                );
            }
            // Org, project and environment are the watch's key in the state store.
            if !keys.insert((&watch.org, &watch.project, &watch.environment)) {
                bail!(
                    "{}: this org, project and environment are watched twice; merge them \
                     into one entry",
                    here("")
                );
            }
            if watch.poll_secs < sentry::MIN_POLL_SECS {
                bail!(
                    "{} must be at least {}",
                    here("poll_secs"),
                    sentry::MIN_POLL_SECS
                );
            }
            if watch.max_runs_per_hour < sentry::MIN_MAX_RUNS_PER_HOUR {
                bail!(
                    "{} must be at least {}",
                    here("max_runs_per_hour"),
                    sentry::MIN_MAX_RUNS_PER_HOUR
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
            if route.executor != ExecutorKind::Claude
                || self.executors.claude.permission_mode != PermissionMode::Plan
            {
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
