//! [`FollowUpSource`]: the clock loop that finds due follow-ups and fires
//! them.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;

use super::{Clock, Fired, Firing, FollowUpsConfig, Timing, blocking, place_of, timing};
use crate::conversation::{ConversationLocks, Platform};
use crate::source::{ProactiveRunner, Source};
use crate::store::{FollowUp, Store};

/// How long the source sleeps at most between looks at the wall clock. A
/// timer alone is not enough: timers stand still while the machine sleeps.
const CLOCK_CHECK_EVERY: Duration = Duration::from_secs(30);

/// Finds due follow-ups and fires them.
pub struct FollowUpSource {
    firing: Arc<Firing>,
    proactive: Arc<ProactiveRunner>,
}

impl FollowUpSource {
    pub fn new(
        proactive: Arc<ProactiveRunner>,
        store: Arc<Store>,
        locks: Arc<ConversationLocks>,
    ) -> Self {
        Self {
            firing: Arc::new(Firing {
                config: proactive.config.clone(),
                store,
                locks,
                executors: proactive.executors.clone(),
                clock: Clock::system(),
            }),
            proactive,
        }
    }
}

/// The stored Discord follow-ups whose time has come (or passed); see
/// [`candidates_on`].
#[cfg(test)]
pub fn candidates(
    store: &Store,
    config: &FollowUpsConfig,
    clock: &Clock,
    in_flight: &HashSet<String>,
) -> anyhow::Result<Vec<FollowUp>> {
    candidates_on(Platform::Discord, store, config, clock, in_flight)
}

/// The stored follow-ups on `platform` whose time has come (or passed),
/// dropping rows that fail the store's checks. One already firing is left
/// out.
pub fn candidates_on(
    platform: Platform,
    store: &Store,
    config: &FollowUpsConfig,
    clock: &Clock,
    in_flight: &HashSet<String>,
) -> anyhow::Result<Vec<FollowUp>> {
    let name = platform.store_name();
    let now = (clock.now)();
    let mut due = Vec::new();
    for (conversation, row) in store.follow_ups(name)? {
        match row {
            Err(err) => {
                eprintln!(
                    "follow-up: dropping invalid stored {name} follow-up {conversation}: {err:#}"
                );
                store.clear_follow_up(name, &conversation)?;
            }
            Ok(_) if in_flight.contains(&conversation) => {}
            Ok(row) => {
                if timing(row.due_at, now, config.quiet_hours, clock) != Timing::Wait {
                    due.push(row);
                }
            }
        }
    }
    Ok(due)
}

#[async_trait]
impl Source for FollowUpSource {
    fn name(&self) -> &'static str {
        "follow-ups"
    }

    async fn run(self: Box<Self>) -> anyhow::Result<()> {
        let platforms: &[Platform] = if self.firing.config.slack.is_some() {
            &[Platform::Discord, Platform::Slack]
        } else {
            &[Platform::Discord]
        };
        // Per platform: the conversations firing now.
        let in_flight = Arc::new(Mutex::new(HashSet::<(Platform, String)>::new()));
        loop {
            // Off while the store is not open (logged once); on again once it
            // opens.
            let platforms = if self.firing.store.is_open() {
                platforms
            } else {
                &[]
            };
            for &platform in platforms {
                let store = self.firing.store.clone();
                let settings = self.firing.config.follow_ups.clone();
                let clock = self.firing.clock.clone();
                let busy: HashSet<String> = in_flight
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(p, _)| *p == platform)
                    .map(|(_, id)| id.clone())
                    .collect();
                let due = match blocking(move || {
                    candidates_on(platform, &store, &settings, &clock, &busy)
                })
                .await
                {
                    Ok(due) => due,
                    Err(err) => {
                        eprintln!("follow-up: could not read the store: {err:#}");
                        Vec::new()
                    }
                };
                for follow_up in due {
                    let conversation = follow_up.conversation_id.clone();
                    in_flight
                        .lock()
                        .unwrap()
                        .insert((platform, conversation.clone()));
                    let (firing, proactive, in_flight) = (
                        self.firing.clone(),
                        self.proactive.clone(),
                        in_flight.clone(),
                    );
                    tokio::spawn(async move {
                        let label =
                            format!("follow-up in {} {conversation}", platform.store_name());
                        let place = place_of(platform, &follow_up);
                        let fired = firing.fire_on(platform, follow_up).await;
                        let messages = match fired {
                            Ok(Fired::NotDue) => Vec::new(),
                            Ok(Fired::Skipped(why)) => {
                                eprintln!("{label}: skipped, {why}");
                                Vec::new()
                            }
                            Ok(Fired::Dropped(why)) => {
                                eprintln!("{label}: dropped, {why}");
                                Vec::new()
                            }
                            Ok(Fired::Silent) => {
                                eprintln!("{label}: nothing to report");
                                Vec::new()
                            }
                            Ok(Fired::Post(messages)) => {
                                eprintln!("{label}: posting the answer");
                                messages
                            }
                            Ok(Fired::Failed(message)) => {
                                eprintln!("{label}: the run failed");
                                vec![message]
                            }
                            Err(err) => {
                                eprintln!("{label}: {err:#}");
                                Vec::new()
                            }
                        };
                        // A fired run had a valid place (`fire_on` checks it).
                        if let Some(place) = place {
                            proactive.post_texts(&place, &label, &messages).await;
                        }
                        in_flight.lock().unwrap().remove(&(platform, conversation));
                    });
                }
            }
            tokio::time::sleep(CLOCK_CHECK_EVERY).await;
        }
    }
}
