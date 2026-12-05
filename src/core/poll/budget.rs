//! The rolling-hour run budget: how many triage runs a watch may start.

use std::collections::VecDeque;

use chrono::{DateTime, TimeDelta, Utc};

/// Run charges count against the cap for one rolling hour; older ones decide
/// nothing.
pub const CHARGE_RETENTION: TimeDelta = TimeDelta::hours(1);

/// Caps how many triage runs a watch may start within any rolling hour.
#[derive(Debug, Clone)]
pub struct RunBudget {
    max_per_hour: usize,
    timestamps: VecDeque<DateTime<Utc>>,
}

impl RunBudget {
    #[cfg(test)]
    pub fn new(max_per_hour: usize) -> Self {
        Self {
            max_per_hour,
            timestamps: VecDeque::new(),
        }
    }

    fn prune(&mut self, now: DateTime<Utc>) {
        let cutoff = now - TimeDelta::hours(1);
        while let Some(&oldest) = self.timestamps.front() {
            if oldest <= cutoff {
                self.timestamps.pop_front();
            } else {
                break;
            }
        }
    }

    /// A budget holding the runs already charged (loaded from the store),
    /// without those that are more than an hour old at `now`.
    pub fn from_charges(
        max_per_hour: usize,
        mut charges: Vec<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Self {
        charges.sort();
        let mut budget = Self {
            max_per_hour,
            timestamps: charges.into(),
        };
        budget.prune(now);
        budget
    }

    /// The runs charged within the hour before `now`.
    pub fn charges(&mut self, now: DateTime<Utc>) -> usize {
        self.prune(now);
        self.timestamps.len()
    }

    /// Consumes one slot if the rolling-hour cap has room, returning `true`.
    pub fn try_acquire(&mut self, now: DateTime<Utc>) -> bool {
        self.prune(now);
        if self.timestamps.len() < self.max_per_hour {
            self.timestamps.push_back(now);
            true
        } else {
            false
        }
    }
}

/// Selects this poll's candidates without charging the live budget.
/// Each candidate must acquire a real slot immediately before starting.
pub fn partition_by_budget<E>(
    events: Vec<E>,
    budget: &RunBudget,
    now: DateTime<Utc>,
) -> (Vec<E>, Vec<E>) {
    let mut snapshot = budget.clone();
    events.into_iter().partition(|_| snapshot.try_acquire(now))
}
