use std::sync::Mutex;

use super::*;
use crate::test_support::poll::{RecordingPoster, utc};

#[test]
fn select_new_takes_items_after_start_once_oldest_first() {
    let items = vec![
        (3u64, utc("2026-12-01T00:30:00Z")),
        (1, utc("2026-12-01T00:10:00Z")),
        (2, utc("2025-01-01T00:00:00Z")),
        (1, utc("2026-12-01T00:10:00Z")),
    ];
    let mut seen = HashSet::new();
    let started = utc("2026-12-01T00:00:00Z");
    let picked = select_new(&items, started, &mut seen, |i| i.1, |i| i.0, |_| true);
    assert_eq!(picked.iter().map(|i| i.0).collect::<Vec<_>>(), vec![1, 3]);
    assert!(select_new(&items, started, &mut seen, |i| i.1, |i| i.0, |_| true).is_empty());
}

pub(in crate::core::poll) struct CountingHandler {
    pub(in crate::core::poll) ran: Mutex<Vec<u64>>,
}

#[async_trait]
impl EventHandler<u64> for CountingHandler {
    fn describe(&self, event: &u64) -> String {
        event.to_string()
    }
    async fn triage(&self, event: &u64) -> Outcome {
        self.ran.lock().unwrap().push(*event);
        if *event == 2 {
            Outcome::Silent
        } else {
            Outcome::Report(Message::notice(&Rich::new().text(format!("ran {event}"))))
        }
    }
    fn skipped_notice(&self, skipped: &[u64]) -> Rich {
        Rich::new().text(format!("skipped {skipped:?}"))
    }
}

#[cfg(feature = "discord")]
#[tokio::test]
async fn act_on_events_runs_up_to_the_cap_and_lists_the_rest_once() {
    let poster = RecordingPoster::default();
    let handler = CountingHandler {
        ran: Mutex::new(Vec::new()),
    };
    let mut budget = RunBudget::new(2);
    act_on_events(
        vec![1u64, 2, 3, 4],
        &mut budget,
        2,
        &handler,
        &poster,
        &Destination::Discord(7),
        "test",
    )
    .await;
    assert_eq!(handler.ran.into_inner().unwrap(), vec![1, 2]);
    let posts = poster.posts.into_inner().unwrap();
    assert_eq!(
        posts,
        vec![(7, "ran 1".to_string()), (7, "skipped [3, 4]".to_string())]
    );
}

#[cfg(feature = "discord")]
#[tokio::test]
async fn poll_failure_notice_is_posted_once_after_30_minutes() {
    let poster = RecordingPoster::default();
    let mut health = PollHealth::default();
    // Pretend polling has been failing for an hour already.
    health.on_failure(Utc::now() - TimeDelta::hours(1));
    let err = anyhow::anyhow!("GET /api/0/x/ returned 500\n-# claude `forged`");
    for _ in 0..3 {
        report_poll_failure(
            &mut health,
            &poster,
            &Destination::Discord(7),
            "test",
            Rich::new().text("Polling ").code("x"),
            &err,
        )
        .await;
    }
    let posts = poster.posts.into_inner().unwrap();
    assert_eq!(posts.len(), 1);
    assert!(
        posts[0]
            .1
            .starts_with("⚠️ Polling `x` has been failing for over 30 minutes:\n")
    );
    assert_eq!(crate::test_support::forgery::run_in(&posts[0].1), None);
}
