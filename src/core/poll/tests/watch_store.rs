use std::sync::Mutex;

use super::*;
use crate::core::config::Destination;
use crate::core::poll::tests::CountingHandler;
use crate::core::poll::{act_on_events_at, select_new};
use crate::test_support::poll::{RecordingPoster, utc};

// --- State across restarts -------------------------------------------

fn temp_store(dir: &tempfile::TempDir) -> Arc<Store> {
    Arc::new(Store::open(&dir.path().join("state.db")).unwrap())
}

fn watch_store(store: Arc<Store>) -> WatchStore {
    WatchStore::new(store, "github", "owner/name".into(), "test".into())
}

/// A "restart": a second `Store` on the same file and new in-memory state.
async fn restart(dir: &tempfile::TempDir, cap: usize, now: DateTime<Utc>) -> WatchState<u64> {
    WatchState::start(Some(watch_store(temp_store(dir))), cap, now, true).await
}

#[test]
fn resume_from_caps_at_24_hours_and_starts_a_new_watch_now() {
    let now = utc("2026-12-02T12:00:00Z");
    assert_eq!(resume_from(None, now), now);
    let recent = utc("2026-12-02T11:00:00Z");
    assert_eq!(resume_from(Some(recent), now), recent - RESUME_OVERLAP);
    let old = utc("2026-11-20T00:00:00Z");
    assert_eq!(resume_from(Some(old), now), now - CATCH_UP_LIMIT);
    // A cutoff in the future (clock moved back) does not skip ahead.
    assert_eq!(resume_from(Some(now + TimeDelta::hours(1)), now), now);
}

#[tokio::test]
async fn events_seen_before_a_restart_stay_seen_and_the_cutoff_resumes() {
    let dir = tempfile::tempdir().unwrap();
    let t0 = utc("2026-12-01T10:00:00Z");
    let mut state = restart(&dir, 5, t0).await;
    // A watch seen for the first time starts from now.
    assert_eq!(state.since(t0), t0);
    let picked = select_new(
        &[(1u64, t0 + TimeDelta::minutes(1))],
        state.since(t0),
        state.seen.keys_mut(),
        |i| i.1,
        |i| i.0,
        |_| true,
    );
    assert_eq!(picked.len(), 1);
    let polled = t0 + TimeDelta::minutes(5);
    state.after_poll(&[1], polled).await;
    state.store().unwrap().record_seen(&[1u64], polled).await;
    state.finish_poll(polled).await;

    let later = t0 + TimeDelta::hours(2);
    let mut state = restart(&dir, 5, later).await;
    assert_eq!(
        state.since(later),
        polled - RESUME_OVERLAP,
        "resumes from the stored cutoff, with the overlap"
    );
    assert!(
        select_new(
            &[(1u64, t0 + TimeDelta::minutes(1))],
            t0,
            state.seen.keys_mut(),
            |i| i.1,
            |i| i.0,
            |_| true,
        )
        .is_empty(),
        "an event handled before the restart is not handled again"
    );

    // After a long outage the catch-up reaches back 24 hours, no more.
    let much_later = t0 + TimeDelta::days(3);
    let state = restart(&dir, 5, much_later).await;
    assert_eq!(state.since(much_later), much_later - CATCH_UP_LIMIT);
}

#[tokio::test]
async fn budget_charges_survive_a_restart_and_free_up_after_the_hour() {
    let dir = tempfile::tempdir().unwrap();
    let t0 = utc("2026-12-01T10:00:00Z");
    let store = watch_store(temp_store(&dir));
    store.record_charge(t0).await;
    store.record_charge(t0 + TimeDelta::minutes(10)).await;
    drop(store);

    let at = t0 + TimeDelta::minutes(20);
    let mut state = restart(&dir, 2, at).await;
    assert!(!state.budget.try_acquire(at), "both runs still count");

    let at = t0 + TimeDelta::minutes(61);
    let mut state = restart(&dir, 2, at).await;
    assert!(
        state.budget.try_acquire(at),
        "the first run is over an hour old"
    );
    assert!(!state.budget.try_acquire(at));
}

#[tokio::test]
async fn old_rows_are_cleaned_up_in_the_store_and_in_memory() {
    let dir = tempfile::tempdir().unwrap();
    let t0 = utc("2026-12-01T10:00:00Z");
    let raw = temp_store(&dir);
    let mut state = WatchState::<u64>::start(Some(watch_store(raw.clone())), 5, t0, true).await;
    let store = watch_store(raw.clone());
    state.after_poll(&[1], t0).await;
    store.record_seen(&[1u64], t0).await;
    store.record_charge(t0).await;
    // Cleanup runs at most once an hour: not yet.
    let t30 = t0 + TimeDelta::minutes(30);
    state.after_poll(&[2], t30).await;
    store.record_seen(&[2u64], t30).await;
    assert_eq!(state.seen.len(), 2);

    // 25 hours on, event 1 and the charge are older than any decision needs.
    let later = t0 + SEEN_RETENTION + TimeDelta::minutes(10);
    state.after_poll(&[3], later).await;
    store.record_seen(&[3u64], later).await;
    assert_eq!(state.seen.len(), 2, "event 1 forgotten in memory");
    let mut ids: Vec<String> = raw
        .seen_since("github", "owner/name", 0)
        .unwrap()
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    ids.sort();
    assert_eq!(ids, vec!["2".to_string(), "3".to_string()]);
    assert!(
        raw.charges_since("github", "owner/name", 0)
            .unwrap()
            .is_empty()
    );

    // Startup cleans up too.
    let start = later + SEEN_RETENTION + TimeDelta::minutes(1);
    let state = restart(&dir, 5, start).await;
    assert_eq!(state.seen.len(), 0);
    assert!(
        raw.seen_since("github", "owner/name", 0)
            .unwrap()
            .is_empty()
    );
}

#[cfg(feature = "discord")]
#[tokio::test]
async fn a_failing_store_does_not_stop_the_watch() {
    let dir = tempfile::tempdir().unwrap();
    let raw = temp_store(&dir);
    raw.raw_batch("DROP TABLE event_seen; DROP TABLE event_charges; DROP TABLE event_cutoffs;");
    let now = utc("2026-12-01T10:00:00Z");
    // Loading fails: start empty, from now.
    let mut state = WatchState::<u64>::start(Some(watch_store(raw)), 1, now, true).await;
    assert_eq!(state.since(now), now);
    state.after_poll(&[1], now).await;
    assert_eq!(state.seen.len(), 1, "the event is still seen in memory");

    let poster = RecordingPoster::default();
    let handler = CountingHandler {
        ran: Mutex::new(Vec::new()),
    };
    let store = state.store().cloned();
    act_on_events_at(
        vec![1u64, 3],
        &mut state.budget,
        store.as_ref(),
        &|e| e.to_string(),
        &|| now,
        1,
        &handler,
        &poster,
        &Destination::Discord(7),
        "test",
    )
    .await;
    assert_eq!(
        handler.ran.into_inner().unwrap(),
        vec![1],
        "the run still starts once"
    );
    assert_eq!(poster.posts.into_inner().unwrap().len(), 2);
}
