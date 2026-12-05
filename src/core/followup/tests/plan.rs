use super::*;

#[test]
fn quiet_hours_over_midnight_defer_and_lateness_counts_from_their_end() {
    let quiet: Option<QuietHours> = Some("22:00-07:00".parse().unwrap());
    let due = ts(at(5, 23, 0));
    let clock = utc_clock();
    assert_eq!(timing(due, ts(at(5, 22, 59)), quiet, &clock), Timing::Wait);
    assert_eq!(timing(due, ts(at(5, 23, 30)), quiet, &clock), Timing::Wait);
    assert_eq!(timing(due, ts(at(6, 3, 0)), quiet, &clock), Timing::Wait);
    assert_eq!(timing(due, ts(at(6, 7, 0)), quiet, &clock), Timing::Due);
    assert_eq!(timing(due, ts(at(6, 7, 0)), None, &clock), Timing::Due);
    // Due before the window, found inside it: waits for the end.
    assert_eq!(
        timing(ts(at(5, 21, 0)), ts(at(5, 22, 30)), quiet, &clock),
        Timing::Wait
    );
    assert_eq!(
        timing(ts(at(5, 21, 0)), ts(at(5, 21, 30)), quiet, &clock),
        Timing::Due
    );
    // Due in the morning part of the window.
    assert_eq!(
        timing(ts(at(6, 6, 0)), ts(at(6, 6, 30)), quiet, &clock),
        Timing::Wait
    );
    assert_eq!(
        timing(ts(at(6, 6, 0)), ts(at(6, 7, 1)), quiet, &clock),
        Timing::Due
    );
    // Lateness counts from the end of the quiet period, not the due time.
    assert_eq!(timing(due, ts(at(7, 6, 59)), None, &clock), Timing::Overdue);
    assert_eq!(timing(due, ts(at(7, 7, 0)), quiet, &clock), Timing::Due);
    assert_eq!(timing(due, ts(at(7, 7, 1)), quiet, &clock), Timing::Overdue);
}

#[test]
fn overdue_follow_ups_are_dropped_and_less_overdue_ones_run_once() {
    let config = enabled();
    let route = config.discord.channels[0].clone();
    let due = T0;
    let fire = plan(
        &config,
        &row(due),
        Some(&route),
        0,
        due + 23 * H,
        &utc_clock(),
    );
    assert!(matches!(fire, Action::Fire(_)));
    let dropped = plan(
        &config,
        &row(due),
        Some(&route),
        0,
        due + 25 * H,
        &utc_clock(),
    );
    assert!(matches!(dropped, Action::Drop(why) if why.contains("overdue")));
}

#[test]
fn stored_values_must_still_match_the_channel_route() {
    let config = enabled();
    let route = config.discord.channels[0].clone();
    let clock = utc_clock();
    let drop_reason = |row: &FollowUp, route: Option<&ChannelRoute>| match plan(
        &config, row, route, 0, T0, &clock,
    ) {
        Action::Drop(why) => why,
        other => panic!("{other:?}"),
    };
    assert!(drop_reason(&row(T0), None).contains("no longer has a route"));
    let other_project = ChannelRoute {
        project: "/other".into(),
        ..route.clone()
    };
    assert!(drop_reason(&row(T0), Some(&other_project)).contains("another project"));
    let other_executor = ChannelRoute {
        executor: ExecutorKind::Claude,
        ..route.clone()
    };
    assert!(drop_reason(&row(T0), Some(&other_executor)).contains("executor"));
    let mut forged = row(T0);
    forged.run.reference = "--flag".into();
    assert!(drop_reason(&forged, Some(&route)).contains("reference"));
    // The store refuses such rows outright, on write and on read.
    let store = Store::open_in_memory().unwrap();
    assert!(store.set_follow_up(PLATFORM, &forged).is_err());
    for (column, value) in [
        ("reference", "--flag"),
        ("executor", "bash"),
        ("project", "relative/path"),
        ("project", "/example/../etc"),
        ("note", "two\nlines"),
        ("channel_id", "not-a-number"),
    ] {
        store.set_follow_up(PLATFORM, &row(T0)).unwrap();
        store.raw_execute(&format!("UPDATE follow_ups SET {column} = ?1"), value);
        assert!(store.follow_up(PLATFORM, "11").is_err(), "{column}");
        let clock = Clock {
            now: Arc::new(|| T0),
            local: utc,
            from_local: utc_instant,
        };
        // The source drops it with a log line.
        assert!(
            candidates(&store, &config.follow_ups, &clock, &HashSet::new())
                .unwrap()
                .is_empty()
        );
        assert!(store.follow_ups(PLATFORM).unwrap().is_empty(), "{column}");
    }
}

#[test]
fn the_autumn_clock_change_does_not_fire_early() {
    let clock = berlin();
    // Reviewer's case: now 02:30+02:00 (00:30 UTC), due 02:15+01:00
    // (01:15 UTC): 45 minutes ahead, although the wall clock reads later.
    let now = utc_at(10, 25, 0, 30);
    let due = utc_at(10, 25, 1, 15);
    assert_eq!((clock.local)(now).to_string(), "2026-10-25 02:30:00");
    assert_eq!((clock.local)(due).to_string(), "2026-10-25 02:15:00");
    assert_eq!(timing(due, now, None, &clock), Timing::Wait);
    assert_eq!(timing(due, due - 1, None, &clock), Timing::Wait);
    assert_eq!(timing(due, due, None, &clock), Timing::Due);
    // Lateness is real time: 24 hours after, not 25 by the wall clock.
    assert_eq!(timing(due, due + 24 * H, None, &clock), Timing::Due);
    assert_eq!(timing(due, due + 24 * H + 1, None, &clock), Timing::Overdue);
}

#[test]
fn the_spring_clock_change_with_quiet_hours() {
    let clock = berlin();
    // 29 March: 02:00 local does not exist (01:00 UTC jumps to 03:00).
    let quiet: Option<QuietHours> = Some("01:00-02:30".parse().unwrap());
    let due = utc_at(3, 29, 0, 30); // 01:30+01:00, inside quiet hours
    assert_eq!(
        timing(due, utc_at(3, 29, 0, 59), quiet, &clock),
        Timing::Wait
    );
    // 01:00 UTC is 03:00+02:00: quiet hours are over.
    assert_eq!(timing(due, utc_at(3, 29, 1, 0), quiet, &clock), Timing::Due);
    // The skipped 02:30 ends the period at the instant shown as 03:30,
    // 01:30 UTC; lateness counts from there.
    let end = utc_at(3, 29, 1, 30);
    assert_eq!(timing(due, end + 24 * H, quiet, &clock), Timing::Due);
    assert_eq!(
        timing(due, end + 24 * H + 1, quiet, &clock),
        Timing::Overdue
    );
    // Without quiet hours it counts from the due time.
    assert_eq!(timing(due, due + 24 * H + 1, None, &clock), Timing::Overdue);
}
