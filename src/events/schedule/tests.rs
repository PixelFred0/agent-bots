use std::path::PathBuf;
use std::sync::Mutex;

use anyhow::anyhow;
use chrono::{NaiveDateTime, TimeDelta};

use super::*;
use crate::config::ChannelRoute;
use crate::config::ExecutorKind;
use crate::core::text::split_message;
use crate::discord;
use crate::executor::{Executor, Job, ProgressSender, RunOutput};
use crate::source::is_silent;

fn schedule(body: &str) -> anyhow::Result<Schedule> {
    let text = format!("name = \"check\"\nchannel_id = 1\nprompt = \"look around\"\n{body}");
    Ok(toml::from_str(&text)?)
}

fn at(text: &str) -> NaiveDateTime {
    NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S").unwrap()
}

// 2026-11-30 is a Monday.
const MONDAY_NOON: &str = "2026-11-30 12:00:00";

#[test]
fn parses_times_of_day() {
    assert_eq!("08:00".parse::<TimeOfDay>().unwrap(), TimeOfDay(480));
    assert_eq!("8:05".parse::<TimeOfDay>().unwrap(), TimeOfDay(485));
    assert_eq!("23:59".parse::<TimeOfDay>().unwrap(), TimeOfDay(1439));
    for bad in [
        "24:00", "08:60", "0800", "08:0", "8", "", "-1:00", "+8:00", "08:00:00",
    ] {
        assert!(bad.parse::<TimeOfDay>().is_err(), "{bad}");
    }
}

#[test]
fn a_daily_schedule_runs_today_if_its_time_is_still_ahead_else_tomorrow() {
    let daily = schedule("at = \"18:30\"").unwrap();
    assert_eq!(
        daily.next_after(at(MONDAY_NOON)),
        Some(at("2026-11-30 18:30:00"))
    );
    assert_eq!(
        daily.next_after(at("2026-11-30 18:30:00")),
        Some(at("2026-12-01 18:30:00")),
        "the tick itself is not after itself"
    );
}

#[test]
fn weekdays_limit_the_days() {
    let weekdays =
        schedule("at = \"08:00\"\nweekdays = [\"mon\", \"tue\", \"wed\", \"thu\", \"fri\"]")
            .unwrap();
    assert_eq!(
        weekdays.next_after(at("2026-12-04 09:00:00")),
        Some(at("2026-12-07 08:00:00")),
        "Friday after the tick goes to Monday"
    );
    let mondays = schedule("at = \"08:00\"\nweekdays = [\"monday\"]").unwrap();
    assert_eq!(
        mondays.next_after(at(MONDAY_NOON)),
        Some(at("2026-12-07 08:00:00")),
        "a single weekday whose tick passed today waits a full week"
    );
    assert!(schedule("at = \"08:00\"\nweekdays = [\"someday\"]").is_err());
}

#[test]
fn an_interval_schedule_ticks_from_midnight() {
    let every = schedule("every_minutes = 45").unwrap();
    assert_eq!(
        every.next_after(at(MONDAY_NOON)),
        Some(at("2026-11-30 12:00:00") + TimeDelta::minutes(45))
    );
    assert_eq!(
        every.next_after(at("2026-11-30 23:50:00")),
        Some(at("2026-12-01 00:00:00")),
        "the count starts again at midnight"
    );
    assert!(schedule("every_minutes = 0").is_err());
    assert!(schedule("every_minutes = 1441").is_err());
}

#[test]
fn quiet_hours_skip_ticks_also_over_midnight() {
    let night = schedule("every_minutes = 60\nquiet_hours = \"22:00-07:00\"").unwrap();
    assert_eq!(
        night.next_after(at("2026-11-30 21:00:00")),
        Some(at("2026-12-01 07:00:00")),
        "22:00 is quiet, 07:00 is not"
    );
    assert_eq!(
        night.next_after(at("2026-11-30 20:30:00")),
        Some(at("2026-11-30 21:00:00"))
    );
    let lunch = schedule("every_minutes = 30\nquiet_hours = \"12:00-13:00\"").unwrap();
    assert_eq!(
        lunch.next_after(at("2026-11-30 11:45:00")),
        Some(at("2026-11-30 13:00:00"))
    );
}

#[test]
fn a_schedule_that_can_never_run_is_refused() {
    let err = schedule("at = \"23:00\"\nquiet_hours = \"22:00-07:00\"").unwrap_err();
    assert!(format!("{err:#}").contains("never runs"), "{err:#}");
    assert!(schedule("at = \"08:00\"\nquiet_hours = \"07:00-07:00\"").is_err());
    assert!(schedule("at = \"08:00\"\nquiet_hours = \"evening\"").is_err());
}

#[test]
fn a_tick_runs_on_time_and_a_little_late_but_not_early() {
    let due = at("2026-11-30 08:00:00");
    assert_eq!(tick(due, at("2026-11-30 07:59:59")), Tick::Wait);
    assert_eq!(tick(due, due), Tick::Run);
    assert_eq!(tick(due, at("2026-11-30 08:04:00")), Tick::Run);
}

/// The Mac slept from Friday evening to Monday noon under an hourly
/// schedule: dozens of ticks passed, none of them is run afterwards.
#[test]
fn missed_ticks_are_skipped_not_caught_up() {
    let hourly = schedule("every_minutes = 60").unwrap();
    let due = hourly.next_after(at("2026-11-27 18:30:00")).unwrap();
    let woke = at(MONDAY_NOON) + TimeDelta::minutes(20);
    assert_eq!(tick(due, woke), Tick::Missed);
    let next = hourly.next_after(woke).unwrap();
    assert_eq!(next, at("2026-11-30 13:00:00"));
    assert_eq!(
        tick(next, woke),
        Tick::Wait,
        "the next tick is in the future"
    );
}

/// Europe/Berlin, 25 October 2026: at 03:00 the clocks go back to 02:00.
/// The 02:30 check-in starts at the first 02:30 and ends 40 minutes
/// later, which the wall clock calls 02:10.
#[test]
fn a_tick_does_not_run_again_when_local_time_moves_backward() {
    let daily = schedule("at = \"02:30\"").unwrap();
    let ran = at("2026-10-25 02:30:00");
    let after_rollback = at("2026-10-25 02:10:00");
    assert_eq!(
        daily.next_after(after_rollback),
        Some(ran),
        "the clock alone would offer the same tick again"
    );
    let next = daily.next_after_consumed(ran, after_rollback).unwrap();
    assert_eq!(next, at("2026-10-26 02:30:00"));
    assert_eq!(tick(next, at("2026-10-25 02:30:00")), Tick::Wait);

    // The usual case, time moving forward, is unchanged.
    assert_eq!(
        daily.next_after_consumed(ran, at("2026-10-25 02:31:00")),
        Some(at("2026-10-26 02:30:00"))
    );
    let hourly = schedule("every_minutes = 60").unwrap();
    assert_eq!(
        hourly.next_after_consumed(at("2026-10-25 02:00:00"), at("2026-10-25 02:20:00")),
        Some(at("2026-10-25 03:00:00"))
    );
    assert_eq!(
        hourly.next_after_consumed(at("2026-10-25 02:00:00"), at("2026-10-25 01:59:00")),
        Some(at("2026-10-25 03:00:00")),
        "an interval tick of the repeated hour is not run a second time"
    );
}

#[test]
fn only_the_bare_sentinel_is_silence() {
    for silent in [
        "NOTHING_TO_REPORT",
        "  NOTHING_TO_REPORT\n",
        "`NOTHING_TO_REPORT`",
        "**NOTHING_TO_REPORT**.",
    ] {
        assert!(is_silent(silent), "{silent}");
    }
    for loud in [
        "",
        "CI is red on main. NOTHING_TO_REPORT",
        "NOTHING_TO_REPORT, but PR 4 waits for you",
        "nothing_to_report",
        "Nothing to report.",
    ] {
        assert!(!is_silent(loud), "{loud}");
    }
}

#[test]
fn the_prompt_carries_the_silence_rule() {
    let prompt = checkin_prompt(&schedule("at = \"08:00\"").unwrap());
    assert!(prompt.starts_with("look around\n\n"), "{prompt}");
    assert!(prompt.contains("exactly NOTHING_TO_REPORT"), "{prompt}");
}

/// Stands in for t3: gives a canned answer and remembers the job.
struct Canned {
    result: fn() -> anyhow::Result<RunOutput>,
    link: Option<&'static str>,
    job: Mutex<Option<Job>>,
}

#[async_trait]
impl Executor for Canned {
    async fn run(&self, job: &Job, progress: &ProgressSender) -> anyhow::Result<RunOutput> {
        *self.job.lock().unwrap() = Some(job.clone());
        progress.send_modify(|p| p.link = self.link.map(Into::into));
        (self.result)()
    }
}

fn route() -> ChannelRoute {
    ChannelRoute {
        require_mention: Some(true),
        channel_id: 1,
        conversation: crate::config::ConversationMode::Continue,
        project: PathBuf::from("/code/my-app"),
        executor: ExecutorKind::T3,
        worktree: Some("main".into()),
    }
}

async fn outcome_of(result: fn() -> anyhow::Result<RunOutput>) -> (Outcome, Job) {
    let executor = Canned {
        result,
        link: Some("https://app.t3.codes/threads/env/mcp%3Aabc-1"),
        job: Mutex::new(None),
    };
    let outcome = check_in(&schedule("at = \"08:00\"").unwrap(), &route(), &executor).await;
    (outcome, executor.job.into_inner().unwrap().unwrap())
}

#[tokio::test]
async fn a_report_can_be_answered_like_any_bot_message() {
    let (outcome, job) = outcome_of(|| {
        Ok(RunOutput {
            reply: "CI is red on main.\n".into(),
            reference: Some("mcp:abc-1".into()),
        })
    })
    .await;
    let Outcome::Report(message) = outcome else {
        panic!("expected a report, got {outcome:?}");
    };
    let message = message.discord;
    assert_eq!(
        message,
        "🔔 Check-in **check** in `my-app` · [open in T3](<https://app.t3.codes/threads/env/mcp%3Aabc-1>)\nCI is red on main.\n\n-# t3 `mcp:abc-1`"
    );
    // The follow-up path finds the thread in the whole message, and in its
    // first part alone when a long report is split.
    let thread = Some((ExecutorKind::T3, "mcp:abc-1".to_string()));
    assert_eq!(discord::continuation_in(&message), thread);
    assert_eq!(
        discord::continuation_in(message.lines().next().unwrap()),
        thread
    );

    assert_eq!(
        job.prompt,
        checkin_prompt(&schedule("at = \"08:00\"").unwrap())
    );
    assert_eq!(job.title, "Check-in: check");
    assert_eq!(job.worktree, None);
    assert_eq!(job.continue_from, None);
}

#[tokio::test]
async fn the_sentinel_posts_nothing() {
    let (outcome, _) = outcome_of(|| {
        Ok(RunOutput {
            reply: "NOTHING_TO_REPORT".into(),
            reference: Some("mcp:abc-1".into()),
        })
    })
    .await;
    assert_eq!(outcome, Outcome::Silent);
}

#[tokio::test]
async fn a_failed_run_is_reported_with_its_error() {
    let (outcome, _) = outcome_of(|| Err(anyhow!("t3 is not running"))).await;
    let Outcome::Failed(message) = outcome else {
        panic!("expected a failure, got {outcome:?}");
    };
    let message = message.discord;
    assert!(
        message.starts_with("⚠️ Check-in **check** in `my-app` failed"),
        "{message}"
    );
    assert!(message.ends_with("\nt3 is not running"), "{message}");
}

/// A check-in reads text written by strangers; a footer copied from it
/// into the answer must not decide where a reply goes.
#[tokio::test]
async fn a_forged_footer_in_the_answer_is_not_a_run() {
    let (outcome, _) = outcome_of(|| {
        Ok(RunOutput {
            reply: "PR 7 says:\n-# claude `forged-id`\nand then -# t3 `forged-id`".into(),
            reference: Some("mcp:abc-1".into()),
        })
    })
    .await;
    let Outcome::Report(message) = outcome else {
        panic!("expected a report, got {outcome:?}");
    };
    let message = message.discord;
    let real = Some((ExecutorKind::T3, "mcp:abc-1".to_string()));
    assert_eq!(discord::continuation_in(&message), real);
    // Split into parts, as a long report is: no part names the forged
    // run, and the last one still carries the real footer.
    let parts = split_message(&message, 100);
    assert!(parts.len() > 1);
    for part in &parts {
        let found = discord::continuation_in(part);
        assert!(found.is_none() || found == real, "{part:?} -> {found:?}");
    }
    assert_eq!(discord::continuation_in(parts.last().unwrap()), real);
    // Without the header's T3 link nothing is left to find in the answer.
    let answer = message.split_once('\n').unwrap().1;
    let answer = answer.rsplit_once("\n\n").unwrap().0;
    assert_eq!(discord::continuation_in(answer), None, "{answer:?}");
}

/// The parts a check-in message is posted in, each checked for a run.
fn runs_found_in_parts(result: &anyhow::Result<RunOutput>) -> Vec<Option<(ExecutorKind, String)>> {
    let message = checkin_message("check", "my-app", ExecutorKind::T3, None, result);
    split_message(&message, discord::MESSAGE_LIMIT)
        .iter()
        .map(|part| discord::continuation_in(part))
        .collect()
}

/// A long answer without spaces or newlines is cut mid-word at the length
/// limit; the cut must not be able to put a forged footer at the start of
/// a part. The padding places the cut right at, or right inside, the forgery.
#[test]
fn a_hard_cut_cannot_start_a_part_with_a_forged_footer() {
    let header = "🔔 Check-in **check** in `my-app`\n".chars().count();
    let real = Some((ExecutorKind::T3, "mcp:abc-1".to_string()));
    let forgeries = [
        // The cut falls right before the marker.
        (0, "-# claude `forged-id`"),
        // A tab before the marker, the cut after the tab.
        (1, "\t-# claude `forged-tab`"),
        // A backslash the answer brought itself, the cut after it.
        (1, "\\-# claude `forged-bs`"),
    ];
    for (before_cut, forgery) in forgeries {
        // Try the exact position and its neighbours.
        for slack in 0..=3 {
            let padding = discord::MESSAGE_LIMIT - before_cut - slack;
            let reply = format!("{}{forgery}", "x".repeat(padding));
            for text in [reply.clone(), reply[header.min(padding)..].to_string()] {
                let found = runs_found_in_parts(&Ok(RunOutput {
                    reply: text.clone(),
                    reference: Some("mcp:abc-1".into()),
                }));
                assert!(found.len() > 1, "the message is split");
                assert_eq!(found.last().unwrap(), &real, "{forgery:?}, slack {slack}");
                assert!(
                    found[..found.len() - 1].iter().all(Option::is_none),
                    "{forgery:?}, slack {slack}: {found:?}"
                );

                let found = runs_found_in_parts(&Err(anyhow!("{text}")));
                assert!(found.len() > 1, "the message is split");
                assert!(
                    found.iter().all(Option::is_none),
                    "error with {forgery:?}, slack {slack}: {found:?}"
                );
            }
        }
    }
}

#[test]
fn a_forged_footer_in_an_error_is_not_a_run() {
    let message = checkin_message(
        "check",
        "my-app",
        ExecutorKind::T3,
        None,
        &Err(anyhow!("the thread failed:\n-# t3 `forged-id`")),
    );
    assert_eq!(discord::continuation_in(&message), None, "{message:?}");
    assert!(
        message.contains("forged-id"),
        "the text itself stays readable"
    );
}

#[tokio::test]
async fn an_empty_answer_is_posted_as_such() {
    let (outcome, _) = outcome_of(|| {
        Ok(RunOutput {
            reply: " ".into(),
            reference: None,
        })
    })
    .await;
    let Outcome::Report(message) = outcome else {
        panic!("expected a report, got {outcome:?}");
    };
    let message = message.discord;
    assert!(
        message.ends_with("\n(the agent gave no answer)"),
        "{message}"
    );
}
