//! Slack's answer flow end to end through the fake Web API: the status
//! message and its edits, the early save of the run reference, deleting the
//! status, the follow-up paragraph and directive, the footer, splitting,
//! failure texts and the log line for a lost part. Every text is compared
//! byte for byte, so a missing escape shows.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};

use super::tests::*;
use super::*;
use crate::core::config::ConversationMode;
use crate::core::followup;
use crate::core::store::Store;
use crate::executors::{Executor, Job, Progress, ProgressSender, RunOutput};
use crate::platforms::slack::api::tests::*;
use crate::platforms::slack::render::tests::*;

/// The ts the fake Web API gives the first post: the status message.
const STATUS_TS: &str = "1700000000.000001";

/// One scripted run per call: it may report progress (with its reference)
/// at once and each of `reports` at its time from the start, then ends
/// `takes` (tokio time) after the start, notes what the store holds for
/// the channel at that moment, and ends with the next outcome.
#[derive(Default)]
struct Script {
    progress: Option<Progress>,
    /// Later progress, by time from the start, in order.
    reports: Vec<(Duration, Progress)>,
    takes: Duration,
    /// Per run, in order: the reply, or the error the run fails with.
    outcomes: Mutex<Vec<Result<String, String>>>,
    jobs: Mutex<Vec<Job>>,
    /// Read at the end of each run, while it is still going.
    store: Option<Arc<Store>>,
    stored_before_the_end: Mutex<Vec<Option<String>>>,
}

impl Script {
    fn answering(outcomes: &[Result<&str, &str>]) -> Self {
        Self {
            outcomes: Mutex::new(
                outcomes
                    .iter()
                    .map(|o| o.map(str::to_string).map_err(str::to_string))
                    .collect(),
            ),
            ..Self::default()
        }
    }
}

#[async_trait]
impl Executor for Script {
    async fn run(&self, job: &Job, progress: &ProgressSender) -> anyhow::Result<RunOutput> {
        let n = {
            let mut jobs = self.jobs.lock().unwrap();
            jobs.push(job.clone());
            jobs.len()
        };
        let reference = job.continue_from.clone().unwrap_or(format!("ref-{n}"));
        if let Some(reported) = &self.progress {
            progress.send_replace(Progress {
                reference: Some(reference.clone()),
                ..reported.clone()
            });
        }
        let started = tokio::time::Instant::now();
        for (at, reported) in &self.reports {
            tokio::time::sleep_until(started + *at).await;
            progress.send_replace(Progress {
                reference: Some(reference.clone()),
                ..reported.clone()
            });
        }
        tokio::time::sleep_until(started + self.takes).await;
        if let Some(store) = &self.store {
            let stored = store
                .conversation("slack", CHANNEL, std::path::Path::new("/example"))
                .unwrap()
                .map(|c| c.reference);
            self.stored_before_the_end.lock().unwrap().push(stored);
        }
        let outcome = self.outcomes.lock().unwrap().remove(0);
        match outcome {
            Ok(reply) => Ok(RunOutput {
                reply,
                reference: Some(reference),
            }),
            Err(err) => Err(anyhow::anyhow!(err)),
        }
    }
}

/// What a post or an edit sends: names are not linked, nothing parsed or
/// unfurled.
fn body(text: &str, ts: Option<&str>) -> Value {
    let mut body = json!({
        "channel": CHANNEL,
        "text": text,
        "link_names": false,
        "parse": "none",
        "unfurl_links": false,
        "unfurl_media": false,
    });
    if let Some(ts) = ts {
        body["ts"] = json!(ts);
    }
    body
}

/// A mention of the bot in the test channel.
fn mention(text: &str, ts: &str) -> Mention {
    let config = slack_config(Some(TEAM), ConversationMode::Continue);
    filter(
        &envelope("e", &format!("Ev{ts}"), mention_event(text, ts)),
        &config,
    )
    .unwrap()
}

fn bot_on(api: Arc<FakeApi>, executor: Arc<Script>, store: Arc<Store>) -> SlackBot {
    let mut bot = bot_with(api, executor);
    bot.store = store;
    bot
}

/// The status is posted when the run starts, edited (no more often than
/// every six seconds, and only when its text changes) to show the T3 link
/// and the agent's latest words, escaped, and deleted when the run ends,
/// before the answer is posted. The reference the executor reports is saved
/// while the run is still going.
#[tokio::test(start_paused = true)]
async fn the_status_is_posted_edited_and_deleted_and_the_reference_saved_during_the_run() {
    let api = FakeApi::new(SOCKET_URL);
    let store = Arc::new(Store::open_in_memory().unwrap());
    let executor = Arc::new(Script {
        progress: Some(Progress {
            link: Some(OUR_LINK.into()),
            latest: Some("reading <src> & the tests".into()),
            waiting_for_input: false,
            reference: None,
        }),
        takes: Duration::from_secs(13),
        store: Some(store.clone()),
        ..Script::answering(&[Ok("done")])
    });
    let bot = bot_on(api.clone(), executor.clone(), store.clone());
    let start = tokio::time::Instant::now();
    bot.handle(admitted(mention("task", "1.1"))).await;

    // In order: the status, its edit, its deletion when the run ends, and
    // only then the answer.
    let log: Vec<(Duration, Call)> = api
        .log
        .lock()
        .unwrap()
        .iter()
        .map(|(at, call)| (*at - start, call.clone()))
        .collect();
    let calls: Vec<&Call> = log.iter().map(|(_, call)| call).collect();
    assert!(
        matches!(
            calls[..],
            [
                Call::Post(_),
                Call::Update(_),
                Call::Delete(_),
                Call::Post(_)
            ]
        ),
        "{log:?}"
    );
    assert_eq!(log[0].0, Duration::ZERO, "{log:?}");
    assert_eq!(log[2].0, Duration::from_secs(13), "{log:?}");
    assert_eq!(log[3].0, Duration::from_secs(13), "{log:?}");

    let posts = api.posts.lock().unwrap().clone();
    assert_eq!(
        posts,
        [
            body(
                ":hourglass_flowing_sand: `t3` is working in `example` · 0:00",
                None
            ),
            body(
                &format!("done\n\n`t3` · 0:00 · <{OUR_LINK}|open in T3>"),
                None
            ),
        ]
    );
    // Edited once: later ticks show the same text and are skipped.
    assert_eq!(
        *api.updates.lock().unwrap(),
        [body(
            &format!(
                ":hourglass_flowing_sand: `t3` is working in `example` · 0:00 · <{OUR_LINK}|open in T3>\n> reading &lt;src&gt; &amp; the tests"
            ),
            Some(STATUS_TS)
        )]
    );
    assert_eq!(*api.deletes.lock().unwrap(), [STATUS_TS]);
    assert_eq!(
        *executor.stored_before_the_end.lock().unwrap(),
        [Some("ref-1".to_string())],
        "saved while the run was still going"
    );
}

/// A run that reports every second has its status edited every six
/// seconds, with the latest report each time, never sooner.
#[tokio::test(start_paused = true)]
async fn status_edits_are_six_seconds_apart_however_often_the_run_reports() {
    let api = FakeApi::new(SOCKET_URL);
    // Reports at 0.5s, 1.5s, ... 12.5s, so no report ties with an edit.
    let reports = (0..13)
        .map(|n| {
            let latest = format!("step {n}");
            let at = Duration::from_millis(500 + 1000 * n);
            (
                at,
                Progress {
                    latest: Some(latest),
                    ..Progress::default()
                },
            )
        })
        .collect();
    let executor = Arc::new(Script {
        reports,
        takes: Duration::from_secs(14),
        ..Script::answering(&[Ok("done")])
    });
    let bot = bot_on(
        api.clone(),
        executor,
        Arc::new(Store::open_in_memory().unwrap()),
    );
    let start = tokio::time::Instant::now();
    bot.handle(admitted(mention("task", "1.1"))).await;

    let log: Vec<(Duration, Call)> = api
        .log
        .lock()
        .unwrap()
        .iter()
        .map(|(at, call)| (*at - start, call.clone()))
        .collect();
    let status = |latest: &str| {
        Call::Update(format!(
            ":hourglass_flowing_sand: `t3` is working in `example` · 0:00\n> {latest}"
        ))
    };
    assert_eq!(
        log,
        [
            (
                Duration::ZERO,
                Call::Post(":hourglass_flowing_sand: `t3` is working in `example` · 0:00".into())
            ),
            (Duration::from_secs(6), status("step 5")),
            (Duration::from_secs(12), status("step 11")),
            (Duration::from_secs(14), Call::Delete(STATUS_TS.into())),
            (
                Duration::from_secs(14),
                Call::Post("done\n\n`t3` · 0:00".into())
            ),
        ]
    );
}

/// A run that reports nothing leaves its status as posted until it is
/// deleted; the answer's footer then has no link.
#[tokio::test(start_paused = true)]
async fn a_status_without_progress_is_not_edited() {
    let api = FakeApi::new(SOCKET_URL);
    let executor = Arc::new(Script {
        takes: Duration::from_secs(20),
        ..Script::answering(&[Ok("done")])
    });
    let bot = bot_on(
        api.clone(),
        executor,
        Arc::new(Store::open_in_memory().unwrap()),
    );
    bot.handle(admitted(mention("task", "1.1"))).await;
    assert!(api.updates.lock().unwrap().is_empty());
    assert_eq!(*api.deletes.lock().unwrap(), [STATUS_TS]);
    assert_eq!(texts(&api)[1], "done\n\n`t3` · 0:00");
}

/// A new run learns the follow-up directive (the prompt ends with the
/// paragraph), a continued one gets the bare task. A directive on the
/// answer's last line is stripped, stored, and named in the footer,
/// escaped.
#[tokio::test]
async fn follow_ups_add_the_paragraph_and_turn_the_directive_into_a_footer_part() {
    let api = FakeApi::new(SOCKET_URL);
    let store = Arc::new(Store::open_in_memory().unwrap());
    let executor = Arc::new(Script::answering(&[
        Ok("Looking.\nFOLLOW_UP_IN: 2h | check <CI> & deploy"),
        Ok("again"),
    ]));
    let bot = bot_on(api.clone(), executor.clone(), store.clone());
    bot.handle(admitted(mention("first <task>", "1.1"))).await;
    bot.handle(admitted(mention("second", "1.2"))).await;

    let jobs = executor.jobs.lock().unwrap().clone();
    assert_eq!(
        jobs[0].prompt,
        format!(
            "Template: first <task>\n\n{}",
            followup::prompt_paragraph(&bot.config.follow_ups)
        )
    );
    assert_eq!(jobs[1].prompt, "second");
    let texts = texts(&api);
    assert_eq!(
        texts[1],
        "Looking.\n\n`t3` · 0:00 · ⏰ follow-up in 2h: check &lt;CI&gt; &amp; deploy"
    );
    let stored = store.follow_up("slack", CHANNEL).unwrap().unwrap();
    assert_eq!(stored.note, "check <CI> & deploy");
    assert_eq!(stored.run.reference, "ref-1");
    assert_eq!(texts[3], "again\n\n`t3` · 0:00");
}

/// When handling a follow-up directive fails (here it panics: the delay
/// bounds contradict each other, which config loading refuses), the
/// agent's answer is still posted, as it wrote it (escaped), and nothing is
/// stored (#80).
#[tokio::test]
async fn the_answer_is_posted_when_follow_up_handling_fails() {
    let api = FakeApi::new(SOCKET_URL);
    let store = Arc::new(Store::open_in_memory().unwrap());
    let executor = Arc::new(Script::answering(&[Ok(
        "Looking.\nFOLLOW_UP_IN: 2h | check <CI>",
    )]));
    let mut bot = bot_on(api.clone(), executor.clone(), store.clone());
    let mut config = bot_config(ConversationMode::Continue);
    config.follow_ups.min_delay_minutes = 600;
    config.follow_ups.max_delay_hours = 1;
    bot.config = Arc::new(config);
    bot.handle(admitted(mention("task", "1.1"))).await;
    assert_eq!(
        texts(&api)[1],
        "Looking.\nFOLLOW_UP_IN: 2h | check &lt;CI&gt;\n\n`t3` · 0:00"
    );
    assert!(store.follow_up("slack", CHANNEL).unwrap().is_none());
}

/// With follow-ups off, a new run gets no paragraph and a directive stays
/// in the answer as the agent wrote it (escaped).
#[tokio::test]
async fn with_follow_ups_off_the_prompt_has_no_paragraph_and_the_directive_stays() {
    let api = FakeApi::new(SOCKET_URL);
    let store = Arc::new(Store::open_in_memory().unwrap());
    let executor = Arc::new(Script::answering(&[Ok(
        "Looking.\nFOLLOW_UP_IN: 2h | check <CI>",
    )]));
    let mut bot = bot_on(api.clone(), executor.clone(), store.clone());
    let mut config = bot_config(ConversationMode::Continue);
    config.follow_ups.enabled = false;
    bot.config = Arc::new(config);
    bot.handle(admitted(mention("task", "1.1"))).await;
    assert_eq!(executor.jobs.lock().unwrap()[0].prompt, "Template: task");
    assert_eq!(
        texts(&api)[1],
        "Looking.\nFOLLOW_UP_IN: 2h | check &lt;CI&gt;\n\n`t3` · 0:00"
    );
    assert!(store.follow_up("slack", CHANNEL).unwrap().is_none());
}

/// A long answer is escaped first, then split at spaces into messages of
/// at most [`MESSAGE_LIMIT`] characters; only the last carries the footer.
#[tokio::test]
async fn a_long_answer_is_escaped_then_split_with_the_footer_on_the_last_part() {
    let api = FakeApi::new(SOCKET_URL);
    let answer = "a<b ".repeat(1000);
    let executor = Arc::new(Script::answering(&[Ok(answer.as_str())]));
    let bot = bot_on(
        api.clone(),
        executor,
        Arc::new(Store::open_in_memory().unwrap()),
    );
    bot.handle(admitted(mention("task", "1.1"))).await;
    let texts = texts(&api);
    let parts = &texts[1..];
    assert_eq!(parts.len(), 3, "{parts:?}");
    for part in parts {
        assert!(part.chars().count() <= MESSAGE_LIMIT, "{part}");
        assert!(!part.contains('<'), "{part}");
    }
    let footer = "\n\n`t3` · 0:00";
    assert!(!parts[0].contains(footer) && !parts[1].contains(footer));
    let last = parts[2].strip_suffix(footer).expect("the footer is last");
    // Cut at spaces, which the split drops.
    assert!(
        [parts[0].as_str(), parts[1].as_str(), last].join(" ") == "a&lt;b ".repeat(1000),
        "the parts are the escaped answer, in order"
    );
    assert_eq!(parts[0].chars().count(), 3499);
}

/// What the user is told when a run fails, gives no answer, or cannot
/// start, and when `new` alone forgets the conversation.
#[tokio::test]
async fn failure_texts_name_the_error_escaped_and_how_to_start_fresh() {
    let api = FakeApi::new(SOCKET_URL);
    let store = Arc::new(Store::open_in_memory().unwrap());
    let executor = Arc::new(Script::answering(&[
        Err("boom <x> & y"),
        Ok("first"),
        Err("lost it"),
        Ok("  \n"),
    ]));
    let bot = bot_on(api.clone(), executor.clone(), store.clone());
    // A new run fails: nothing to start fresh from.
    bot.handle(admitted(mention("task", "1.1"))).await;
    assert_eq!(
        texts(&api).last().unwrap(),
        "The run failed: boom &lt;x&gt; &amp; y\n\n`t3` · 0:00"
    );
    // A continued run fails: the hint says how to start fresh.
    bot.handle(admitted(mention("task", "1.2"))).await;
    bot.handle(admitted(mention("more", "1.3"))).await;
    assert_eq!(
        executor.jobs.lock().unwrap()[2].continue_from.as_deref(),
        Some("ref-2")
    );
    assert_eq!(
        texts(&api).last().unwrap(),
        "The run failed: lost it. Send @bot new &lt;task&gt; to start a fresh run.\n\n`t3` · 0:00"
    );
    // An empty answer.
    bot.handle(admitted(mention("again", "1.4"))).await;
    assert_eq!(
        texts(&api).last().unwrap(),
        "(the agent gave no answer)\n\n`t3` · 0:00"
    );
    // Every run's status was deleted.
    assert_eq!(api.deletes.lock().unwrap().len(), 4);

    // `new` alone forgets the stored run.
    bot.handle(admitted(mention("new", "1.5"))).await;
    assert_eq!(
        texts(&api).last().unwrap(),
        "Conversation forgotten. Mention me with a task to start a new run."
    );
    assert!(
        store
            .conversation("slack", CHANNEL, std::path::Path::new("/example"))
            .unwrap()
            .is_none()
    );

    // No executor for the channel: said, and nothing else posted.
    let before = texts(&api).len();
    let mut no_t3 = bot_with(api.clone(), executor.clone());
    no_t3.executors = Arc::new(HashMap::new());
    no_t3.handle(admitted(mention("task", "1.6"))).await;
    assert_eq!(texts(&api)[before..], ["No `t3` executor is available."]);

    // The store cannot be read.
    let broken = Arc::new(Store::open_in_memory().unwrap());
    broken.raw_batch("DROP TABLE conversations;");
    let before = texts(&api).len();
    bot_on(api.clone(), executor.clone(), broken)
        .handle(admitted(mention("task", "1.7")))
        .await;
    let told = &texts(&api)[before..];
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(
        told[0].starts_with("Cannot read conversation: "),
        "{told:?}"
    );
    assert!(
        told[0].ends_with(". Send @bot new &lt;task&gt;."),
        "{told:?}"
    );
    assert_eq!(executor.jobs.lock().unwrap().len(), 4);
}

/// The answer in three parts, the second of which Slack refuses: the
/// third is still posted, and the log names the lost part. Run on its own
/// by [`a_lost_part_of_the_answer_is_logged_and_the_rest_still_posted`],
/// which reads its log.
#[tokio::test]
#[ignore = "run by a_lost_part_of_the_answer_is_logged_and_the_rest_still_posted"]
async fn probe_lost_part() {
    let api = FakeApi::new(SOCKET_URL);
    // Attempt 0 is the status, 1-3 the answer's parts.
    *api.limit_attempt.lock().unwrap() = Some((2, Duration::from_secs(1)));
    let executor = Arc::new(Script::answering(&[Ok("word ".repeat(1500).as_str())]));
    let bot = bot_on(
        api.clone(),
        executor,
        Arc::new(Store::open_in_memory().unwrap()),
    );
    bot.handle(admitted(mention("task", "1.1"))).await;
    let texts = texts(&api);
    assert_eq!(texts.len(), 3, "the status and two of three parts");
    assert!(texts[2].ends_with("\n\n`t3` · 0:00"));
}

#[test]
fn a_lost_part_of_the_answer_is_logged_and_the_rest_still_posted() {
    let probe = crate::test_support::probe::run(
        "platforms::slack::handler::answer_tests::probe_lost_part",
        &[],
    );
    let (stdout, stderr) = (&probe.stdout, &probe.stderr);
    assert!(probe.passed, "{stdout}\n{stderr}");
    assert!(
        stderr.contains(&format!(
            "slack: part 2 of 3 of the answer in {CHANNEL} was lost"
        )),
        "{stderr}"
    );
}
