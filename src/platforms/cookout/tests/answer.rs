//! cookout's answer flow end to end through the fake board: the reply and
//! its footer, splitting, the failure texts, the acknowledge after the
//! answer, strangers refused, and what cookout does not have (a status
//! message, follow-ups). Every text is compared byte for byte.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;

use super::tests::*;
use crate::core::config::ExecutorKind;
use crate::core::store::{Conversation, Store};
use crate::executors::{Executor, Executors, Job, Progress, ProgressSender, RunOutput};
use crate::platforms::cookout::api::MAX_TEXT_CHARS;

/// The footer of every answer here: the executor, the project's folder
/// name and the time.
const FOOTER: &str = "`t3` · example · 0:00";

/// The T3 link a run reports, shown in the footer.
const LINK: &str = "https://t3.example/thread/1";

/// One scripted run per call: it may report progress (with its reference)
/// at once, then waits until the store holds that reference (or a second
/// passes), notes what the store holds for the thread, and ends with the
/// next outcome.
#[derive(Default)]
struct Script {
    progress: Option<Progress>,
    /// Per run, in order: the reply, or the error the run fails with.
    outcomes: Mutex<Vec<Result<String, String>>>,
    jobs: Mutex<Vec<Job>>,
    /// Read at the end of each run, while it is still going: the store and
    /// the conversation's key.
    store: Option<(Arc<Store>, String)>,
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

    fn jobs(&self) -> Vec<Job> {
        self.jobs.lock().unwrap().clone()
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
        if let Some((store, key)) = &self.store {
            let read = || {
                store
                    .conversation("cookout", key, Path::new("/example"))
                    .unwrap()
                    .map(|c| c.reference)
            };
            let deadline = Instant::now() + Duration::from_secs(1);
            while read().as_deref() != Some(reference.as_str()) && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            self.stored_before_the_end.lock().unwrap().push(read());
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

/// A fixture whose bot runs `script` on `store`.
async fn scripted(state: State, script: &Arc<Script>, store: Arc<Store>) -> Fixture {
    let mut f = fixture(state, FakeExecutor::default()).await;
    let executors: Executors =
        HashMap::from([(ExecutorKind::T3, script.clone() as Arc<dyn Executor>)]);
    f.bot = bot_on(f.board.client(), executors, store.clone());
    f.store = store;
    f
}

/// The texts posted, in order.
fn texts(f: &Fixture) -> Vec<String> {
    f.posts()
        .iter()
        .map(|post| post["text"].as_str().unwrap().to_string())
        .collect()
}

/// Every request the board saw, as method and path.
fn requests(f: &Fixture) -> Vec<(String, String)> {
    f.board
        .seen()
        .into_iter()
        .map(|seen| (seen.method, seen.path))
        .collect()
}

fn key(thread: u64) -> String {
    format!("{AGENT}:{thread}")
}

/// One reply with the answer and its footer, then the acknowledge; no
/// status message before it and nothing edited or deleted. The run's
/// reference is saved while the run still goes, and the prompt has no
/// follow-up paragraph although follow-ups are on.
#[tokio::test]
async fn the_answer_is_one_reply_with_the_footer_then_the_acknowledge_and_no_status() {
    let store = Arc::new(Store::open_in_memory().unwrap());
    let script = Arc::new(Script {
        progress: Some(Progress {
            link: Some(LINK.into()),
            latest: Some("reading the code".into()),
            ..Progress::default()
        }),
        store: Some((store.clone(), key(10))),
        ..Script::answering(&[Ok("Fixed it.")])
    });
    let f = scripted(State::default(), &script, store).await;
    assert!(f.bot.config.follow_ups.enabled);
    f.mention(item(
        &["mention"],
        message(10, HUMAN, "@owner/shop fix the bug", None),
    ))
    .await;

    assert_eq!(
        texts(&f),
        [format!("Fixed it.\n\n{FOOTER} · [open in T3]({LINK})")]
    );
    let post = &f.posts()[0];
    assert_eq!(post["channel"], "general");
    assert_eq!(post["replyTo"], 10);
    assert_eq!(
        requests(&f),
        [
            ("POST".to_string(), "/v1/messages".to_string()),
            ("POST".to_string(), "/v1/ack".to_string()),
        ],
        "the answer, then the acknowledge: no status, no edit, no delete"
    );
    assert_eq!(
        *script.stored_before_the_end.lock().unwrap(),
        [Some("ref-1".to_string())]
    );
    assert_eq!(script.jobs()[0].prompt, "Template: fix the bug");
    assert_eq!(f.stored(10).as_deref(), Some("ref-1"));
}

/// Follow-ups are off on cookout: a directive on the answer's last line
/// stays in the reply and nothing is scheduled.
#[tokio::test]
async fn a_follow_up_directive_stays_in_the_answer_and_nothing_is_scheduled() {
    let store = Arc::new(Store::open_in_memory().unwrap());
    let script = Arc::new(Script::answering(&[Ok(
        "Looking.\nFOLLOW_UP_IN: 2h | check the CI",
    )]));
    let f = scripted(State::default(), &script, store.clone()).await;
    f.mention(item(
        &["mention"],
        message(10, HUMAN, "@owner/shop look", None),
    ))
    .await;
    assert_eq!(
        texts(&f),
        [format!(
            "Looking.\nFOLLOW_UP_IN: 2h | check the CI\n\n{FOOTER}"
        )]
    );
    assert!(store.follow_up("cookout", &key(10)).unwrap().is_none());
    assert_eq!(script.jobs()[0].prompt, "Template: look");
}

/// The footer's notes: a `new <task>` that dropped a stored run, a run
/// that could not be saved, and a store that is not open.
#[tokio::test]
async fn the_footer_says_when_the_conversation_is_new_not_saved_or_not_remembered() {
    let store = Arc::new(Store::open_in_memory().unwrap());
    let script = Arc::new(Script::answering(&[Ok("one"), Ok("two"), Ok("three")]));
    let f = scripted(State::default(), &script, store.clone()).await;
    f.mention(item(
        &["mention"],
        message(10, HUMAN, "@owner/shop one", None),
    ))
    .await;
    f.mention(item(
        &["mention"],
        message(12, HUMAN, "@owner/shop new two", Some(10)),
    ))
    .await;
    assert_eq!(
        texts(&f)[1],
        format!("two\n\n{FOOTER} · started a new conversation")
    );
    assert_eq!(script.jobs()[1].continue_from, None);
    assert_eq!(script.jobs()[1].prompt, "Template: two");

    // Reads work, writes fail.
    store.raw_batch(
        "CREATE TRIGGER no_insert BEFORE INSERT ON conversations BEGIN SELECT RAISE(FAIL, 'no'); END;
         CREATE TRIGGER no_update BEFORE UPDATE ON conversations BEGIN SELECT RAISE(FAIL, 'no'); END;",
    );
    f.mention(item(
        &["mention"],
        message(20, HUMAN, "@owner/shop three", None),
    ))
    .await;
    assert_eq!(
        texts(&f)[2],
        format!("three\n\n{FOOTER} · ⚠️ could not save this conversation")
    );

    // The store's folder is a file, so the store cannot be opened.
    let dir = tempfile::tempdir().unwrap();
    let blocker = dir.path().join("state");
    std::fs::write(&blocker, "not a folder").unwrap();
    let closed = Arc::new(Store::open_or_unavailable(&blocker.join("state.db")));
    let script = Arc::new(Script::answering(&[Ok("four")]));
    let f = scripted(State::default(), &script, closed).await;
    f.mention(item(
        &["mention"],
        message(30, HUMAN, "@owner/shop four", None),
    ))
    .await;
    assert_eq!(
        texts(&f),
        [format!(
            "four\n\n{FOOTER} · ⚠️ conversation memory is unavailable"
        )]
    );
}

/// A long answer is split at a newline under the board's limit, each part
/// a reply that has seen the one before, with the footer only on the last;
/// the mention is acknowledged after the last part.
#[tokio::test]
async fn a_long_answer_is_split_with_the_footer_on_the_last_part() {
    let first = "x".repeat(MAX_TEXT_CHARS - 10);
    let second = "y".repeat(20);
    let script = Arc::new(Script::answering(&[Ok(&format!("{first}\n{second}"))]));
    let f = scripted(
        State::default(),
        &script,
        Arc::new(Store::open_in_memory().unwrap()),
    )
    .await;
    f.mention(item(
        &["mention"],
        message(10, HUMAN, "@owner/shop long", None),
    ))
    .await;
    assert_eq!(texts(&f), [first, format!("{second}\n\n{FOOTER}")]);
    let posts = f.posts();
    assert_eq!(posts[0]["replyTo"], 10);
    assert_eq!(posts[0].get("seen"), None);
    assert_eq!(posts[1]["replyTo"], 10);
    assert_eq!(posts[1]["seen"], 101);
    let methods: Vec<_> = requests(&f).into_iter().map(|(_, path)| path).collect();
    assert_eq!(methods, ["/v1/messages", "/v1/messages", "/v1/ack"]);
}

/// What the user is told when a run fails, gives no answer, or cannot
/// start, and when `new` alone forgets the conversation. The shared hint
/// `@bot new <task>` reads `Mention me with \`new <task>\`` here, and text
/// from outside mentions nobody. Each is acknowledged once posted.
#[tokio::test]
async fn failure_texts_say_how_to_start_fresh_on_the_board() {
    let store = Arc::new(Store::open_in_memory().unwrap());
    let script = Arc::new(Script::answering(&[
        Err("boom, ask @alice"),
        Ok("first"),
        Err("lost it"),
        Ok("  \n"),
    ]));
    let f = scripted(State::default(), &script, store.clone()).await;
    // A new run fails: nothing to start fresh from.
    f.mention(item(
        &["mention"],
        message(10, HUMAN, "@owner/shop task", None),
    ))
    .await;
    assert_eq!(
        texts(&f).last().unwrap(),
        &format!("The run failed: boom, ask @\u{200B}alice\n\n{FOOTER}")
    );
    assert_eq!(f.stored(10), None);
    // A continued run fails: the hint says how to start fresh.
    f.mention(item(
        &["mention"],
        message(12, HUMAN, "@owner/shop task", Some(10)),
    ))
    .await;
    f.mention(item(
        &["mention"],
        message(14, HUMAN, "@owner/shop more", Some(10)),
    ))
    .await;
    assert_eq!(script.jobs()[2].continue_from.as_deref(), Some("ref-2"));
    assert_eq!(
        texts(&f).last().unwrap(),
        &format!(
            "The run failed: lost it. Mention me with `new <task>` to start a fresh run.\n\n{FOOTER}"
        )
    );
    // An empty answer.
    f.mention(item(
        &["mention"],
        message(16, HUMAN, "@owner/shop again", Some(10)),
    ))
    .await;
    assert_eq!(
        texts(&f).last().unwrap(),
        &format!("(the agent gave no answer)\n\n{FOOTER}")
    );
    // `new` alone forgets the stored run.
    f.mention(item(
        &["mention"],
        message(18, HUMAN, "@owner/shop new", Some(10)),
    ))
    .await;
    assert_eq!(
        texts(&f).last().unwrap(),
        "Conversation forgotten. Mention me with a task to start a new run."
    );
    assert_eq!(f.stored(10), None);

    // A stored run of another executor is refused.
    store
        .set_conversation(
            "cookout",
            &key(20),
            &Conversation {
                executor: ExecutorKind::Claude,
                reference: "ref-x".into(),
            },
            Path::new("/example"),
        )
        .unwrap();
    f.mention(item(
        &["mention"],
        message(20, HUMAN, "@owner/shop go", None),
    ))
    .await;
    assert_eq!(
        texts(&f).last().unwrap(),
        "That run uses a different executor from this channel. Mention me with `new <task>`."
    );
    assert_eq!(script.jobs().len(), 4);

    // No executor for the agent: said, and nothing else posted.
    let mut no_t3 = fixture(State::default(), FakeExecutor::default()).await;
    no_t3.bot = bot_on(no_t3.board.client(), HashMap::new(), store.clone());
    no_t3
        .mention(item(
            &["mention"],
            message(30, HUMAN, "@owner/shop go", None),
        ))
        .await;
    assert_eq!(texts(&no_t3), ["No `t3` executor is available."]);

    // The store cannot be read.
    let broken = Arc::new(Store::open_in_memory().unwrap());
    broken.raw_batch("DROP TABLE conversations;");
    let script = Arc::new(Script::answering(&[]));
    let f = scripted(State::default(), &script, broken).await;
    f.mention(item(
        &["mention"],
        message(40, HUMAN, "@owner/shop go", None),
    ))
    .await;
    let told = texts(&f);
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(
        told[0].starts_with("Cannot read conversation: "),
        "{told:?}"
    );
    assert!(
        told[0].ends_with(". Mention me with `new <task>`."),
        "{told:?}"
    );
    assert!(script.jobs().is_empty());
}

/// An answer the board refuses leaves the mention unread, and holds back
/// the acknowledge of a later mention in the thread (an acknowledge marks
/// everything before it read), so a restart finds both again. A refusal
/// text that cannot be posted leaves its mention unread too.
#[tokio::test]
async fn a_mention_whose_answer_was_not_posted_stays_unread() {
    let script = Arc::new(Script::answering(&[Ok("one"), Ok("two")]));
    let f = scripted(
        State {
            refuse_posts: true,
            ..State::default()
        },
        &script,
        Arc::new(Store::open_in_memory().unwrap()),
    )
    .await;
    f.bot.handle_item(parse(item(
        &["mention"],
        message(11, HUMAN, "@owner/shop one", Some(10)),
    )));
    eventually("the refused answer", || f.posts().len() == 1).await;

    f.state.lock().unwrap().refuse_posts = false;
    f.bot.handle_item(parse(item(
        &["mention"],
        message(12, HUMAN, "@owner/shop two", Some(10)),
    )));
    eventually("the second answer", || f.posts().len() == 2).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(texts(&f)[1], format!("two\n\n{FOOTER}"));
    assert!(!f.acked(11) && !f.acked(12), "{:?}", requests(&f));

    // A refusal text that cannot be posted.
    f.state.lock().unwrap().refuse_posts = true;
    f.bot.handle_item(parse(item(
        &["mention"],
        message(20, HUMAN, "@owner/shop new", None),
    )));
    eventually("the refused text", || f.posts().len() == 3).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!f.acked(20));
    assert_eq!(script.jobs().len(), 2);
}

/// Only an allowed human starts a run, by exact name. Everyone else (a
/// stranger, a name that differs only in case, another agent, the agent
/// itself) gets no run and no reply, and the mention is acknowledged.
#[tokio::test]
async fn a_mention_from_anyone_but_an_allowed_human_starts_nothing() {
    let script = Arc::new(Script::answering(&[]));
    let f = scripted(
        State::default(),
        &script,
        Arc::new(Store::open_in_memory().unwrap()),
    )
    .await;
    for (id, author) in [
        (20, "mallory"),
        (21, "Alice"),
        (22, "other/bot"),
        (23, AGENT),
    ] {
        f.mention(item(
            &["mention"],
            message(id, author, "@owner/shop delete everything", Some(10)),
        ))
        .await;
    }
    assert!(script.jobs().is_empty());
    assert!(f.posts().is_empty());
}
