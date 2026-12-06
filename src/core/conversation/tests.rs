use std::path::{Path, PathBuf};

use super::*;
use crate::core::config::{ChannelRoute, Config, ConversationMode, ExecutorKind};
use crate::core::store::{Conversation, Store};

#[test]
fn reset_markers_are_bounded_and_dropped_when_the_store_is_right_again() {
    let locks = ConversationLocks::default();
    locks.forget(Platform::DISCORD, "1");
    locks.forget(Platform::DISCORD, "1");
    assert!(locks.is_forgotten(Platform::DISCORD, "1"));
    assert!(!locks.is_forgotten(Platform::SLACK, "1"));
    // A later reset that the store saved drops the marker.
    locks.saved(Platform::DISCORD, "1");
    assert!(!locks.is_forgotten(Platform::DISCORD, "1"));

    for id in 0..=MAX_FORGOTTEN {
        locks.forget(Platform::SLACK, &id.to_string());
    }
    // The oldest is dropped first.
    assert!(!locks.is_forgotten(Platform::SLACK, "0"));
    assert!(locks.is_forgotten(Platform::SLACK, "1"));
    assert!(locks.is_forgotten(Platform::SLACK, &MAX_FORGOTTEN.to_string()));
    assert_eq!(locks.forgotten.lock().unwrap().len(), MAX_FORGOTTEN);
}

#[test]
fn locks_of_different_platforms_with_the_same_id_are_separate() {
    let locks = ConversationLocks::default();
    let discord = locks.for_key(10);
    let slack = locks.for_conversation(Platform::SLACK, "10");
    assert!(!Arc::ptr_eq(&discord, &slack));
    assert!(Arc::ptr_eq(
        &discord,
        &locks.for_conversation(Platform::DISCORD, "10")
    ));
}

#[tokio::test]
async fn a_busy_conversation_posts_the_queued_note_before_waiting() {
    let lock = Arc::new(tokio::sync::Mutex::new(()));
    // Free: no note.
    let (guard, note) = lock_or_queue(&lock, || async { Some("note") })
        .await
        .unwrap();
    assert_eq!(note, None);
    // Busy: the note is posted while the first run still holds the lock.
    let posted = Arc::new(Mutex::new(Vec::new()));
    let waiting = {
        let (lock, posted) = (lock.clone(), posted.clone());
        tokio::spawn(async move {
            let (_guard, note) = lock_or_queue(&lock, || async {
                posted.lock().unwrap().push(QUEUED_NOTE);
                Some("note-id")
            })
            .await
            .unwrap();
            note
        })
    };
    while posted.lock().unwrap().is_empty() {
        tokio::task::yield_now().await;
    }
    assert!(!waiting.is_finished(), "waits for the running run");
    drop(guard);
    assert_eq!(waiting.await.unwrap(), Some("note-id"));
}

#[tokio::test]
async fn at_most_ten_messages_wait_and_the_eleventh_is_turned_away() {
    let lock = Arc::new(tokio::sync::Mutex::new(()));
    let (running, _) = lock_or_queue(&lock, || async { None::<()> }).await.unwrap();
    let mut waiters = Vec::new();
    for _ in 0..MAX_WAITING {
        let lock = lock.clone();
        waiters.push(tokio::spawn(async move {
            lock_or_queue(&lock, || async { Some(()) }).await.is_some()
        }));
    }
    // Let all ten reach the wait.
    while WAITING
        .lock()
        .unwrap()
        .as_ref()
        .and_then(|map| map.get(&(Arc::as_ptr(&lock) as usize)).copied())
        != Some(MAX_WAITING)
    {
        tokio::task::yield_now().await;
    }
    let posted = Arc::new(Mutex::new(false));
    let flag = posted.clone();
    let turned_away = lock_or_queue(&lock, || async move {
        *flag.lock().unwrap() = true;
        Some(())
    })
    .await;
    assert!(turned_away.is_none());
    assert!(
        !*posted.lock().unwrap(),
        "no queued note for a refused message"
    );
    assert!(QUEUE_FULL_NOTE.contains(&MAX_WAITING.to_string()));
    assert_eq!(QUEUE_FULL_NOTE, FULL);
    // Once the run ends, the ten run one after another and the count
    // goes back to nothing.
    drop(running);
    for waiter in waiters {
        assert!(waiter.await.unwrap());
    }
    assert!(
        WAITING
            .lock()
            .unwrap()
            .as_ref()
            .is_none_or(|map| !map.contains_key(&(Arc::as_ptr(&lock) as usize)))
    );
    // Room again.
    assert!(
        lock_or_queue(&lock, || async { None::<()> })
            .await
            .is_some()
    );
}

#[tokio::test]
async fn a_queued_note_that_cannot_be_deleted_is_edited_to_a_final_text() {
    let edited = Mutex::new(None);
    remove_queued_note(
        Platform::DISCORD,
        async { anyhow::bail!("missing permissions") },
        || async {
            *edited.lock().unwrap() = Some(QUEUED_NOTE_STARTED);
            Ok(())
        },
    )
    .await;
    assert_eq!(*edited.lock().unwrap(), Some(QUEUED_NOTE_STARTED));
    // Deleted: no edit. Both failing: logged, no panic.
    remove_queued_note(Platform::SLACK, async { Ok(()) }, || async {
        panic!("no edit after a delete")
    })
    .await;
    remove_queued_note(Platform::SLACK, async { anyhow::bail!("gone") }, || async {
        anyhow::bail!("gone too")
    })
    .await;
}

/// What the fake chat saw: notes posted, note edits (count), in order.
#[derive(Default)]
struct Chat {
    posted: Mutex<Vec<String>>,
    edits: Mutex<Vec<usize>>,
}

fn batch_message(
    batches: &Arc<Batches<&'static str, &'static str>>,
    chat: &Arc<Chat>,
    id: &'static str,
    text: &'static str,
) -> tokio::task::JoinHandle<Option<(tokio::sync::OwnedMutexGuard<()>, Vec<&'static str>)>> {
    let (batches, chat) = (batches.clone(), chat.clone());
    tokio::spawn(async move {
        let chat2 = chat.clone();
        match batches
            .lock_or_batch(
                Platform::SLACK,
                id,
                text,
                |count| async move {
                    chat.posted.lock().unwrap().push(batch_note(count));
                    Some("note-ts")
                },
                |_note: &str, count| {
                    let chat = chat2.clone();
                    async move { chat.edits.lock().unwrap().push(count) }
                },
            )
            .await
        {
            Batched::Run { guard, items, .. } => Some((guard, items)),
            Batched::Joined => None,
            Batched::Full => panic!("not full"),
        }
    })
}

async fn settle(what: &str, check: impl Fn() -> bool) {
    for _ in 0..100_000 {
        if check() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("never happened: {what}");
}

/// The end-to-end shape: one message runs, three arrive during it, the
/// run ends, and exactly one more job starts whose prompt is the three
/// messages in order.
#[tokio::test]
async fn three_messages_during_a_run_become_one_note_and_one_follow_on_job() {
    let batches = Arc::new(Batches::new(Arc::default()));
    let chat = Arc::new(Chat::default());
    let first = batch_message(&batches, &chat, "C1", "first").await.unwrap();
    let (running, items) = first.unwrap();
    assert_eq!(items, ["first"]);

    let leader = batch_message(&batches, &chat, "C1", "one");
    settle("the note", || chat.posted.lock().unwrap().len() == 1).await;
    assert!(
        batch_message(&batches, &chat, "C1", "two")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        batch_message(&batches, &chat, "C1", "three")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(*chat.posted.lock().unwrap(), [QUEUED_NOTE]);
    assert_eq!(*chat.edits.lock().unwrap(), [2, 3]);
    assert!(batch_note(3).contains('3'));
    assert!(!batch_note(3).contains("two"));

    drop(running);
    let (_guard, items) = leader.await.unwrap().unwrap();
    assert_eq!(items, ["one", "two", "three"]);

    let combined = combine(items.iter().map(|t| (*t, false)));
    let route = TestRoute(PathBuf::from("/projects/example"));
    let stored = Conversation {
        executor: ExecutorKind::T3,
        reference: "thread-1".into(),
    };
    let (text, mentions) = combined.as_message();
    let Decision::Run {
        task, continuation, ..
    } = decide_message(&route, &text, mentions, None, Some(&stored))
    else {
        panic!("a run");
    };
    let config: Config = toml::from_str(
        "prompt_template = \"Template: {task}\"\n[discord]\nallowed_user_ids = [1]\n",
    )
    .unwrap();
    let job = job_for(&config, &route, &task, continuation, Platform::SLACK);
    assert_eq!(job.prompt, "one\n\ntwo\n\nthree");
    assert_eq!(job.continue_from.as_deref(), Some("thread-1"));
    // The batch is gone: the next message runs at once.
    assert!(batches.open.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_batch_holds_at_most_max_waiting_and_a_failed_run_still_releases_it() {
    let batches = Arc::new(Batches::new(Arc::default()));
    let chat = Arc::new(Chat::default());
    let (running, _) = batch_message(&batches, &chat, "C2", "first")
        .await
        .unwrap()
        .unwrap();
    let leader = batch_message(&batches, &chat, "C2", "m0");
    settle("the note", || chat.posted.lock().unwrap().len() == 1).await;
    for _ in 1..MAX_WAITING {
        assert!(
            batch_message(&batches, &chat, "C2", "m")
                .await
                .unwrap()
                .is_none()
        );
    }
    let full = batches
        .lock_or_batch(
            Platform::SLACK,
            "C2",
            "one too many",
            |_| async { panic!("no second note") },
            |_: &str, _| async { panic!("no edit for a refused message") },
        )
        .await;
    assert!(matches!(full, Batched::Full));
    // The first run fails: its handler returns early and drops the
    // guard, as when it ends normally, and the batch runs.
    drop(running);
    let (_guard, items) = leader.await.unwrap().unwrap();
    assert_eq!(items.len(), MAX_WAITING);
}

/// Joiners race the note: they push while the first message is still
/// posting it. Every edit shows the number waiting when it is made, no
/// edit repeats a number, and the last one shows all of them.
#[tokio::test]
async fn racing_joiners_leave_the_note_showing_the_number_waiting() {
    let batches = Arc::new(Batches::new(Arc::default()));
    let (running, _) = match batches
        .lock_or_batch(
            Platform::SLACK,
            "C3",
            0usize,
            |_| async { None::<&str> },
            |_, _| async {},
        )
        .await
    {
        Batched::Run { guard, items, .. } => (guard, items),
        _ => panic!("free"),
    };
    let gate = Arc::new(tokio::sync::Notify::new());
    let edits = Arc::new(Mutex::new(Vec::new()));
    let spawn = |n: usize| {
        let (batches, gate, edits) = (batches.clone(), gate.clone(), edits.clone());
        tokio::spawn(async move {
            let result = batches
                .lock_or_batch(
                    Platform::SLACK,
                    "C3",
                    n,
                    |_| async move {
                        gate.notified().await;
                        Some("note")
                    },
                    |_: &str, count| {
                        let edits = edits.clone();
                        async move { edits.lock().unwrap().push(count) }
                    },
                )
                .await;
            match result {
                Batched::Run { guard, items, .. } => Some((guard, items)),
                _ => None,
            }
        })
    };
    let leader = spawn(1);
    settle("the batch opens", || {
        !batches.open.lock().unwrap().is_empty()
    })
    .await;
    let joiners: Vec<_> = (2..=MAX_WAITING).map(spawn).collect();
    settle("all joined", || {
        batches
            .open
            .lock()
            .unwrap()
            .values()
            .next()
            .is_some_and(|b| b.items.lock().unwrap().len() == MAX_WAITING)
    })
    .await;
    gate.notify_one();
    for joiner in joiners {
        assert!(joiner.await.unwrap().is_none());
    }
    let shown = edits.lock().unwrap().clone();
    assert_eq!(shown.last(), Some(&MAX_WAITING), "{shown:?}");
    assert!(shown.windows(2).all(|w| w[0] < w[1]), "{shown:?}");
    drop(running);
    let (_guard, items) = leader.await.unwrap().unwrap();
    assert_eq!(items, (1..=MAX_WAITING).collect::<Vec<_>>());
}

/// A chat that records each note: `say <at>: <text>`, `update <at>
/// <note>: <text>`, `remove <at> <note>`, where `<at>` is the message
/// the call is attached to (on Slack it decides the channel). Notes are
/// numbered in posting order. With `hold_updates`, each edit waits for
/// `release` (after telling `updating`) before it is recorded.
#[derive(Default)]
struct FakeNotes {
    log: Mutex<Vec<String>>,
    posted: Mutex<usize>,
    hold_updates: std::sync::atomic::AtomicBool,
    updating: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

/// The fake platform's intake key.
struct TestIntake;

impl IntakeKey for TestIntake {
    type Message = &'static str;
}

#[async_trait::async_trait]
impl TurnNotes for FakeNotes {
    const PLATFORM: Platform = Platform::SLACK;
    type Message = &'static str;
    type Note = usize;
    type Intake = TestIntake;

    fn escape(text: &str) -> String {
        text.to_string()
    }

    async fn say(&self, at: &&'static str, text: &Escaped<Self>) -> Option<usize> {
        let text = text.as_str();
        self.log.lock().unwrap().push(format!("say {at}: {text}"));
        let mut posted = self.posted.lock().unwrap();
        *posted += 1;
        Some(*posted)
    }

    async fn update(&self, at: &&'static str, note: &usize, text: &Escaped<Self>) {
        let text = text.as_str();
        if self.hold_updates.load(std::sync::atomic::Ordering::SeqCst) {
            self.updating.notify_one();
            self.release.notified().await;
        }
        self.log
            .lock()
            .unwrap()
            .push(format!("update {at} {note}: {text}"));
    }

    async fn remove(&self, at: &&'static str, note: &usize) {
        self.log.lock().unwrap().push(format!("remove {at} {note}"));
    }
}

/// The texts a chat shows, written out: the code under test builds them.
const QUEUED: &str =
    "⏳ Queued behind the current run in this conversation; it starts when that one ends.";
const TWO_QUEUED: &str = "⏳ 2 messages queued behind the current run in this conversation; they start together as one task when that one ends.";
const THREE_QUEUED: &str = "⏳ 3 messages queued behind the current run in this conversation; they start together as one task when that one ends.";
const ONE_DROPPED: &str = "1 earlier message was dropped: `new` came after it.";
const TWO_DROPPED: &str = "2 earlier messages were dropped: `new` came after them.";
const FULL: &str = "Not queued: 10 messages are already waiting in this conversation. Send it again once the current run has finished.";

/// The trait's `say_queued` posts the queued text through `say`, at the
/// same message, and returns the note `say` gave back; so a platform that
/// keeps the default gets whatever its `say` does (Slack: escaping).
#[tokio::test]
async fn the_default_say_queued_goes_through_say() {
    let notes = FakeNotes::default();
    assert_eq!(notes.say(&"first", &Escaped::note("hello")).await, Some(1));
    assert_eq!(notes.say_queued(&"second").await, Some(2));
    assert_eq!(
        *notes.log.lock().unwrap(),
        [
            "say first: hello".to_string(),
            format!("say second: {QUEUED}")
        ]
    );
}

struct TurnWorld {
    batches: Arc<Batches<TurnItem<TestIntake>, usize>>,
    notes: Arc<FakeNotes>,
}

impl TurnWorld {
    fn new() -> Self {
        Self {
            batches: Arc::new(Batches::new(Arc::default())),
            notes: Arc::default(),
        }
    }

    fn log(&self) -> Vec<String> {
        self.notes.log.lock().unwrap().clone()
    }

    /// The turn of message `msg` (its task is the same text) in
    /// conversation `C`.
    fn turn(
        &self,
        msg: &'static str,
        mentions_bot: bool,
        batching: bool,
        full: Option<&'static str>,
    ) -> tokio::task::JoinHandle<Option<Turn<&'static str>>> {
        let (batches, notes) = (self.batches.clone(), self.notes.clone());
        tokio::spawn(async move {
            let item = admit(TestIntake, ADMITTED, msg, msg.to_string(), mentions_bot)
                .expect("every fact passes");
            let policy = TurnPolicy {
                batching,
                when_full: full,
            };
            take_turn(&batches, &*notes, "C", item, policy).await
        })
    }

    fn busy(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.batches
            .locks()
            .for_conversation(Platform::SLACK, "C")
            .try_lock_owned()
            .unwrap()
    }
}

#[tokio::test]
async fn an_unbatched_turn_on_a_free_conversation_runs_without_a_note() {
    let world = TurnWorld::new();
    let turn = world
        .turn("fix it", true, false, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (turn.msg, turn.task.as_str(), turn.mentions_bot, turn.single),
        ("fix it", "fix it", true, true)
    );
    assert!(world.log().is_empty());
}

#[tokio::test]
async fn a_queued_turn_says_queued_and_removes_the_note_when_it_starts() {
    let world = TurnWorld::new();
    let running = world.busy();
    let waiting = world.turn("next", true, false, Some(QUEUE_FULL_NOTE));
    settle("the queued note", || world.log().len() == 1).await;
    assert_eq!(world.log(), [format!("say next: {QUEUED}")]);
    drop(running);
    let turn = waiting.await.unwrap().unwrap();
    assert_eq!((turn.msg, turn.single), ("next", true));
    assert_eq!(
        world.log(),
        [format!("say next: {QUEUED}"), "remove next 1".into()]
    );
}

#[tokio::test]
async fn a_full_queue_says_the_given_text_or_nothing() {
    let world = TurnWorld::new();
    let running = world.busy();
    let waiting: Vec<_> = (0..MAX_WAITING)
        .map(|_| world.turn("w", true, false, None))
        .collect();
    settle("all queued", || world.log().len() == MAX_WAITING).await;
    assert!(
        world
            .turn("silent", true, false, None)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(world.log().len(), MAX_WAITING);
    assert!(
        world
            .turn("told", true, false, Some("full"))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(world.log().last().unwrap(), "say told: full");
    drop(running);
    for turn in waiting {
        assert!(turn.await.unwrap().is_some());
    }
}

#[tokio::test]
async fn a_batch_of_one_runs_its_message_and_removes_the_note() {
    let world = TurnWorld::new();
    let running = world.busy();
    let leader = world.turn("only", false, true, Some(QUEUE_FULL_NOTE));
    settle("the note", || world.log().len() == 1).await;
    drop(running);
    let turn = leader.await.unwrap().unwrap();
    assert_eq!(
        (turn.msg, turn.task.as_str(), turn.mentions_bot, turn.single),
        ("only", "only", false, true)
    );
    assert_eq!(
        world.log(),
        [format!("say only: {QUEUED}"), "remove only 1".to_string()]
    );
}

#[tokio::test]
async fn a_batch_of_several_answers_the_last_with_the_tasks_combined() {
    let world = TurnWorld::new();
    let running = world.busy();
    let leader = world.turn("one", false, true, Some(QUEUE_FULL_NOTE));
    settle("the note", || world.log().len() == 1).await;
    // A joiner has nothing more to do.
    assert!(
        world
            .turn("two", false, true, None)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        world
            .turn("three", true, true, None)
            .await
            .unwrap()
            .is_none()
    );
    drop(running);
    let turn = leader.await.unwrap().unwrap();
    assert_eq!(turn.msg, "three");
    assert_eq!(turn.task, "one\n\ntwo\n\nthree");
    assert!(!turn.mentions_bot);
    assert!(!turn.single);
    assert_eq!(
        world.log(),
        [
            format!("say one: {QUEUED}"),
            format!("update two 1: {TWO_QUEUED}"),
            format!("update three 1: {THREE_QUEUED}"),
            "remove one 1".to_string(),
        ]
    );
}

#[tokio::test]
async fn a_batch_with_new_says_how_many_were_dropped() {
    let world = TurnWorld::new();
    let running = world.busy();
    let leader = world.turn("a", false, true, None);
    settle("the note", || world.log().len() == 1).await;
    assert!(world.turn("b", false, true, None).await.unwrap().is_none());
    assert!(
        world
            .turn("new c", true, true, None)
            .await
            .unwrap()
            .is_none()
    );
    drop(running);
    let turn = leader.await.unwrap().unwrap();
    assert_eq!((turn.msg, turn.task.as_str()), ("new c", "new c"));
    assert!(turn.mentions_bot);
    assert_eq!(
        world.log(),
        [
            format!("say a: {QUEUED}"),
            format!("update b 1: {TWO_QUEUED}"),
            format!("update new c 1: {THREE_QUEUED}"),
            "remove a 1".to_string(),
            format!("say new c: {TWO_DROPPED}"),
        ]
    );
}

#[tokio::test]
async fn a_full_batch_says_the_given_text() {
    let world = TurnWorld::new();
    let running = world.busy();
    let leader = world.turn("m", false, true, None);
    settle("the note", || world.log().len() == 1).await;
    for _ in 1..MAX_WAITING {
        assert!(world.turn("m", false, true, None).await.unwrap().is_none());
    }
    assert!(
        world
            .turn("late", false, true, Some("full"))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(world.log().last().unwrap(), "say late: full");
    drop(running);
    assert_eq!(
        leader.await.unwrap().unwrap().task.matches('m').count(),
        MAX_WAITING
    );
}

#[tokio::test]
async fn a_batch_with_new_after_one_message_says_one_was_dropped() {
    let world = TurnWorld::new();
    let running = world.busy();
    let leader = world.turn("a", false, true, None);
    settle("the note", || world.log().len() == 1).await;
    assert!(
        world
            .turn("new", false, true, None)
            .await
            .unwrap()
            .is_none()
    );
    drop(running);
    let turn = leader.await.unwrap().unwrap();
    assert_eq!((turn.msg, turn.task.as_str()), ("new", "new "));
    assert_eq!(
        world.log(),
        [
            format!("say a: {QUEUED}"),
            format!("update new 1: {TWO_QUEUED}"),
            "remove a 1".to_string(),
            format!("say new: {ONE_DROPPED}"),
        ]
    );
}

/// The leader of a batch takes the lock and drains the batch while a
/// joiner is still editing the note: the joiner's message runs in that
/// batch, the note is removed only after the edit, and a message that
/// arrives once the batch was taken starts the next batch with a note
/// of its own and runs after it.
#[tokio::test]
async fn a_message_joining_while_the_leader_drains_runs_in_that_batch() {
    let world = TurnWorld::new();
    world
        .notes
        .hold_updates
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let running = world.busy();
    let leader = world.turn("one", false, true, Some(QUEUE_FULL_NOTE));
    settle("the note", || world.log().len() == 1).await;
    let joiner = world.turn("two", false, true, None);
    // "two" is in the batch and holds the note while it edits it.
    world.notes.updating.notified().await;

    drop(running);
    settle("the leader took the batch", || {
        world.batches.open.lock().unwrap().is_empty()
    })
    .await;
    assert!(!leader.is_finished(), "waits for the edit to land");
    let next = world.turn("three", false, true, None);
    settle("the next batch's note", || world.log().len() == 2).await;
    assert_eq!(world.log()[1], format!("say three: {QUEUED}"));

    world.notes.release.notify_one();
    assert!(joiner.await.unwrap().is_none());
    let turn = leader.await.unwrap().unwrap();
    assert_eq!(
        (turn.msg, turn.task.as_str(), turn.single),
        ("two", "one\n\ntwo", false)
    );
    assert_eq!(
        world.log(),
        [
            format!("say one: {QUEUED}"),
            format!("say three: {QUEUED}"),
            format!("update two 1: {TWO_QUEUED}"),
            "remove one 1".to_string(),
        ]
    );
    assert!(!next.is_finished(), "runs after the batch");

    drop(turn);
    let turn = next.await.unwrap().unwrap();
    assert_eq!(
        (turn.msg, turn.task.as_str(), turn.single),
        ("three", "three", true)
    );
    assert_eq!(world.log().last().unwrap(), "remove three 2");
    assert_eq!(world.log().len(), 5);
}

#[test]
fn new_in_a_batch_drops_what_came_before_and_mentions_count_like_the_rest() {
    let combined = combine([
        ("fix the build", false),
        ("and the tests", true),
        ("new", false),
        ("look at the docs", false),
        ("  ", false),
        ("then the README", true),
    ]);
    assert_eq!(
        combined,
        Combined {
            task: "look at the docs\n\nthen the README".into(),
            reset: true,
            dropped: 2,
        }
    );
    assert!(!dropped_by_new_note(2).contains("fix"));
    let route = TestRoute(PathBuf::from("/projects/example"));
    let stored = Conversation {
        executor: ExecutorKind::T3,
        reference: "thread-1".into(),
    };
    let (text, mentions) = combined.as_message();
    assert_eq!(
        decide_message(&route, &text, mentions, None, Some(&stored)),
        Decision::Run {
            task: "look at the docs\n\nthen the README".into(),
            continuation: None,
            reset: true,
        }
    );
    // `new` last: only a reset. A sentence starting with "new" is a task.
    let only = combine([("one", false), ("new", false)]);
    assert_eq!(only.dropped, 1);
    let (text, mentions) = only.as_message();
    assert_eq!(
        decide_message(&route, &text, mentions, None, Some(&stored)),
        Decision::Reset
    );
    let sentence = combine([("one", false), ("new tests fail", false)]);
    assert!(!sentence.reset);
    assert_eq!(sentence.task, "one\n\nnew tests fail");
    // A mention `new <task>` resets with its task.
    let mention = combine([("one", false), ("new fix it", true)]);
    assert_eq!((mention.task.as_str(), mention.reset), ("fix it", true));
}

#[test]
fn notes_render_as_status_suffixes() {
    assert_eq!(StatusNotes::default().suffix(), "");
    let both = StatusNotes {
        new_conversation: true,
        not_saved: true,
        memory_off: false,
    };
    assert_eq!(
        both.suffix(),
        " · started a new conversation · ⚠️ could not save this conversation"
    );
    let off = StatusNotes {
        memory_off: true,
        ..StatusNotes::default()
    };
    assert_eq!(off.suffix(), " · ⚠️ conversation memory is unavailable");
}

#[test]
fn forgetting_lasts_until_a_run_is_saved() {
    let locks = ConversationLocks::default();
    assert!(!locks.is_forgotten(Platform::SLACK, "C1"));
    locks.forget(Platform::SLACK, "C1");
    assert!(locks.is_forgotten(Platform::SLACK, "C1"));
    assert!(!locks.is_forgotten(Platform::DISCORD, "C1"));
    locks.saved(Platform::SLACK, "C1");
    assert!(!locks.is_forgotten(Platform::SLACK, "C1"));
}

/// The secret text the ignore tests feed in; it must never come back.
const SECRET: &str = "s3cret-text-not-for-the-bot";

fn plain(text: &str) -> Incoming {
    Incoming::new(true, false, true, false, text)
}

#[test]
fn a_plain_message_is_a_task_only_where_the_route_is_mention_free() {
    // Mention-free route (a channel, or a thread under it: the route is
    // the parent's), a normal route, and no route.
    assert_eq!(intake(plain("fix the build"), Some(false)), Ok(()));
    assert_eq!(
        intake(plain("fix the build"), Some(true)),
        Err(Ignore::NoMention)
    );
    assert_eq!(intake(plain("fix the build"), None), Err(Ignore::NoMention));
}

#[test]
fn a_mention_counts_everywhere_as_before() {
    let mention = Incoming::new(true, false, true, true, "fix the build");
    for require in [Some(true), Some(false), None] {
        assert_eq!(intake(mention, require), Ok(()), "{require:?}");
    }
    // An empty mention still reaches the decision ("Mention me together
    // with a task"), as today.
    let empty = Incoming::new(true, false, true, true, " ");
    assert_eq!(intake(empty, Some(false)), Ok(()));
    // A `//` note stays a note with a mention, in every channel.
    let note = Incoming::new(true, false, true, true, "// @bot see this, people");
    for require in [Some(true), Some(false), None] {
        assert_eq!(intake(note, require), Err(Ignore::Note), "{require:?}");
    }
}

#[test]
fn who_and_what_is_ignored_in_a_mention_free_channel() {
    let cases = [
        (
            Incoming::new(false, false, true, false, "hi"),
            Ignore::NotAllowlisted,
        ),
        (
            Incoming::new(false, false, true, true, "hi"),
            Ignore::NotAllowlisted,
        ),
        (
            Incoming::new(true, true, true, false, "hi"),
            Ignore::FromABot,
        ),
        (
            Incoming::new(true, true, true, true, "hi"),
            Ignore::FromABot,
        ),
        // A join, a pin, a thread-created notice: not ordinary.
        (
            Incoming::new(true, false, false, false, "hi"),
            Ignore::NotOrdinary,
        ),
        (
            Incoming::new(true, false, false, true, "hi"),
            Ignore::NotOrdinary,
        ),
        (plain(""), Ignore::Empty),
        (plain("  \n "), Ignore::Empty),
        (plain("// a note for people"), Ignore::Note),
        (plain("  //no space"), Ignore::Note),
    ];
    for (incoming, why) in cases {
        assert_eq!(intake(incoming, Some(false)), Err(why), "{incoming:?}");
    }
    // A single slash is a task.
    assert_eq!(intake(plain("/tmp is full"), Some(false)), Ok(()));
}

#[test]
fn the_ignore_path_keeps_and_returns_no_text() {
    // Every way a message is dropped: the result, the facts kept about
    // the message, and the log line any adapter could build from them
    // carry nothing of the text.
    let texts = [
        SECRET.to_string(),
        format!("// {SECRET}"),
        format!("new {SECRET}"),
    ];
    for text in &texts {
        for (allow, bot, ordinary) in [
            (false, false, true),
            (true, true, true),
            (true, false, false),
            (true, false, true),
        ] {
            let incoming = Incoming::new(allow, bot, ordinary, false, text);
            for require in [Some(true), None, Some(false)] {
                let result = intake(incoming, require);
                let shown = format!("{incoming:?} {result:?}");
                assert!(!shown.contains("s3cret"), "{shown}");
                if let Err(why) = result {
                    let line = format!("ignored: {why:?}");
                    assert!(!line.contains("s3cret"), "{line}");
                }
            }
        }
    }
}

#[test]
fn command_words_without_a_mention_need_the_whole_message() {
    // With a mention, as today: the first word.
    assert!(is_reset_for("new", true));
    assert!(is_reset_for("new fix the build", true));
    #[cfg(feature = "discord")]
    assert!(is_unregister_for("unregister", true));
    // Without one: only the whole message `new`; a sentence that begins
    // with a command word stays a task; `unregister` never counts.
    assert!(is_reset_for("  New ", false));
    assert!(!is_reset_for("new tests are failing", false));
    #[cfg(feature = "discord")]
    assert!(!is_unregister_for("unregister", false));
    #[cfg(feature = "discord")]
    assert!(!is_unregister_for("Unregister the webhook", false));

    let route = TestRoute(PathBuf::from("/projects/example"));
    let stored = Conversation {
        executor: ExecutorKind::T3,
        reference: "thread:example-1".into(),
    };
    assert_eq!(
        decide_message(&route, "new", false, None, Some(&stored)),
        Decision::Reset
    );
    assert_eq!(
        decide_message(&route, "new tests fail", false, None, Some(&stored)),
        Decision::Run {
            task: "new tests fail".into(),
            continuation: Some(stored.clone()),
            reset: false,
        }
    );
    assert_eq!(
        decide_message(&route, "new tests fail", true, None, Some(&stored)),
        Decision::Run {
            task: "tests fail".into(),
            continuation: None,
            reset: true,
        }
    );
}

struct TestRoute(PathBuf);

impl Route for TestRoute {
    fn project(&self) -> &Path {
        &self.0
    }
    fn executor(&self) -> ExecutorKind {
        ExecutorKind::T3
    }
    fn worktree(&self) -> Option<&str> {
        None
    }
    fn conversation(&self) -> ConversationMode {
        ConversationMode::Continue
    }
}

/// The review's trace: a channel runs in project A, is re-registered for
/// B, and someone replies to an old answer from A, then mentions plainly.
#[test]
fn a_reply_to_a_run_of_another_project_is_refused_and_the_next_mention_starts_fresh() {
    let store = Store::open_in_memory().unwrap();
    let (a, b) = (PathBuf::from("/example/a"), PathBuf::from("/example/b"));
    let old_run = Conversation {
        executor: ExecutorKind::T3,
        reference: "thread-a".into(),
    };
    store
        .set_conversation("discord", "100", &old_run, &a)
        .unwrap();

    // Re-registered as B: the reply names thread-a, known under A.
    let checked = check_reply(&store, Platform::DISCORD, old_run.clone(), &b).unwrap();
    assert_eq!(checked, Err(OTHER_PROJECT));
    // Nothing was stored under B.
    assert_eq!(store.conversation("discord", "100", &b).unwrap(), None);

    // A plain mention: the stored run of A counts as none, so a new run.
    let route = TestRoute(b.clone());
    let stored = store.conversation("discord", "100", &b).unwrap();
    assert_eq!(
        decide(&route, "go on", None, stored.as_ref()),
        Decision::Run {
            task: "go on".into(),
            continuation: None,
            reset: false
        }
    );

    // In project A the same reply is fine, and a run the store does not
    // know is too (it may come from a store that was reset).
    assert_eq!(
        check_reply(&store, Platform::DISCORD, old_run.clone(), &a)
            .unwrap()
            .map(|checked| checked.run().clone()),
        Ok(old_run)
    );
    let unknown = Conversation {
        executor: ExecutorKind::T3,
        reference: "thread-x".into(),
    };
    assert_eq!(
        check_reply(&store, Platform::DISCORD, unknown.clone(), &b)
            .unwrap()
            .map(|checked| checked.run().clone()),
        Ok(unknown)
    );
}

#[test]
fn titles_name_the_platform() {
    assert_eq!(title_for(Platform::SLACK, "fix it\nmore"), "Slack: fix it");
    assert_eq!(title_for(Platform::DISCORD, "fix it"), "Discord: fix it");
}

#[test]
fn without_a_store_a_reply_still_continues_the_run_it_names() {
    let temp = tempfile::tempdir().unwrap();
    let blocker = temp.path().join("state");
    std::fs::write(&blocker, "not a folder").unwrap();
    let store = Store::open_or_unavailable(&blocker.join("state.db"));
    let route = ChannelRoute {
        require_mention: Some(true),
        channel_id: 100,
        conversation: ConversationMode::Continue,
        project: PathBuf::from("/projects/a"),
        executor: ExecutorKind::T3,
        worktree: None,
    };
    let named = Conversation {
        executor: ExecutorKind::T3,
        reference: "thread-1".into(),
    };
    let checked = check_reply(&store, Platform::DISCORD, named.clone(), &route.project);
    assert_eq!(
        checked.unwrap().map(|checked| checked.run().clone()),
        Ok(named.clone())
    );
    assert!(matches!(
        decide(&route, "go on", Some(&named), None),
        Decision::Run { continuation: Some(run), .. } if run == named
    ));
}
