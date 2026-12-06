//! Taking the assistant's outbox: delivery, order, acknowledgement, and
//! what a restart finds.

use std::sync::Arc;
use std::time::Duration;

use super::*;
use crate::bridges::mailbox::{ChatMessage, OutboxLoop};
use crate::core::proactive::Source;

fn message(id: &'static str, text: &'static str) -> ChatMessage<'static> {
    ChatMessage {
        id,
        text,
        images: &[],
    }
}

fn outbox(
    fake: &FakeMailbox,
    conversations: &[&str],
    chat: Arc<Chat>,
    store: Arc<Store>,
) -> OutboxLoop {
    mailbox(fake, conversations, None).outbox(chat, store)
}

fn memory_store() -> Arc<Store> {
    Arc::new(Store::open_in_memory().unwrap())
}

#[tokio::test]
async fn replies_are_delivered_in_order_and_acknowledged_after() {
    let fake = FakeMailbox::start(None).await;
    fake.hold_replies();
    let bridge = mailbox(&fake, &["owner"], None);
    let inbox = bridge.inbox();
    let mut ids = Vec::new();
    for (key, text) in [("m1", "one"), ("m2", "two"), ("m3", "three")] {
        ids.push(inbox.post("owner", &message(key, text)).await.unwrap().id);
    }
    fake.release();
    let chat = Arc::new(Chat::default());
    let mut outbox = bridge.outbox(chat.clone(), memory_store());
    assert!(outbox.round().await);
    assert_eq!(chat.texts(), ["echo: one", "echo: two", "echo: three"]);
    let handed = chat.handed();
    for (handed, id) in handed.iter().zip(&ids) {
        assert_eq!(handed.conversation, "owner");
        assert_eq!(handed.delivery, Delivery::Reply { to: *id });
        assert!(!handed.recovered);
        assert_eq!(handed.earlier_attempt, None);
    }
    // One cumulative acknowledgement for the conversation.
    let acks = fake.seen_on("POST /v1/outbox/ack");
    assert_eq!(acks.len(), 1);
    assert_eq!(acks[0].body, r#"{"conversation":"owner","through":3}"#);
    assert!(fake.outbox().iter().all(|item| item.acked));
    // Nothing is delivered twice. (The poll came back empty without
    // waiting, so the loop would wait before the next.)
    assert!(!outbox.round().await);
    assert_eq!(chat.handed().len(), 3);
}

#[tokio::test]
async fn an_item_is_acknowledged_only_once_the_chat_took_it() {
    let fake = FakeMailbox::start(None).await;
    fake.push_item("owner", "reply", 1, "Done.");
    let chat = Arc::new(Chat::gated());
    let mut outbox = outbox(&fake, &["owner"], chat.clone(), memory_store());
    let round = tokio::spawn(async move { outbox.round().await });
    until("the chat has the item", || chat.handed().len() == 1).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(fake.seen_on("POST /v1/outbox/ack").is_empty());
    assert!(!fake.outbox()[0].acked);
    chat.gate.as_ref().unwrap().add_permits(1);
    assert!(round.await.unwrap());
    assert!(fake.outbox()[0].acked);
}

#[tokio::test]
async fn an_item_the_chat_refused_stays_and_is_tried_again_before_later_ones() {
    let fake = FakeMailbox::start(None).await;
    fake.push_item("owner", "reply", 1, "first");
    fake.push_item("family", "reply", 2, "other chat");
    fake.push_item("owner", "reply", 3, "second");
    let chat = Arc::new(Chat::default());
    chat.fail_once("first");
    let mut outbox = outbox(&fake, &["owner", "family"], chat.clone(), memory_store());

    // The chat refuses the first: the owner's later item waits behind it,
    // the other conversation goes on.
    assert!(!outbox.round().await);
    assert_eq!(chat.texts(), ["first", "other chat"]);
    let acks = fake.seen_on("POST /v1/outbox/ack");
    assert_eq!(acks.len(), 1);
    assert_eq!(acks[0].body, r#"{"conversation":"family","through":2}"#);
    let acked: Vec<bool> = fake.outbox().iter().map(|item| item.acked).collect();
    assert_eq!(acked, [false, true, false]);
    assert_eq!(chat.handed()[0].earlier_attempt, None);

    // Next round: the first again, marked as tried before, then the second.
    assert!(outbox.round().await);
    assert_eq!(chat.texts(), ["first", "other chat", "first", "second"]);
    assert!(chat.handed()[2].earlier_attempt.is_some());
    assert_eq!(chat.handed()[3].earlier_attempt, None);
    assert!(fake.outbox().iter().all(|item| item.acked));
}

#[tokio::test]
async fn a_reminder_is_a_new_message_and_an_unknown_kind_is_skipped_and_acknowledged() {
    let fake = FakeMailbox::start(None).await;
    let (reminder, _) = fake.seed_fixture("owner");
    // A later kind may shape its fields as no known kind does.
    let unknown = fake.push_raw(
        "owner",
        serde_json::json!({
            "kind": "digest",
            "in_reply_to": "note-3",
            "recovered": "no",
            "text": { "value": "A digest." },
        }),
    );
    let chat = Arc::new(Chat::default());
    let mut outbox = outbox(&fake, &["owner"], chat.clone(), memory_store());
    assert!(outbox.round().await);
    let handed = chat.handed();
    assert_eq!(handed.len(), 1);
    assert_eq!(handed[0].text, "Reminder: call the dentist.");
    assert_eq!(handed[0].delivery, Delivery::NewMessage);
    let acks = fake.seen_on("POST /v1/outbox/ack");
    assert_eq!(acks.len(), 1);
    assert_eq!(
        acks[0].body,
        format!(r#"{{"conversation":"owner","through":{unknown}}}"#)
    );
    assert!(reminder < unknown);
    assert!(fake.outbox().iter().all(|item| item.acked));
}

#[tokio::test]
async fn an_item_of_a_conversation_the_bridge_does_not_carry_is_skipped_and_acknowledged() {
    let fake = FakeMailbox::start(None).await;
    fake.push_item("someone-else", "reply", 1, "not ours");
    fake.push_item("owner", "reply", 2, "ours");
    let chat = Arc::new(Chat::default());
    let mut outbox = outbox(&fake, &["owner"], chat.clone(), memory_store());
    assert!(outbox.round().await);
    assert_eq!(chat.texts(), ["ours"]);
    assert!(fake.outbox().iter().all(|item| item.acked));
}

#[tokio::test]
async fn a_recovered_reply_says_so() {
    let fake = FakeMailbox::start(None).await;
    fake.push_recovered("owner", 4, "Done, after a restart.");
    let chat = Arc::new(Chat::default());
    let mut outbox = outbox(&fake, &["owner"], chat.clone(), memory_store());
    assert!(outbox.round().await);
    assert!(chat.handed()[0].recovered);
}

#[tokio::test]
async fn a_failed_poll_or_acknowledgement_is_retried() {
    let fake = FakeMailbox::start(None).await;
    fake.push_item("owner", "reply", 1, "Done.");
    fake.fail_polls(&[503]);
    fake.fail_acks(&[500]);
    let chat = Arc::new(Chat::default());
    let mut outbox = outbox(&fake, &["owner"], chat.clone(), memory_store());
    // Too many polls waiting: nothing delivered.
    assert!(!outbox.round().await);
    assert!(chat.handed().is_empty());
    // Delivered; the acknowledgement fails.
    assert!(!outbox.round().await);
    assert_eq!(chat.texts(), ["Done."]);
    assert!(!fake.outbox()[0].acked);
    // The item comes again: its mark says the chat has it, so it is only
    // acknowledged. Nothing reached the chat, so the loop would wait.
    assert!(!outbox.round().await);
    assert_eq!(chat.texts(), ["Done."]);
    assert!(fake.outbox()[0].acked);
}

#[tokio::test]
async fn a_poll_waits_for_an_item_and_takes_it_when_it_comes() {
    let fake = FakeMailbox::start(None).await;
    let chat = Arc::new(Chat::default());
    let waiting = |seconds| {
        let timing = Timing {
            poll_wait: Duration::from_secs(seconds),
            ..fast()
        };
        Mailbox::new(&config(&fake, &["owner"]), None, timing)
            .unwrap()
            .outbox(chat.clone(), memory_store())
    };
    // Empty: the poll waits its second and answers nothing.
    let mut outbox = waiting(1);
    let started = tokio::time::Instant::now();
    assert!(outbox.round().await);
    assert!(started.elapsed() >= Duration::from_secs(1));
    assert!(chat.handed().is_empty());
    assert_eq!(fake.seen()[0].target, "/v1/outbox?wait=1");
    // An item that comes while the poll waits is taken then, not when the
    // wait is over.
    let mut outbox = waiting(30);
    let round = tokio::spawn(async move { outbox.round().await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let started = tokio::time::Instant::now();
    fake.push_item("owner", "reply", 1, "Here.");
    assert!(within(round).await.unwrap());
    assert!(started.elapsed() < Duration::from_secs(15));
    assert_eq!(chat.texts(), ["Here."]);
}

#[tokio::test]
async fn the_loop_runs_until_the_bot_stops_and_backs_off_on_failures() {
    let fake = FakeMailbox::start(None).await;
    fake.fail_polls(&[500, 500]);
    fake.push_item("owner", "reply", 1, "Done.");
    let chat = Arc::new(Chat::default());
    let source: Box<dyn Source> = Box::new(outbox(&fake, &["owner"], chat.clone(), memory_store()));
    assert_eq!(source.name(), "mailbox");
    let running = tokio::spawn(source.run());
    until("delivered and acknowledged", || fake.outbox()[0].acked).await;
    assert_eq!(chat.texts(), ["Done."]);
    assert!(!running.is_finished());
    running.abort();
}

/// How many polls the running loop sends in `window`.
async fn polls_while_running(fake: &FakeMailbox, outbox: OutboxLoop, window: Duration) -> usize {
    let running = tokio::spawn(Box::new(outbox).run());
    tokio::time::sleep(window).await;
    assert!(!running.is_finished());
    running.abort();
    let _ = running.await;
    fake.seen_on("GET /v1/outbox").len()
}

/// At most this many polls in half a second: the backoff (20, 40, then 80
/// ms) allows about eight; polling again at once would send hundreds.
const BOUNDED_POLLS: usize = 20;

#[tokio::test]
async fn a_poll_that_should_have_waited_and_came_back_empty_at_once_backs_off() {
    let fake = FakeMailbox::start(None).await;
    fake.answer_polls_at_once();
    let timing = Timing {
        poll_wait: Duration::from_secs(30),
        ..fast()
    };
    let bridge = Mailbox::new(&config(&fake, &["owner"]), None, timing).unwrap();
    let chat = Arc::new(Chat::default());
    assert!(!bridge.outbox(chat.clone(), memory_store()).round().await);
    let fake_polls = fake.seen().len();
    let outbox = bridge.outbox(chat, memory_store());
    let polls = polls_while_running(&fake, outbox, Duration::from_millis(500)).await - fake_polls;
    assert!((2..=BOUNDED_POLLS).contains(&polls), "{polls} polls");
}

#[tokio::test]
async fn an_acknowledgement_the_mailbox_does_not_know_forgets_the_marks_and_backs_off() {
    for status in [404, 409] {
        let fake = FakeMailbox::start(None).await;
        let id = fake.push_item("owner", "reply", 1, "Done.");
        fake.fail_acks(&[status]);
        let store = memory_store();
        let chat = Arc::new(Chat::default());
        let mut outbox = outbox(&fake, &["owner"], chat.clone(), store.clone());
        assert!(!outbox.round().await, "{status}");
        assert_eq!(chat.texts(), ["Done."]);
        // Forgotten, unlike after a failed acknowledgement, whose
        // delivered mark stays.
        let hash = crate::bridges::mailbox::outbox::text_hash("Done.");
        assert_eq!(store.delivery_mark("owner", id, hash).unwrap(), None);
    }
    // A mailbox that keeps answering so: bounded polls.
    let fake = FakeMailbox::start(None).await;
    fake.push_item("owner", "reply", 1, "Done.");
    fake.fail_acks(&[404; 1000]);
    let chat = Arc::new(Chat::default());
    let outbox = outbox(&fake, &["owner"], chat, memory_store());
    let polls = polls_while_running(&fake, outbox, Duration::from_millis(500)).await;
    assert!((2..=BOUNDED_POLLS).contains(&polls), "{polls} polls");
}

#[tokio::test]
async fn an_acknowledgement_the_mailbox_does_not_keep_neither_redelivers_nor_spins() {
    let fake = FakeMailbox::start(None).await;
    fake.push_item("owner", "reply", 1, "Done.");
    fake.push_item("owner", "reminder", 9, "Call the dentist.");
    fake.ignore_acks();
    let chat = Arc::new(Chat::default());
    let outbox = outbox(&fake, &["owner"], chat.clone(), memory_store());
    let polls = polls_while_running(&fake, outbox, Duration::from_millis(500)).await;
    assert_eq!(chat.texts(), ["Done.", "Call the dentist."]);
    assert!((2..=BOUNDED_POLLS).contains(&polls), "{polls} polls");
}

#[tokio::test]
async fn an_assistant_that_starts_its_ids_again_while_running_is_still_delivered() {
    let fake = FakeMailbox::start(None).await;
    let chat = Arc::new(Chat::default());
    let mut outbox = outbox(&fake, &["owner"], chat.clone(), memory_store());
    let first = fake.push_item("owner", "reply", 1, "Done.");
    assert!(outbox.round().await);
    // Item 1 again, but another message: not the one acknowledged.
    fake.restart_ids();
    let again = fake.push_item("owner", "reply", 2, "Something new.");
    assert_eq!(first, again);
    assert!(outbox.round().await);
    assert_eq!(chat.texts(), ["Done.", "Something new."]);
    assert!(fake.outbox()[0].acked);
}

#[tokio::test]
async fn a_stream_of_items_the_bridge_skips_does_not_make_it_spin() {
    let fake = Arc::new(FakeMailbox::start(None).await);
    let pushing = {
        let fake = fake.clone();
        tokio::spawn(async move {
            for i in 0..10_000 {
                let conversation = if i % 2 == 0 { "owner" } else { "someone-else" };
                fake.push_item(conversation, "digest", 0, "A digest.");
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
    };
    let chat = Arc::new(Chat::default());
    let outbox = outbox(&fake, &["owner"], chat.clone(), memory_store());
    let polls = polls_while_running(&fake, outbox, Duration::from_millis(500)).await;
    pushing.abort();
    assert!(chat.handed().is_empty());
    assert!((2..=BOUNDED_POLLS).contains(&polls), "{polls} polls");
}

#[tokio::test]
async fn a_failed_acknowledgement_keeps_the_delivered_mark() {
    let fake = FakeMailbox::start(None).await;
    let id = fake.push_item("owner", "reply", 1, "Done.");
    fake.fail_acks(&[500]);
    let store = memory_store();
    let chat = Arc::new(Chat::default());
    let mut outbox = outbox(&fake, &["owner"], chat, store.clone());
    assert!(!outbox.round().await);
    let hash = crate::bridges::mailbox::outbox::text_hash("Done.");
    assert!(
        store
            .delivery_mark("owner", id, hash)
            .unwrap()
            .unwrap()
            .delivered
    );
}

/// The bot stops while the chat has the item and has not answered.
async fn stop_while_delivering(fake: &FakeMailbox, store: &TempStore) {
    let chat = Arc::new(Chat::gated());
    let mut outbox = outbox(fake, &["owner"], chat.clone(), store.open());
    let round = tokio::spawn(async move { outbox.round().await });
    until("the chat has the item", || chat.handed().len() == 1).await;
    round.abort();
    let _ = round.await;
    assert!(!fake.outbox()[0].acked);
}

#[tokio::test]
async fn after_a_restart_an_item_marked_delivering_is_sent_again_by_default() {
    let fake = FakeMailbox::start(None).await;
    fake.push_item("owner", "reminder", 77, "Call the dentist.");
    let store = TempStore::new();
    let before = SystemTime::now();
    stop_while_delivering(&fake, &store).await;

    // A chat that cannot tell what it sent: the item goes again, marked.
    let chat = Arc::new(PlainChat::default());
    let mut outbox = mailbox(&fake, &["owner"], None).outbox(chat.clone(), store.open());
    assert!(outbox.round().await);
    let handed = chat.handed.lock().unwrap().clone();
    assert_eq!(handed.len(), 1);
    assert_eq!(handed[0].text, "Call the dentist.");
    assert_eq!(handed[0].delivery, Delivery::NewMessage);
    let earlier = handed[0].earlier_attempt.expect("marked as tried before");
    assert!(earlier >= before - Duration::from_millis(1));
    assert!(fake.outbox()[0].acked);
}

#[tokio::test]
async fn after_a_restart_an_item_the_chat_already_shows_is_only_acknowledged() {
    let fake = FakeMailbox::start(None).await;
    fake.push_item("owner", "reply", 3, "Booked.");
    let store = TempStore::new();
    stop_while_delivering(&fake, &store).await;

    let chat = Arc::new(Chat {
        already_sent: true,
        ..Chat::default()
    });
    let mut outbox = outbox(&fake, &["owner"], chat.clone(), store.open());
    // Nothing reached the chat, so the loop would wait.
    assert!(!outbox.round().await);
    assert!(chat.handed().is_empty());
    let asked = chat.asked.lock().unwrap().clone();
    assert_eq!(asked.len(), 1);
    assert_eq!(
        (asked[0].0.as_str(), asked[0].1.as_str()),
        ("owner", "Booked.")
    );
    assert!(fake.outbox()[0].acked);
}

#[tokio::test]
async fn after_a_restart_an_item_delivered_but_not_acknowledged_is_not_sent_again() {
    let fake = FakeMailbox::start(None).await;
    fake.push_item("owner", "reply", 3, "Booked.");
    fake.fail_acks(&[500]);
    let store = TempStore::new();
    let chat = Arc::new(Chat::default());
    let mut first = outbox(&fake, &["owner"], chat.clone(), store.open());
    assert!(!first.round().await);
    drop(first);

    let mut restarted = outbox(&fake, &["owner"], chat.clone(), store.open());
    // Only acknowledged: nothing reached the chat, so the loop would wait.
    assert!(!restarted.round().await);
    assert_eq!(chat.texts(), ["Booked."]);
    assert!(chat.asked.lock().unwrap().is_empty());
    assert!(fake.outbox()[0].acked);
}

#[tokio::test]
async fn a_new_item_under_an_old_id_is_not_taken_for_the_old_one() {
    let fake = FakeMailbox::start(None).await;
    fake.push_item("owner", "reply", 3, "Booked.");
    fake.fail_acks(&[500]);
    let store = TempStore::new();
    let chat = Arc::new(Chat::default());
    let mut first = outbox(&fake, &["owner"], chat.clone(), store.open());
    assert!(!first.round().await);
    drop(first);

    // The assistant lost its outbox and started its ids again: item 1 is
    // another message, which must be delivered.
    let fresh = FakeMailbox::start(None).await;
    fresh.push_item("owner", "reply", 1, "Something new.");
    let mut restarted = outbox(&fresh, &["owner"], chat.clone(), store.open());
    assert!(restarted.round().await);
    assert_eq!(chat.texts(), ["Booked.", "Something new."]);
    assert_eq!(chat.handed()[1].earlier_attempt, None);
}

#[tokio::test]
async fn without_a_store_items_are_still_delivered_and_acknowledged() {
    let fake = FakeMailbox::start(None).await;
    fake.push_item("owner", "reply", 1, "Done.");
    let temp = tempfile::tempdir().unwrap();
    let blocker = temp.path().join("state");
    std::fs::write(&blocker, "not a folder").unwrap();
    let store = Arc::new(Store::open_or_unavailable(&blocker.join("state.db")));
    let chat = Arc::new(Chat::default());
    let mut outbox = outbox(&fake, &["owner"], chat.clone(), store);
    assert!(outbox.round().await);
    assert_eq!(chat.texts(), ["Done."]);
    assert!(fake.outbox()[0].acked);
}
