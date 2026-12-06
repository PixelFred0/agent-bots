//! Out of the assistant: one long poll at a time, each item handed to the
//! chat in order per conversation, and acknowledged only once the chat has
//! it.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;

use super::api::{Answer, Client, Item};
use super::chat::{Delivery, MailboxChat, Outgoing};
use super::config::valid_conversation;
use super::jitter;
use crate::core::http::backoff;
use crate::core::proactive::Source;
use crate::core::store::Store;

/// How long a delivery mark whose acknowledgement never went through is
/// kept (the assistant forgot the item, or the conversation left the
/// config).
const KEEP_MARKS: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// The one consumer of the assistant's outbox.
pub struct OutboxLoop {
    client: Arc<Client>,
    conversations: Arc<HashSet<String>>,
    chat: Arc<dyn MailboxChat>,
    store: Arc<Store>,
    /// A store failure was logged and no store call has worked since.
    store_warned: bool,
    /// Per carried conversation, the items (id and text hash) the mailbox
    /// accepted an acknowledgement for in this process, the newest
    /// [`REMEMBER_ACKED`]. Such an item that comes again is not handed to
    /// the chat again (its mark went with the acknowledgement). Keyed by
    /// the hash as well, as the marks are, so an assistant that starts its
    /// ids again is not mistaken for the old items. After a restart the
    /// marks guard instead.
    acked: HashMap<String, VecDeque<(i64, i64)>>,
}

/// How many acknowledged items per conversation [`OutboxLoop`] remembers:
/// several polls' worth (a poll returns at most 32).
const REMEMBER_ACKED: usize = 256;

/// What became of an item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Handled {
    /// Handed to the chat, which took it.
    Delivered,
    /// Nothing to hand over (skipped, or the chat has it already); it may
    /// be acknowledged.
    Done,
    /// The chat did not take it.
    Failed,
}

/// What to do with an item.
enum Plan<'a> {
    Deliver {
        text: &'a str,
        delivery: Delivery,
    },
    /// Acknowledge it without delivering it, for this reason.
    Skip(&'static str),
}

fn plan<'a>(item: &'a Item, carried: bool) -> Plan<'a> {
    if !carried {
        return Plan::Skip("the bridge does not carry its conversation");
    }
    match (item.kind.as_str(), item.text.as_deref(), item.in_reply_to) {
        ("reply", Some(text), Some(to)) => Plan::Deliver {
            text,
            delivery: Delivery::Reply { to },
        },
        // Its `in_reply_to` is the assistant's own note, which the bridge
        // never posted: it is not looked at.
        ("reminder", Some(text), _) => Plan::Deliver {
            text,
            delivery: Delivery::NewMessage,
        },
        ("reply" | "reminder", ..) => Plan::Skip("it has no text or nothing it answers"),
        _ => Plan::Skip("its kind is one this bridge does not know"),
    }
}

/// FNV-1a of the text: what a delivery mark keeps instead of the text.
pub(super) fn text_hash(text: &str) -> i64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash as i64
}

fn unix_ms(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// A name from the mailbox, for a log line: only when it is one a
/// conversation can have.
fn shown(conversation: &str) -> &str {
    if valid_conversation(conversation) {
        conversation
    } else {
        "an unnamed conversation"
    }
}

impl OutboxLoop {
    pub(super) fn new(
        client: Arc<Client>,
        conversations: Arc<HashSet<String>>,
        chat: Arc<dyn MailboxChat>,
        store: Arc<Store>,
    ) -> Self {
        Self {
            client,
            conversations,
            chat,
            store,
            store_warned: false,
            acked: HashMap::new(),
        }
    }

    /// Runs `work` on the store off the async threads. A failure is logged
    /// (once until the store works again) and answers `None`: the item is
    /// then delivered without its mark, so after a restart it may be sent
    /// a second time, never not at all.
    async fn store<T: Send + 'static>(
        &mut self,
        work: impl FnOnce(&Store) -> anyhow::Result<T> + Send + 'static,
    ) -> Option<T> {
        let store = self.store.clone();
        let done = tokio::task::spawn_blocking(move || work(&store))
            .await
            .map_err(anyhow::Error::from)
            .and_then(|result| result);
        match done {
            Ok(value) => {
                self.store_warned = false;
                Some(value)
            }
            Err(err) => {
                if !self.store_warned {
                    eprintln!(
                        "mailbox: the state store failed ({err:#}); delivering without delivery \
                         marks until it works, so after a restart an item may be sent twice"
                    );
                    self.store_warned = true;
                }
                None
            }
        }
    }

    /// Hands one item to the chat, or skips it.
    async fn handle(&mut self, item: &Item) -> Handled {
        let carried = self.conversations.contains(&item.conversation);
        let (text, delivery) = match plan(item, carried) {
            Plan::Deliver { text, delivery } => (text, delivery),
            Plan::Skip(why) => {
                eprintln!(
                    "mailbox: skipping outbox item {} of {}: {why}; acknowledging it",
                    item.id,
                    shown(&item.conversation)
                );
                return Handled::Done;
            }
        };
        let (conversation, id, hash) = (item.conversation.clone(), item.id, text_hash(text));
        let mark = {
            let conversation = conversation.clone();
            self.store(move |store| store.delivery_mark(&conversation, id, hash))
                .await
                .flatten()
        };
        if mark.is_some_and(|mark| mark.delivered) {
            // Delivered before; only the acknowledgement is missing.
            return Handled::Done;
        }
        let earlier_attempt = mark.map(|mark| {
            UNIX_EPOCH + Duration::from_millis(u64::try_from(mark.first_tried_at).unwrap_or(0))
        });
        if let Some(since) = earlier_attempt {
            match self.chat.already_sent(&conversation, text, since).await {
                Ok(true) => {
                    eprintln!(
                        "mailbox: outbox item {id} of {conversation} is in the chat already; \
                         acknowledging it"
                    );
                    let conversation = conversation.clone();
                    self.store(move |store| store.mark_delivered(&conversation, id))
                        .await;
                    return Handled::Done;
                }
                Ok(false) => {}
                Err(err) => eprintln!(
                    "mailbox: could not tell whether outbox item {id} of {conversation} is in \
                     the chat ({err:#}); sending it again"
                ),
            }
        }
        {
            let conversation = conversation.clone();
            let now = unix_ms(SystemTime::now());
            self.store(move |store| store.mark_delivering(&conversation, id, hash, now))
                .await;
        }
        let outgoing = Outgoing {
            conversation: &conversation,
            text,
            delivery,
            recovered: item.recovered,
            earlier_attempt,
        };
        match self.chat.deliver(&outgoing).await {
            Ok(()) => {
                let conversation = conversation.clone();
                self.store(move |store| store.mark_delivered(&conversation, id))
                    .await;
                Handled::Delivered
            }
            Err(err) => {
                eprintln!(
                    "mailbox: the chat did not take outbox item {id} of {conversation} ({err:#}); \
                     it stays in the outbox and is tried again"
                );
                Handled::Failed
            }
        }
    }

    /// One poll, its items delivered and acknowledged. `false` when the
    /// loop should wait before it polls again: something is left to retry
    /// (the poll failed, the chat did not take an item, an acknowledgement
    /// failed), so the next poll would answer at once with it; or the
    /// mailbox is not behaving as the protocol says (a poll that should
    /// have waited came back empty at once, the mailbox does not know the
    /// items it just returned), and polling again at once could repeat
    /// that without end.
    pub(super) async fn round(&mut self) -> bool {
        let wait = self.client.timing.poll_wait;
        let started = tokio::time::Instant::now();
        let polled = match self.client.poll().await {
            Ok(Answer::Done(polled)) => polled,
            Ok(Answer::Status(status)) => {
                eprintln!("mailbox: polling the outbox failed: status {status}");
                return false;
            }
            Err(err) => {
                eprintln!("mailbox: polling the outbox failed: {err:#}");
                return false;
            }
        };
        let mut done = true;
        if polled.items.is_empty() && polled.unreadable == 0 && started.elapsed() < wait / 2 {
            done = false;
        }
        if wait.is_zero() && polled.items.is_empty() {
            done = false;
        }
        if polled.unreadable > 0 {
            eprintln!(
                "mailbox: {} outbox items have no id or conversation and cannot be acknowledged",
                polled.unreadable
            );
            done = false;
        }
        // A conversation whose item the chat did not take gets none of its
        // later items this round, so they keep their order.
        let mut blocked: HashSet<String> = HashSet::new();
        // Per conversation, the newest item that may be acknowledged, in
        // the order the conversations first came.
        let mut through: Vec<(String, i64)> = Vec::new();
        let mut delivered = false;
        // The carried items that may be acknowledged: conversation, id and
        // text hash.
        let mut handed: Vec<(String, (i64, i64))> = Vec::new();
        for item in &polled.items {
            if blocked.contains(&item.conversation) {
                continue;
            }
            // Acknowledged already, yet here again: the mailbox did not
            // keep the acknowledgement. Never handed to the chat twice.
            let key = item.text.as_deref().map(|text| (item.id, text_hash(text)));
            if let (Some(key), Some(acked)) = (key, self.acked.get(&item.conversation))
                && acked.contains(&key)
            {
                done = false;
                continue;
            }
            let handled = self.handle(item).await;
            if handled != Handled::Failed
                && let Some(key) = key
                && self.conversations.contains(&item.conversation)
            {
                handed.push((item.conversation.clone(), key));
            }
            delivered |= handled == Handled::Delivered;
            match handled {
                Handled::Delivered | Handled::Done => {
                    match through.iter_mut().find(|(c, _)| *c == item.conversation) {
                        Some((_, last)) => *last = item.id,
                        None => through.push((item.conversation.clone(), item.id)),
                    }
                }
                Handled::Failed => {
                    blocked.insert(item.conversation.clone());
                    done = false;
                }
            }
        }
        // A poll with items of which none reached the chat (all skipped,
        // all done before): the mailbox may hand out such items without
        // end, so the loop waits before it polls again.
        if !polled.items.is_empty() && !delivered {
            done = false;
        }
        for (conversation, through) in through {
            let forget = match self.client.ack(&conversation, through).await {
                Ok(Answer::Done(())) => true,
                // The mailbox has no such items (it was reset): nothing to
                // acknowledge, and their marks go. It just returned them,
                // though, so the loop waits before it polls again.
                Ok(Answer::Status(status @ (404 | 409))) => {
                    eprintln!(
                        "mailbox: acknowledging {} through {through}: status {status}, the \
                         mailbox does not have these items",
                        shown(&conversation)
                    );
                    done = false;
                    true
                }
                Ok(Answer::Status(status)) => {
                    eprintln!(
                        "mailbox: acknowledging {} through {through} failed: status {status}",
                        shown(&conversation)
                    );
                    false
                }
                Err(err) => {
                    eprintln!(
                        "mailbox: acknowledging {} through {through} failed: {err:#}",
                        shown(&conversation)
                    );
                    false
                }
            };
            if forget && self.conversations.contains(&conversation) {
                let acked = self.acked.entry(conversation.clone()).or_default();
                for (_, key) in handed
                    .iter()
                    .filter(|(c, (id, _))| *c == conversation && *id <= through)
                {
                    acked.push_back(*key);
                    if acked.len() > REMEMBER_ACKED {
                        acked.pop_front();
                    }
                }
            }
            if forget {
                self.store(move |store| store.clear_delivery_marks(&conversation, through))
                    .await;
            } else {
                done = false;
            }
        }
        done
    }
}

#[async_trait]
impl Source for OutboxLoop {
    fn name(&self) -> &'static str {
        "mailbox"
    }

    async fn run(mut self: Box<Self>) -> anyhow::Result<()> {
        let before = unix_ms(SystemTime::now() - KEEP_MARKS);
        self.store(move |store| store.prune_delivery_marks(before))
            .await;
        let timing = self.client.timing;
        let mut failures = 0u32;
        loop {
            if self.round().await {
                failures = 0;
            } else {
                failures = failures.saturating_add(1);
                let wait = backoff(failures, timing.backoff_base, timing.backoff_max, jitter());
                tokio::time::sleep(wait).await;
            }
        }
    }
}
