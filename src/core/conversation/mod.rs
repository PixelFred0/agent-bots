//! What a chat mention becomes, independent of the chat platform: start a
//! run, continue one, reset the conversation, or refuse. Discord and Slack
//! adapters both call this; they own only how messages arrive and are shown.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex, Weak};

mod answer;
mod intake;
mod notes;
mod platform;

pub use answer::*;
pub use intake::*;
pub use notes::*;
pub use platform::*;

/// The chat platform a conversation runs on. Each platform declares its own
/// as an associated constant in its folder (`Platform::DISCORD` in
/// `platforms/discord`), so core names none of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Platform {
    store_name: &'static str,
    title_prefix: &'static str,
    follow_ups: bool,
}

impl Platform {
    /// `store_name`: the `platform` column in the store; `title_prefix`:
    /// what a run's title starts with; `follow_ups`: whether a new run
    /// learns `FOLLOW_UP_IN` and a directive in its answer is stored.
    pub const fn new(
        store_name: &'static str,
        title_prefix: &'static str,
        follow_ups: bool,
    ) -> Self {
        Self {
            store_name,
            title_prefix,
            follow_ups,
        }
    }

    /// The `platform` column in the store.
    pub fn store_name(self) -> &'static str {
        self.store_name
    }

    fn title_prefix(self) -> &'static str {
        self.title_prefix
    }

    /// Whether a new run learns `FOLLOW_UP_IN` and a directive in its
    /// answer is stored.
    pub fn supports_follow_ups(self) -> bool {
        self.follow_ups
    }
}

type LockMap = HashMap<(Platform, String), Weak<tokio::sync::Mutex<()>>>;

/// One lock per conversation. Shared by every chat adapter and the follow-up
/// source, so a conversation never has two runs at once.
///
/// It also holds the conversations reset with `@bot new` whose stored run
/// could not be deleted: they start fresh anyway until a run is saved for
/// them or a later reset succeeds, at most [`MAX_FORGOTTEN`] of them.
#[derive(Default)]
pub struct ConversationLocks {
    locks: Mutex<LockMap>,
    /// Oldest first.
    forgotten: Mutex<VecDeque<(Platform, String)>>,
}

/// The batch waiting in each conversation of one platform's mention-free
/// channels (see [`Batches::lock_or_batch`]), keyed by conversation id, and
/// the conversation locks they wait for. Each adapter owns one with its own
/// item and note types. An entry exists only while a batch waits.
pub struct Batches<T, N> {
    /// The locks every adapter and the follow-up source share.
    locks: Arc<ConversationLocks>,
    open: Mutex<HashMap<String, Arc<Batch<T, N>>>>,
}

impl<T, N> Batches<T, N> {
    pub fn new(locks: Arc<ConversationLocks>) -> Self {
        Self {
            locks,
            open: Mutex::new(HashMap::new()),
        }
    }

    /// The conversation locks these batches wait for.
    pub fn locks(&self) -> &Arc<ConversationLocks> {
        &self.locks
    }
}

/// Messages that arrived in one conversation while a run was going, in
/// order, and the one queued note that counts them.
struct Batch<T, N> {
    items: Mutex<Vec<T>>,
    /// The note and the count it shows. Held while the note is posted or
    /// edited, so edits land in order, each shows the number waiting when
    /// it is made (one that would show the same number is skipped), and
    /// the note is never edited after the batch took it.
    note: tokio::sync::Mutex<(Option<N>, usize)>,
}

impl<T, N: Clone> Batch<T, N> {
    /// Edits the note to the number waiting now, if that changed. The
    /// count is read under the note lock, so the last edit shows the last
    /// count; a batch that already started (count 0) is not edited.
    async fn show_count<E, EF>(&self, note: &mut (Option<N>, usize), edit: &E)
    where
        E: Fn(N, usize) -> EF,
        EF: Future<Output = ()>,
    {
        let count = self.items.lock().unwrap().len();
        if count == 0 || count == note.1 {
            return;
        }
        if let Some(handle) = note.0.clone() {
            edit(handle, count).await;
            note.1 = count;
        }
    }
}

/// What [`Batches::lock_or_batch`] made of a message.
pub enum Batched<T, N> {
    /// Run these messages (in order) as one task. `note` is the batch's
    /// queued note, to remove now.
    Run {
        guard: tokio::sync::OwnedMutexGuard<()>,
        items: Vec<T>,
        note: Option<N>,
    },
    /// Added to a batch that another message is waiting with; nothing more
    /// to do for this one.
    Joined,
    /// [`MAX_WAITING`] messages already wait: say [`QUEUE_FULL_NOTE`].
    Full,
}

/// The queued note of a batch of `count` messages. Echoes nothing.
pub fn batch_note(count: usize) -> String {
    if count == 1 {
        QUEUED_NOTE.to_string()
    } else {
        format!(
            "⏳ {count} messages queued behind the current run in this conversation; they start together as one task when that one ends."
        )
    }
}

/// The short notice when `new` in a batch dropped the messages before it.
pub fn dropped_by_new_note(count: usize) -> String {
    if count == 1 {
        "1 earlier message was dropped: `new` came after it.".to_string()
    } else {
        format!("{count} earlier messages were dropped: `new` came after them.")
    }
}

/// A batch made into one task by [`combine`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Combined {
    /// The messages after the last `new`, in order, joined by blank lines.
    pub task: String,
    /// A `new` in the batch: the conversation starts fresh with `task`
    /// (or, when `task` is empty, is only reset).
    pub reset: bool,
    /// How many messages before that `new` were dropped.
    pub dropped: usize,
}

/// Turns a batch into one task. Each message is kept as written (trimmed),
/// separated by a blank line; an empty one is skipped. A message that is a
/// reset ([`is_reset_for`]) drops everything before it; what follows `new`
/// in a mention (`@bot new fix it`) starts the fresh task.
pub fn combine<'a>(messages: impl IntoIterator<Item = (&'a str, bool)>) -> Combined {
    let mut parts: Vec<String> = Vec::new();
    let mut reset = false;
    let mut dropped = 0;
    for (text, mentions_bot) in messages {
        let text = text.trim();
        if is_reset_for(text, mentions_bot) {
            dropped += parts.len();
            parts.clear();
            reset = true;
            let rest = text[3..].trim();
            if !rest.is_empty() {
                parts.push(rest.to_string());
            }
        } else if !text.is_empty() {
            parts.push(text.to_string());
        }
    }
    Combined {
        task: parts.join("\n\n"),
        reset,
        dropped,
    }
}

impl Combined {
    /// The text and mention flag to hand to [`decide_message`] so it decides
    /// as for one message: `new <task>` with a mention resets, anything else
    /// without one does not.
    pub fn as_message(&self) -> (String, bool) {
        if self.reset {
            (format!("new {}", self.task), true)
        } else {
            (self.task.clone(), false)
        }
    }
}

/// How many reset conversations [`ConversationLocks`] keeps in memory; past
/// that the oldest is dropped (and may continue its stored run again).
pub const MAX_FORGOTTEN: usize = 1000;

impl ConversationLocks {
    pub fn for_conversation(&self, platform: Platform, id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.locks.lock().unwrap();
        locks.retain(|_, lock| lock.strong_count() > 0);
        let key = (platform, id.to_string());
        if let Some(lock) = locks.get(&key).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        locks.insert(key, Arc::downgrade(&lock));
        lock
    }

    /// The lock of a Discord conversation (channel or thread id).
    #[cfg(test)]
    pub fn for_key(&self, key: u64) -> Arc<tokio::sync::Mutex<()>> {
        self.for_conversation(Platform::DISCORD, &key.to_string())
    }

    /// The store could not forget this conversation's run: ignore it anyway.
    pub fn forget(&self, platform: Platform, id: &str) {
        let key = (platform, id.to_string());
        let mut forgotten = self.forgotten.lock().unwrap();
        if forgotten.contains(&key) {
            return;
        }
        forgotten.push_back(key);
        if forgotten.len() > MAX_FORGOTTEN
            && let Some((platform, id)) = forgotten.pop_front()
        {
            eprintln!(
                "{}: more than {MAX_FORGOTTEN} resets could not be saved; conversation {id}, \
                 the oldest, may continue its stored run again",
                platform.store_name()
            );
        }
    }

    /// Whether the stored run must be ignored (see [`Self::forget`]).
    pub fn is_forgotten(&self, platform: Platform, id: &str) -> bool {
        self.forgotten
            .lock()
            .unwrap()
            .contains(&(platform, id.to_string()))
    }

    /// A run was saved for the conversation, or a later reset deleted its
    /// stored run: the store is right again.
    pub fn saved(&self, platform: Platform, id: &str) {
        self.forgotten
            .lock()
            .unwrap()
            .retain(|(p, i)| !(*p == platform && i == id));
    }
}

impl<T, N: Clone> Batches<T, N> {
    /// Takes the conversation's lock for `item`, batching in a mention-free
    /// channel: when a run holds the lock, the message joins the batch that
    /// waits for it, or starts one. The first message of a batch posts the
    /// note (`post(count)`), waits for the lock and then takes every message
    /// that joined until it got the lock, so a batch is never split; a
    /// message that joins edits the note to the new count (`edit`). At most
    /// [`MAX_WAITING`] messages wait in one batch.
    pub async fn lock_or_batch<P, PF, E, EF>(
        &self,
        platform: Platform,
        id: &str,
        item: T,
        post: P,
        edit: E,
    ) -> Batched<T, N>
    where
        P: FnOnce(usize) -> PF,
        PF: Future<Output = Option<N>>,
        E: Fn(N, usize) -> EF,
        EF: Future<Output = ()>,
    {
        let lock = self.locks.for_conversation(platform, id);
        if let Ok(guard) = lock.clone().try_lock_owned() {
            return Batched::Run {
                guard,
                items: vec![item],
                note: None,
            };
        }
        let key = id.to_string();
        let (batch, first) = {
            let mut batches = self.open.lock().unwrap();
            match batches.get(&key).cloned() {
                Some(batch) => {
                    {
                        let mut items = batch.items.lock().unwrap();
                        if items.len() >= MAX_WAITING {
                            return Batched::Full;
                        }
                        items.push(item);
                    }
                    (batch, false)
                }
                None => {
                    let batch = Arc::new(Batch::<T, N> {
                        items: Mutex::new(vec![item]),
                        note: tokio::sync::Mutex::new((None, 0)),
                    });
                    batches.insert(key.clone(), batch.clone());
                    (batch, true)
                }
            }
        };
        if !first {
            let mut note = batch.note.lock().await;
            batch.show_count(&mut note, &edit).await;
            return Batched::Joined;
        }
        {
            let mut note = batch.note.lock().await;
            *note = (post(1).await, 1);
            batch.show_count(&mut note, &edit).await;
        }
        let guard = lock.lock_owned().await;
        let items = {
            let mut batches = self.open.lock().unwrap();
            if batches
                .get(&key)
                .is_some_and(|open| Arc::ptr_eq(open, &batch))
            {
                batches.remove(&key);
            }
            std::mem::take(&mut *batch.items.lock().unwrap())
        };
        let note = batch.note.lock().await.0.take();
        Batched::Run { guard, items, note }
    }
}

/// What a message that must wait for the conversation's current run is told
/// at once; removed when its own run starts.
pub const QUEUED_NOTE: &str =
    "⏳ Queued behind the current run in this conversation; it starts when that one ends.";

/// At most this many messages wait behind a running run in one
/// conversation; a further one is turned away with [`QUEUE_FULL_NOTE`].
pub const MAX_WAITING: usize = 10;

/// The reply to a message that found the queue full. Echoes nothing.
pub const QUEUE_FULL_NOTE: &str = "Not queued: 10 messages are already waiting in this conversation. Send it again once the current run has finished.";

/// Messages waiting per conversation lock, keyed by the lock's address (an
/// entry exists only while someone waits, so the address cannot be reused
/// under it).
static WAITING: Mutex<Option<HashMap<usize, usize>>> = Mutex::new(None);

/// One waiting message; leaves the count when dropped, also when the wait is
/// cancelled.
struct Waiting(usize);

impl Waiting {
    fn join(key: usize) -> Option<Self> {
        let mut waiting = WAITING.lock().unwrap();
        let count = waiting
            .get_or_insert_with(HashMap::new)
            .entry(key)
            .or_insert(0);
        if *count >= MAX_WAITING {
            return None;
        }
        *count += 1;
        Some(Self(key))
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        let mut waiting = WAITING.lock().unwrap();
        if let Some(map) = waiting.as_mut()
            && let Some(count) = map.get_mut(&self.0)
        {
            *count -= 1;
            if *count == 0 {
                map.remove(&self.0);
            }
        }
    }
}

/// Takes the conversation's lock. When another run holds it, `queued` posts
/// the note first (it returns a handle to remove the note by), then waits.
/// `None` when [`MAX_WAITING`] messages already wait: nothing is posted, the
/// caller says [`QUEUE_FULL_NOTE`].
pub async fn lock_or_queue<N, Fut>(
    lock: &Arc<tokio::sync::Mutex<()>>,
    queued: impl FnOnce() -> Fut,
) -> Option<(tokio::sync::OwnedMutexGuard<()>, Option<N>)>
where
    Fut: Future<Output = Option<N>>,
{
    if let Ok(guard) = lock.clone().try_lock_owned() {
        return Some((guard, None));
    }
    let waiting = Waiting::join(Arc::as_ptr(lock) as usize)?;
    let note = queued().await;
    let guard = lock.clone().lock_owned().await;
    drop(waiting);
    Some((guard, note))
}

/// The platform parts of [`take_turn`]: how one chat says, edits and
/// removes a note. Every note is bot-written, never event text, and reaches
/// the platform as [`Escaped`]: through the platform's own [`Self::escape`].
#[async_trait::async_trait]
pub trait TurnNotes: Sized + Sync {
    const PLATFORM: Platform;
    /// The incoming message a turn answers, and that notes reply to.
    type Message: Clone + Send + Sync;
    /// A posted note, for later edits and its removal.
    type Note: Clone + Send + Sync;
    /// The platform's intake key: the brand of every [`TurnItem`] this
    /// platform answers. Its value can be made only in the platform's
    /// intake module, so only that module can [`admit`] a message.
    type Intake: IntakeKey<Message = Self::Message>;

    /// Bot-written note text escaped as the platform needs: the only way a
    /// note becomes [`Escaped`] ([`Escaped::note`]).
    fn escape(text: &str) -> String;

    /// Posts a note at `at`; the note, when one was posted.
    async fn say(&self, at: &Self::Message, text: &Escaped<Self>) -> Option<Self::Note>;

    /// Posts [`QUEUED_NOTE`] for a message queued on its own.
    async fn say_queued(&self, at: &Self::Message) -> Option<Self::Note> {
        self.say(at, &Escaped::note(QUEUED_NOTE)).await
    }

    /// Replaces a note's text.
    async fn update(&self, at: &Self::Message, note: &Self::Note, text: &Escaped<Self>);

    /// Removes a queued note once its run starts.
    async fn remove(&self, at: &Self::Message, note: &Self::Note);
}

/// One incoming message that passed its platform's intake: the message,
/// its task and whether it mentions the bot. What a batch holds, and what
/// [`Conversations::answer`] and [`take_turn`] take, so a message reaches
/// the answer flow only through intake.
///
/// The proof of intake, branded with the platform's intake key `K`
/// ([`TurnNotes::Intake`]): its fields are private to this module and its
/// only constructor, [`admit`], takes a value of `K`, which only the
/// platform's intake module can make.
pub struct TurnItem<K: IntakeKey> {
    msg: K::Message,
    task: String,
    mentions_bot: bool,
}

impl<K: IntakeKey> TurnItem<K> {
    /// The message, for where it was posted.
    pub fn msg(&self) -> &K::Message {
        &self.msg
    }
}

/// A message's turn in its conversation: see [`take_turn`], its only
/// constructor. [`Conversations::answer_turn`] takes it, so a message is
/// answered only after intake ([`TurnItem`]) and while it holds the
/// conversation's lock.
pub struct Turn<M> {
    guard: tokio::sync::OwnedMutexGuard<()>,
    /// The message to answer: the batch's last.
    msg: M,
    task: String,
    /// Whether the task counts as a mention for the decision.
    mentions_bot: bool,
    /// One message, not a batch.
    single: bool,
}

impl<M> Turn<M> {
    /// The message to answer: the batch's last.
    pub fn msg(&self) -> &M {
        &self.msg
    }

    /// The task: the message's, or the batch's combined.
    pub fn task(&self) -> &str {
        &self.task
    }

    /// Whether the task counts as a mention for the decision.
    pub fn mentions_bot(&self) -> bool {
        self.mentions_bot
    }

    /// One message, not a batch.
    pub fn single(&self) -> bool {
        self.single
    }
}

/// How a conversation's messages wait for its turn: see [`take_turn`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TurnPolicy {
    /// A mention-free route: the messages that arrive during a run are
    /// batched into one task. Otherwise each queues on its own.
    pub batching: bool,
    /// The bot-written reply to a message that finds the queue full;
    /// `None` says nothing.
    pub when_full: Option<&'static str>,
}

/// Waits for the conversation's turn. When `policy.batching`, the messages
/// that arrive during a run are batched into one task
/// ([`Batches::lock_or_batch`]); otherwise each queues on its own with
/// [`QUEUED_NOTE`], removed when its turn comes. A message that finds the
/// queue full is told `policy.when_full`, when given. `None` when nothing
/// more is to be done for this message.
pub async fn take_turn<P: TurnNotes>(
    batches: &Batches<TurnItem<P::Intake>, P::Note>,
    notes: &P,
    id: &str,
    item: TurnItem<P::Intake>,
    policy: TurnPolicy,
) -> Option<Turn<P::Message>> {
    let TurnPolicy {
        batching,
        when_full: full,
    } = policy;
    if !batching {
        let lock = batches.locks.for_conversation(P::PLATFORM, id);
        let Some((guard, queued)) = lock_or_queue(&lock, || notes.say_queued(&item.msg)).await
        else {
            if let Some(text) = full {
                notes.say(&item.msg, &Escaped::note(text)).await;
            }
            return None;
        };
        if let Some(note) = queued {
            notes.remove(&item.msg, &note).await;
        }
        return Some(Turn {
            guard,
            msg: item.msg,
            task: item.task,
            mentions_bot: item.mentions_bot,
            single: true,
        });
    }
    let place = item.msg.clone();
    let batched = batches
        .lock_or_batch(
            P::PLATFORM,
            id,
            item,
            |count| {
                let place = &place;
                async move { notes.say(place, &Escaped::note(&batch_note(count))).await }
            },
            |note: P::Note, count| {
                let place = &place;
                async move {
                    notes
                        .update(place, &note, &Escaped::note(&batch_note(count)))
                        .await
                }
            },
        )
        .await;
    let (guard, mut items, note) = match batched {
        Batched::Run { guard, items, note } => (guard, items, note),
        Batched::Joined => return None,
        Batched::Full => {
            if let Some(text) = full {
                notes.say(&place, &Escaped::note(text)).await;
            }
            return None;
        }
    };
    if let Some(note) = note {
        notes.remove(&place, &note).await;
    }
    if items.len() == 1 {
        let item = items.pop()?;
        return Some(Turn {
            guard,
            msg: item.msg,
            task: item.task,
            mentions_bot: item.mentions_bot,
            single: true,
        });
    }
    let combined = combine(items.iter().map(|i| (i.task.as_str(), i.mentions_bot)));
    let last = items.pop()?;
    if combined.dropped > 0 {
        notes
            .say(
                &last.msg,
                &Escaped::note(&dropped_by_new_note(combined.dropped)),
            )
            .await;
    }
    let (task, mentions_bot) = combined.as_message();
    Some(Turn {
        guard,
        msg: last.msg,
        task,
        mentions_bot,
        single: false,
    })
}

/// What the queued note becomes when it cannot be deleted.
pub const QUEUED_NOTE_STARTED: &str = "Was queued behind an earlier run; it has started.";

/// Removes the queued note once its run starts: `delete` it, else `edit` it
/// to [`QUEUED_NOTE_STARTED`]; a failure of both is logged.
pub async fn remove_queued_note<D, E>(platform: Platform, delete: D, edit: impl FnOnce() -> E)
where
    D: Future<Output = anyhow::Result<()>>,
    E: Future<Output = anyhow::Result<()>>,
{
    let Err(err) = delete.await else { return };
    let name = platform.store_name();
    eprintln!("{name}: could not remove the queued note: {err:#}");
    if let Err(err) = edit().await {
        eprintln!("{name}: could not update the queued note either: {err:#}");
    }
}

#[cfg(test)]
mod tests;
