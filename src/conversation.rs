//! What a chat mention becomes, independent of the chat platform: start a
//! run, continue one, reset the conversation, or refuse. Discord and Slack
//! adapters both call this; they own only how messages arrive and are shown.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use crate::config::{ChannelRoute, Config, ConversationMode, ExecutorKind};
use crate::executor::Job;
use crate::followup;
use crate::store::{Conversation, Store, valid_reference};

/// The chat platform a conversation runs on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Platform {
    Discord,
    Slack,
    Cookout,
}

impl Platform {
    /// The `platform` column in the store.
    pub fn store_name(self) -> &'static str {
        match self {
            Platform::Discord => "discord",
            Platform::Slack => "slack",
            Platform::Cookout => "cookout",
        }
    }

    fn title_prefix(self) -> &'static str {
        match self {
            Platform::Discord => "Discord",
            Platform::Slack => "Slack",
            Platform::Cookout => "cookout",
        }
    }

    /// Follow-ups (`FOLLOW_UP_IN`) are delivered on Discord only (Slack adds
    /// its own paragraph; cookout has none yet).
    pub fn supports_follow_ups(self) -> bool {
        self == Platform::Discord
    }
}

/// What the shared code needs to know about a configured channel.
pub trait Route {
    fn project(&self) -> &Path;
    fn executor(&self) -> ExecutorKind;
    fn worktree(&self) -> Option<&str>;
    fn conversation(&self) -> ConversationMode;
}

impl Route for ChannelRoute {
    fn project(&self) -> &Path {
        &self.project
    }
    fn executor(&self) -> ExecutorKind {
        self.executor
    }
    fn worktree(&self) -> Option<&str> {
        self.worktree.as_deref()
    }
    fn conversation(&self) -> ConversationMode {
        self.conversation
    }
}

/// What a platform knows about an incoming message, before routing. Holds no
/// text: only what the intake decision needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Incoming {
    pub allowlisted: bool,
    pub from_bot: bool,
    /// An ordinary message or a reply; not a join, a pin, a thread-created
    /// notice, an edit or any other system or subtype message.
    pub ordinary: bool,
    pub mentions_bot: bool,
    /// Whether the text (mention removed) is empty after trimming.
    pub empty: bool,
    /// Whether the text starts with `//`: a note not meant for the bot.
    pub note: bool,
}

impl Incoming {
    /// Fills `empty` and `note` from the text (mention removed). The text
    /// itself is not kept.
    pub fn new(
        allowlisted: bool,
        from_bot: bool,
        ordinary: bool,
        mentions_bot: bool,
        text: &str,
    ) -> Self {
        let text = text.trim_start();
        Self {
            allowlisted,
            from_bot,
            ordinary,
            mentions_bot,
            empty: text.is_empty(),
            note: text.starts_with("//"),
        }
    }
}

/// Why a message is dropped. Carries no message text, so neither does any
/// log line built from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ignore {
    FromABot,
    NotAllowlisted,
    NotOrdinary,
    /// A plain message where the route needs a mention, or with no route.
    NoMention,
    Empty,
    Note,
}

/// Whether a message in a channel is a task. `require_mention` is the
/// route's setting, `None` when the channel (and its parent) has no route:
/// there only a mention counts, for auto-registration.
///
/// A message whose text (mention removed) starts with `//` is a note for
/// people and never a task, mention or not. Otherwise a mention counts as
/// today; without one, in a route with `require_mention = false`, every
/// ordinary, non-empty message from an allowlisted human counts.
pub fn intake(message: Incoming, require_mention: Option<bool>) -> Result<(), Ignore> {
    if message.from_bot {
        return Err(Ignore::FromABot);
    }
    if !message.allowlisted {
        return Err(Ignore::NotAllowlisted);
    }
    if !message.ordinary {
        return Err(Ignore::NotOrdinary);
    }
    // A note for people, also when it mentions the bot.
    if message.note {
        return Err(Ignore::Note);
    }
    if message.mentions_bot {
        return Ok(());
    }
    if require_mention != Some(false) {
        return Err(Ignore::NoMention);
    }
    if message.empty {
        return Err(Ignore::Empty);
    }
    Ok(())
}

/// Whether a message resets the conversation. With a mention, the first
/// word `new` does (`@bot new <task>`); without one, only a message that is
/// exactly `new`, so a sentence that begins with "new" stays a task.
pub fn is_reset_for(task: &str, mentions_bot: bool) -> bool {
    if mentions_bot {
        is_reset(task)
    } else {
        task.trim().eq_ignore_ascii_case("new")
    }
}

/// Whether a message is the `unregister` command: only with a mention.
pub fn is_unregister_for(task: &str, mentions_bot: bool) -> bool {
    mentions_bot && crate::register::is_unregister(task)
}

#[derive(Debug, PartialEq, Eq)]
pub enum Decision {
    Run {
        task: String,
        continuation: Option<Conversation>,
        reset: bool,
    },
    Reset,
    Refuse(&'static str),
}

/// Whether the task starts with the word `new` (any case).
pub fn is_reset(task: &str) -> bool {
    task.split_whitespace()
        .next()
        .is_some_and(|word| word.eq_ignore_ascii_case("new"))
}

/// Decides what a mention becomes. `reply` is a run the platform found in
/// the message the user answered (Discord only); `stored` is the
/// conversation's run from the store, already filtered to this project.
#[cfg(test)]
pub fn decide(
    route: &impl Route,
    task: &str,
    reply: Option<&Conversation>,
    stored: Option<&Conversation>,
) -> Decision {
    decide_message(route, task, true, reply, stored)
}

/// [`decide`] for a message that may not mention the bot: without a
/// mention, only the whole message `new` resets (see [`is_reset_for`]).
pub fn decide_message(
    route: &impl Route,
    task: &str,
    mentions_bot: bool,
    reply: Option<&Conversation>,
    stored: Option<&Conversation>,
) -> Decision {
    let reset = is_reset_for(task, mentions_bot);
    let task = if reset {
        task.trim_start()[3..].trim()
    } else {
        task.trim()
    };
    if task.is_empty() {
        return if reset {
            Decision::Reset
        } else {
            Decision::Refuse("Mention me together with a task.")
        };
    }
    let continuation = if reset {
        None
    } else {
        reply
            .or_else(|| {
                (route.conversation() == ConversationMode::Continue)
                    .then_some(stored)
                    .flatten()
            })
            .cloned()
    };
    if let Some(run) = &continuation {
        if !valid_reference(&run.reference) {
            return Decision::Refuse("Invalid conversation reference. Send @bot new <task>.");
        }
        if run.executor != route.executor() {
            return Decision::Refuse(
                "That run uses a different executor from this channel. Send @bot new <task>.",
            );
        }
    }
    Decision::Run {
        task: task.to_string(),
        continuation,
        reset,
    }
}

/// The job for a decided run. A new run gets the prompt template (and, where
/// the platform delivers follow-ups and they are on, the follow-up paragraph)
/// and the route's worktree; a continued run gets the bare task.
pub fn job_for(
    config: &Config,
    route: &impl Route,
    task: &str,
    continuation: Option<Conversation>,
    platform: Platform,
) -> Job {
    let continuing = continuation.is_some();
    Job {
        project: route.project().to_path_buf(),
        prompt: if continuing {
            task.to_string()
        } else if config.follow_ups.enabled && platform.supports_follow_ups() {
            format!(
                "{}\n\n{}",
                config.render_prompt(task),
                followup::prompt_paragraph(&config.follow_ups)
            )
        } else {
            config.render_prompt(task)
        },
        title: title_for(platform, task),
        worktree: if continuing {
            None
        } else {
            route.worktree().map(str::to_string)
        },
        continue_from: continuation.map(|run| run.reference),
    }
}

/// A short title for the run: the task's first line, cut to 60 characters.
pub fn title_for(platform: Platform, task: &str) -> String {
    let first = task.lines().next().unwrap_or("").trim();
    let mut title: String = first.chars().take(60).collect();
    if first.chars().count() > 60 {
        title.push('…');
    }
    format!("{}: {title}", platform.title_prefix())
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
        self.for_conversation(Platform::Discord, &key.to_string())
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
/// removes a note. Every text passed in is bot-written, never event text:
/// an implementation may post it as it is, after the platform's escaping.
#[async_trait::async_trait]
pub trait TurnNotes: Sync {
    const PLATFORM: Platform;
    /// The incoming message a turn answers, and that notes reply to.
    type Message: Clone + Send + Sync;
    /// A posted note, for later edits and its removal.
    type Note: Clone + Send + Sync;

    /// Posts bot-written `text` at `at`; the note, when one was posted.
    async fn say(&self, at: &Self::Message, text: &str) -> Option<Self::Note>;

    /// Posts [`QUEUED_NOTE`] for a message queued on its own.
    async fn say_queued(&self, at: &Self::Message) -> Option<Self::Note> {
        self.say(at, QUEUED_NOTE).await
    }

    /// Replaces a note's text.
    async fn update(&self, at: &Self::Message, note: &Self::Note, text: &str);

    /// Removes a queued note once its run starts.
    async fn remove(&self, at: &Self::Message, note: &Self::Note);
}

/// One incoming message: the message, its task and whether it mentions the
/// bot. What a batch holds.
#[derive(Debug, Clone)]
pub struct TurnItem<M> {
    pub msg: M,
    pub task: String,
    pub mentions_bot: bool,
}

/// A message's turn in its conversation: see [`take_turn`].
pub struct Turn<M> {
    pub guard: tokio::sync::OwnedMutexGuard<()>,
    /// The message to answer: the batch's last.
    pub msg: M,
    pub task: String,
    /// Whether the task counts as a mention for the decision.
    pub mentions_bot: bool,
    /// One message, not a batch.
    pub single: bool,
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
    batches: &Batches<TurnItem<P::Message>, P::Note>,
    notes: &P,
    id: &str,
    item: TurnItem<P::Message>,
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
                notes.say(&item.msg, text).await;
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
                async move { notes.say(place, &batch_note(count)).await }
            },
            |note: P::Note, count| {
                let place = &place;
                async move { notes.update(place, &note, &batch_note(count)).await }
            },
        )
        .await;
    let (guard, mut items, note) = match batched {
        Batched::Run { guard, items, note } => (guard, items, note),
        Batched::Joined => return None,
        Batched::Full => {
            if let Some(text) = full {
                notes.say(&place, text).await;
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
            .say(&last.msg, &dropped_by_new_note(combined.dropped))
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

/// Short notes for the answer's status line.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct StatusNotes {
    /// `new` dropped a stored run: say so, as `new` can start an ordinary
    /// sentence ("New tests fail…").
    pub new_conversation: bool,
    /// A store write failed: the next message may not continue this run.
    pub not_saved: bool,
    /// The store is not open: no conversation memory, so this run started
    /// fresh unless it continues the run of a replied-to answer.
    pub memory_off: bool,
}

pub const NEW_CONVERSATION_NOTE: &str = "started a new conversation";
pub const NOT_SAVED_NOTE: &str = "⚠️ could not save this conversation";
pub const MEMORY_OFF_NOTE: &str = "⚠️ conversation memory is unavailable";

impl StatusNotes {
    /// ` · note` for each note, to append to a status or footer line.
    pub fn suffix(&self) -> String {
        let mut out = String::new();
        if self.new_conversation {
            out.push_str(&format!(" · {NEW_CONVERSATION_NOTE}"));
        }
        if self.not_saved {
            out.push_str(&format!(" · {NOT_SAVED_NOTE}"));
        }
        if self.memory_off {
            out.push_str(&format!(" · {MEMORY_OFF_NOTE}"));
        }
        out
    }
}

/// The reply to `@bot new` alone when the stored run could not be deleted.
pub const FORGOTTEN_NOT_SAVED: &str = "Conversation forgotten until the bot restarts (⚠️ could not save that). Mention me with a task to start a new run.";

/// Refusal for a reply that names a run the store knows under another project.
pub const OTHER_PROJECT: &str =
    "That run belongs to another project. Send @bot new <task> to start fresh here.";

/// A run named in a message the user replied to may be continued only if the
/// store does not know it under another project (the channel's project
/// changed since, or the message was forwarded from another channel).
/// Without a store (it could not be opened) the run is continued, as before
/// the store existed.
pub fn check_reply(
    store: &Store,
    platform: Platform,
    run: Conversation,
    project: &Path,
) -> anyhow::Result<Result<Conversation, &'static str>> {
    if !store.is_open() {
        return Ok(Ok(run));
    }
    let projects: Vec<PathBuf> = store.run_projects(platform.store_name(), &run.reference)?;
    Ok(if projects.iter().any(|known| known != project) {
        Err(OTHER_PROJECT)
    } else {
        Ok(run)
    })
}

/// The folder name of a project, for status lines.
pub fn project_name(project: &Path) -> String {
    project
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| project.display().to_string())
}

/// `m:ss`, or `h:mm:ss` from an hour on.
pub fn clock(elapsed: Duration) -> String {
    let secs = elapsed.as_secs();
    let (h, m, s) = (secs / 3600, secs / 60 % 60, secs % 60);
    if h > 0 {
        format!("{h}:{m:02}:{s:02}")
    } else {
        format!("{m}:{s:02}")
    }
}

/// Whitespace collapsed to single spaces, cut to 300 characters.
pub fn one_line(text: &str) -> String {
    const MAX: usize = 300;
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if flat.chars().count() > MAX {
        let mut cut: String = flat.chars().take(MAX).collect();
        cut.push('…');
        cut
    } else {
        flat
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reset_markers_are_bounded_and_dropped_when_the_store_is_right_again() {
        let locks = ConversationLocks::default();
        locks.forget(Platform::Discord, "1");
        locks.forget(Platform::Discord, "1");
        assert!(locks.is_forgotten(Platform::Discord, "1"));
        assert!(!locks.is_forgotten(Platform::Slack, "1"));
        // A later reset that the store saved drops the marker.
        locks.saved(Platform::Discord, "1");
        assert!(!locks.is_forgotten(Platform::Discord, "1"));

        for id in 0..=MAX_FORGOTTEN {
            locks.forget(Platform::Slack, &id.to_string());
        }
        // The oldest is dropped first.
        assert!(!locks.is_forgotten(Platform::Slack, "0"));
        assert!(locks.is_forgotten(Platform::Slack, "1"));
        assert!(locks.is_forgotten(Platform::Slack, &MAX_FORGOTTEN.to_string()));
        assert_eq!(locks.forgotten.lock().unwrap().len(), MAX_FORGOTTEN);
    }

    #[test]
    fn locks_of_different_platforms_with_the_same_id_are_separate() {
        let locks = ConversationLocks::default();
        let discord = locks.for_key(10);
        let slack = locks.for_conversation(Platform::Slack, "10");
        assert!(!Arc::ptr_eq(&discord, &slack));
        assert!(Arc::ptr_eq(
            &discord,
            &locks.for_conversation(Platform::Discord, "10")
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
            Platform::Discord,
            async { anyhow::bail!("missing permissions") },
            || async {
                *edited.lock().unwrap() = Some(QUEUED_NOTE_STARTED);
                Ok(())
            },
        )
        .await;
        assert_eq!(*edited.lock().unwrap(), Some(QUEUED_NOTE_STARTED));
        // Deleted: no edit. Both failing: logged, no panic.
        remove_queued_note(Platform::Slack, async { Ok(()) }, || async {
            panic!("no edit after a delete")
        })
        .await;
        remove_queued_note(Platform::Slack, async { anyhow::bail!("gone") }, || async {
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
    ) -> tokio::task::JoinHandle<Option<(tokio::sync::OwnedMutexGuard<()>, Vec<&'static str>)>>
    {
        let (batches, chat) = (batches.clone(), chat.clone());
        tokio::spawn(async move {
            let chat2 = chat.clone();
            match batches
                .lock_or_batch(
                    Platform::Slack,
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
        let job = job_for(&config, &route, &task, continuation, Platform::Slack);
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
                Platform::Slack,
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
                Platform::Slack,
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
                        Platform::Slack,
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

    #[async_trait::async_trait]
    impl TurnNotes for FakeNotes {
        const PLATFORM: Platform = Platform::Slack;
        type Message = &'static str;
        type Note = usize;

        async fn say(&self, at: &&'static str, text: &str) -> Option<usize> {
            self.log.lock().unwrap().push(format!("say {at}: {text}"));
            let mut posted = self.posted.lock().unwrap();
            *posted += 1;
            Some(*posted)
        }

        async fn update(&self, at: &&'static str, note: &usize, text: &str) {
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
        assert_eq!(notes.say(&"first", "hello").await, Some(1));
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
        batches: Arc<Batches<TurnItem<&'static str>, usize>>,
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
                let item = TurnItem {
                    msg,
                    task: msg.to_string(),
                    mentions_bot,
                };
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
                .for_conversation(Platform::Slack, "C")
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
        assert!(!locks.is_forgotten(Platform::Slack, "C1"));
        locks.forget(Platform::Slack, "C1");
        assert!(locks.is_forgotten(Platform::Slack, "C1"));
        assert!(!locks.is_forgotten(Platform::Discord, "C1"));
        locks.saved(Platform::Slack, "C1");
        assert!(!locks.is_forgotten(Platform::Slack, "C1"));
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
        assert!(is_unregister_for("unregister", true));
        // Without one: only the whole message `new`; a sentence that begins
        // with a command word stays a task; `unregister` never counts.
        assert!(is_reset_for("  New ", false));
        assert!(!is_reset_for("new tests are failing", false));
        assert!(!is_unregister_for("unregister", false));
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
        let checked = check_reply(&store, Platform::Discord, old_run.clone(), &b).unwrap();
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
            check_reply(&store, Platform::Discord, old_run.clone(), &a).unwrap(),
            Ok(old_run)
        );
        let unknown = Conversation {
            executor: ExecutorKind::T3,
            reference: "thread-x".into(),
        };
        assert_eq!(
            check_reply(&store, Platform::Discord, unknown.clone(), &b).unwrap(),
            Ok(unknown)
        );
    }

    #[test]
    fn titles_name_the_platform() {
        assert_eq!(title_for(Platform::Slack, "fix it\nmore"), "Slack: fix it");
        assert_eq!(title_for(Platform::Discord, "fix it"), "Discord: fix it");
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
        let checked = check_reply(&store, Platform::Discord, named.clone(), &route.project);
        assert_eq!(checked.unwrap(), Ok(named.clone()));
        assert!(matches!(
            decide(&route, "go on", Some(&named), None),
            Decision::Run { continuation: Some(run), .. } if run == named
        ));
    }
}
