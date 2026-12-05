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
mod tests;
