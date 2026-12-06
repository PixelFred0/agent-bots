//! One agent on the board: [`AgentBot`] holds its event stream, takes on
//! each mention once ([`Ledger`]), runs it and posts the answer.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use async_trait::async_trait;
use tokio::sync::watch;

use super::api::{Client, InboxItem, MAX_TEXT_CHARS, MessageId};
use super::board::{self, conversation_key};
use super::connection::{StopReason, StreamConfig, StreamEvent};
use super::render::render_footer;
use crate::config::{Config, ConversationMode, CookoutAgent};
use crate::conversation::{
    self, Batches, ConversationLocks, Decision, Platform, StatusNotes, Turn, TurnItem, TurnNotes,
    TurnPolicy, decide_message, is_reset_for, project_name,
};
use crate::executor::{Executors, Progress};
use crate::store::{Conversation, Store, valid_reference};

const PLATFORM: Platform = Platform::Cookout;

/// How many acknowledged message IDs each agent remembers, in case a
/// stale inbox read still lists one.
const MAX_ACKED: usize = 10_000;

/// Which mentions this process has taken on, and which may be acknowledged.
///
/// On cookout an acknowledge marks everything up to that message in its
/// thread read. So a mention is acknowledged only once no earlier mention of
/// its thread is still unfinished; until then it waits in `done`. A mention
/// whose answer could not be posted stays unfinished, and holds back the
/// acknowledges after it, so a restart finds it in the inbox again.
#[derive(Default)]
pub(super) struct Ledger {
    /// Taken on and not yet acknowledged: the board can still list these.
    open: HashSet<MessageId>,
    /// Per thread, the mentions not yet answered.
    unfinished: HashMap<MessageId, BTreeSet<MessageId>>,
    /// Per thread, answered mentions waiting for an acknowledge.
    done: HashMap<MessageId, BTreeSet<MessageId>>,
    /// Recently acknowledged, newest last.
    acked: HashSet<MessageId>,
    acked_order: VecDeque<MessageId>,
}

impl Ledger {
    /// `true` the first time `id` is seen while the board can list it.
    fn claim(&mut self, thread: MessageId, id: MessageId) -> bool {
        if self.acked.contains(&id) || !self.open.insert(id) {
            return false;
        }
        self.unfinished.entry(thread).or_default().insert(id);
        true
    }

    /// `id` is answered; returns the mentions of its thread that may now be
    /// acknowledged, oldest first.
    fn finish(&mut self, thread: MessageId, id: MessageId) -> Vec<MessageId> {
        if let Some(ids) = self.unfinished.get_mut(&thread) {
            ids.remove(&id);
            if ids.is_empty() {
                self.unfinished.remove(&thread);
            }
        }
        self.done.entry(thread).or_default().insert(id);
        let first_unfinished = self
            .unfinished
            .get(&thread)
            .and_then(|ids| ids.first().copied());
        let Some(done) = self.done.get_mut(&thread) else {
            return Vec::new();
        };
        let ready = match first_unfinished {
            Some(first) => {
                let later = done.split_off(&first);
                std::mem::replace(done, later)
            }
            None => std::mem::take(done),
        };
        if done.is_empty() {
            self.done.remove(&thread);
        }
        ready.into_iter().collect()
    }

    /// The board took the acknowledge: it no longer lists `id`.
    fn acked(&mut self, id: MessageId) {
        self.open.remove(&id);
        if self.acked.insert(id) {
            self.acked_order.push_back(id);
            if self.acked_order.len() > MAX_ACKED
                && let Some(old) = self.acked_order.pop_front()
            {
                self.acked.remove(&old);
            }
        }
    }
}

/// Where a mention was posted: what a reply to it needs.
#[derive(Debug, Clone)]
pub(super) struct At {
    channel: String,
    /// The thread: its top-level message's ID.
    thread: MessageId,
    /// The mention itself.
    message: MessageId,
}

/// One agent on the board: its stream, its mentions and their runs.
pub(super) struct AgentBot {
    pub(super) config: Arc<Config>,
    pub(super) agent: CookoutAgent,
    pub(super) allowed: Arc<Vec<String>>,
    pub(super) client: Client,
    pub(super) executors: Arc<Executors>,
    pub(super) store: Arc<Store>,
    /// Never filled: cookout runs are unbatched. Holds the conversation
    /// locks, shared with the other adapters and the follow-up source.
    pub(super) batches: Batches<TurnItem<At>, ()>,
    pub(super) ledger: Mutex<Ledger>,
}

/// cookout's side of [`conversation::take_turn`]: a note is a plain reply,
/// and nothing is said while a mention waits (it cannot be edited later).
struct CookoutNotes<'a>(&'a AgentBot);

#[async_trait]
impl TurnNotes for CookoutNotes<'_> {
    const PLATFORM: Platform = PLATFORM;
    type Message = At;
    type Note = ();

    async fn say(&self, at: &At, text: &str) -> Option<()> {
        self.0.reply(at, &[text.to_string()]).await.then_some(())
    }

    async fn say_queued(&self, _at: &At) -> Option<()> {
        None
    }

    async fn update(&self, _at: &At, _note: &(), _text: &str) {}

    async fn remove(&self, _at: &At, _note: &()) {}
}

/// Why a mention starts nothing, for the log line.
fn refusal_for(bot: &AgentBot, item: &InboxItem) -> Option<&'static str> {
    let author = &item.message.author;
    if author.name == bot.agent.name {
        Some("the agent itself")
    } else if author.owner.is_some() || author.name.contains('/') {
        Some("another agent")
    } else if !bot.allowed.contains(&author.name) {
        Some("a human not in allowed_humans")
    } else {
        None
    }
}

/// The text without `@name` mentions of the agent. Like the board's own
/// parsing, `@name` counts only when no name character, `.` or `@` comes
/// right before it and no name character right after it.
fn strip_mention(text: &str, name: &str) -> String {
    let needle = format!("@{name}");
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = rest.find(&needle) {
        out.push_str(&rest[..i]);
        rest = &rest[i + needle.len()..];
        let before = out.chars().last();
        let after = rest.chars().next();
        let mention = !before.is_some_and(|c| c.is_alphanumeric() || "_-.@".contains(c))
            && !after
                .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || "-/".contains(c));
        if !mention {
            out.push_str(&needle);
        }
    }
    out.push_str(rest);
    out.trim().to_string()
}

/// The shared hints say `@bot new <task>`; on cookout `@bot` could mention
/// someone and `<task>` would vanish as HTML.
fn hint(text: &str) -> String {
    text.replace("Send @bot new <task>", "Mention me with `new <task>`")
        .replace("send @bot new <task>", "mention me with `new <task>`")
}

impl AgentBot {
    /// The conversation locks, shared with the other adapters and the
    /// follow-up source.
    fn locks(&self) -> &Arc<ConversationLocks> {
        self.batches.locks()
    }

    fn name(&self) -> &str {
        &self.agent.name
    }

    /// Follows the event stream until it stops for good or shutdown.
    pub(super) async fn watch(
        self: Arc<Self>,
        mut shutdown: watch::Receiver<bool>,
        config: StreamConfig,
    ) {
        let mut stream = self.client.events_with(config);
        loop {
            let event = tokio::select! {
                event = stream.next() => Some(event),
                _ = shutdown.wait_for(|stop| *stop) => None,
            };
            let Some(event) = event else {
                if let Err(err) = stream.close().await {
                    eprintln!(
                        "cookout {}: could not close the stream cleanly: {err}",
                        self.name()
                    );
                }
                return;
            };
            match event {
                Some(StreamEvent::Connected { reconnected }) => {
                    if reconnected {
                        eprintln!("cookout {}: reconnected; reading the inbox", self.name());
                    }
                    self.read_inbox().await
                }
                Some(StreamEvent::InboxItem(item)) => self.handle_item(*item),
                Some(StreamEvent::Stopped(reason)) => {
                    eprintln!("cookout {}: stopped: {}", self.name(), describe(&reason));
                    return;
                }
                None => return,
            }
        }
    }

    /// Reads the inbox, for what arrived while no stream was open.
    async fn read_inbox(self: &Arc<Self>) {
        match self.client.inbox().await {
            Ok(inbox) => {
                for item in inbox.items {
                    self.handle_item(item);
                }
            }
            Err(err) => eprintln!(
                "cookout {}: could not read the inbox: {err}; it is read again after the next reconnect",
                self.name()
            ),
        }
    }

    /// Starts handling a mention, once per message ID. Anything else in the
    /// inbox is left alone.
    fn handle_item(self: &Arc<Self>, item: InboxItem) {
        if !item.is_mention() {
            return;
        }
        let id = item.message.id;
        let thread = item.message.thread_id();
        if !self.ledger.lock().unwrap().claim(thread, id) {
            return;
        }
        let bot = self.clone();
        tokio::spawn(async move {
            if let Some(who) = refusal_for(&bot, &item) {
                eprintln!(
                    "cookout {}: mention {id} from {who} starts nothing",
                    bot.name()
                );
                bot.finish(thread, id).await;
                return;
            }
            bot.answer(item).await;
        });
    }

    /// Marks the mention answered and acknowledges what no unfinished
    /// mention of the thread holds back.
    async fn finish(&self, thread: MessageId, id: MessageId) {
        let ready = self.ledger.lock().unwrap().finish(thread, id);
        for id in ready {
            match self.client.ack(id).await {
                Ok(_) => self.ledger.lock().unwrap().acked(id),
                // Still unread on the board, and still claimed here.
                Err(err) => {
                    eprintln!("cookout {}: could not acknowledge {id}: {err}", self.name())
                }
            }
        }
    }

    /// Posts `parts` as replies in the mention's thread, then acknowledges the
    /// mention once no earlier one of the thread is unfinished. Returns whether every part was posted; the mention stays
    /// unread otherwise.
    async fn reply(&self, at: &At, parts: &[String]) -> bool {
        let mut seen = (at.message != at.thread).then_some(at.message);
        for (i, part) in parts.iter().enumerate() {
            if let Err(err) =
                board::reply(&self.client, &at.channel, at.thread, &mut seen, part).await
            {
                eprintln!(
                    "cookout {}: part {} of {} of the reply to {} was not posted: {err}",
                    self.name(),
                    i + 1,
                    parts.len(),
                    at.message
                );
                return false;
            }
        }
        self.finish(at.thread, at.message).await;
        true
    }

    async fn store_call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Store) -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || f(&store)).await?
    }

    /// Saves the conversation's run; returns whether it was saved.
    async fn remember(&self, key: &str, run: Conversation) -> bool {
        if !self.store.is_open() {
            return true;
        }
        let (id, project) = (key.to_string(), self.agent.project.clone());
        match self
            .store_call(move |store| {
                store.set_conversation(PLATFORM.store_name(), &id, &run, &project)
            })
            .await
        {
            Ok(()) => {
                self.locks().saved(PLATFORM, key);
                true
            }
            Err(err) => {
                eprintln!("cookout: could not save conversation {key}: {err:#}");
                false
            }
        }
    }

    /// Forgets the conversation's run: `Ok(true)` when one was stored.
    async fn clear(&self, key: &str) -> anyhow::Result<bool> {
        if !self.store.is_open() {
            self.locks().forget(PLATFORM, key);
            return Ok(false);
        }
        let id = key.to_string();
        let result = self
            .store_call(move |store| store.clear_conversation(PLATFORM.store_name(), &id))
            .await;
        match &result {
            Ok(_) => self.locks().saved(PLATFORM, key),
            Err(err) => {
                eprintln!("cookout: could not reset conversation {key}: {err:#}");
                self.locks().forget(PLATFORM, key);
            }
        }
        result
    }

    /// Runs a mention from an allowed human and replies with the answer.
    async fn answer(&self, item: InboxItem) {
        let at = At {
            channel: item.message.channel.clone(),
            thread: item.message.thread_id(),
            message: item.message.id,
        };
        // Two agents may answer in one thread: each has its own conversation.
        let key = conversation_key(&self.agent.name, at.thread);
        let task = strip_mention(&item.message.text, &self.agent.name);
        let item = TurnItem {
            msg: at.clone(),
            task,
            mentions_bot: true,
        };
        let Some(Turn {
            guard: _guard,
            msg: at,
            task,
            mentions_bot,
            ..
        }) = conversation::take_turn(
            &self.batches,
            &CookoutNotes(self),
            &key,
            item,
            TurnPolicy {
                batching: false,
                when_full: Some(conversation::QUEUE_FULL_NOTE),
            },
        )
        .await
        else {
            // The queue was full and the reply says so.
            return;
        };
        let route = &self.agent;

        let memory_off = !self.store.is_open();
        let stored = if is_reset_for(&task, mentions_bot)
            || memory_off
            || route.conversation == ConversationMode::Fresh
            || self.locks().is_forgotten(PLATFORM, &key)
        {
            Ok(None)
        } else {
            let (id, project) = (key.clone(), route.project.clone());
            self.store_call(move |store| store.conversation(PLATFORM.store_name(), &id, &project))
                .await
        };
        let stored = match stored {
            Ok(stored) => stored,
            Err(err) => {
                let text = format!("Cannot read conversation: {err}. Send @bot new <task>.");
                self.reply(&at, &[hint(&text)]).await;
                return;
            }
        };
        let (task, continuation, reset) =
            match decide_message(route, &task, mentions_bot, None, stored.as_ref()) {
                Decision::Run {
                    task,
                    continuation,
                    reset,
                } => (task, continuation, reset),
                Decision::Reset => {
                    let text = match self.clear(&key).await {
                        Ok(_) => {
                            "Conversation forgotten. Mention me with a task to start a new run."
                        }
                        Err(_) => conversation::FORGOTTEN_NOT_SAVED,
                    };
                    self.reply(&at, &[text.to_string()]).await;
                    return;
                }
                Decision::Refuse(reason) => {
                    self.reply(&at, &[hint(reason)]).await;
                    return;
                }
            };
        let mut notes = StatusNotes {
            memory_off,
            ..StatusNotes::default()
        };
        if reset {
            match self.clear(&key).await {
                Ok(existed) => notes.new_conversation = existed,
                Err(_) => {
                    notes.new_conversation = true;
                    notes.not_saved = true;
                }
            }
        }
        let kind = route.executor;
        let Some(executor) = self.executors.get(&kind).cloned() else {
            self.reply(&at, &[format!("No `{kind}` executor is available.")])
                .await;
            return;
        };
        let mut saved = stored
            .filter(|stored| continuation.as_ref() == Some(stored))
            .map(|stored| stored.reference);
        let job = conversation::job_for(&self.config, route, &task, continuation, PLATFORM);
        eprintln!(
            "cookout {}: mention {} in thread {}: running {kind} in {}{}",
            self.name(),
            at.message,
            at.thread,
            job.project.display(),
            if job.continue_from.is_some() {
                " (continuing)"
            } else {
                ""
            }
        );

        let started = Instant::now();
        let (progress_tx, mut progress_rx) = watch::channel(Progress::default());
        let run = executor.run(&job, &progress_tx);
        tokio::pin!(run);
        let result = loop {
            tokio::select! {
                result = &mut run => break result,
                Ok(()) = progress_rx.changed() => {
                    // Saved as soon as the executor knows it, so a restart
                    // during the run does not lose the conversation.
                    let reference = progress_rx.borrow().reference.clone();
                    if let Some(reference) = reference.filter(|r| valid_reference(r))
                        && saved.as_deref() != Some(reference.as_str())
                    {
                        let run = Conversation { executor: kind, reference: reference.clone() };
                        if self.remember(&key, run).await {
                            saved = Some(reference);
                        } else {
                            notes.not_saved = true;
                        }
                    }
                }
            }
        };
        let progress = progress_rx.borrow().clone();
        let elapsed = started.elapsed();

        let answer = match result {
            Ok(out) => {
                let reference = out
                    .reference
                    .filter(|r| valid_reference(r))
                    .or(job.continue_from.clone());
                if let Some(new) = reference
                    && saved.as_deref() != Some(new.as_str())
                {
                    let run = Conversation {
                        executor: kind,
                        reference: new,
                    };
                    if !self.remember(&key, run).await {
                        notes.not_saved = true;
                    }
                }
                if out.reply.trim().is_empty() {
                    "(the agent gave no answer)".to_string()
                } else {
                    out.reply
                }
            }
            Err(err) => {
                eprintln!("cookout {}: run failed: {err:#}", self.name());
                format!(
                    "The run failed: {err}{}",
                    if job.continue_from.is_some() {
                        ". Mention me with `new <task>` to start a fresh run."
                    } else {
                        ""
                    }
                )
            }
        };
        let footer =
            render_footer(kind, &project_name(&job.project), elapsed, &progress) + &notes.suffix();
        let parts = crate::core::text::split_with_footer(&answer, &footer, MAX_TEXT_CHARS);
        self.reply(&at, &parts).await;
    }
}

fn describe(reason: &StopReason) -> String {
    match reason {
        StopReason::WatchReplaced => "another connection with this agent's key replaced this one \
             (watch_replaced); is a second agent-bots, a `cookout watch` or a runner using it?"
            .into(),
        StopReason::Credential(code) => {
            format!("the board no longer accepts this agent's key ({code})")
        }
        StopReason::Refused { status, code } => {
            format!("the board refused the event stream ({status} {code})")
        }
    }
}

#[cfg(test)]
#[path = "tests/handler.rs"]
pub(super) mod tests;

/// cookout's answer flow end to end through the fake board.
#[cfg(test)]
#[path = "tests/answer.rs"]
mod answer_tests;
