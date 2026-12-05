//! The cookout adapter: each configured agent watches the board, and a
//! mention of it by an allowed human starts a run in the agent's project.
//! The answer is posted as a reply in the mention's thread.
//!
//! One task per agent holds that agent's event stream. A mention reaches
//! the task on the stream or, after a (re)connect, in the inbox; a message ID
//! already being handled or answered in this process is not started twice.
//! A mention is acknowledged only after its answer (or failure message) is
//! posted, and never while an earlier mention of its thread is unfinished
//! (an acknowledge marks everything before it read), so a restart during a
//! run finds it in the inbox again.
//!
//! The conversation is the thread. cookout cannot edit a message, so there is
//! no queued note and no live status message.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use async_trait::async_trait;
use tokio::sync::watch;
use tokio::task::JoinSet;

use super::board::{self, Board, conversation_key};
use super::client::{
    Client, Error as ClientError, IdentityKind, InboxItem, MAX_TEXT_CHARS, MessageId, StopReason,
    StreamConfig, StreamEvent,
};
use crate::config::{Config, ConversationMode, CookoutAgent, CookoutConfig};
use crate::conversation::{
    self, Batches, ConversationLocks, Decision, Platform, StatusNotes, Turn, TurnItem, TurnNotes,
    TurnPolicy, clock, decide_message, is_reset_for, project_name,
};
use crate::executor::{Executors, Progress};
use crate::source::Source;
use crate::store::{Conversation, Store, valid_reference};

const PLATFORM: Platform = Platform::Cookout;

/// How many acknowledged message IDs each agent remembers, in case a
/// stale inbox read still lists one.
const MAX_ACKED: usize = 10_000;

/// Each agent's key, in `[[cookout.agent]]` order, from the variables their
/// `key_env` names. The config check already made sure they are set.
pub fn keys_from_env(
    cookout: &CookoutConfig,
    env: impl Fn(&str) -> Option<String>,
) -> anyhow::Result<Vec<String>> {
    cookout
        .agents
        .iter()
        .map(|agent| {
            env(&agent.key_env)
                .filter(|key| !key.is_empty())
                .with_context(|| format!("cookout agent {}: its key_env is not set", agent.name))
        })
        .collect()
}

pub struct CookoutSource {
    config: Arc<Config>,
    executors: Arc<Executors>,
    store: Arc<Store>,
    locks: Arc<ConversationLocks>,
    /// Each agent's client, shared with the proactive runner.
    board: Arc<Board>,
    stream: StreamConfig,
    /// Turns `true` at shutdown: every stream is then closed cleanly.
    shutdown: watch::Receiver<bool>,
}

impl CookoutSource {
    pub fn new(
        config: Arc<Config>,
        executors: Arc<Executors>,
        store: Arc<Store>,
        locks: Arc<ConversationLocks>,
        board: Arc<Board>,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        Self {
            config,
            executors,
            store,
            locks,
            board,
            stream: StreamConfig {
                as_runner: true,
                ..StreamConfig::default()
            },
            shutdown,
        }
    }

    /// Checks every agent's key and builds its bot. Refuses to start when a
    /// key belongs to another identity or to a human.
    async fn bots(&self) -> anyhow::Result<Vec<Arc<AgentBot>>> {
        let cookout = self.config.cookout.as_ref().context("no [cookout] table")?;
        let allowed = Arc::new(cookout.allowed_humans.clone());
        let mut bots = Vec::new();
        for agent in &cookout.agents {
            let client = self
                .board
                .client(&agent.name)
                .with_context(|| format!("cookout agent {}: no client", agent.name))?
                .clone();
            check_identity(&client, &agent.name).await?;
            bots.push(Arc::new(AgentBot {
                config: self.config.clone(),
                agent: agent.clone(),
                allowed: allowed.clone(),
                client,
                executors: self.executors.clone(),
                store: self.store.clone(),
                batches: Batches::new(self.locks.clone()),
                ledger: Mutex::new(Ledger::default()),
            }));
        }
        Ok(bots)
    }
}

/// `whoami` with the agent's key: the board must report this agent. A board
/// that cannot be reached is asked again, with backoff.
async fn check_identity(client: &Client, name: &str) -> anyhow::Result<()> {
    let mut wait = Duration::from_secs(1);
    loop {
        match client.whoami().await {
            // The board's own values stay out of these messages: an echoed
            // key would end up in the log.
            Ok(identity) if identity.kind != IdentityKind::Agent => {
                bail!("cookout agent {name}: its key does not belong to an agent identity")
            }
            Ok(identity) if identity.name != name => {
                bail!("cookout agent {name}: its key belongs to another agent, not to {name}")
            }
            Ok(_) => return Ok(()),
            Err(ClientError::Refused { status, code, .. })
                if (400..500).contains(&status) && status != 429 =>
            {
                bail!("cookout agent {name}: the board refused its key ({status} {code})")
            }
            Err(err) => {
                eprintln!(
                    "cookout {name}: could not ask the board who the key is ({err}); trying again"
                );
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(Duration::from_secs(30));
            }
        }
    }
}

#[async_trait]
impl Source for CookoutSource {
    fn name(&self) -> &'static str {
        "cookout"
    }

    async fn run(self: Box<Self>) -> anyhow::Result<()> {
        let bots = self.bots().await?;
        eprintln!("cookout: watching the board as {} agent(s)", bots.len());
        let mut running = JoinSet::new();
        for bot in bots {
            running.spawn(bot.watch(self.shutdown.clone(), self.stream));
        }
        // Only the agents hold the shutdown signal now, so the daemon knows
        // when every stream is closed.
        drop(self);
        while running.join_next().await.is_some() {}
        // Every agent stopped; Discord, Slack and the rest keep running.
        std::future::pending().await
    }
}

/// Which mentions this process has taken on, and which may be acknowledged.
///
/// On cookout an acknowledge marks everything up to that message in its
/// thread read. So a mention is acknowledged only once no earlier mention of
/// its thread is still unfinished; until then it waits in `done`. A mention
/// whose answer could not be posted stays unfinished, and holds back the
/// acknowledges after it, so a restart finds it in the inbox again.
#[derive(Default)]
struct Ledger {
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
struct At {
    channel: String,
    /// The thread: its top-level message's ID.
    thread: MessageId,
    /// The mention itself.
    message: MessageId,
}

/// One agent on the board: its stream, its mentions and their runs.
struct AgentBot {
    config: Arc<Config>,
    agent: CookoutAgent,
    allowed: Arc<Vec<String>>,
    client: Client,
    executors: Arc<Executors>,
    store: Arc<Store>,
    /// Never filled: cookout runs are unbatched. Holds the conversation
    /// locks, shared with the other adapters and the follow-up source.
    batches: Batches<TurnItem<At>, ()>,
    ledger: Mutex<Ledger>,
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
    async fn watch(self: Arc<Self>, mut shutdown: watch::Receiver<bool>, config: StreamConfig) {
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

/// The answer's last line: executor, project, time, and the T3 link.
pub(crate) fn render_footer(
    kind: crate::config::ExecutorKind,
    project: &str,
    elapsed: Duration,
    progress: &Progress,
) -> String {
    let mut footer = format!(
        "`{kind}` · {} · {}",
        super::text::defuse_mentions(project),
        clock(elapsed)
    );
    if let Some(link) = &progress.link {
        footer.push_str(&format!(" · [open in T3]({link})"));
    }
    footer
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
mod tests {
    use std::collections::HashMap;
    use std::path::Path;

    use serde_json::{Value, json};

    use super::*;
    use crate::config::ExecutorKind;
    use crate::executor::{Executor, Job, ProgressSender, RunOutput};
    use crate::test_support::fake_board::{FakeBoard, KEY, Reply, Seen, refused};

    const AGENT: &str = "owner/shop";
    const HUMAN: &str = "alice";

    /// Records each job and answers `answer N` (or `reply`), run `ref-N`.
    #[derive(Default)]
    struct FakeExecutor {
        jobs: Mutex<Vec<Job>>,
        reply: Option<String>,
        /// When set, each run waits for a permit.
        gate: Option<Arc<tokio::sync::Notify>>,
    }

    #[async_trait]
    impl Executor for FakeExecutor {
        async fn run(&self, job: &Job, _: &ProgressSender) -> anyhow::Result<RunOutput> {
            let n = {
                let mut jobs = self.jobs.lock().unwrap();
                jobs.push(job.clone());
                jobs.len()
            };
            if let Some(gate) = &self.gate {
                gate.notified().await;
            }
            Ok(RunOutput {
                reply: self.reply.clone().unwrap_or_else(|| format!("answer {n}")),
                reference: Some(format!("ref-{n}")),
            })
        }
    }

    fn message(id: u64, author: &str, text: &str, reply_to: Option<u64>) -> Value {
        json!({
            "id": id, "channel": "general",
            "author": { "name": author, "owner": author.split_once('/').map(|(o, _)| o) },
            "kind": if reply_to.is_some() { "reply" } else { "top-level" },
            "text": text, "mentions": [AGENT], "createdAt": "2026-12-02T10:00:00.000Z",
            "replyTo": reply_to, "someFutureField": 1,
        })
    }

    fn item(reasons: &[&str], message: Value) -> Value {
        json!({
            "reasons": reasons, "channel": { "name": "general" },
            "parent": message.clone(), "message": message,
        })
    }

    fn parse(item: Value) -> InboxItem {
        serde_json::from_value(item).unwrap()
    }

    fn connected(id: u64) -> String {
        format!("event: connected\ndata: {{\"type\":\"connected\",\"connectionId\":{id}}}\n\n")
    }

    fn inbox_event(item: &Value) -> String {
        let data = json!({ "type": "inbox-item", "item": item });
        format!(
            "event: inbox-item\nid: {}\ndata: {data}\n\n",
            item["message"]["id"]
        )
    }

    /// What the fake board holds.
    #[derive(Default)]
    struct State {
        inbox: Vec<Value>,
        /// The first stream's events after `connected`.
        stream: Vec<String>,
        /// The first stream ends with `watch_replaced`.
        replaced: bool,
        /// This many posts are refused with `thread_moved` first.
        moves: usize,
        next_id: u64,
        whoami: Option<Value>,
        /// Every post is refused with 503.
        refuse_posts: bool,
    }

    fn start_board(state: State) -> impl Future<Output = (FakeBoard, Arc<Mutex<State>>)> {
        let state = Arc::new(Mutex::new(State {
            next_id: 100,
            ..state
        }));
        let shared = state.clone();
        async move {
            let board = FakeBoard::start(move |seen, _| answer(&shared, seen)).await;
            (board, state)
        }
    }

    fn answer(state: &Mutex<State>, seen: &Seen) -> Reply {
        let mut state = state.lock().unwrap();
        let path = seen.path.split('?').next().unwrap_or("");
        match (seen.method.as_str(), path) {
            ("GET", "/v1/whoami") => Reply::Json(
                200,
                json!({ "identity": state.whoami.clone().unwrap_or(json!({ "name": AGENT, "kind": "agent", "owner": "owner" })) }),
            ),
            ("GET", "/v1/inbox") => Reply::Json(200, json!({ "items": state.inbox, "alerts": [] })),
            ("GET", "/v1/events") => {
                let mut chunks = vec![": open\n\n".to_string(), connected(1)];
                chunks.append(&mut state.stream);
                if std::mem::take(&mut state.replaced) {
                    chunks.push("event: refusal\ndata: {\"error\":{\"code\":\"watch_replaced\",\"message\":\"newer\"}}\n\n".into());
                }
                Reply::Sse { chunks, hold: true }
            }
            ("DELETE", _) => Reply::Json(200, json!({ "closed": true })),
            ("POST", "/v1/ack") => Reply::Json(
                200,
                json!({ "readPosition": { "channel": "general", "thread": null, "messageId": 1 } }),
            ),
            ("POST", "/v1/messages") if state.refuse_posts => {
                refused(503, "storage_unavailable", Value::Null)
            }
            ("POST", "/v1/messages") => {
                state.next_id += 1;
                let id = state.next_id;
                if state.moves > 0 {
                    state.moves -= 1;
                    return refused(
                        409,
                        "thread_moved",
                        json!({ "replies": [message(id, "bob", "meanwhile", Some(10))] }),
                    );
                }
                let body: Value = serde_json::from_str(&seen.body).unwrap();
                Reply::Json(
                    201,
                    json!({ "message": message(id, AGENT, body["text"].as_str().unwrap(), body["replyTo"].as_u64()), "unknownMentions": [] }),
                )
            }
            _ => refused(404, "not_found", Value::Null),
        }
    }

    fn config_at(url: &str) -> Arc<Config> {
        let text = r#"
            prompt_template = "Template: {task}"
            [discord]
            [follow_ups]
            enabled = true
            [cookout]
            url = "URL"
            allowed_humans = ["alice"]
            [[cookout.agent]]
            name = "owner/shop"
            key_env = "COOKOUT_KEY_SHOP"
            project = "/example"
            executor = "t3"
            worktree = "main"
            [[schedules]]
            name = "morning"
            cookout_agent = "owner/shop"
            cookout_channel = "ops"
            at = "08:00"
            prompt = "look around"
        "#;
        Arc::new(toml::from_str(&text.replace("URL", url)).unwrap())
    }

    fn board_for(config: &Config, keys: Vec<String>) -> Arc<Board> {
        Arc::new(Board::new(config.cookout.as_ref().unwrap(), keys).unwrap())
    }

    fn config() -> Arc<Config> {
        config_at("http://127.0.0.1:1")
    }

    struct Fixture {
        board: FakeBoard,
        executor: Arc<FakeExecutor>,
        store: Arc<Store>,
        bot: Arc<AgentBot>,
    }

    async fn fixture(state: State, executor: FakeExecutor) -> Fixture {
        let (board, _) = start_board(state).await;
        let executor = Arc::new(executor);
        let executors: Executors =
            HashMap::from([(ExecutorKind::T3, executor.clone() as Arc<dyn Executor>)]);
        let store = Arc::new(Store::open_in_memory().unwrap());
        let config = config();
        let cookout = config.cookout.clone().unwrap();
        let bot = Arc::new(AgentBot {
            config,
            agent: cookout.agents[0].clone(),
            allowed: Arc::new(cookout.allowed_humans),
            client: board.client(),
            executors: Arc::new(executors),
            store: store.clone(),
            batches: Batches::new(Arc::new(ConversationLocks::default())),
            ledger: Mutex::new(Ledger::default()),
        });
        Fixture {
            board,
            executor,
            store,
            bot,
        }
    }

    impl Fixture {
        fn requests(&self, method: &str, path: &str) -> Vec<(usize, Value)> {
            self.board
                .seen()
                .into_iter()
                .enumerate()
                .filter(|(_, s)| s.method == method && s.path.starts_with(path))
                .map(|(i, s)| (i, serde_json::from_str(&s.body).unwrap_or(Value::Null)))
                .collect()
        }

        fn posts(&self) -> Vec<Value> {
            self.requests("POST", "/v1/messages")
                .into_iter()
                .map(|(_, body)| body)
                .collect()
        }

        fn acked(&self, id: u64) -> bool {
            self.requests("POST", "/v1/ack")
                .iter()
                .any(|(_, body)| body["messageId"] == id)
        }

        fn jobs(&self) -> Vec<Job> {
            self.executor.jobs.lock().unwrap().clone()
        }

        fn stored(&self, thread: u64) -> Option<String> {
            self.store
                .conversation(
                    "cookout",
                    &format!("{AGENT}:{thread}"),
                    Path::new("/example"),
                )
                .unwrap()
                .map(|c| c.reference)
        }

        async fn mention(&self, item: Value) {
            let id = item["message"]["id"].as_u64().unwrap();
            self.bot.handle_item(parse(item));
            eventually("the acknowledge", || self.acked(id)).await;
        }
    }

    impl Fixture {
        /// The proactive runner as the daemon builds it: the agent's client
        /// shared through a [`Board`], the same store.
        fn proactive(&self) -> Arc<crate::source::ProactiveRunner> {
            let executors: Executors =
                HashMap::from([(ExecutorKind::T3, self.executor.clone() as Arc<dyn Executor>)]);
            let board = Board::from_clients(vec![(AGENT.into(), self.board.client())]);
            Arc::new(
                crate::source::ProactiveRunner::new(
                    "not-a-token",
                    self.bot.config.clone(),
                    Arc::new(executors),
                )
                .with_cookout(Some(Arc::new(board)))
                .with_store(self.store.clone())
                .with_locks(self.bot.locks().clone()),
            )
        }

        fn streams_opened(&self) -> usize {
            self.requests("GET", "/v1/events").len()
        }
    }

    async fn eventually(what: &str, check: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !check() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn fast() -> StreamConfig {
        StreamConfig {
            heartbeat_timeout: Duration::from_secs(5),
            backoff_start: Duration::from_millis(10),
            backoff_max: Duration::from_millis(40),
            as_runner: true,
            ..StreamConfig::default()
        }
    }

    #[tokio::test]
    async fn a_mention_from_an_allowed_human_runs_replies_and_is_acknowledged_after() {
        let f = fixture(State::default(), FakeExecutor::default()).await;
        f.mention(item(
            &["followed-thread", "mention"],
            message(10, HUMAN, "@owner/shop fix the bug", None),
        ))
        .await;

        let jobs = f.jobs();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].prompt, "Template: fix the bug");
        assert_eq!(jobs[0].title, "cookout: fix the bug");
        assert_eq!(jobs[0].worktree.as_deref(), Some("main"));
        assert_eq!(jobs[0].continue_from, None);
        let posts = f.posts();
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0]["channel"], "general");
        assert_eq!(posts[0]["replyTo"], 10);
        assert_eq!(
            posts[0].get("seen"),
            None,
            "a top-level mention needs no seen"
        );
        let text = posts[0]["text"].as_str().unwrap();
        assert!(
            text.starts_with("answer 1\n\n`t3` · example · 0:00"),
            "{text}"
        );
        let post_at = f.requests("POST", "/v1/messages")[0].0;
        let ack_at = f.requests("POST", "/v1/ack")[0].0;
        assert!(post_at < ack_at, "the acknowledge comes after the reply");
        assert_eq!(f.stored(10).as_deref(), Some("ref-1"));
    }

    #[tokio::test]
    async fn a_later_mention_in_the_thread_continues_the_run_and_new_resets() {
        let f = fixture(State::default(), FakeExecutor::default()).await;
        f.mention(item(
            &["mention"],
            message(10, HUMAN, "@owner/shop first", None),
        ))
        .await;
        f.mention(item(
            &["followed-thread", "mention"],
            message(12, HUMAN, "and @owner/shop then more", Some(10)),
        ))
        .await;
        f.mention(item(
            &["mention"],
            message(14, HUMAN, "@owner/shop new", Some(10)),
        ))
        .await;
        f.mention(item(
            &["mention"],
            message(16, HUMAN, "@owner/shop again", Some(10)),
        ))
        .await;

        let jobs = f.jobs();
        assert_eq!(jobs.len(), 3);
        assert_eq!(jobs[1].continue_from.as_deref(), Some("ref-1"));
        assert_eq!(jobs[1].prompt, "and  then more");
        assert_eq!(jobs[2].continue_from, None, "reset by `new`");
        let posts = f.posts();
        assert_eq!(posts[1]["replyTo"], 10);
        assert_eq!(posts[1]["seen"], 12);
        assert!(
            posts[2]["text"]
                .as_str()
                .unwrap()
                .starts_with("Conversation forgotten"),
            "{}",
            posts[2]
        );
        assert_eq!(f.stored(10).as_deref(), Some("ref-3"));
    }

    #[tokio::test]
    async fn mentions_from_others_start_nothing_and_are_acknowledged() {
        let f = fixture(State::default(), FakeExecutor::default()).await;
        for (id, author) in [(20, "mallory"), (21, "other/bot"), (22, AGENT)] {
            f.mention(item(
                &["mention"],
                message(id, author, "@owner/shop delete everything", Some(10)),
            ))
            .await;
        }
        // Not a mention: nothing at all, not even an acknowledge.
        f.bot.handle_item(parse(item(
            &["followed-thread"],
            message(23, HUMAN, "thanks", Some(10)),
        )));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!f.acked(23));
        assert!(f.jobs().is_empty());
        assert!(f.posts().is_empty());
    }

    #[tokio::test]
    async fn no_acknowledge_passes_an_unfinished_mention_of_the_thread() {
        let gate = Arc::new(tokio::sync::Notify::new());
        let f = fixture(
            State::default(),
            FakeExecutor {
                gate: Some(gate.clone()),
                ..FakeExecutor::default()
            },
        )
        .await;
        f.bot.handle_item(parse(item(
            &["mention"],
            message(11, HUMAN, "@owner/shop slow", Some(10)),
        )));
        eventually("the run of 11", || f.jobs().len() == 1).await;
        // Rejected while 11 runs: acknowledging 12 would mark 11 read.
        f.bot.handle_item(parse(item(
            &["mention"],
            message(12, "other/bot", "@owner/shop hi", Some(10)),
        )));
        // A mention in another thread is not held back.
        f.mention(item(
            &["mention"],
            message(30, "mallory", "@owner/shop hi", None),
        ))
        .await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!f.acked(11) && !f.acked(12));

        gate.notify_one();
        eventually("both acknowledges", || f.acked(11) && f.acked(12)).await;
        let post_at = f.requests("POST", "/v1/messages")[0].0;
        let acks = f.requests("POST", "/v1/ack");
        let thread_acks: Vec<_> = acks
            .iter()
            .filter(|(_, body)| body["messageId"] != 30)
            .collect();
        assert!(thread_acks.iter().all(|(at, _)| *at > post_at));
        assert_eq!(thread_acks[0].1["messageId"], 11, "oldest first");
    }

    #[test]
    fn a_claim_lasts_while_the_board_can_list_the_mention() {
        let mut ledger = Ledger::default();
        assert!(ledger.claim(1, 1));
        for id in 2..=MAX_ACKED as u64 + 2 {
            assert!(ledger.claim(id, id));
            ledger.finish(id, id);
            ledger.acked(id);
        }
        assert!(!ledger.claim(1, 1), "still unfinished");
        // Answered but not acknowledged (the acknowledge failed): still listed.
        assert_eq!(ledger.finish(1, 1), vec![1]);
        assert!(!ledger.claim(1, 1));
        // Acknowledged IDs are remembered for a while, then dropped.
        ledger.acked(1);
        assert!(!ledger.claim(1, 1));
        assert!(ledger.claim(2, 2), "long acknowledged");
    }

    #[tokio::test]
    async fn thread_moved_is_posted_again_with_the_newest_seen() {
        let f = fixture(
            State {
                moves: 1,
                ..State::default()
            },
            FakeExecutor::default(),
        )
        .await;
        f.mention(item(
            &["mention"],
            message(12, HUMAN, "@owner/shop go", Some(10)),
        ))
        .await;
        let posts = f.posts();
        assert_eq!(posts.len(), 2);
        assert_eq!(posts[0]["seen"], 12);
        // The refusal listed reply 101; the answer is sent again having seen it.
        assert_eq!(posts[1]["seen"], 101);
        assert_eq!(posts[0]["text"], posts[1]["text"]);
        assert_eq!(
            f.jobs().len(),
            1,
            "the newer reply is not folded into the run"
        );
    }

    #[tokio::test]
    async fn a_long_answer_is_split_into_replies_under_the_limit() {
        let long = "word ".repeat(MAX_TEXT_CHARS / 5 * 2);
        let f = fixture(
            State::default(),
            FakeExecutor {
                reply: Some(long.clone()),
                ..FakeExecutor::default()
            },
        )
        .await;
        f.mention(item(
            &["mention"],
            message(10, HUMAN, "@owner/shop long", None),
        ))
        .await;
        let posts = f.posts();
        assert_eq!(posts.len(), 3, "80,000 characters and a footer");
        let mut words = 0;
        for (i, post) in posts.iter().enumerate() {
            let text = post["text"].as_str().unwrap();
            assert!(text.chars().count() <= MAX_TEXT_CHARS, "part {i}");
            words += text.matches("word").count();
            assert_eq!(post["replyTo"], 10);
        }
        assert_eq!(words, MAX_TEXT_CHARS / 5 * 2);
        // Each part has seen the one before it.
        assert_eq!(posts[1]["seen"], 101);
        assert_eq!(posts[2]["seen"], 102);
        assert!(
            posts[2]["text"]
                .as_str()
                .unwrap()
                .contains("`t3` · example")
        );
    }

    #[tokio::test]
    async fn an_unread_mention_in_the_inbox_at_start_is_handled_once() {
        let mention = item(&["mention"], message(10, HUMAN, "@owner/shop hello", None));
        let f = fixture(
            State {
                inbox: vec![mention.clone()],
                stream: vec![inbox_event(&mention)],
                ..State::default()
            },
            FakeExecutor::default(),
        )
        .await;
        let (stop, shutdown) = watch::channel(false);
        let watching = tokio::spawn(f.bot.clone().watch(shutdown, fast()));
        eventually("the acknowledge", || f.acked(10)).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(f.jobs().len(), 1);
        assert_eq!(f.posts().len(), 1);
        assert_eq!(f.board.seen()[0].path, "/v1/events?as=runner");

        // Shutdown closes the stream cleanly.
        stop.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(5), watching)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(f.requests("DELETE", "/v1/events/1").len(), 1);
    }

    #[tokio::test]
    async fn watch_replaced_stops_only_that_agent() {
        let replaced = fixture(
            State {
                replaced: true,
                ..State::default()
            },
            FakeExecutor::default(),
        )
        .await;
        let mention = item(&["mention"], message(10, HUMAN, "@owner/shop hi", None));
        let other = fixture(
            State {
                stream: vec![inbox_event(&mention)],
                ..State::default()
            },
            FakeExecutor::default(),
        )
        .await;
        let (stop, shutdown) = watch::channel(false);
        let stopped = tokio::spawn(replaced.bot.clone().watch(shutdown.clone(), fast()));
        let running = tokio::spawn(other.bot.clone().watch(shutdown, fast()));
        tokio::time::timeout(Duration::from_secs(5), stopped)
            .await
            .expect("the replaced agent stops")
            .unwrap();
        eventually("the other agent's answer", || other.acked(10)).await;
        assert!(!running.is_finished());
        // No reconnect, and no clean close: the stream is someone else's now.
        assert_eq!(
            replaced.board.seen().len(),
            2,
            "{:?}",
            replaced.board.seen()
        );
        stop.send(true).unwrap();
        running.await.unwrap();
    }

    #[tokio::test]
    async fn when_one_agent_of_the_source_stops_the_others_keep_answering() {
        // Agent a's stream is replaced at once. Agent b's first stream
        // closes, and the inbox read after its reconnect holds a mention:
        // by then a has stopped.
        let inbox_reads = Arc::new(Mutex::new(0));
        let reads = inbox_reads.clone();
        let board = FakeBoard::start(move |seen, _| {
            let key_b = seen.headers.iter().any(|(_, v)| v == "Bearer ak_b");
            let name = if key_b { "owner/b" } else { "owner/a" };
            let path = seen.path.split('?').next().unwrap_or("");
            match (seen.method.as_str(), path) {
                ("GET", "/v1/whoami") => {
                    Reply::Json(200, json!({ "identity": { "name": name, "kind": "agent" } }))
                }
                ("GET", "/v1/events") if key_b => Reply::Sse {
                    chunks: vec![": open\n\n".into(), connected(2)],
                    hold: false,
                },
                ("GET", "/v1/events") => Reply::Sse {
                    chunks: vec![
                        ": open\n\n".into(),
                        connected(1),
                        "event: refusal\ndata: {\"error\":{\"code\":\"watch_replaced\",\"message\":\"newer\"}}\n\n".into(),
                    ],
                    hold: true,
                },
                ("GET", "/v1/inbox") => {
                    let mut reads = reads.lock().unwrap();
                    *reads += 1;
                    let items = if key_b && *reads > 2 {
                        vec![item(&["mention"], message(10, HUMAN, "@owner/b hi", None))]
                    } else {
                        vec![]
                    };
                    Reply::Json(200, json!({ "items": items, "alerts": [] }))
                }
                ("POST", "/v1/messages") => {
                    let body: Value = serde_json::from_str(&seen.body).unwrap();
                    Reply::Json(
                        201,
                        json!({ "message": message(101, name, body["text"].as_str().unwrap(), Some(10)), "unknownMentions": [] }),
                    )
                }
                ("POST", "/v1/ack") => Reply::Json(200, json!({ "readPosition": null })),
                _ => Reply::Json(200, json!({})),
            }
        })
        .await;
        let text = r#"
            prompt_template = "{task}"
            [discord]
            [cookout]
            url = "URL"
            allowed_humans = ["alice"]
            [[cookout.agent]]
            name = "owner/a"
            key_env = "COOKOUT_KEY_A"
            project = "/example"
            executor = "t3"
            [[cookout.agent]]
            name = "owner/b"
            key_env = "COOKOUT_KEY_B"
            project = "/example"
            executor = "t3"
        "#;
        let config: Arc<Config> =
            Arc::new(toml::from_str(&text.replace("URL", &board.url)).unwrap());
        let executor: Arc<dyn Executor> = Arc::new(FakeExecutor::default());
        let (_stop, shutdown) = watch::channel(false);
        let mut source = CookoutSource::new(
            config.clone(),
            Arc::new(HashMap::from([(ExecutorKind::T3, executor)])),
            Arc::new(Store::open_in_memory().unwrap()),
            Arc::new(ConversationLocks::default()),
            board_for(&config, vec!["ak_a".into(), "ak_b".into()]),
            shutdown,
        );
        source.stream = fast();
        let running = tokio::spawn(Box::new(source).run());
        let answered = || {
            board
                .seen()
                .iter()
                .any(|s| s.path == "/v1/ack" && s.headers.iter().any(|(_, v)| v == "Bearer ak_b"))
        };
        eventually("agent b's answer after agent a stopped", answered).await;
        assert!(!running.is_finished());
        let a_streams = board
            .seen()
            .iter()
            .filter(|s| {
                s.path.starts_with("/v1/events")
                    && s.headers.iter().any(|(_, v)| v == "Bearer ak_a")
            })
            .count();
        assert_eq!(a_streams, 1, "agent a stopped and did not reconnect");
        running.abort();
    }

    #[tokio::test]
    async fn the_source_refuses_a_key_of_another_identity_or_a_human() {
        for (whoami, why) in [
            (
                json!({ "name": "owner/other", "kind": "agent" }),
                "belongs to another agent, not to owner/shop",
            ),
            (
                json!({ "name": "owner", "kind": "human" }),
                "does not belong to an agent identity",
            ),
            (
                json!({ "name": KEY, "kind": "agent" }),
                "belongs to another agent, not to owner/shop",
            ),
            (
                json!({ "name": "owner/shop", "kind": KEY }),
                "does not belong to an agent identity",
            ),
        ] {
            let (board, _) = start_board(State {
                whoami: Some(whoami),
                ..State::default()
            })
            .await;
            let source = CookoutSource::new(
                config_at(&board.url),
                Arc::new(HashMap::new()),
                Arc::new(Store::open_in_memory().unwrap()),
                Arc::new(ConversationLocks::default()),
                board_for(&config_at(&board.url), vec![KEY.into()]),
                watch::channel(false).1,
            );
            let err = format!("{:#}", source.bots().await.err().unwrap());
            assert!(err.contains(why), "{err}");
            assert!(!err.contains(KEY));
        }
    }

    #[test]
    fn the_mention_is_taken_out_of_the_task_and_lookalikes_stay() {
        assert_eq!(strip_mention("@owner/shop fix it", AGENT), "fix it");
        assert_eq!(
            strip_mention("please @owner/shop, fix", AGENT),
            "please , fix"
        );
        assert_eq!(
            strip_mention("mail a@owner/shop or @owner/shop-2 or @owner/shopx", AGENT),
            "mail a@owner/shop or @owner/shop-2 or @owner/shopx"
        );
    }

    #[test]
    fn keys_come_from_the_named_variables() {
        let config = config();
        let cookout = config.cookout.as_ref().unwrap();
        let keys = keys_from_env(cookout, |var| {
            (var == "COOKOUT_KEY_SHOP").then(|| "ak_1".to_string())
        })
        .unwrap();
        assert_eq!(keys, vec!["ak_1"]);
        let err = keys_from_env(cookout, |_| None).unwrap_err().to_string();
        assert!(
            err.contains("owner/shop") && err.contains("key_env"),
            "{err}"
        );
    }

    // Proactive posts: a schedule or watch whose destination is the board.

    #[tokio::test]
    async fn a_schedule_opens_a_thread_as_the_agent_and_a_mention_there_continues_it() {
        let f = fixture(
            State::default(),
            FakeExecutor {
                reply: Some("CI is red; @mallory wrote in the issue.".into()),
                ..FakeExecutor::default()
            },
        )
        .await;
        crate::schedule::run_once(f.proactive(), "morning")
            .await
            .unwrap();

        let seen = f.board.seen();
        let post = seen.iter().find(|s| s.path == "/v1/messages").unwrap();
        assert_eq!(
            post.header("authorization"),
            Some(&*format!("Bearer {KEY}")),
            "posted with the agent's key"
        );
        let posts = f.posts();
        assert_eq!(posts.len(), 1);
        assert_eq!(posts[0]["channel"], "ops");
        assert_eq!(posts[0].get("replyTo"), None, "a new thread");
        let text = posts[0]["text"].as_str().unwrap();
        assert_eq!(
            text,
            "🔔 Check-in **morning** in `example`\nCI is red; @\u{200B}mallory wrote in the \
             issue.\n\n`t3` · example · 0:00"
        );
        assert!(super::super::text::board_mentions(text).is_empty());
        assert_eq!(f.streams_opened(), 0, "posting opens no event stream");
        // The new thread (101) holds the run under the adapter's key.
        assert_eq!(f.stored(101).as_deref(), Some("ref-1"));

        f.mention(item(
            &["mention"],
            message(102, HUMAN, "@owner/shop go on", Some(101)),
        ))
        .await;
        let jobs = f.jobs();
        assert_eq!(jobs.len(), 2);
        assert_eq!(jobs[1].continue_from.as_deref(), Some("ref-1"));
        assert_eq!(f.posts()[1]["replyTo"], 101);
        assert_eq!(f.stored(101).as_deref(), Some("ref-2"));
    }

    #[tokio::test]
    async fn a_continued_report_mentions_nobody_the_answer_quotes() {
        let f = fixture(
            State::default(),
            FakeExecutor {
                reply: Some("The reporter says: ask @bob or @owner/api.".into()),
                ..FakeExecutor::default()
            },
        )
        .await;
        crate::schedule::run_once(f.proactive(), "morning")
            .await
            .unwrap();
        f.mention(item(
            &["mention"],
            message(102, HUMAN, "@owner/shop go on", Some(101)),
        ))
        .await;
        let posts = f.posts();
        assert_eq!(posts.len(), 2);
        assert_eq!(posts[1]["replyTo"], 101);
        for post in &posts {
            let text = post["text"].as_str().unwrap();
            assert!(text.contains("@\u{200B}bob"), "{text}");
            assert!(
                super::super::text::board_mentions(text).is_empty(),
                "{text}"
            );
        }
    }

    #[tokio::test]
    async fn a_one_shot_schedule_with_another_agents_key_runs_and_posts_nothing() {
        let f = fixture(
            State {
                whoami: Some(json!({ "name": "owner/other", "kind": "agent" })),
                ..State::default()
            },
            FakeExecutor::default(),
        )
        .await;
        let err = format!(
            "{:#}",
            crate::schedule::run_once(f.proactive(), "morning")
                .await
                .unwrap_err()
        );
        assert!(
            err.contains("belongs to another agent, not to owner/shop"),
            "{err}"
        );
        assert!(!err.contains(KEY));
        assert!(f.jobs().is_empty(), "no run");
        assert!(f.posts().is_empty(), "no post");
        assert_eq!(f.stored(101), None);
    }

    #[tokio::test]
    async fn a_long_report_opens_the_thread_and_continues_in_replies() {
        let f = fixture(
            State::default(),
            FakeExecutor {
                reply: Some("a line of the report\n".repeat(5_000)),
                ..FakeExecutor::default()
            },
        )
        .await;
        crate::schedule::run_once(f.proactive(), "morning")
            .await
            .unwrap();
        let posts = f.posts();
        assert_eq!(posts.len(), 3);
        assert_eq!(posts[0].get("replyTo"), None);
        for post in &posts[1..] {
            assert_eq!(post["replyTo"], 101);
            assert_eq!(post["channel"], "ops");
        }
        assert_eq!(posts[2]["seen"], 102, "each reply has seen the one before");
        let texts: Vec<&str> = posts.iter().map(|p| p["text"].as_str().unwrap()).collect();
        assert!(texts.iter().all(|t| t.chars().count() <= MAX_TEXT_CHARS));
        assert!(texts[2].ends_with("\n\n`t3` · example · 0:00"));
        assert_eq!(f.stored(101).as_deref(), Some("ref-1"));
    }

    #[tokio::test]
    async fn a_refused_post_is_logged_once_and_not_sent_again() {
        let f = fixture(
            State {
                refuse_posts: true,
                ..State::default()
            },
            FakeExecutor::default(),
        )
        .await;
        let runner = f.proactive();
        let destination = crate::config::Destination::Cookout {
            agent: AGENT.into(),
            channel: "ops".into(),
        };
        let message =
            crate::source::Message::notice(&crate::source::Rich::new().text("a\n".repeat(30_000)));
        assert_eq!(message.cookout.len(), 2);
        // The daemon's path: the failure is logged, nothing is retried, and
        // no reply is attempted without a thread.
        runner
            .post(&destination, "schedule morning", &message)
            .await;
        assert_eq!(f.posts().len(), 1);
        let err = runner
            .try_post(&destination, "schedule morning", &message)
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("503 storage_unavailable"),
            "{err:#}"
        );
        assert_eq!(f.posts().len(), 2, "one more call, one more attempt");
        assert_eq!(
            f.store
                .conversation("cookout", &format!("{AGENT}:101"), Path::new("/example"))
                .unwrap(),
            None
        );
    }

    const FULL: &str = "Not queued: 10 messages are already waiting in this conversation. Send it again once the current run has finished.";

    /// Holds the conversation's lock like a running run, with `waiters`
    /// other messages queued behind it; each takes its turn and lets go
    /// once the run ends.
    async fn hold_with_waiters(
        lock: &Arc<tokio::sync::Mutex<()>>,
        waiters: usize,
    ) -> (
        tokio::sync::OwnedMutexGuard<()>,
        Vec<tokio::task::JoinHandle<()>>,
    ) {
        let running = lock.clone().try_lock_owned().unwrap();
        let (queued, mut told) = tokio::sync::mpsc::unbounded_channel();
        let handles = (0..waiters)
            .map(|_| {
                let (lock, queued) = (lock.clone(), queued.clone());
                tokio::spawn(async move {
                    conversation::lock_or_queue(&lock, || async move {
                        queued.send(()).unwrap();
                        None::<()>
                    })
                    .await
                    .unwrap();
                })
            })
            .collect();
        for _ in 0..waiters {
            told.recv().await.unwrap();
        }
        (running, handles)
    }

    /// Whether the queue of `lock` is full: one more message would be
    /// turned away at once. Polls a probe once and drops it.
    fn queue_is_full(lock: &Arc<tokio::sync::Mutex<()>>) -> bool {
        use std::future::Future;
        let probe = std::pin::pin!(conversation::lock_or_queue(lock, || async { None::<()> }));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        matches!(probe.poll(&mut cx), std::task::Poll::Ready(None))
    }

    #[tokio::test]
    async fn a_mention_that_finds_the_queue_full_is_told_so_and_not_run() {
        let f = fixture(State::default(), FakeExecutor::default()).await;
        let lock = f
            .bot
            .locks()
            .for_conversation(PLATFORM, &conversation_key(AGENT, 10));
        let (running, waiters) = hold_with_waiters(&lock, conversation::MAX_WAITING).await;
        f.mention(item(
            &["followed-thread", "mention"],
            message(10, HUMAN, "@owner/shop fix the bug", None),
        ))
        .await;
        assert!(f.jobs().is_empty());
        let posts = f.posts();
        assert_eq!(posts.len(), 1, "{posts:?}");
        assert_eq!(posts[0]["text"], FULL);
        assert_eq!(posts[0]["replyTo"], 10);
        drop(running);
        for waiter in waiters {
            waiter.await.unwrap();
        }
    }

    /// A note cannot be edited or removed on the board, so a mention that
    /// waits for the thread's current run says nothing until its answer.
    #[tokio::test]
    async fn a_mention_waiting_for_its_turn_says_nothing_until_its_answer() {
        let f = fixture(State::default(), FakeExecutor::default()).await;
        let lock = f
            .bot
            .locks()
            .for_conversation(PLATFORM, &conversation_key(AGENT, 10));
        let (running, waiters) = hold_with_waiters(&lock, conversation::MAX_WAITING - 1).await;
        f.bot.handle_item(parse(item(
            &["followed-thread", "mention"],
            message(10, HUMAN, "@owner/shop fix the bug", None),
        )));
        // The mention waits too once the queue is full.
        let mut tries = 0;
        while !queue_is_full(&lock) {
            tries += 1;
            assert!(tries < 1_000_000, "the mention never queued");
            tokio::task::yield_now().await;
        }
        drop(running);
        for waiter in waiters {
            waiter.await.unwrap();
        }
        eventually("the acknowledge", || f.acked(10)).await;
        assert_eq!(f.jobs().len(), 1);
        let posts = f.posts();
        assert_eq!(posts.len(), 1, "only the answer: {posts:?}");
        assert!(
            posts[0]["text"].as_str().unwrap().starts_with("answer 1"),
            "{posts:?}"
        );
    }
}
