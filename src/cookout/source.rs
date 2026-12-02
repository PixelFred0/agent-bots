//! The cookout adapter: each configured agent watches the board, and a
//! mention of it by an allowed human starts a run in the agent's project.
//! The answer is posted as a reply in the mention's thread.
//!
//! One task per agent holds that agent's event stream. A mention reaches
//! the task on the stream or, after a (re)connect, in the inbox; a message ID
//! already being handled or answered in this process is not started twice.
//! A mention is acknowledged only after its answer (or failure message) is
//! posted, so a restart during a run finds it in the inbox again.
//!
//! The conversation is the thread. cookout cannot edit a message, so there is
//! no queued note and no live status message.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use async_trait::async_trait;
use tokio::sync::watch;
use tokio::task::JoinSet;

use super::client::{
    Client, Error as ClientError, IdentityKind, InboxItem, MAX_TEXT_CHARS, MessageId, NewMessage,
    PostOutcome, StopReason, StreamConfig, StreamEvent,
};
use crate::config::{Config, ConversationMode, CookoutAgent, CookoutConfig};
use crate::conversation::{
    self, Batches, ConversationLocks, Decision, Notes, Platform, Turn, TurnItem, TurnNotes, clock,
    decide_message, is_reset_for, project_name,
};
use crate::executor::{Executors, Progress};
use crate::source::Source;
use crate::store::{Conversation, Store, valid_reference};

const PLATFORM: Platform = Platform::Cookout;

/// How often one reply is sent again after `thread_moved` before giving up.
const MAX_THREAD_MOVES: usize = 5;

/// How many handled message IDs each agent remembers.
const MAX_HANDLED: usize = 10_000;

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
    keys: Vec<String>,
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
        keys: Vec<String>,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        Self {
            config,
            executors,
            store,
            locks,
            keys,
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
        for (agent, key) in cookout.agents.iter().zip(&self.keys) {
            let client = Client::new(&cookout.url, key.clone())
                .map_err(|err| anyhow::anyhow!("cookout agent {}: {err}", agent.name))?;
            check_identity(&client, &agent.name).await?;
            bots.push(Arc::new(AgentBot {
                config: self.config.clone(),
                agent: agent.clone(),
                allowed: allowed.clone(),
                client,
                executors: self.executors.clone(),
                store: self.store.clone(),
                locks: self.locks.clone(),
                batches: Batches::default(),
                handled: Mutex::new(Handled::default()),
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
            Ok(identity) if identity.kind != IdentityKind::Agent => bail!(
                "cookout agent {name}: its key belongs to a {} identity, not to an agent",
                identity.kind.as_str()
            ),
            Ok(identity) if identity.name != name => bail!(
                "cookout agent {name}: its key belongs to the agent {}, not to {name}",
                identity.name
            ),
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

/// The message IDs started in this process, newest last.
#[derive(Default)]
struct Handled {
    ids: HashSet<MessageId>,
    order: VecDeque<MessageId>,
}

impl Handled {
    /// `true` the first time `id` is seen.
    fn claim(&mut self, id: MessageId) -> bool {
        if !self.ids.insert(id) {
            return false;
        }
        self.order.push_back(id);
        if self.order.len() > MAX_HANDLED
            && let Some(old) = self.order.pop_front()
        {
            self.ids.remove(&old);
        }
        true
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
    locks: Arc<ConversationLocks>,
    /// Never filled: cookout runs are unbatched.
    batches: Batches<TurnItem<At>, ()>,
    handled: Mutex<Handled>,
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
        if !self.handled.lock().unwrap().claim(id) {
            return;
        }
        let bot = self.clone();
        tokio::spawn(async move {
            if let Some(who) = refusal_for(&bot, &item) {
                eprintln!(
                    "cookout {}: mention {id} from {who} starts nothing",
                    bot.name()
                );
                bot.ack(id).await;
                return;
            }
            bot.answer(item).await;
        });
    }

    async fn ack(&self, id: MessageId) {
        if let Err(err) = self.client.ack(id).await {
            eprintln!("cookout {}: could not acknowledge {id}: {err}", self.name());
        }
    }

    /// Posts `parts` as replies in the mention's thread, then acknowledges the
    /// mention. Returns whether every part was posted; the mention stays
    /// unread otherwise.
    async fn reply(&self, at: &At, parts: &[String]) -> bool {
        let mut seen = (at.message != at.thread).then_some(at.message);
        for (i, part) in parts.iter().enumerate() {
            if let Err(err) = self.post(at, &mut seen, part).await {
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
        self.ack(at.message).await;
        true
    }

    /// One reply. When others replied in the meantime (`thread_moved`), it
    /// is sent again having seen them; their mentions arrive on their own.
    async fn post(
        &self,
        at: &At,
        seen: &mut Option<MessageId>,
        text: &str,
    ) -> Result<(), ClientError> {
        for _ in 0..MAX_THREAD_MOVES {
            let message = NewMessage {
                channel: at.channel.clone(),
                text: text.to_string(),
                reply_to: Some(at.thread),
                seen: *seen,
                ..NewMessage::default()
            };
            match self.client.post(&message).await? {
                PostOutcome::Posted { message, .. } => {
                    *seen = Some(message.id);
                    return Ok(());
                }
                PostOutcome::ThreadMoved { replies } => {
                    let newest = replies.iter().map(|reply| reply.id).max();
                    match newest {
                        Some(newest) if Some(newest) > *seen => *seen = Some(newest),
                        _ => {
                            return Err(ClientError::BadResponse(
                                "thread_moved without newer replies".into(),
                            ));
                        }
                    }
                }
            }
        }
        Err(ClientError::BadResponse(format!(
            "the thread moved {MAX_THREAD_MOVES} times in a row"
        )))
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
                self.locks.saved(PLATFORM, key);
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
            self.locks.forget(PLATFORM, key);
            return Ok(false);
        }
        let id = key.to_string();
        let result = self
            .store_call(move |store| store.clear_conversation(PLATFORM.store_name(), &id))
            .await;
        match &result {
            Ok(_) => self.locks.saved(PLATFORM, key),
            Err(err) => {
                eprintln!("cookout: could not reset conversation {key}: {err:#}");
                self.locks.forget(PLATFORM, key);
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
        let key = format!("{}:{}", self.agent.name, at.thread);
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
            &self.locks,
            &self.batches,
            &CookoutNotes(self),
            &key,
            item,
            false,
            Some(conversation::QUEUE_FULL_NOTE),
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
            || self.locks.is_forgotten(PLATFORM, &key)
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
        let mut notes = Notes {
            memory_off,
            ..Notes::default()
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
        let parts = crate::discord::split_with_footer(&answer, &footer, MAX_TEXT_CHARS);
        self.reply(&at, &parts).await;
    }
}

/// The answer's last line: executor, project, time, and the T3 link.
fn render_footer(
    kind: crate::config::ExecutorKind,
    project: &str,
    elapsed: Duration,
    progress: &Progress,
) -> String {
    let mut footer = format!("`{kind}` · {project} · {}", clock(elapsed));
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
    use crate::cookout::fake_board::{FakeBoard, KEY, Reply, Seen, refused};
    use crate::executor::{Executor, Job, ProgressSender, RunOutput};

    const AGENT: &str = "owner/shop";
    const HUMAN: &str = "alice";

    /// Records each job and answers `answer N` (or `reply`), run `ref-N`.
    #[derive(Default)]
    struct FakeExecutor {
        jobs: Mutex<Vec<Job>>,
        reply: Option<String>,
    }

    #[async_trait]
    impl Executor for FakeExecutor {
        async fn run(&self, job: &Job, _: &ProgressSender) -> anyhow::Result<RunOutput> {
            let n = {
                let mut jobs = self.jobs.lock().unwrap();
                jobs.push(job.clone());
                jobs.len()
            };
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
        "#;
        Arc::new(toml::from_str(&text.replace("URL", url)).unwrap())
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
            locks: Arc::new(ConversationLocks::default()),
            batches: Batches::default(),
            handled: Mutex::new(Handled::default()),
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
    async fn the_source_refuses_a_key_of_another_identity_or_a_human() {
        for (whoami, why) in [
            (
                json!({ "name": "owner/other", "kind": "agent" }),
                "belongs to the agent owner/other, not to owner/shop",
            ),
            (
                json!({ "name": "owner", "kind": "human" }),
                "belongs to a human identity",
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
                vec![KEY.into()],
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
}
