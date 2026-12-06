//! One agent on the board: [`AgentBot`] holds its event stream, takes on
//! each mention once ([`Ledger`]) and answers it through the shared flow,
//! with [`Cookout`] as the platform.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::watch;

use super::api::{Client, InboxItem, MAX_TEXT_CHARS, MessageId};
use super::board::{self, conversation_key};
use super::connection::{StopReason, StreamConfig, StreamEvent};
use super::render::render_footer;
use crate::core::config::{CookoutAgent, ExecutorKind};
use crate::core::conversation::{
    self, Admission, ChatPlatform, Conversations, Escaped, FooterView, Platform, StatusView,
    TurnItem, TurnNotes, TurnPolicy,
};
use crate::executors::Job;

const PLATFORM: Platform = Platform::COOKOUT;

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

/// One agent on the board: how its mentions are answered ([`Cookout`]), and
/// the conversations they continue. Its stream runs in [`AgentBot::watch`].
pub(super) type AgentBot = Conversations<Cookout>;

/// cookout's side of a conversation, for one agent: its client, who may
/// start a run, and which mentions it has taken on. Nothing is said while a
/// mention waits and there is no status message (the board cannot edit a
/// message); a note and the answer are plain replies in the mention's
/// thread, acknowledged once posted.
pub(super) struct Cookout {
    pub(super) agent: CookoutAgent,
    pub(super) allowed: Arc<Vec<String>>,
    pub(super) client: Client,
    pub(super) ledger: Mutex<Ledger>,
}

#[async_trait]
impl TurnNotes for Cookout {
    const PLATFORM: Platform = PLATFORM;
    type Message = At;
    type Note = ();
    type Intake = CookoutIntake;

    /// The board defuses mentions when a note is posted ([`board::reply`]);
    /// here the shared hints are reworded for the board.
    fn escape(text: &str) -> String {
        hint(text)
    }

    async fn say(&self, at: &At, text: &Escaped<Self>) -> Option<()> {
        self.reply(at, std::slice::from_ref(text))
            .await
            .then_some(())
    }

    async fn say_queued(&self, _at: &At) -> Option<()> {
        None
    }

    async fn update(&self, _at: &At, _note: &(), _text: &Escaped<Self>) {}

    async fn remove(&self, _at: &At, _note: &()) {}
}

#[async_trait]
impl ChatPlatform for Cookout {
    type Route = CookoutAgent;

    /// Never used: no status is posted, so none is edited.
    const STATUS_EDIT_EVERY: Duration = Duration::from_secs(60);

    fn log_run(&self, at: &At, executor: ExecutorKind, job: &Job) {
        eprintln!(
            "cookout {}: mention {} in thread {}: running {executor} in {}{}",
            self.agent.name,
            at.message,
            at.thread,
            job.project.display(),
            if job.continue_from.is_some() {
                " (continuing)"
            } else {
                ""
            }
        );
    }

    fn status(&self, _view: &StatusView<'_>) -> String {
        String::new()
    }

    async fn post_status(&self, _at: &At, _status: &Escaped<Self>) -> Option<()> {
        None
    }

    async fn edit_status(&self, _at: &At, _note: &(), _status: &Escaped<Self>) {}

    async fn delete_status(&self, _at: &At, _note: &()) -> bool {
        true
    }

    /// The footer names the project; the board defuses mentions when the
    /// parts are posted.
    fn answer_parts(&self, answer: &str, footer: &FooterView<'_>) -> Vec<String> {
        let footer = render_footer(
            footer.executor,
            footer.project,
            footer.elapsed,
            footer.progress,
        ) + &footer.notes.suffix();
        crate::core::text::split_with_footer(answer, &footer, MAX_TEXT_CHARS)
    }

    async fn post_answer(&self, at: &At, parts: Vec<Escaped<Self>>) {
        self.reply(at, &parts).await;
    }

    fn run_failed(&self, err: &anyhow::Error, continuing: bool) -> String {
        eprintln!("cookout {}: run failed: {err:#}", self.agent.name);
        format!(
            "The run failed: {err}{}",
            if continuing {
                ". Mention me with `new <task>` to start a fresh run."
            } else {
                ""
            }
        )
    }
}

/// Whether the author is an agent: one with an owner, or named `owner/name`.
fn is_agent(item: &InboxItem) -> bool {
    let author = &item.message.author;
    author.owner.is_some() || author.name.contains('/')
}

/// Why a mention starts nothing, for the log line.
fn refusal_for(bot: &Cookout, item: &InboxItem) -> Option<&'static str> {
    let author = &item.message.author;
    if author.name == bot.agent.name {
        Some("the agent itself")
    } else if is_agent(item) {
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
        &self.platform.agent.name
    }

    /// Follows the event stream until it stops for good or shutdown.
    pub(super) async fn watch(
        self: Arc<Self>,
        mut shutdown: watch::Receiver<bool>,
        config: StreamConfig,
    ) {
        let mut stream = self.platform.client.events_with(config);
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
        match self.platform.client.inbox().await {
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
        let accepted = accept(&self.platform, item);
        if matches!(accepted, Accepted::Ignored) {
            return;
        }
        let bot = self.clone();
        tokio::spawn(async move {
            match accepted {
                Accepted::Ignored => {}
                Accepted::Refused { who, thread, id } => {
                    eprintln!(
                        "cookout {}: mention {id} from {who} starts nothing",
                        bot.name()
                    );
                    bot.platform.finish(thread, id).await;
                }
                Accepted::Admitted(item) => bot.answer_mention(item).await,
            }
        });
    }

    /// Runs a mention from an allowed human and replies with the answer
    /// (see [`Conversations::answer`]). Each mention queues on its own.
    async fn answer_mention(&self, item: TurnItem<CookoutIntake>) {
        let agent = &self.platform.agent;
        // Two agents may answer in one thread: each has its own conversation.
        let key = conversation_key(&agent.name, item.msg().thread);
        let policy = TurnPolicy {
            batching: false,
            when_full: Some(conversation::QUEUE_FULL_NOTE),
        };
        self.answer(&key, item, agent, policy).await;
    }
}

/// cookout's intake: the only module that can make [`CookoutIntake`], so
/// the only place a mention on the board becomes a [`TurnItem`].
mod intake {
    use super::*;
    use crate::core::conversation::IntakeKey;

    /// cookout's intake key ([`IntakeKey`]); the private field keeps every
    /// other module from making one.
    pub(in crate::platforms::cookout) struct CookoutIntake(());

    impl IntakeKey for CookoutIntake {
        type Message = At;
    }

    /// What [`accept`] made of an inbox item.
    pub(super) enum Accepted {
        /// Not a mention, or one already taken on: nothing to do.
        Ignored,
        /// Taken on but starts nothing: say why in the log and finish it.
        Refused {
            who: &'static str,
            thread: MessageId,
            id: MessageId,
        },
        Admitted(TurnItem<CookoutIntake>),
    }

    /// cookout's intake: mentions only, once per message ID
    /// ([`Ledger::claim`]), from an allowed human ([`refusal_for`]); then
    /// [`conversation::admit`].
    pub(super) fn accept(bot: &Cookout, item: InboxItem) -> Accepted {
        if !item.is_mention() {
            return Accepted::Ignored;
        }
        let id = item.message.id;
        let thread = item.message.thread_id();
        let first_delivery = bot.ledger.lock().unwrap().claim(thread, id);
        if !first_delivery {
            return Accepted::Ignored;
        }
        if let Some(who) = refusal_for(bot, &item) {
            return Accepted::Refused { who, thread, id };
        }
        let author = &item.message.author.name;
        let facts = Admission {
            allowlisted: bot.allowed.contains(author),
            from_bot: *author == bot.agent.name || is_agent(&item),
            first_delivery,
        };
        let at = At {
            channel: item.message.channel.clone(),
            thread,
            message: id,
        };
        let task = strip_mention(&item.message.text, &bot.agent.name);
        match conversation::admit(CookoutIntake(()), facts, at, task, true) {
            Some(item) => Accepted::Admitted(item),
            // `refusal_for` turned it away already; never reached.
            None => Accepted::Refused {
                who: "an author intake refused",
                thread,
                id,
            },
        }
    }
}

use intake::{Accepted, CookoutIntake, accept};

impl Cookout {
    /// Marks the mention answered and acknowledges what no unfinished
    /// mention of the thread holds back.
    async fn finish(&self, thread: MessageId, id: MessageId) {
        let ready = self.ledger.lock().unwrap().finish(thread, id);
        for id in ready {
            match self.client.ack(id).await {
                Ok(_) => self.ledger.lock().unwrap().acked(id),
                // Still unread on the board, and still claimed here.
                Err(err) => {
                    eprintln!(
                        "cookout {}: could not acknowledge {id}: {err}",
                        self.agent.name
                    )
                }
            }
        }
    }

    /// Posts `parts` as replies in the mention's thread, then acknowledges
    /// the mention once no earlier one of the thread is unfinished. Returns
    /// whether every part was posted; the mention stays unread otherwise.
    async fn reply(&self, at: &At, parts: &[Escaped<Self>]) -> bool {
        let mut seen = (at.message != at.thread).then_some(at.message);
        for (i, part) in parts.iter().enumerate() {
            if let Err(err) = board::reply(
                &self.client,
                &at.channel,
                at.thread,
                &mut seen,
                part.as_str(),
            )
            .await
            {
                eprintln!(
                    "cookout {}: part {} of {} of the reply to {} was not posted: {err}",
                    self.agent.name,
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
