//! Events: which ones become a [`Mention`], and [`SlackBot`], which turns a
//! mention into a run and posts what happens.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::watch;
use tokio::time::MissedTickBehavior;

use super::api::SlackApi;
use super::connection::MentionHandler;
use super::render::{
    MESSAGE_LIMIT, answer_messages, escape, message_body, render_footer, render_status,
};
use crate::config::{Config, ConversationMode, SlackChannel, SlackConfig};
use crate::conversation::{
    self, Batches, ConversationLocks, Decision, Platform, StatusNotes, Turn, TurnItem, TurnNotes,
    TurnPolicy, decide_message, is_reset_for, project_name,
};
use crate::executor::{Executors, Progress};
use crate::followup;
use crate::store::{Conversation, Store, valid_reference};

/// How often the status message may be edited. `chat.update` is a Tier 3
/// method (about 50 calls a minute); this keeps one run near 10.
const STATUS_EDIT_EVERY: Duration = Duration::from_secs(6);

/// How many event ids are remembered to drop Slack's redeliveries.
const SEEN_EVENTS: usize = 2_000;

/// An app mention the bot acts on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mention {
    pub event_id: String,
    pub channel: String,
    pub user: String,
    /// The task: the text without the bot's mention, entities decoded.
    pub task: String,
    pub ts: String,
    /// Set when the mention was posted inside a thread.
    pub thread_ts: Option<String>,
    /// False for a plain `message` event in a channel with
    /// `require_mention = false`: there command words need the whole message.
    pub mentions_bot: bool,
}

impl Mention {
    /// The store key: the channel, or the channel and thread for a thread.
    /// The message's identity across event types: an `app_mention` and the
    /// `message` event for the same message share it.
    pub fn message_key(&self) -> String {
        format!("{}@{}", self.channel, self.ts)
    }

    pub fn conversation_id(&self) -> String {
        match &self.thread_ts {
            Some(thread) => format!("{}:{thread}", self.channel),
            None => self.channel.clone(),
        }
    }
}

/// Why an event was not acted on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ignored {
    NotAnEvent,
    NotAnAppMention,
    Subtype,
    FromABot,
    FromAnApp,
    Edited,
    WrongTeam,
    NotAllowlisted,
    UnconfiguredChannel,
    Malformed,
    /// An `app_mention` in a channel with `require_mention = false`: the
    /// message event for the same message is acted on instead.
    MentionFreeChannel,
    /// A plain `message` event that is not a task (see
    /// [`conversation::intake`]). Silent: carries no text, is not logged.
    Plain(conversation::Ignore),
}

#[derive(Deserialize)]
struct Callback {
    #[serde(rename = "type")]
    kind: Option<String>,
    team_id: Option<String>,
    event_id: Option<String>,
    event: Option<RawEvent>,
}

#[derive(Deserialize)]
struct RawEvent {
    #[serde(rename = "type")]
    kind: Option<String>,
    subtype: Option<String>,
    bot_id: Option<String>,
    bot_profile: Option<Value>,
    app_id: Option<String>,
    edited: Option<Value>,
    user: Option<String>,
    text: Option<String>,
    ts: Option<String>,
    channel: Option<String>,
    thread_ts: Option<String>,
    /// The files of a `file_share` message; only counted, never read.
    files: Option<Vec<Value>>,
}

/// Whether a `message` event's subtype makes it an ordinary message from a
/// person: none; `file_share` (a message with a file or screenshot
/// attached); or `thread_broadcast` (a thread reply also sent to the
/// channel; it carries the reply's `user`, `text` and `thread_ts`), which is
/// a message in its thread. Every other subtype is not.
fn ordinary_subtype(event: &RawEvent) -> bool {
    match event.subtype.as_deref() {
        None | Some("file_share") => true,
        Some("thread_broadcast") => event.thread_ts.is_some(),
        Some(_) => false,
    }
}

/// The line appended to a task that came with attached files: the bot does
/// not download or read them, so the agent can ask for what it needs.
pub fn files_note(count: usize) -> String {
    let files = if count == 1 { "file was" } else { "files were" };
    format!(
        "({count} {files} attached to this message; the bot cannot see attached files, so ask if you need their content.)"
    )
}

/// A Slack message timestamp: digits, a dot, digits.
pub(crate) fn valid_ts(ts: &str) -> bool {
    ts.split_once('.').is_some_and(|(a, b)| {
        !a.is_empty()
            && !b.is_empty()
            && a.len() + b.len() <= 30
            && a.chars().chain(b.chars()).all(|c| c.is_ascii_digit())
    })
}

/// The mention in an envelope, or why it is ignored. Only `events_api`
/// envelopes carrying an `app_mention` from a human on the allowlist, in a
/// configured channel (and the configured workspace, when one is set) pass.
pub fn mention_from(
    kind: &str,
    payload: &Value,
    config: &SlackConfig,
    bot_user: &str,
) -> Result<Mention, Ignored> {
    if kind != "events_api" {
        return Err(Ignored::NotAnEvent);
    }
    let callback = Callback::deserialize(payload).map_err(|_| Ignored::Malformed)?;
    if callback.kind.as_deref() != Some("event_callback") {
        return Err(Ignored::NotAnEvent);
    }
    let event = callback.event.ok_or(Ignored::Malformed)?;
    let plain = match event.kind.as_deref() {
        Some("app_mention") => false,
        Some("message") => true,
        _ => return Err(Ignored::NotAnAppMention),
    };
    if plain {
        return plain_message(callback.team_id, callback.event_id, event, config, bot_user);
    }
    // A mention-free channel acts on message events only: the same message,
    // mention included, also arrives as one, so the two never need pairing
    // up (not even across a restart).
    if event
        .channel
        .as_deref()
        .and_then(|channel| config.route(channel))
        .is_some_and(|route| !route.require_mention)
    {
        return Err(Ignored::MentionFreeChannel);
    }
    if event.subtype.is_some() {
        return Err(Ignored::Subtype);
    }
    // Slack marks messages posted by an app or bot with `bot_id` and
    // `bot_profile`; `app_id` appears on messages an app posted, also on a
    // user's behalf. None is on a message a person typed.
    if event.bot_id.is_some() || event.bot_profile.is_some() {
        return Err(Ignored::FromABot);
    }
    if event.app_id.is_some() {
        return Err(Ignored::FromAnApp);
    }
    if event.edited.is_some() {
        return Err(Ignored::Edited);
    }
    if let Some(team) = &config.team_id
        && callback.team_id.as_deref() != Some(team.as_str())
    {
        return Err(Ignored::WrongTeam);
    }
    let user = event.user.ok_or(Ignored::Malformed)?;
    if user == bot_user {
        return Err(Ignored::FromABot);
    }
    if !config.allowed_user_ids.contains(&user) {
        return Err(Ignored::NotAllowlisted);
    }
    let channel = event.channel.ok_or(Ignored::Malformed)?;
    if config.route(&channel).is_none() {
        return Err(Ignored::UnconfiguredChannel);
    }
    let (Some(event_id), Some(ts), Some(text)) = (callback.event_id, event.ts, event.text) else {
        return Err(Ignored::Malformed);
    };
    let task = task_text(&text, bot_user);
    // A `//` note stays a note when it mentions the bot, here too.
    if conversation::Incoming::new(true, false, true, true, &task).note {
        return Err(Ignored::Plain(conversation::Ignore::Note));
    }
    if !valid_ts(&ts) || event.thread_ts.as_deref().is_some_and(|t| !valid_ts(t)) {
        return Err(Ignored::Malformed);
    }
    Ok(Mention {
        event_id,
        channel,
        user,
        task,
        ts,
        thread_ts: event.thread_ts,
        mentions_bot: true,
    })
}

/// A `message` event (`message.channels`, `message.groups`): a task only in a
/// configured channel with `require_mention = false` (where it is the only
/// event acted on, mention or not), from an allowlisted
/// person, with no subtype or one of the two that mark a person's message
/// ([`ordinary_subtype`]; joins, edits, deletions and bot messages carry
/// others), not from a bot or an app, not edited, with text
/// that is not empty and does not start with `//`. Anything else is dropped
/// here, its text with it.
fn plain_message(
    team_id: Option<String>,
    event_id: Option<String>,
    event: RawEvent,
    config: &SlackConfig,
    bot_user: &str,
) -> Result<Mention, Ignored> {
    use conversation::{Incoming, intake};
    if let Some(team) = &config.team_id
        && team_id.as_deref() != Some(team.as_str())
    {
        return Err(Ignored::WrongTeam);
    }
    let ordinary = ordinary_subtype(&event) && event.edited.is_none();
    let channel = event.channel.ok_or(Ignored::Malformed)?;
    let Some(route) = config.route(&channel) else {
        return Err(Ignored::UnconfiguredChannel);
    };
    // Where a mention is needed, `app_mention` is the only event acted on.
    if route.require_mention {
        return Err(Ignored::Plain(conversation::Ignore::NoMention));
    }
    let text = event.text.unwrap_or_default();
    let mentions_bot = text.contains(&format!("<@{bot_user}"));
    let task = task_text(&text, bot_user);
    let user = event.user.unwrap_or_default();
    let from_bot = event.bot_id.is_some()
        || event.bot_profile.is_some()
        || event.app_id.is_some()
        || user == bot_user;
    let incoming = Incoming::new(
        config.allowed_user_ids.contains(&user),
        from_bot,
        ordinary,
        mentions_bot,
        &task,
    );
    intake(incoming, Some(route.require_mention)).map_err(Ignored::Plain)?;
    let attached = event.files.as_ref().map_or(0, Vec::len);
    // Counted whether or not the event says `file_share`: Slack's
    // `file_share` page says that subtype is no longer served, while the
    // `message` page still lists it; a `files` array is what counts.
    let task = if attached > 0 {
        format!("{task}\n\n{}", files_note(attached))
    } else {
        task
    };
    let (Some(event_id), Some(ts)) = (event_id, event.ts) else {
        return Err(Ignored::Malformed);
    };
    if !valid_ts(&ts) || event.thread_ts.as_deref().is_some_and(|t| !valid_ts(t)) {
        return Err(Ignored::Malformed);
    }
    Ok(Mention {
        event_id,
        channel,
        user,
        task,
        ts,
        thread_ts: event.thread_ts,
        mentions_bot,
    })
}

/// The text without the bot's mention (`<@ID>` or `<@ID|name>`), with
/// Slack's three entities decoded, trimmed.
pub fn task_text(text: &str, bot_user: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    let open = format!("<@{bot_user}");
    while let Some(i) = rest.find(&open) {
        let after = &rest[i + open.len()..];
        let end = match after.chars().next() {
            Some('>') => Some(1),
            Some('|') => after.find('>').map(|j| j + 1),
            _ => None,
        };
        match end {
            Some(end) => {
                out.push_str(&rest[..i]);
                rest = &after[end..];
            }
            None => {
                out.push_str(&rest[..i + open.len()]);
                rest = after;
            }
        }
    }
    out.push_str(rest);
    out.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&")
        .trim()
        .to_string()
}

/// Whether a message is new: neither its event id nor its channel and ts
/// were seen. Records both.
pub fn first_delivery(seen: &mut SeenEvents, mention: &Mention) -> bool {
    let new_event = seen.first_time(&mention.event_id);
    let new_message = seen.first_time(&mention.message_key());
    new_event && new_message
}

/// Event ids already acted on, oldest dropped first.
#[derive(Default)]
pub struct SeenEvents {
    set: HashSet<String>,
    order: VecDeque<String>,
}

impl SeenEvents {
    /// True the first time an id is seen.
    pub fn first_time(&mut self, id: &str) -> bool {
        if self.set.contains(id) {
            return false;
        }
        if self.order.len() >= SEEN_EVENTS
            && let Some(old) = self.order.pop_front()
        {
            self.set.remove(&old);
        }
        self.set.insert(id.to_string());
        self.order.push_back(id.to_string());
        true
    }
}

/// Turns a mention into a run and posts what happens.
pub struct SlackBot {
    pub config: Arc<Config>,
    pub executors: Arc<Executors>,
    pub store: Arc<Store>,
    pub api: Arc<dyn SlackApi>,
    /// The batches waiting in mention-free channels, and the conversation
    /// locks they wait for.
    pub batches: Batches<TurnItem<Mention>, String>,
}

const PLATFORM: Platform = Platform::Slack;

/// Slack's notes for [`conversation::take_turn`]. Every text is escaped,
/// the queued note included (through the trait's `say_queued`).
struct SlackNotes<'a>(&'a SlackBot);

#[async_trait]
impl TurnNotes for SlackNotes<'_> {
    const PLATFORM: Platform = PLATFORM;
    type Message = Mention;
    type Note = String;

    async fn say(&self, at: &Mention, text: &str) -> Option<String> {
        self.0.say(at, &escape(text)).await
    }

    async fn update(&self, at: &Mention, ts: &String, text: &str) {
        self.0.update(at, ts, &escape(text)).await
    }

    async fn remove(&self, at: &Mention, ts: &String) {
        self.0.remove_note(at, ts).await
    }
}

impl SlackBot {
    /// The conversation locks, shared with the other adapters and the
    /// follow-up source.
    fn locks(&self) -> &Arc<ConversationLocks> {
        self.batches.locks()
    }

    /// Posts bot-written text (already safe) in the mention's place.
    async fn say(&self, mention: &Mention, text: &str) -> Option<String> {
        let body = message_body(&mention.channel, text, mention.thread_ts.as_deref(), None);
        match self.api.post(body).await {
            Ok(ts) => Some(ts),
            Err(err) => {
                eprintln!("slack: could not post in {}: {err:#}", mention.channel);
                None
            }
        }
    }

    async fn update(&self, mention: &Mention, ts: &str, text: &str) {
        let body = message_body(&mention.channel, text, None, Some(ts));
        if let Err(err) = self.api.update(body).await {
            eprintln!(
                "slack: could not update status in {}: {err:#}",
                mention.channel
            );
        }
    }

    /// Waits for the conversation's turn (see [`conversation::take_turn`]):
    /// a mention-free channel batches, elsewhere each mention queues on its
    /// own. `None` when there is nothing more to do for this message.
    async fn take_turn(
        &self,
        route: &SlackChannel,
        id: &str,
        mention: Mention,
    ) -> Option<Turn<Mention>> {
        let item = TurnItem {
            task: mention.task.clone(),
            mentions_bot: mention.mentions_bot,
            msg: mention,
        };
        conversation::take_turn(
            &self.batches,
            &SlackNotes(self),
            id,
            item,
            TurnPolicy {
                batching: !route.require_mention,
                when_full: Some(conversation::QUEUE_FULL_NOTE),
            },
        )
        .await
    }

    /// Removes a queued note once its run starts (see
    /// [`conversation::remove_queued_note`]).
    async fn remove_note(&self, mention: &Mention, ts: &str) {
        conversation::remove_queued_note(
            PLATFORM,
            self.api.delete(&mention.channel, ts),
            || async {
                let body = message_body(
                    &mention.channel,
                    conversation::QUEUED_NOTE_STARTED,
                    None,
                    Some(ts),
                );
                self.api.update(body).await
            },
        )
        .await;
    }

    async fn store_call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Store) -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || f(&store)).await?
    }

    /// Saves the conversation's run; returns whether it was saved. A failure
    /// is logged and does not stop the run (the answer says it was not saved).
    async fn remember(&self, id: &str, run: Conversation, route: &SlackChannel) -> bool {
        if !self.store.is_open() {
            // The answer already says conversation memory is unavailable.
            return true;
        }
        let (key, project) = (id.to_string(), route.project.clone());
        match self
            .store_call(move |store| {
                store.set_conversation(PLATFORM.store_name(), &key, &run, &project)
            })
            .await
        {
            Ok(()) => {
                self.locks().saved(PLATFORM, id);
                true
            }
            Err(err) => {
                eprintln!("slack: could not save conversation {id}: {err:#}");
                false
            }
        }
    }

    /// Forgets the conversation's run: `Ok(true)` when one was stored. When
    /// the store fails, the run is ignored for this process's lifetime.
    async fn clear(&self, id: &str) -> anyhow::Result<bool> {
        if !self.store.is_open() {
            // Nothing to delete now; the run stored before stays ignored if
            // the store opens later.
            self.locks().forget(PLATFORM, id);
            return Ok(false);
        }
        let key = id.to_string();
        let result = self
            .store_call(move |store| store.clear_conversation(PLATFORM.store_name(), &key))
            .await;
        match &result {
            Ok(_) => self.locks().saved(PLATFORM, id),
            Err(err) => {
                eprintln!("slack: could not reset conversation {id}: {err:#}");
                self.locks().forget(PLATFORM, id);
            }
        }
        result
    }
}

#[async_trait]
impl MentionHandler for SlackBot {
    async fn handle(&self, mention: Mention) {
        let Some(route) = self
            .config
            .slack
            .as_ref()
            .and_then(|slack| slack.route(&mention.channel))
            .cloned()
        else {
            return;
        };
        let id = mention.conversation_id();
        let Some(Turn {
            guard: _guard,
            msg: mention,
            task,
            mentions_bot,
            ..
        }) = self.take_turn(&route, &id, mention).await
        else {
            return;
        };

        // Reset must work even when the stored row is invalid.
        let memory_off = !self.store.is_open();
        let stored = if is_reset_for(&task, mentions_bot)
            || memory_off
            || route.conversation == ConversationMode::Fresh
            || self.locks().is_forgotten(PLATFORM, &id)
        {
            Ok(None)
        } else {
            let (id, project) = (id.clone(), route.project.clone());
            self.store_call(move |store| store.conversation(PLATFORM.store_name(), &id, &project))
                .await
        };
        let stored = match stored {
            Ok(stored) => stored,
            Err(err) => {
                let text = format!(
                    "Cannot read conversation: {}. Send @bot new <task>.",
                    escape(&err.to_string())
                );
                self.say(&mention, &escape_bot_hint(&text)).await;
                return;
            }
        };
        let (task, continuation, reset) =
            match decide_message(&route, &task, mentions_bot, None, stored.as_ref()) {
                Decision::Run {
                    task,
                    continuation,
                    reset,
                } => (task, continuation, reset),
                Decision::Reset => {
                    let text = match self.clear(&id).await {
                        Ok(_) => {
                            "Conversation forgotten. Mention me with a task to start a new run."
                        }
                        Err(_) => conversation::FORGOTTEN_NOT_SAVED,
                    };
                    self.say(&mention, &escape(text)).await;
                    return;
                }
                Decision::Refuse(reason) => {
                    self.say(&mention, &escape(reason)).await;
                    return;
                }
            };
        let mut notes = StatusNotes {
            memory_off,
            ..StatusNotes::default()
        };
        if reset {
            match self.clear(&id).await {
                Ok(existed) => notes.new_conversation = existed,
                Err(_) => {
                    notes.new_conversation = true;
                    notes.not_saved = true;
                }
            }
        }
        let kind = route.executor;
        let Some(executor) = self.executors.get(&kind).cloned() else {
            self.say(&mention, &format!("No `{kind}` executor is available."))
                .await;
            return;
        };
        // The reference the store holds for this conversation; a write is
        // needed only when a run changes it.
        let mut saved = stored
            .filter(|stored| continuation.as_ref() == Some(stored))
            .map(|stored| stored.reference);
        let mut job = conversation::job_for(&self.config, &route, &task, continuation, PLATFORM);
        // Follow-ups work in Slack conversations too: a new run learns the
        // directive (unless the shared code already added the paragraph).
        if job.continue_from.is_none()
            && self.config.follow_ups.enabled
            && !PLATFORM.supports_follow_ups()
        {
            job.prompt = format!(
                "{}\n\n{}",
                job.prompt,
                followup::prompt_paragraph(&self.config.follow_ups)
            );
        }
        eprintln!(
            "slack: user {} in channel {}: running {kind} in {}{}",
            mention.user,
            mention.channel,
            job.project.display(),
            if job.continue_from.is_some() {
                " (continuing)"
            } else {
                ""
            }
        );

        let project = project_name(&job.project);
        let started = Instant::now();
        let status_text = |progress: &Progress, outcome| {
            render_status(kind, &project, started.elapsed(), progress, outcome)
        };
        let mut shown = status_text(&Progress::default(), None);
        let status = self.say(&mention, &shown).await;
        let (progress_tx, mut progress_rx) = watch::channel(Progress::default());
        let run = executor.run(&job, &progress_tx);
        tokio::pin!(run);
        let mut tick = tokio::time::interval(STATUS_EDIT_EVERY);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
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
                        if self.remember(&id, run, &route).await {
                            saved = Some(reference);
                        } else {
                            notes.not_saved = true;
                        }
                    }
                }
                _ = tick.tick() => {
                    let text = status_text(&progress_rx.borrow(), None);
                    if text != shown && let Some(ts) = &status {
                        self.update(&mention, ts, &text).await;
                        shown = text;
                    }
                }
            }
        };
        let progress = progress_rx.borrow().clone();
        let elapsed = started.elapsed();
        if let Some(ts) = &status
            && let Err(err) = self.api.delete(&mention.channel, ts).await
        {
            eprintln!("slack: could not delete status: {err:#}");
            let text = render_status(kind, &project, elapsed, &progress, Some(result.is_ok()));
            self.update(&mention, ts, &text).await;
        }

        let mut reference = job.continue_from.clone();
        let mut part: Option<String> = None;
        let answer = match result {
            Ok(out) => {
                if let Some(new) = out.reference.filter(|r| valid_reference(r)) {
                    reference = Some(new.clone());
                }
                if let Some(new) = reference.clone()
                    && saved.as_deref() != Some(new.as_str())
                {
                    let run = Conversation {
                        executor: kind,
                        reference: new,
                    };
                    if !self.remember(&id, run, &route).await {
                        notes.not_saved = true;
                    }
                }
                // A directive on the last line is stripped and stored, and
                // the small last line says so.
                let origin = followup::Origin {
                    conversation_id: id.clone(),
                    channel_id: 0,
                    route_channel_id: 0,
                    executor: kind,
                    reference,
                    project: route.project.clone(),
                };
                let settings = self.config.follow_ups.clone();
                let reply = out.reply;
                let now = chrono::Utc::now().timestamp();
                let handled = self
                    .store_call(move |store| {
                        Ok(followup::after_answer_on(
                            PLATFORM, &settings, store, &origin, &reply, now,
                        ))
                    })
                    .await;
                let reply = match handled {
                    Ok(handled) => {
                        part = handled.part;
                        handled.body
                    }
                    Err(err) => {
                        eprintln!("slack: follow-up handling failed: {err:#}");
                        String::new()
                    }
                };
                if reply.trim().is_empty() {
                    "(the agent gave no answer)".to_string()
                } else {
                    reply
                }
            }
            Err(err) => {
                eprintln!("slack: run failed: {err:#}");
                format!(
                    "The run failed: {err}{}",
                    if job.continue_from.is_some() {
                        ". Send @bot new <task> to start a fresh run."
                    } else {
                        ""
                    }
                )
            }
        };
        let mut footer = render_footer(kind, elapsed, &progress) + &notes.suffix();
        if let Some(part) = part {
            footer.push_str(&format!(" · {}", escape(&part)));
        }
        let messages = answer_messages(&answer, &footer, MESSAGE_LIMIT);
        let count = messages.len();
        for (i, message) in messages.iter().enumerate() {
            if self.say(&mention, message).await.is_none() {
                // The rest is still tried: a lost middle part beats a lost end.
                eprintln!(
                    "slack: part {} of {count} of the answer in {} was lost",
                    i + 1,
                    mention.channel
                );
            }
        }
    }
}

/// Bot-written hints mention `<task>`; escaping keeps them literal.
fn escape_bot_hint(text: &str) -> String {
    text.replace("<task>", "&lt;task&gt;")
}

#[cfg(test)]
#[path = "tests/handler.rs"]
pub(super) mod tests;

/// Slack's answer flow end to end through the fake Web API.
#[cfg(test)]
#[path = "tests/answer.rs"]
mod answer_tests;
