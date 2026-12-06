//! Events: which ones become a [`Mention`], and [`Slack`], Slack's side of
//! the shared answer flow ([`SlackBot`] runs it for each mention).

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;

use super::api::SlackApi;
use super::connection::MentionHandler;
use super::render::{
    MESSAGE_LIMIT, answer_messages, escape, message_body, render_footer, render_status,
};
use crate::core::config::{ExecutorKind, SlackChannel, SlackConfig};
use crate::core::conversation::{
    self, Conversations, Escaped, FooterView, Platform, StatusView, TurnItem, TurnNotes, TurnPolicy,
};
use crate::executors::Job;
use crate::platforms::ChatPlatform;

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
    /// Slack delivered an event or message again ([`first_delivery`]).
    Redelivered,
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

/// Slack's intake: the only module that can make [`SlackIntake`], so the
/// only place a Slack message becomes a [`TurnItem`].
mod intake {
    use std::sync::Mutex;

    use serde_json::Value;

    use super::{Ignored, Mention, SeenEvents, first_delivery, mention_from};
    use crate::core::config::SlackConfig;
    use crate::core::conversation::{self, Admission, IntakeKey, TurnItem};

    /// Slack's intake key ([`IntakeKey`]); the private field keeps every
    /// other module from making one.
    pub struct SlackIntake(());

    impl IntakeKey for SlackIntake {
        type Message = Mention;
    }

    /// Slack's intake end to end: [`mention_from`] (workspace, channel,
    /// allow-list, bots and apps), then [`first_delivery`] (Slack's
    /// redeliveries), then [`conversation::admit`] with the author checked
    /// against the allow-list and the bot again, from what the mention
    /// keeps.
    pub(in crate::platforms::slack) fn accept_event(
        kind: &str,
        payload: &Value,
        config: &SlackConfig,
        bot_user: &str,
        seen: &Mutex<SeenEvents>,
    ) -> Result<TurnItem<SlackIntake>, Ignored> {
        let mention = mention_from(kind, payload, config, bot_user)?;
        let first = first_delivery(&mut seen.lock().unwrap(), &mention);
        if !first {
            return Err(Ignored::Redelivered);
        }
        let facts = Admission {
            allowlisted: config.allowed_user_ids.contains(&mention.user),
            from_bot: mention.user == bot_user,
            first_delivery: first,
        };
        let (task, mentions_bot) = (mention.task.clone(), mention.mentions_bot);
        // `mention_from` refused what `admit` would; never reached.
        conversation::admit(SlackIntake(()), facts, mention, task, mentions_bot)
            .ok_or(Ignored::NotAllowlisted)
    }

    /// A mention handed straight to the flow by a test, past intake.
    #[cfg(test)]
    pub(crate) fn admitted(mention: Mention) -> TurnItem<SlackIntake> {
        let (task, mentions_bot) = (mention.task.clone(), mention.mentions_bot);
        conversation::admit(
            SlackIntake(()),
            conversation::ADMITTED,
            mention,
            task,
            mentions_bot,
        )
        .expect("every fact passes")
    }
}

#[cfg(test)]
pub(crate) use intake::admitted;
pub(in crate::platforms::slack) use intake::{SlackIntake, accept_event};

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

/// Slack's side of a conversation: its Web API, and how the bot's messages
/// are written there. Every text is escaped: notes here, the status and
/// the answer in [`render`](super::render).
pub struct Slack {
    pub api: Arc<dyn SlackApi>,
}

/// Turns a mention into a run and posts what happens.
pub type SlackBot = Conversations<Slack>;

const PLATFORM: Platform = Platform::SLACK;

impl Slack {
    /// Posts text that is already safe in the mention's place.
    async fn post(&self, mention: &Mention, text: &str) -> Option<String> {
        let body = message_body(&mention.channel, text, mention.thread_ts.as_deref(), None);
        match self.api.post(body).await {
            Ok(ts) => Some(ts),
            Err(err) => {
                eprintln!("slack: could not post in {}: {err:#}", mention.channel);
                None
            }
        }
    }

    /// Replaces a posted message's text with text that is already safe.
    async fn edit(&self, mention: &Mention, ts: &str, text: &str) {
        let body = message_body(&mention.channel, text, None, Some(ts));
        if let Err(err) = self.api.update(body).await {
            eprintln!(
                "slack: could not update status in {}: {err:#}",
                mention.channel
            );
        }
    }
}

/// Slack's notes. Every text is escaped, the queued note included (through
/// the trait's `say_queued`).
#[async_trait]
impl TurnNotes for Slack {
    const PLATFORM: Platform = PLATFORM;
    type Message = Mention;
    type Note = String;
    type Intake = SlackIntake;

    fn escape(text: &str) -> String {
        escape(text)
    }

    async fn say(&self, at: &Mention, text: &Escaped<Self>) -> Option<String> {
        self.post(at, text.as_str()).await
    }

    async fn update(&self, at: &Mention, ts: &String, text: &Escaped<Self>) {
        self.edit(at, ts, text.as_str()).await
    }

    /// Removes a queued note once its run starts (see
    /// [`conversation::remove_queued_note`]).
    async fn remove(&self, at: &Mention, ts: &String) {
        conversation::remove_queued_note(PLATFORM, self.api.delete(&at.channel, ts), || async {
            let body = message_body(
                &at.channel,
                conversation::QUEUED_NOTE_STARTED,
                None,
                Some(ts),
            );
            self.api.update(body).await
        })
        .await;
    }
}

#[async_trait]
impl ChatPlatform for Slack {
    type Route = SlackChannel;

    /// `chat.update` is a Tier 3 method (about 50 calls a minute); this
    /// keeps one run near 10.
    const STATUS_EDIT_EVERY: Duration = Duration::from_secs(6);

    fn log_run(&self, at: &Mention, executor: ExecutorKind, job: &Job) {
        eprintln!(
            "slack: user {} in channel {}: running {executor} in {}{}",
            at.user,
            at.channel,
            job.project.display(),
            if job.continue_from.is_some() {
                " (continuing)"
            } else {
                ""
            }
        );
    }

    fn status(&self, view: &StatusView<'_>) -> String {
        render_status(
            view.executor,
            view.project,
            view.elapsed,
            view.progress,
            view.outcome,
        )
    }

    async fn post_status(&self, at: &Mention, status: &Escaped<Self>) -> Option<String> {
        self.post(at, status.as_str()).await
    }

    async fn edit_status(&self, at: &Mention, ts: &String, status: &Escaped<Self>) {
        self.edit(at, ts, status.as_str()).await
    }

    async fn delete_status(&self, at: &Mention, ts: &String) -> bool {
        match self.api.delete(&at.channel, ts).await {
            Ok(()) => true,
            Err(err) => {
                eprintln!("slack: could not delete status: {err:#}");
                false
            }
        }
    }

    fn answer_parts(&self, answer: &str, footer: &FooterView<'_>) -> Vec<String> {
        let mut line = render_footer(footer.executor, footer.elapsed, footer.progress)
            + &footer.notes.suffix();
        if let Some(part) = footer.follow_up {
            line.push_str(&format!(" · {}", escape(part)));
        }
        answer_messages(answer, &line, MESSAGE_LIMIT)
    }

    async fn post_answer(&self, at: &Mention, parts: Vec<Escaped<Self>>) {
        let count = parts.len();
        for (i, part) in parts.iter().enumerate() {
            if self.post(at, part.as_str()).await.is_none() {
                // The rest is still tried: a lost middle part beats a lost end.
                eprintln!(
                    "slack: part {} of {count} of the answer in {} was lost",
                    i + 1,
                    at.channel
                );
            }
        }
    }
}

#[async_trait]
impl MentionHandler for SlackBot {
    /// Answers a mention in its channel's conversation (see
    /// [`Conversations::answer`]): a mention-free channel batches the
    /// messages that arrive during a run, elsewhere each queues on its own.
    async fn handle(&self, item: TurnItem<SlackIntake>) {
        let mention = item.msg();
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
        let policy = TurnPolicy {
            batching: !route.require_mention,
            when_full: Some(conversation::QUEUE_FULL_NOTE),
        };
        self.answer(&id, item, &route, policy).await;
    }
}

#[cfg(test)]
#[path = "tests/handler.rs"]
pub(super) mod tests;

/// Slack's answer flow end to end through the fake Web API.
#[cfg(test)]
#[path = "tests/answer.rs"]
mod answer_tests;
