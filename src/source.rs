//! Event sources turn something from the outside world (a chat mention, a
//! clock, GitHub polling, later a webhook) into executor jobs, and report the
//! result back where it came from.
//!
//! Proactive sources (check-ins, GitHub and Sentry events, follow-ups) post to
//! a [`Target`]: a Discord channel from the config, a Discord channel that
//! registered itself, a Slack channel from the config, or a channel on the
//! cookout board, written by a configured agent. Their messages are built
//! once as [`Message`], rendered for each platform.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use anyhow::Context;
use async_trait::async_trait;
use tokio::sync::watch;

use crate::config::{
    ChannelRoute, Config, ConversationMode, CookoutAgent, Destination, ExecutorKind, SlackChannel,
};
use crate::conversation::{ConversationLocks, Platform, Route, project_name};
use crate::cookout::board::{Board, conversation_key};
use crate::cookout::text as cookout_text;
use crate::core::untrusted;
use crate::discord::{self, Http};
use crate::executor::{Executor, Executors, Job, Progress, RunOutput};
use crate::executors::claude::config::PermissionMode;
use crate::register;
use crate::slack::{self, SlackApi};
use crate::store::{Conversation, Registration, Store, valid_reference};

#[async_trait]
pub trait Source: Send {
    /// Short name for logs.
    fn name(&self) -> &'static str;

    /// Receives events until the source stops or fails. Each accepted event is
    /// handed to an executor and its outcome reported back to the origin.
    async fn run(self: Box<Self>) -> anyhow::Result<()>;
}

/// The agent answers with exactly this when nothing needs the owner; the bot
/// then posts nothing.
pub const SILENCE_SENTINEL: &str = "NOTHING_TO_REPORT";

/// Whether the agent's answer is the silence sentinel. Only an answer that is
/// nothing but the sentinel counts (code quotes, bold and a full stop around it
/// are forgiven); when in doubt the answer is posted.
pub fn is_silent(reply: &str) -> bool {
    reply
        .trim_matches(|c: char| c.is_whitespace() || "`*.\"'".contains(c))
        .eq(SILENCE_SENTINEL)
}

// ---------------------------------------------------------------------------
// Messages
// ---------------------------------------------------------------------------

/// One piece of bot-written text. `Text`, `Bold` and `Code` may hold outside
/// text (already cut and cleaned for Discord by the caller); a link holds a
/// URL the caller checked (`untrusted::clean_link`).
#[derive(Debug, Clone, PartialEq, Eq)]
enum Part {
    Text(String),
    Bold(String),
    Code(String),
    Link(String),
}

/// Bot-written text with its outside parts marked, so each platform can
/// render it by its own rules: Discord as before, Slack escaped.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Rich(Vec<Part>);

impl Rich {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn text(mut self, text: impl Into<String>) -> Self {
        self.0.push(Part::Text(text.into()));
        self
    }
    pub fn bold(mut self, text: impl Into<String>) -> Self {
        self.0.push(Part::Bold(text.into()));
        self
    }
    pub fn code(mut self, text: impl Into<String>) -> Self {
        self.0.push(Part::Code(text.into()));
        self
    }
    /// A bare link: `<url>` on both platforms (no embed on Discord).
    pub fn link(mut self, url: impl Into<String>) -> Self {
        self.0.push(Part::Link(url.into()));
        self
    }
    pub fn append(mut self, other: Rich) -> Self {
        self.0.extend(other.0);
        self
    }

    pub fn discord(&self) -> String {
        self.0
            .iter()
            .map(|part| match part {
                Part::Text(text) => text.clone(),
                Part::Bold(text) => format!("**{text}**"),
                Part::Code(text) => format!("`{text}`"),
                Part::Link(url) => format!("<{url}>"),
            })
            .collect()
    }

    /// Slack's form: every text part escaped, links as `<url>` with the
    /// characters Slack reads inside a link made harmless.
    pub fn slack(&self) -> String {
        self.0
            .iter()
            .map(|part| match part {
                Part::Text(text) => slack::escape(text),
                Part::Bold(text) => format!("*{}*", slack::escape(text)),
                Part::Code(text) => format!("`{}`", slack::escape(text)),
                Part::Link(url) => format!("<{}>", slack_url(url)),
            })
            .collect()
    }

    /// cookout's form (Markdown): every text part shown as written, and no
    /// `@name` in it mentions anyone on the board.
    pub fn cookout(&self) -> String {
        self.0
            .iter()
            .map(|part| match part {
                Part::Text(text) => cookout_text::plain(text),
                Part::Bold(text) => format!("**{}**", cookout_text::plain(text)),
                Part::Code(text) => cookout_text::code(text),
                Part::Link(url) => cookout_text::link(url),
            })
            .collect()
    }
}

/// A URL inside Slack's `<...>`: `&` escaped, and `|`, `<`, `>` (which would
/// end the link or start a label) percent-encoded.
fn slack_url(url: &str) -> String {
    url.replace('&', "&amp;")
        .replace('|', "%7C")
        .replace('<', "%3C")
        .replace('>', "%3E")
}

/// A message a proactive source posts, rendered for each platform.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    /// One Discord message (`discord::post` splits it if needed).
    pub discord: String,
    /// The Slack messages, in order, each below Slack's limit.
    pub slack: Vec<String>,
    /// The cookout messages, in order, each below the board's limit: the
    /// first opens a thread, the rest are replies in it.
    pub cookout: Vec<String>,
    /// The run behind the message and its project. On Slack, posting makes it
    /// the channel's current conversation (Slack has no reply footer).
    pub run: Option<(Conversation, PathBuf)>,
}

impl Message {
    /// A notice without a run.
    pub fn notice(text: &Rich) -> Self {
        Self {
            discord: text.discord(),
            slack: slack::split_escaped(&text.slack(), slack::MESSAGE_LIMIT),
            cookout: cookout_text::split(&text.cookout(), None),
            run: None,
        }
    }
}

/// How one proactive run (scheduled check-in or external event) ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// Nothing needs the owner: post nothing.
    Silent,
    /// The message to post.
    Report(Message),
    /// The run failed; the message says how.
    Failed(Message),
}

/// Formats a proactive message (check-in or external event) for Discord with
/// its header, neutralized answer (or error) and continuation footer so a
/// Discord reply resumes the same run (`discord::continuation_in`).
pub fn format_proactive_message(
    header: &str,
    failed_header: &str,
    executor: ExecutorKind,
    link: Option<&str>,
    result: &anyhow::Result<RunOutput>,
) -> String {
    let link = link
        .map(|link| format!(" · [open in T3](<{link}>)"))
        .unwrap_or_default();
    match result {
        Ok(out) => {
            // The answer can repeat text the agent read; only the footer
            // added below may name the run.
            let reply = match out.reply.trim() {
                "" => "(the agent gave no answer)".to_string(),
                reply => untrusted::defuse_bot_markers(reply),
            };
            let footer = out
                .reference
                .as_deref()
                .map(|reference| format!("\n\n-# {executor} `{reference}`"))
                .unwrap_or_default();
            format!("{header}{link}\n{reply}{footer}")
        }
        Err(err) => format!(
            "{failed_header}{link}\n{}",
            untrusted::defuse_bot_markers(&err.to_string())
        ),
    }
}

/// The same message for Slack: the escaped header, the escaped answer (or
/// error) split below Slack's limit, and on an answer Slack's small last line
/// (executor, time, T3 link). No run reference is shown: the run is stored as
/// the channel's conversation instead.
pub fn format_proactive_slack(
    header: &Rich,
    failed_header: &Rich,
    executor: ExecutorKind,
    progress: &Progress,
    elapsed: std::time::Duration,
    result: &anyhow::Result<RunOutput>,
) -> Vec<String> {
    let (header, mut messages) = match result {
        Ok(out) => {
            let header = header.slack();
            let body = match out.reply.trim() {
                "" => "(the agent gave no answer)",
                reply => reply,
            };
            let footer = slack::render_footer(executor, elapsed, progress);
            let limit = slack::MESSAGE_LIMIT - header.chars().count() - 1;
            (header, slack::answer_messages(body, &footer, limit))
        }
        Err(err) => {
            let header = failed_header.slack();
            let limit = slack::MESSAGE_LIMIT - header.chars().count() - 1;
            let body = slack::escape(&err.to_string());
            (header, slack::split_escaped(&body, limit))
        }
    };
    messages[0] = format!("{header}\n{}", messages[0]);
    messages
}

/// The same message for cookout: the header, the answer (or error) with no
/// `@name` in it mentioning anyone, and on an answer the adapter's last line
/// (executor, project, time, T3 link), split below the board's limit. As on
/// Slack, the run is stored as the thread's conversation, not shown.
pub fn format_proactive_cookout(
    header: &Rich,
    failed_header: &Rich,
    executor: ExecutorKind,
    project: &Path,
    progress: &Progress,
    elapsed: std::time::Duration,
    result: &anyhow::Result<RunOutput>,
) -> Vec<String> {
    match result {
        Ok(out) => {
            // The agent writes Markdown; only its mentions are taken out,
            // since it may quote text it read.
            let body = match out.reply.trim() {
                "" => "(the agent gave no answer)".to_string(),
                reply => cookout_text::defuse_mentions(reply),
            };
            let footer = crate::cookout::source::render_footer(
                executor,
                &project_name(project),
                elapsed,
                progress,
            );
            cookout_text::split(&format!("{}\n{body}", header.cookout()), Some(&footer))
        }
        Err(err) => cookout_text::split(
            &format!(
                "{}\n{}",
                failed_header.cookout(),
                cookout_text::plain(&err.to_string())
            ),
            None,
        ),
    }
}

/// Runs one proactive job to its end and builds the message. Posting is the
/// caller's job.
pub async fn run_proactive_job(
    job: &Job,
    executor_kind: ExecutorKind,
    executor: &dyn Executor,
    header: &Rich,
    failed_header: &Rich,
) -> Outcome {
    let (progress_tx, progress_rx) = watch::channel(Progress::default());
    let started = Instant::now();
    let result = executor.run(job, &progress_tx).await;
    if let Ok(out) = &result
        && is_silent(&out.reply)
    {
        return Outcome::Silent;
    }
    let progress = progress_rx.borrow().clone();
    let message = Message {
        discord: format_proactive_message(
            &header.discord(),
            &failed_header.discord(),
            executor_kind,
            progress.link.as_deref(),
            &result,
        ),
        slack: format_proactive_slack(
            header,
            failed_header,
            executor_kind,
            &progress,
            started.elapsed(),
            &result,
        ),
        cookout: format_proactive_cookout(
            header,
            failed_header,
            executor_kind,
            &job.project,
            &progress,
            started.elapsed(),
            &result,
        ),
        run: result
            .as_ref()
            .ok()
            .and_then(|out| out.reference.clone())
            .filter(|reference| valid_reference(reference))
            .map(|reference| {
                (
                    Conversation {
                        executor: executor_kind,
                        reference,
                    },
                    job.project.clone(),
                )
            }),
    };
    match result {
        Ok(_) => Outcome::Report(message),
        Err(_) => Outcome::Failed(message),
    }
}

// ---------------------------------------------------------------------------
// Targets
// ---------------------------------------------------------------------------

/// The route a target runs under.
#[derive(Debug, Clone)]
pub enum TargetRoute {
    Discord(ChannelRoute),
    Slack(SlackChannel),
    Cookout(CookoutAgent),
}

impl Route for TargetRoute {
    fn project(&self) -> &Path {
        match self {
            TargetRoute::Discord(route) => &route.project,
            TargetRoute::Slack(route) => &route.project,
            TargetRoute::Cookout(route) => &route.project,
        }
    }
    fn executor(&self) -> ExecutorKind {
        match self {
            TargetRoute::Discord(route) => route.executor,
            TargetRoute::Slack(route) => route.executor,
            TargetRoute::Cookout(route) => route.executor,
        }
    }
    fn worktree(&self) -> Option<&str> {
        match self {
            TargetRoute::Discord(route) => route.worktree.as_deref(),
            TargetRoute::Slack(route) => route.worktree.as_deref(),
            TargetRoute::Cookout(route) => route.worktree.as_deref(),
        }
    }
    fn conversation(&self) -> ConversationMode {
        match self {
            TargetRoute::Discord(route) => route.conversation,
            TargetRoute::Slack(route) => route.conversation,
            TargetRoute::Cookout(route) => route.conversation,
        }
    }
}

/// A place the bot may post on its own, with the route that runs its jobs.
#[derive(Debug, Clone)]
pub struct Target {
    pub route: TargetRoute,
    /// A Discord channel that registered itself (`[discord.auto_register]`):
    /// its executor comes from there, so it is checked at each use.
    pub registered: bool,
}

/// Resolves a destination as things stand: a Discord channel from the config
/// (which wins over a registration for the same id), else a registration that
/// still passes every check (`register::load_routes`); a Slack channel from
/// `[[slack.channels]]`; a cookout agent from `[[cookout.agent]]`. `None`
/// means the Discord channel is not (or no longer) registered.
pub fn resolve_target(
    config: &Config,
    destination: &Destination,
    registrations: &[Registration],
) -> Option<Target> {
    let (route, registered) = match destination {
        Destination::Discord(id) => match config.discord.route(*id) {
            Some(route) => (TargetRoute::Discord(route.clone()), false),
            None => {
                config.discord.auto_register.as_ref()?;
                let route = register::load_routes(&config.discord, registrations)
                    .into_iter()
                    .find(|route| route.channel_id == *id)?;
                (TargetRoute::Discord(route), true)
            }
        },
        Destination::Slack(id) => (
            TargetRoute::Slack(config.slack.as_ref()?.route(id)?.clone()),
            false,
        ),
        Destination::Cookout { agent, .. } => (
            TargetRoute::Cookout(config.cookout.as_ref()?.agent(agent)?.clone()),
            false,
        ),
    };
    Some(Target { route, registered })
}

/// Why event runs (GitHub, Sentry: text from strangers, run unattended) may
/// not use an executor, if they may not: only `claude` in plan mode is
/// read-only.
pub fn read_only_problem(config: &Config, executor: ExecutorKind) -> Option<String> {
    let mode = config.executors.claude.permission_mode;
    (executor != ExecutorKind::Claude || mode != PermissionMode::Plan).then(|| {
        format!(
            "event runs must use the `claude` executor with `executors.claude.permission_mode = \
             \"plan\"` (this target uses `{executor}` with `{}`)",
            mode.as_cli_arg()
        )
    })
}

/// Resolves a watch's target again right before each event's run
/// ([`crate::poll::Recheck`]): the route must still be there, pass the
/// read-only rule and name the same project and executor.
pub struct TargetRecheck<'a> {
    pub runner: &'a ProactiveRunner,
    pub destination: &'a Destination,
    pub label: &'a str,
}

#[async_trait]
impl crate::poll::Recheck for TargetRecheck<'_> {
    async fn still_valid(&self, route: &(dyn Route + Sync)) -> bool {
        let mut presence = Presence::Ready;
        self.runner
            .target_for(self.destination, self.label, true, &mut presence)
            .await
            .is_some_and(|target| {
                target.route.project() == route.project()
                    && target.route.executor() == route.executor()
            })
    }
}

/// Where one conversation's messages go: a Discord channel or thread, or a
/// Slack channel with the thread, if any.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Place {
    Discord(u64),
    Slack {
        channel: String,
        thread_ts: Option<String>,
    },
}

/// What a source last knew about its target, so the log says once when the
/// target goes idle and once when it comes back.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Presence {
    #[default]
    Unknown,
    Ready,
    /// Not configured and not registered: idle.
    Missing,
    /// Registered with an executor event runs may not use: idle.
    Refused,
}

/// Shared posting clients, store and executor lookup for proactive sources
/// (schedules, GitHub and Sentry events, follow-ups).
pub struct ProactiveRunner {
    pub http: Http,
    /// Slack's Web API (paced); set when `[slack]` is configured.
    pub slack: Option<Arc<dyn SlackApi>>,
    /// The cookout agents' clients, shared with the adapter; set when
    /// `[cookout]` is configured.
    pub cookout: Option<Arc<Board>>,
    /// Registrations are read here; a Slack post stores its run here.
    pub store: Option<Arc<Store>>,
    /// The conversation locks shared with the chat adapters.
    pub locks: Arc<ConversationLocks>,
    pub config: Arc<Config>,
    pub executors: Arc<Executors>,
}

impl ProactiveRunner {
    pub fn new(token: &str, config: Arc<Config>, executors: Arc<Executors>) -> Self {
        Self {
            // Posting needs only the REST APIs, so proactive sources have
            // their own client and do not depend on a gateway or socket.
            http: Http::new(token),
            slack: None,
            cookout: None,
            store: None,
            locks: Arc::default(),
            config,
            executors,
        }
    }

    pub fn with_slack(mut self, api: Option<Arc<dyn SlackApi>>) -> Self {
        self.slack = api;
        self
    }

    pub fn with_cookout(mut self, board: Option<Arc<Board>>) -> Self {
        self.cookout = board;
        self
    }

    pub fn with_locks(mut self, locks: Arc<ConversationLocks>) -> Self {
        self.locks = locks;
        self
    }

    pub fn with_store(mut self, store: Arc<Store>) -> Self {
        self.store = Some(store);
        self
    }

    pub fn executor(&self, kind: ExecutorKind) -> anyhow::Result<&Arc<dyn Executor>> {
        self.executors
            .get(&kind)
            .with_context(|| format!("no `{kind}` executor is available"))
    }

    /// The destination's target now; reads the registrations only when the
    /// config does not settle it.
    pub async fn resolve(&self, destination: &Destination) -> anyhow::Result<Option<Target>> {
        if let Some(target) = resolve_target(&self.config, destination, &[]) {
            return Ok(Some(target));
        }
        let needs_store = matches!(destination, Destination::Discord(_))
            && self.config.discord.auto_register.is_some();
        // Without an open store there are no registrations (logged once).
        let Some(store) = self
            .store
            .clone()
            .filter(|store| needs_store && store.is_open())
        else {
            return Ok(None);
        };
        let registrations = tokio::task::spawn_blocking(move || {
            store.registrations(Platform::Discord.store_name())
        })
        .await??;
        Ok(resolve_target(&self.config, destination, &registrations))
    }

    /// Resolves the target before a run and logs once when it goes idle or
    /// comes back. `events`: the run is an event run, so a registered
    /// target must pass [`read_only_problem`] (a config target was checked
    /// at startup).
    pub async fn target_for(
        &self,
        destination: &Destination,
        label: &str,
        events: bool,
        presence: &mut Presence,
    ) -> Option<Target> {
        let (now, target) = match self.resolve(destination).await {
            Err(err) => {
                eprintln!("{label}: could not read the channel registrations: {err:#}");
                return None;
            }
            Ok(None) => (Presence::Missing, None),
            Ok(Some(target)) => {
                let problem = (events && target.registered)
                    .then(|| read_only_problem(&self.config, target.route.executor()))
                    .flatten();
                match problem {
                    Some(problem) => {
                        if *presence != Presence::Refused {
                            eprintln!("{label}: idle, {destination}: {problem}");
                        }
                        (Presence::Refused, None)
                    }
                    None => (Presence::Ready, Some(target)),
                }
            }
        };
        if now != *presence {
            match (now, *presence) {
                (Presence::Missing, Presence::Ready) => eprintln!(
                    "{label}: {destination} is no longer registered; skipping runs until it \
                     registers again"
                ),
                (Presence::Missing, _) => eprintln!(
                    "{label}: {destination} is neither under discord.channels nor registered; \
                     idle until it registers"
                ),
                (Presence::Ready, Presence::Missing | Presence::Refused) => {
                    eprintln!("{label}: {destination} is usable now; resuming")
                }
                _ => {}
            }
            *presence = now;
        }
        target
    }

    /// Posts already rendered messages, in order, in one conversation; each
    /// failure is logged and the rest are still tried.
    pub async fn post_texts(&self, place: &Place, label: &str, texts: &[String]) {
        let (channel, thread_ts) = match place {
            Place::Discord(channel) => {
                // A message posted into a forum opens a post; the rest follow there.
                for err in discord::post_texts(&self.http, *channel, label, texts).await {
                    eprintln!("{label}: could not post: {err:#}");
                }
                return;
            }
            Place::Slack { channel, thread_ts } => (channel, thread_ts),
        };
        for text in texts {
            let result = match &self.slack {
                Some(api) => api
                    .post(slack::message_body(
                        channel,
                        text,
                        thread_ts.as_deref(),
                        None,
                    ))
                    .await
                    .map(drop),
                None => Err(anyhow::anyhow!("[slack] is not set up")),
            };
            if let Err(err) = result {
                eprintln!("{label}: could not post: {err:#}");
            }
        }
    }

    /// Makes the message's run the conversation of the Slack thread under its
    /// first post, the key a mention there uses, so replying in the thread
    /// continues it. The channel's own conversation is left alone, and so is a
    /// conversation already stored under the thread's key (a user's run that
    /// started there first).
    async fn save_thread(&self, channel: &str, ts: &str, message: &Message, label: &str) {
        let (Some((run, project)), Some(store)) = (
            message.run.clone(),
            self.store.clone().filter(|store| store.is_open()),
        ) else {
            return;
        };
        if !slack::valid_ts(ts) {
            return;
        }
        let key = format!("{channel}:{ts}");
        let lock = self.locks.for_conversation(Platform::Slack, &key);
        let _guard = lock.lock().await;
        let saved = tokio::task::spawn_blocking(move || {
            store.insert_conversation_if_absent(Platform::Slack.store_name(), &key, &run, &project)
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(|r| r);
        if let Err(err) = saved {
            eprintln!("{label}: could not save the thread's conversation: {err:#}");
        }
    }

    /// Makes the message's run the conversation of the agent's new thread on
    /// cookout, under the adapter's key, so a mention of the agent there
    /// continues it. A conversation already stored under the key is kept.
    async fn save_cookout_thread(
        &self,
        agent: &str,
        thread: crate::cookout::client::MessageId,
        message: &Message,
        label: &str,
    ) {
        let (Some((run, project)), Some(store)) = (
            message.run.clone(),
            self.store.clone().filter(|store| store.is_open()),
        ) else {
            return;
        };
        let key = conversation_key(agent, thread);
        let lock = self.locks.for_conversation(Platform::Cookout, &key);
        let _guard = lock.lock().await;
        let saved = tokio::task::spawn_blocking(move || {
            store.insert_conversation_if_absent(
                Platform::Cookout.store_name(),
                &key,
                &run,
                &project,
            )
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(|r| r);
        if let Err(err) = saved {
            eprintln!("{label}: could not save the thread's conversation: {err:#}");
        }
    }

    /// Posts a message where it belongs and logs a failure.
    pub async fn post(&self, destination: &Destination, label: &str, message: &Message) {
        if let Err(err) = self.try_post(destination, label, message).await {
            eprintln!("{label}: could not post in {destination}: {err:#}");
        }
    }

    /// Posts a message where it belongs. On Slack every part is tried (a lost
    /// middle part beats a lost end), and an answer's run becomes the
    /// channel's conversation, so the owner's next mention there continues it.
    pub async fn try_post(
        &self,
        destination: &Destination,
        label: &str,
        message: &Message,
    ) -> anyhow::Result<()> {
        match destination {
            Destination::Discord(id) => discord::post(&self.http, *id, label, &message.discord)
                .await
                .map(drop),
            Destination::Slack(channel) => {
                let api = self.slack.as_ref().context("[slack] is not set up")?;
                // The first post's timestamp names the thread under the
                // message (a split message continues in the first part's
                // thread); every part goes to the channel itself.
                let mut first_ts = None;
                let mut failed = None;
                for text in &message.slack {
                    match api
                        .post(slack::message_body(channel, text, None, None))
                        .await
                    {
                        Ok(ts) if first_ts.is_none() => {
                            // Saved before the other parts are posted: a
                            // reply in the thread meanwhile continues the run.
                            self.save_thread(channel, &ts, message, label).await;
                            first_ts = Some(ts);
                        }
                        Ok(_) => {}
                        Err(err) => failed = Some(err),
                    }
                }
                failed.map_or(Ok(()), Err)
            }
            Destination::Cookout { agent, channel } => {
                let board = self.cookout.as_ref().context("[cookout] is not set up")?;
                let (first, rest) = message
                    .cookout
                    .split_first()
                    .context("the message has no text")?;
                // Posted once: a post that may have reached the board is
                // never sent again.
                let thread = board.post_thread(agent, channel, first).await?;
                // Saved before the replies: a mention in the thread meanwhile
                // continues the run.
                self.save_cookout_thread(agent, thread, message, label)
                    .await;
                board
                    .post_replies(agent, channel, thread, rest)
                    .await
                    .map_err(Into::into)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    const REGISTERED: u64 = 2002;

    /// A config with one Discord channel (1001), `[discord.auto_register]`
    /// over a projects root holding `example-project` and `other`, and the
    /// given claude permission mode.
    fn config(root: &Path, mode: &str) -> Config {
        for folder in ["example-project", "other"] {
            std::fs::create_dir_all(root.join(folder)).unwrap();
        }
        Config::parse(&format!(
            r#"
prompt_template = "{{task}}"
[discord]
[[discord.channels]]
channel_id = 1001
project = "{root}/other"
executor = "claude"
[discord.auto_register]
guild_id = 1
projects_root = "{root}"
executor = "claude"
[executors.claude]
permission_mode = "{mode}"
"#,
            root = root.display()
        ))
        .unwrap()
    }

    fn register(store: &Store, root: &Path, id: u64, executor: ExecutorKind) {
        store
            .register_channel(
                "discord",
                &Registration {
                    channel_id: id,
                    project: root.join("example-project"),
                    executor,
                    worktree: None,
                },
            )
            .unwrap();
    }

    fn runner(config: Config, store: Arc<Store>) -> ProactiveRunner {
        ProactiveRunner::new("unused", Arc::new(config), Arc::new(HashMap::new())).with_store(store)
    }

    #[tokio::test]
    async fn a_registered_channel_is_idle_until_it_registers_and_again_after_it_is_removed() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let store = Arc::new(Store::open_in_memory().unwrap());
        let runner = runner(config(&root, "plan"), store.clone());
        let destination = Destination::Discord(REGISTERED);
        let mut presence = Presence::default();

        // At startup: not registered yet, idle (no error, no exit).
        let target = runner
            .target_for(&destination, "test", false, &mut presence)
            .await;
        assert!(target.is_none());
        assert_eq!(presence, Presence::Missing);

        // Registered later: used with the registration's project and executor.
        register(&store, &root, REGISTERED, ExecutorKind::Claude);
        let target = runner
            .target_for(&destination, "test", false, &mut presence)
            .await
            .unwrap();
        assert!(target.registered);
        assert_eq!(target.route.project(), root.join("example-project"));
        assert_eq!(target.route.executor(), ExecutorKind::Claude);
        assert_eq!(presence, Presence::Ready);

        // Removed: the next run is skipped.
        assert!(store.unregister_channel("discord", REGISTERED).unwrap());
        let target = runner
            .target_for(&destination, "test", false, &mut presence)
            .await;
        assert!(target.is_none());
        assert_eq!(presence, Presence::Missing);
    }

    #[tokio::test]
    async fn a_config_channel_wins_over_a_registration_with_the_same_id() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let store = Arc::new(Store::open_in_memory().unwrap());
        register(&store, &root, 1001, ExecutorKind::T3);
        let runner = runner(config(&root, "plan"), store);
        let target = runner
            .resolve(&Destination::Discord(1001))
            .await
            .unwrap()
            .unwrap();
        assert!(!target.registered);
        assert_eq!(target.route.project(), root.join("other"));
        assert_eq!(target.route.executor(), ExecutorKind::Claude);

        // Without auto_register no registration is ever used.
        let mut config = config(&root, "plan");
        config.discord.auto_register = None;
        let store = Arc::new(Store::open_in_memory().unwrap());
        register(&store, &root, REGISTERED, ExecutorKind::Claude);
        let runner = super::tests::runner(config, store);
        assert!(
            runner
                .resolve(&Destination::Discord(REGISTERED))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn event_runs_use_a_registered_channel_only_when_it_is_read_only_at_each_run() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let store = Arc::new(Store::open_in_memory().unwrap());
        let destination = Destination::Discord(REGISTERED);

        // Claude but not in plan mode: refused for events, fine for check-ins.
        register(&store, &root, REGISTERED, ExecutorKind::Claude);
        let edit = runner(config(&root, "acceptEdits"), store.clone());
        let mut presence = Presence::default();
        assert!(
            edit.target_for(&destination, "test", true, &mut presence)
                .await
                .is_none()
        );
        assert_eq!(presence, Presence::Refused);
        assert!(
            edit.target_for(&destination, "test", false, &mut Presence::default())
                .await
                .is_some()
        );

        // Plan mode: usable at resolution ...
        let plan = runner(config(&root, "plan"), store.clone());
        let mut presence = Presence::default();
        assert!(
            plan.target_for(&destination, "test", true, &mut presence)
                .await
                .is_some()
        );
        // ... and checked again before the next run: re-registered with t3.
        register(&store, &root, REGISTERED, ExecutorKind::T3);
        assert!(
            plan.target_for(&destination, "test", true, &mut presence)
                .await
                .is_none()
        );
        assert_eq!(presence, Presence::Refused);
    }

    #[test]
    fn rich_text_renders_the_same_on_discord_and_escaped_on_slack() {
        let text = Rich::new()
            .text("🔔 <!channel> & ")
            .bold("name")
            .text(" in ")
            .code("a<b>")
            .text(" · ")
            .link("https://github.com/o/n/issues/1?a=1&b=2|<!here>");
        assert_eq!(
            text.discord(),
            "🔔 <!channel> & **name** in `a<b>` · <https://github.com/o/n/issues/1?a=1&b=2|<!here>>"
        );
        assert_eq!(
            text.slack(),
            "🔔 &lt;!channel&gt; &amp; *name* in `a&lt;b&gt;` · \
             <https://github.com/o/n/issues/1?a=1&amp;b=2%7C%3C!here%3E>"
        );
    }

    /// A watch handler whose triage unregisters the channel during its first
    /// run, the way the owner could while it executes.
    struct Unregistering<'a> {
        store: Arc<Store>,
        route: TargetRoute,
        recheck: TargetRecheck<'a>,
        ran: std::sync::Mutex<Vec<u64>>,
    }

    #[async_trait]
    impl crate::poll::EventHandler<u64> for Unregistering<'_> {
        fn describe(&self, event: &u64) -> String {
            event.to_string()
        }
        async fn triage(&self, event: &u64) -> Outcome {
            self.ran.lock().unwrap().push(*event);
            self.store
                .unregister_channel("discord", REGISTERED)
                .unwrap();
            Outcome::Silent
        }
        fn skipped_notice(&self, _: &[u64]) -> Rich {
            Rich::new()
        }
        async fn ready(&self) -> bool {
            crate::poll::Recheck::still_valid(&self.recheck, &self.route).await
        }
    }

    #[tokio::test]
    async fn a_registration_removed_during_a_run_stops_the_rest_of_the_batch_unseen() {
        use crate::poll::{RunBudget, WatchStore, act_on_events_at};
        use crate::test_support::poll::RecordingPoster;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let store = Arc::new(Store::open_in_memory().unwrap());
        register(&store, &root, REGISTERED, ExecutorKind::Claude);
        let runner = runner(config(&root, "plan"), store.clone());
        let destination = Destination::Discord(REGISTERED);
        let target = runner
            .target_for(&destination, "test", true, &mut Presence::default())
            .await
            .unwrap();
        let handler = Unregistering {
            store: store.clone(),
            route: target.route,
            recheck: TargetRecheck {
                runner: &runner,
                destination: &destination,
                label: "test",
            },
            ran: Default::default(),
        };
        let watch = WatchStore::new(store.clone(), "github", "owner/name".into(), "test".into());
        let now = chrono::Utc::now();
        let unrun = act_on_events_at(
            vec![1u64, 2, 3],
            &mut RunBudget::new(10),
            Some(&watch),
            &|e: &u64| e.to_string(),
            &|| now,
            10,
            &handler,
            &RecordingPoster::default(),
            &destination,
            "test",
        )
        .await;
        assert_eq!(handler.ran.into_inner().unwrap(), vec![1]);
        assert_eq!(unrun, vec![2, 3]);
        let seen: Vec<String> = store
            .seen_since("github", "owner/name", 0)
            .unwrap()
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert_eq!(seen, vec!["1"], "the two not run are not seen");
    }
}
