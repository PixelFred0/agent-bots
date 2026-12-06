//! What a chat platform implements ([`ChatPlatform`]): it posts, edits and
//! removes its messages and writes them in its own format. Core answers a
//! message on it ([`super::Conversations::answer`]).

use std::time::Duration;

use async_trait::async_trait;

use super::{Route, StatusNotes, TurnNotes};
use crate::config::ExecutorKind;
use crate::executor::{Job, Progress};

/// One chat platform's side of a conversation (Discord, Slack and cookout).
///
/// The notes part ([`TurnNotes`]: say, update and remove a note, all
/// bot-written text the platform escapes) is what [`super::take_turn`]
/// needs while a message waits; this trait adds what answering it needs.
/// Core owns the rest: the conversation's turn, the stored run, the
/// decision, resets, the job, saving the run reference as soon as the
/// executor reports it, follow-up directives, the footer's notes and the
/// failure texts. A platform owns its connection (it runs as a
/// [`crate::source::Source`]) and hands each accepted message to
/// [`super::Conversations::answer`].
///
/// A route kind that is not request and answer, such as an assistant bridge
/// with a mailbox in and out, is a `Source` of its own and does not
/// implement this trait.
#[async_trait]
pub trait ChatPlatform: TurnNotes + Send + Sync + 'static {
    /// A configured place the bot answers in.
    type Route: Route + Send + Sync;

    /// How often the status message may be edited while a run goes.
    const STATUS_EDIT_EVERY: Duration;

    /// Logs that a run starts for `at`. Names ids only, never message text.
    fn log_run(&self, at: &Self::Message, executor: ExecutorKind, job: &Job);

    /// The status message, in the platform's format: text from outside
    /// (the project name, the agent's latest words) escaped as it needs.
    fn status(&self, view: &StatusView<'_>) -> String;

    /// Posts a status written by [`Self::status`]; the note to edit and
    /// delete it by, when one was posted.
    async fn post_status(&self, at: &Self::Message, status: &str) -> Option<Self::Note>;

    /// Replaces the status with another written by [`Self::status`].
    async fn edit_status(&self, at: &Self::Message, note: &Self::Note, status: &str);

    /// Deletes the status once the run ended; `false` (logged) when it
    /// stays, and core then edits it to its final state.
    async fn delete_status(&self, at: &Self::Message, note: &Self::Note) -> bool;

    /// The answer as the messages to post, in order, with the footer on the
    /// last: the answer is the agent's text or a failure text, and is
    /// escaped as the platform needs.
    fn answer_parts(&self, answer: &str, footer: &FooterView<'_>) -> Vec<String>;

    /// Posts the parts from [`Self::answer_parts`] in order.
    async fn post_answer(&self, at: &Self::Message, parts: Vec<String>);

    /// Shows that the bot is busy while the run goes, from when the status
    /// is posted until the answer is: as long as the returned guard lives.
    /// None by default.
    fn typing(&self, _at: &Self::Message) -> Option<Box<dyn Send>> {
        None
    }

    /// The channel a follow-up for `at` is posted in and the channel of its
    /// route (a thread's parent), as stored with the follow-up. 0 for both
    /// by default: the place comes from the conversation id.
    fn follow_up_channels(&self, _at: &Self::Message, _route: &Self::Route) -> (u64, u64) {
        (0, 0)
    }

    /// Logs that a run failed and returns what the user is told, before
    /// [`Self::answer_parts`] writes it. `continuing`: the run continued a
    /// stored one, so the text says how to start fresh.
    fn run_failed(&self, err: &anyhow::Error, continuing: bool) -> String {
        eprintln!("{}: run failed: {err:#}", Self::PLATFORM.store_name());
        format!(
            "The run failed: {err}{}",
            if continuing {
                ". Send @bot new <task> to start a fresh run."
            } else {
                ""
            }
        )
    }
}

/// What the status message shows.
pub struct StatusView<'a> {
    pub executor: ExecutorKind,
    /// The project's folder name.
    pub project: &'a str,
    /// When the run started, in Unix seconds.
    pub started_at: u64,
    pub elapsed: Duration,
    pub progress: &'a Progress,
    /// `None` while the run goes, then whether it succeeded.
    pub outcome: Option<bool>,
}

/// What the answer's footer shows.
pub struct FooterView<'a> {
    pub executor: ExecutorKind,
    /// The project's folder name.
    pub project: &'a str,
    pub elapsed: Duration,
    pub progress: &'a Progress,
    /// The run a reply to the answer continues, when known.
    pub reference: Option<&'a str>,
    pub notes: StatusNotes,
    /// What a follow-up directive became, in the agent's words: escape it.
    pub follow_up: Option<&'a str>,
}
