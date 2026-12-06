//! Short notes for the answer's status line, and the small helpers that
//! write them.

use std::path::{Path, PathBuf};
use std::time::Duration;

use super::Platform;
use crate::core::store::{Conversation, Store};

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

/// The longest store error [`cannot_read_notice`] quotes, in characters:
/// with it the notice fits in one message on every platform (Discord's
/// 2,000 characters are the fewest), the hint at its end included.
const STORE_ERROR_MAX: usize = 500;

/// What a message is told when its conversation's stored run cannot be
/// read: the error, cut to [`STORE_ERROR_MAX`] characters, and how to go on.
pub fn cannot_read_notice(err: &anyhow::Error) -> String {
    let mut err = err.to_string();
    if let Some((cut, _)) = err.char_indices().nth(STORE_ERROR_MAX) {
        err.truncate(cut);
        err.push('…');
    }
    format!("Cannot read conversation: {err}. Send @bot new <task>.")
}

/// Refusal for a reply that names a run the store knows under another project.
pub const OTHER_PROJECT: &str =
    "That run belongs to another project. Send @bot new <task> to start fresh here.";

/// A run a reply selected, checked by [`check_reply`], its only
/// constructor (the field is private to this module). What
/// [`Conversations::answer_turn`](super::Conversations::answer_turn) takes
/// as the run to continue instead of the stored one, so an unchecked run
/// cannot be continued by accident.
///
/// It proves only the shared check: the store does not know the run under
/// another project. The flow then checks its reference and executor
/// ([`super::decide_message`]). The message-level checks stay the caller's
/// duty before [`check_reply`]: on Discord, that the turn is a single
/// message, not a reset, replying to a message the bot wrote, and that the
/// run was parsed from that message's footer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckedReply(Conversation);

impl CheckedReply {
    /// The run to continue.
    pub fn run(&self) -> &Conversation {
        &self.0
    }
}

/// A run named in a message the user replied to may be continued only if the
/// store does not know it under another project (the channel's project
/// changed since, or the message was forwarded from another channel).
/// Without a store (it could not be opened) the run is continued, as before
/// the store existed. Called after the platform checked that the replied-to
/// message is the bot's and parsed the run from it (Discord:
/// a single message, a bot-authored parent, the footer).
pub fn check_reply(
    store: &Store,
    platform: Platform,
    run: Conversation,
    project: &Path,
) -> anyhow::Result<Result<CheckedReply, &'static str>> {
    if !store.is_open() {
        return Ok(Ok(CheckedReply(run)));
    }
    let projects: Vec<PathBuf> = store.run_projects(platform.store_name(), &run.reference)?;
    Ok(if projects.iter().any(|known| known != project) {
        Err(OTHER_PROJECT)
    } else {
        Ok(CheckedReply(run))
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
