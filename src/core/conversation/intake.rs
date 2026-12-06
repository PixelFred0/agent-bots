//! Intake and decision: whether a message is a task, and whether it starts
//! a run, continues one, resets the conversation or is refused.

use std::path::Path;

use super::{Platform, TurnItem};
use crate::core::config::{ChannelRoute, Config, ConversationMode, ExecutorKind};
use crate::core::followup;
use crate::core::store::{Conversation, valid_reference};
use crate::executors::Job;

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

/// A platform's intake key: a type whose value only the platform's intake
/// module can make (a private field), so only that module can [`admit`] a
/// message. Each platform names its key as [`TurnNotes::Intake`], and the
/// [`TurnItem`]s it answers carry it, so a key made elsewhere, or another
/// platform's, does not fit.
///
/// [`TurnNotes::Intake`]: super::TurnNotes::Intake
pub trait IntakeKey {
    /// The platform's incoming message.
    type Message;
}

/// What a platform's intake found out about a message, each fact stated
/// where the platform checked it. [`admit`] lets a message into the answer
/// flow only when every one of them holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Admission {
    /// The author is on the platform's allow-list.
    pub allowlisted: bool,
    /// The author is a bot, an app, another agent or the bot itself.
    pub from_bot: bool,
    /// Not a redelivery of a message already taken on.
    pub first_delivery: bool,
}

/// The end of a platform's intake, after its allow-list, channel, bot/self
/// and de-duplication checks: a message whose stated facts all pass becomes
/// a [`TurnItem`], the only value [`take_turn`] and
/// [`Conversations::answer`] take. The only constructor of a `TurnItem`
/// (its fields are private to the conversation module), and callable only
/// with the platform's intake key, which only its intake module can make.
///
/// [`take_turn`]: super::take_turn
/// [`Conversations::answer`]: super::Conversations::answer
pub fn admit<K: IntakeKey>(
    _key: K,
    facts: Admission,
    msg: K::Message,
    task: String,
    mentions_bot: bool,
) -> Option<TurnItem<K>> {
    let Admission {
        allowlisted,
        from_bot,
        first_delivery,
    } = facts;
    (allowlisted && !from_bot && first_delivery).then_some(TurnItem {
        msg,
        task,
        mentions_bot,
    })
}

/// Every fact passes: for a test that hands a message straight to the flow
/// (with its platform's key, made in the platform's intake module).
#[cfg(test)]
pub const ADMITTED: Admission = Admission {
    allowlisted: true,
    from_bot: false,
    first_delivery: true,
};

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
#[cfg(feature = "discord")]
pub fn is_unregister_for(task: &str, mentions_bot: bool) -> bool {
    mentions_bot && crate::platforms::discord::register::is_unregister(task)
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
