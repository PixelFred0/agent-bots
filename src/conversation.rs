//! What a chat mention becomes, independent of the chat platform: start a
//! run, continue one, reset the conversation, or refuse. Discord and Slack
//! adapters both call this; they own only how messages arrive and are shown.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use crate::config::{ChannelRoute, Config, ConversationMode, ExecutorKind};
use crate::executor::Job;
use crate::followup;
use crate::store::{Conversation, valid_reference};

/// The chat platform a conversation runs on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Platform {
    Discord,
    #[allow(dead_code)] // TEMP: the Slack adapter lands next
    Slack,
}

impl Platform {
    /// The `platform` column in the store.
    pub fn store_name(self) -> &'static str {
        match self {
            Platform::Discord => "discord",
            Platform::Slack => "slack",
        }
    }

    fn title_prefix(self) -> &'static str {
        match self {
            Platform::Discord => "Discord",
            Platform::Slack => "Slack",
        }
    }

    /// Follow-ups (`FOLLOW_UP_IN`) are delivered on Discord only.
    pub fn supports_follow_ups(self) -> bool {
        self == Platform::Discord
    }
}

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
pub fn decide(
    route: &impl Route,
    task: &str,
    reply: Option<&Conversation>,
    stored: Option<&Conversation>,
) -> Decision {
    let reset = is_reset(task);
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

type LockMap = HashMap<(Platform, String), Weak<tokio::sync::Mutex<()>>>;

/// One lock per conversation. Shared by every chat adapter and the follow-up
/// source, so a conversation never has two runs at once.
#[derive(Default)]
pub struct ConversationLocks(Mutex<LockMap>);

impl ConversationLocks {
    pub fn for_conversation(&self, platform: Platform, id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.0.lock().unwrap();
        locks.retain(|_, lock| lock.strong_count() > 0);
        let key = (platform, id.to_string());
        if let Some(lock) = locks.get(&key).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        locks.insert(key, Arc::downgrade(&lock));
        lock
    }

    /// The lock of a Discord conversation (channel or thread id).
    pub fn for_key(&self, key: u64) -> Arc<tokio::sync::Mutex<()>> {
        self.for_conversation(Platform::Discord, &key.to_string())
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locks_of_different_platforms_with_the_same_id_are_separate() {
        let locks = ConversationLocks::default();
        let discord = locks.for_key(10);
        let slack = locks.for_conversation(Platform::Slack, "10");
        assert!(!Arc::ptr_eq(&discord, &slack));
        assert!(Arc::ptr_eq(
            &discord,
            &locks.for_conversation(Platform::Discord, "10")
        ));
    }

    #[test]
    fn titles_name_the_platform() {
        assert_eq!(title_for(Platform::Slack, "fix it\nmore"), "Slack: fix it");
        assert_eq!(title_for(Platform::Discord, "fix it"), "Discord: fix it");
    }
}
