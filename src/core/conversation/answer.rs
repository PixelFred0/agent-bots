//! The answer flow every chat platform shares: from a message's turn to the
//! posted answer, through the stored run, the decision, the status message
//! and the run.

use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::watch;
use tokio::time::MissedTickBehavior;

use super::{
    Batches, ChatPlatform, CheckedReply, ConversationLocks, Decision, Escaped, FORGOTTEN_NOT_SAVED,
    FooterView, Platform, Route, StatusNotes, StatusView, Turn, TurnItem, TurnPolicy,
    cannot_read_notice, decide_message, is_reset_for, job_for, project_name, take_turn,
};
use crate::core::config::{Config, ConversationMode};
use crate::core::followup::{self, FollowUpsConfig};
use crate::core::store::{Conversation, Store, valid_reference};
use crate::executors::{Executors, Progress};

/// The conversations on one chat platform: what every platform's answer
/// flow shares, and the platform.
pub struct Conversations<P: ChatPlatform> {
    pub config: Arc<Config>,
    pub executors: Arc<Executors>,
    pub store: Arc<Store>,
    /// The batches waiting in mention-free routes, and the conversation
    /// locks they wait for (shared with every platform and the follow-up
    /// source).
    pub batches: Batches<TurnItem<P::Intake>, P::Note>,
    pub platform: P,
}

/// Strips a follow-up directive from the answer's last line and stores it
/// (see [`followup::after_answer_on`]), on the blocking pool. Not generic:
/// every platform shares one copy of the task, also one that never takes
/// this path (cookout).
async fn follow_up_after_answer(
    store: Arc<Store>,
    platform: Platform,
    settings: FollowUpsConfig,
    origin: followup::Origin,
    reply: String,
) -> anyhow::Result<followup::Handled> {
    let now = chrono::Utc::now().timestamp();
    Ok(tokio::task::spawn_blocking(move || {
        followup::after_answer_on(platform, &settings, &store, &origin, &reply, now)
    })
    .await?)
}

impl<P: ChatPlatform> Conversations<P> {
    /// The conversation locks, shared with the other platforms and the
    /// follow-up source.
    pub fn locks(&self) -> &Arc<ConversationLocks> {
        self.batches.locks()
    }

    /// Waits for the message's turn in conversation `id` (see
    /// [`take_turn`]), then answers it under `route` ([`Self::answer_turn`]).
    /// `item` comes only from the platform's intake ([`super::admit`]).
    pub async fn answer(
        &self,
        id: &str,
        item: TurnItem<P::Intake>,
        route: &P::Route,
        policy: TurnPolicy,
    ) {
        if let Some(turn) = take_turn(&self.batches, &self.platform, id, item, policy).await {
            self.answer_turn(id, turn, route, None).await;
        }
    }

    /// Answers a message whose turn in conversation `id` came, under
    /// `route`: starts, continues or resets the conversation's run, or says
    /// why not, and posts the status while the run goes and the answer
    /// after. `reply` is a run the message selected (by replying to a
    /// message that names it), checked by [`super::check_reply`]: it is
    /// continued instead of the stored run, and saved as the
    /// conversation's run before the executor starts.
    pub async fn answer_turn(
        &self,
        id: &str,
        turn: Turn<P::Message>,
        route: &P::Route,
        reply: Option<CheckedReply>,
    ) {
        let Turn {
            guard: _guard,
            msg,
            task,
            mentions_bot,
            ..
        } = turn;
        let platform = &self.platform;
        let name = P::PLATFORM.store_name();

        // Reset must work even when the stored row is invalid.
        let memory_off = !self.store.is_open();
        let stored = if is_reset_for(&task, mentions_bot)
            || memory_off
            || reply.is_some()
            || route.conversation() == ConversationMode::Fresh
            || self.locks().is_forgotten(P::PLATFORM, id)
        {
            Ok(None)
        } else {
            let (id, project) = (id.to_string(), route.project().to_path_buf());
            self.store_call(move |store| {
                store.conversation(P::PLATFORM.store_name(), &id, &project)
            })
            .await
        };
        let stored = match stored {
            Ok(stored) => stored,
            Err(err) => {
                platform
                    .say(&msg, &Escaped::note(&cannot_read_notice(&err)))
                    .await;
                return;
            }
        };
        let (task, continuation, reset) = match decide_message(
            route,
            &task,
            mentions_bot,
            reply.as_ref().map(CheckedReply::run),
            stored.as_ref(),
        ) {
            Decision::Run {
                task,
                continuation,
                reset,
            } => (task, continuation, reset),
            Decision::Reset => {
                let text = match self.clear(id).await {
                    Ok(_) => "Conversation forgotten. Mention me with a task to start a new run.",
                    Err(_) => FORGOTTEN_NOT_SAVED,
                };
                platform.say(&msg, &Escaped::note(text)).await;
                return;
            }
            Decision::Refuse(reason) => {
                platform.say(&msg, &Escaped::note(reason)).await;
                return;
            }
        };
        let mut notes = StatusNotes {
            memory_off,
            ..StatusNotes::default()
        };
        if reset {
            match self.clear(id).await {
                Ok(existed) => notes.new_conversation = existed,
                Err(_) => {
                    notes.new_conversation = true;
                    notes.not_saved = true;
                }
            }
        }
        let kind = route.executor();
        let Some(executor) = self.executors.get(&kind).cloned() else {
            let text = format!("No `{kind}` executor is available.");
            platform.say(&msg, &Escaped::note(&text)).await;
            return;
        };
        // The reference the store holds for this conversation; a write is
        // needed only when a run changes it.
        let mut saved = stored
            .filter(|stored| continuation.as_ref() == Some(stored))
            .map(|stored| stored.reference);
        let job = job_for(&self.config, route, &task, continuation, P::PLATFORM);
        // A run a reply selected is the conversation's run from now on, also
        // when it fails before reporting anything.
        if let Some(reference) = job.continue_from.clone()
            && saved.as_deref() != Some(reference.as_str())
        {
            let run = Conversation {
                executor: kind,
                reference: reference.clone(),
            };
            if self.remember(id, run, route).await {
                saved = Some(reference);
            } else {
                notes.not_saved = true;
            }
        }
        platform.log_run(&msg, kind, &job);

        let project = project_name(&job.project);
        let started = Instant::now();
        let started_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or_default();
        let status_text = |progress: &Progress, outcome| {
            Escaped::status(
                platform,
                &StatusView {
                    executor: kind,
                    project: &project,
                    started_at,
                    elapsed: started.elapsed(),
                    progress,
                    outcome,
                },
            )
        };
        let mut shown = status_text(&Progress::default(), None);
        let status = platform.post_status(&msg, &shown).await;
        let _typing = platform.typing(&msg);
        let (progress_tx, mut progress_rx) = watch::channel(Progress::default());
        let run = executor.run(&job, &progress_tx);
        tokio::pin!(run);
        let mut tick = tokio::time::interval(P::STATUS_EDIT_EVERY);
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
                        if self.remember(id, run, route).await {
                            saved = Some(reference);
                        } else {
                            notes.not_saved = true;
                        }
                    }
                }
                // Without a status message there is nothing to edit.
                _ = tick.tick(), if status.is_some() => {
                    let text = status_text(&progress_rx.borrow(), None);
                    if text != shown && let Some(note) = &status {
                        platform.edit_status(&msg, note, &text).await;
                        shown = text;
                    }
                }
            }
        };
        let progress = progress_rx.borrow().clone();
        let elapsed = started.elapsed();
        if let Some(note) = &status
            && !platform.delete_status(&msg, note).await
        {
            let text = Escaped::status(
                platform,
                &StatusView {
                    executor: kind,
                    project: &project,
                    started_at,
                    elapsed,
                    progress: &progress,
                    outcome: Some(result.is_ok()),
                },
            );
            platform.edit_status(&msg, note, &text).await;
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
                    if !self.remember(id, run, route).await {
                        notes.not_saved = true;
                    }
                }
                let reply = if P::PLATFORM.supports_follow_ups() {
                    // A directive on the last line is stripped and stored,
                    // and the footer says so.
                    let (channel_id, route_channel_id) = platform.follow_up_channels(&msg, route);
                    let origin = followup::Origin {
                        conversation_id: id.to_string(),
                        channel_id,
                        route_channel_id,
                        executor: kind,
                        reference: reference.clone(),
                        project: route.project().to_path_buf(),
                    };
                    // Posted as it is if the handling fails.
                    let unhandled = out.reply.clone();
                    let handled = follow_up_after_answer(
                        self.store.clone(),
                        P::PLATFORM,
                        self.config.follow_ups.clone(),
                        origin,
                        out.reply,
                    )
                    .await;
                    match handled {
                        Ok(handled) => {
                            part = handled.part;
                            handled.body
                        }
                        Err(err) => {
                            eprintln!("{name}: follow-up handling failed: {err:#}");
                            unhandled
                        }
                    }
                } else {
                    out.reply
                };
                if reply.trim().is_empty() {
                    "(the agent gave no answer)".to_string()
                } else {
                    reply
                }
            }
            Err(err) => platform.run_failed(&err, job.continue_from.is_some()),
        };
        let parts = Escaped::answer(
            platform,
            &answer,
            &FooterView {
                executor: kind,
                project: &project,
                elapsed,
                progress: &progress,
                reference: reference.as_deref(),
                notes,
                follow_up: part.as_deref(),
            },
        );
        platform.post_answer(&msg, parts).await;
    }

    /// Runs `f` on the blocking pool. A closure names the platform as
    /// `P::PLATFORM` instead of capturing its name: it then has the same
    /// layout on every platform and the linker folds the tasks the
    /// platforms spawn (16 KB of release binary when this was measured).
    async fn store_call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Store) -> anyhow::Result<T> + Send + 'static,
    ) -> anyhow::Result<T> {
        let store = self.store.clone();
        tokio::task::spawn_blocking(move || f(&store)).await?
    }

    /// Saves the conversation's run; returns whether it was saved. A failure
    /// is logged and does not stop the run (the answer says it was not saved).
    async fn remember(&self, id: &str, run: Conversation, route: &P::Route) -> bool {
        if !self.store.is_open() {
            // The answer already says conversation memory is unavailable.
            return true;
        }
        let name = P::PLATFORM.store_name();
        let (key, project) = (id.to_string(), route.project().to_path_buf());
        match self
            .store_call(move |store| {
                store.set_conversation(P::PLATFORM.store_name(), &key, &run, &project)
            })
            .await
        {
            Ok(()) => {
                self.locks().saved(P::PLATFORM, id);
                true
            }
            Err(err) => {
                eprintln!("{name}: could not save conversation {id}: {err:#}");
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
            self.locks().forget(P::PLATFORM, id);
            return Ok(false);
        }
        let name = P::PLATFORM.store_name();
        let key = id.to_string();
        let result = self
            .store_call(move |store| store.clear_conversation(P::PLATFORM.store_name(), &key))
            .await;
        match &result {
            Ok(_) => self.locks().saved(P::PLATFORM, id),
            Err(err) => {
                eprintln!("{name}: could not reset conversation {id}: {err:#}");
                self.locks().forget(P::PLATFORM, id);
            }
        }
        result
    }
}
