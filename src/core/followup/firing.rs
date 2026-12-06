//! Firing one follow-up ([`Firing`]): under the conversation's lock, with its
//! row read again, and the messages it posts.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::watch;

use super::{Action, Clock, DAY_SECS, Handled, Origin, after_answer_on, blocking, plan_on};
use crate::core::config::{Config, ExecutorKind};
use crate::core::conversation::{ConversationLocks, Route, project_name};
use crate::core::proactive::{PostContext, ProactivePosting, is_silent};
use crate::core::store::{Conversation, FollowUp, Store, valid_reference};
use crate::executors::{Executors, Progress};

/// A fired follow-up that has something to say, for its platform to render
/// ([`crate::core::proactive::ProactivePlatform::render_follow_up`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FollowUpMessage {
    /// The project's folder name.
    pub project: String,
    pub executor: ExecutorKind,
    pub progress: Progress,
    pub elapsed: Duration,
    /// The run a reply continues; `None` when the run failed.
    pub reference: Option<String>,
    /// The answer after its directive was handled, or the run's error.
    pub outcome: Result<Handled, String>,
}

/// How firing one follow-up ended.
#[derive(Debug, PartialEq, Eq)]
pub enum Fired {
    /// Not due after all (quiet hours began while it waited for the lock).
    NotDue,
    /// Replaced or cleared while it waited; the reason goes to the log.
    Skipped(&'static str),
    /// Deleted without running.
    Dropped(String),
    /// The agent had nothing to report.
    Silent,
    /// Post the answer.
    Post(FollowUpMessage),
    /// The run failed; post that.
    Failed(FollowUpMessage),
}

/// Everything firing a follow-up needs.
pub struct Firing {
    pub config: Arc<Config>,
    pub store: Arc<Store>,
    pub locks: Arc<ConversationLocks>,
    pub executors: Arc<Executors>,
    pub clock: Clock,
}

impl Firing {
    fn context(&self) -> PostContext<'_> {
        PostContext {
            config: &self.config,
            store: Some(&self.store),
            locks: &self.locks,
        }
    }

    /// Fires one follow-up of `on`: takes the conversation's lock (so it
    /// never runs beside a user's run there), reads its row again, decides,
    /// and runs it. Posting is the caller's job.
    pub async fn fire_on(
        &self,
        on: &dyn ProactivePosting,
        chosen: FollowUp,
    ) -> anyhow::Result<Fired> {
        let platform = on.platform();
        let name = platform.store_name();
        let conversation = chosen.conversation_id.clone();
        on.check_follow_up_key(&conversation)?;
        let lock = self.locks.for_conversation(platform, &conversation);
        let _guard = lock.lock().await;
        // `@bot new` that the store could not write: the run it dropped must
        // not come back through its follow-up.
        if self.locks.is_forgotten(platform, &conversation) {
            let store = self.store.clone();
            let id = conversation.clone();
            if let Err(err) = blocking(move || store.clear_follow_up(name, &id)).await {
                eprintln!(
                    "follow-ups: could not clear the follow-up of reset conversation {conversation}: {err:#}"
                );
            }
            return Ok(Fired::Dropped("the conversation was reset".into()));
        }

        let store = self.store.clone();
        let id = conversation.clone();
        let current = blocking(move || store.follow_up(name, &id)).await?;
        if current.as_ref() != Some(&chosen) {
            return Ok(Fired::Skipped("replaced or cleared while waiting"));
        }
        let clear = || async {
            let store = self.store.clone();
            let id = conversation.clone();
            blocking(move || store.clear_follow_up(name, &id)).await
        };
        // The follow-up must belong to the conversation as it is now: the same
        // run, executor and project, posting in the conversation itself.
        let store = self.store.clone();
        let (id, project) = (conversation.clone(), chosen.project.clone());
        let stored = blocking(move || store.conversation(name, &id, &project)).await;
        let matches = matches!(&stored, Ok(Some(run)) if *run == chosen.run);
        if !(on.follow_up_place(&chosen) && matches) {
            clear().await?;
            return Ok(Fired::Dropped(
                "it no longer matches the conversation's run or channel".into(),
            ));
        };
        let now = (self.clock.now)();
        let route = on.follow_up_route(&self.context(), &chosen).await?;
        let store = self.store.clone();
        let id = conversation.clone();
        let fired = blocking(move || store.fired_since(name, &id, now - DAY_SECS)).await?;
        let action = plan_on(
            &self.config,
            &chosen,
            route.as_deref().map(|route| route as &dyn Route),
            fired,
            now,
            &self.clock,
        );
        let job = match action {
            Action::Wait => return Ok(Fired::NotDue),
            Action::Drop(why) => {
                clear().await?;
                return Ok(Fired::Dropped(why));
            }
            Action::Fire(job) => job,
        };
        let kind = chosen.run.executor;
        let Some(executor) = self.executors.get(&kind).cloned() else {
            clear().await?;
            return Ok(Fired::Dropped(format!("no `{kind}` executor is available")));
        };
        let store = self.store.clone();
        let id = conversation.clone();
        blocking(move || store.mark_fired(name, &id, now)).await?;

        let project = project_name(&chosen.project);
        let (progress_tx, progress_rx) = watch::channel(Progress::default());
        let started = Instant::now();
        let result = executor.run(&job, &progress_tx).await;
        let progress = progress_rx.borrow().clone();
        let message = |reference, outcome| FollowUpMessage {
            project: project.clone(),
            executor: kind,
            progress: progress.clone(),
            elapsed: started.elapsed(),
            reference,
            outcome,
        };
        let out = match result {
            Ok(out) => out,
            Err(err) => return Ok(Fired::Failed(message(None, Err(format!("{err:#}"))))),
        };
        let reference = out
            .reference
            .clone()
            .filter(|r| valid_reference(r))
            .unwrap_or_else(|| chosen.run.reference.clone());
        let run = Conversation {
            executor: kind,
            reference: reference.clone(),
        };
        let origin = Origin {
            conversation_id: conversation.clone(),
            channel_id: chosen.channel_id,
            route_channel_id: chosen.route_channel_id,
            executor: kind,
            reference: Some(reference.clone()),
            project: chosen.project.clone(),
        };
        let store = self.store.clone();
        let settings = self.config.follow_ups.clone();
        let answer = out.reply.clone();
        let later = (self.clock.now)();
        let handled = blocking(move || {
            // Remember the run first: storing another run drops the follow-up.
            if let Err(err) =
                store.set_conversation(name, &origin.conversation_id, &run, &origin.project)
            {
                eprintln!("follow-up: could not save the conversation: {err:#}");
            }
            Ok(after_answer_on(
                platform, &settings, &store, &origin, &answer, later,
            ))
        })
        .await?;
        if is_silent(&handled.body) {
            return Ok(Fired::Silent);
        }
        Ok(Fired::Post(message(Some(reference), Ok(handled))))
    }
}
