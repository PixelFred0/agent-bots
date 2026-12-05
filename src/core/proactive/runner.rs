//! Running one proactive job ([`run_proactive_job`]) and posting messages
//! where they belong.

use std::time::Instant;

use anyhow::Context;
use tokio::sync::watch;

use super::{Message, Outcome, Place, ProactiveRunner, Rich, is_silent};
use super::{format_proactive_cookout, format_proactive_message, format_proactive_slack};
use crate::config::{Destination, ExecutorKind};
use crate::conversation::Platform;
use crate::cookout::board::conversation_key;
use crate::discord;
use crate::executor::{Executor, Job, Progress};
use crate::slack;
use crate::store::{Conversation, valid_reference};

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

impl ProactiveRunner {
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
        thread: crate::cookout::api::MessageId,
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
