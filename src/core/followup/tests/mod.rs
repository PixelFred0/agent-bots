//! The follow-up tests, by topic; the fixtures they share are here.

mod directive;
mod firing;
mod plan;

use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

use chrono::NaiveDate;

use super::*;
use crate::executor::{Executor, ProgressSender, RunOutput};
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::NaiveDateTime;

use crate::config::{ChannelRoute, Config};
use crate::conversation::ConversationLocks;
use crate::core::text::split_with_footer;
use crate::discord::{self, MESSAGE_LIMIT};
use crate::executor::{Executors, Job, Progress};

const H: i64 = 3600;
/// 2026-01-05 12:00 UTC; tests read local time as UTC.
const T0: i64 = 1_767_614_400;

fn utc(unix: i64) -> NaiveDateTime {
    chrono::DateTime::from_timestamp(unix, 0)
        .unwrap()
        .naive_utc()
}

fn utc_instant(local: NaiveDateTime) -> Option<i64> {
    Some(local.and_utc().timestamp())
}

fn utc_clock() -> Clock {
    Clock {
        now: Arc::new(|| T0),
        local: utc,
        from_local: utc_instant,
    }
}

/// A stand-in for Europe/Berlin in 2026: summer time (+2) from 29 March
/// 01:00 UTC to 25 October 01:00 UTC, +1 otherwise.
fn berlin_offset(unix: i64) -> i64 {
    const SUMMER: std::ops::Range<i64> = 1_774_746_000..1_792_890_000;
    if SUMMER.contains(&unix) { 2 * H } else { H }
}

fn berlin() -> Clock {
    Clock {
        now: Arc::new(|| T0),
        local: |unix| utc(unix + berlin_offset(unix)),
        from_local: |local| {
            let naive = local.and_utc().timestamp();
            [naive - 2 * H, naive - H]
                .into_iter()
                .find(|&t| utc(t + berlin_offset(t)) == local)
        },
    }
}

/// Unix seconds of a UTC date-time in 2026.
fn utc_at(month: u32, day: u32, h: u32, m: u32) -> i64 {
    NaiveDate::from_ymd_opt(2026, month, day)
        .unwrap()
        .and_hms_opt(h, m, 0)
        .unwrap()
        .and_utc()
        .timestamp()
}

fn ts(local: NaiveDateTime) -> i64 {
    local.and_utc().timestamp()
}

fn at(day: u32, h: u32, m: u32) -> NaiveDateTime {
    NaiveDate::from_ymd_opt(2026, 1, day)
        .unwrap()
        .and_hms_opt(h, m, 0)
        .unwrap()
}

fn config(follow_ups: &str) -> Config {
    toml::from_str(&format!(
        r#"
            prompt_template = "Template: {{task}}"
            [discord]
            allowed_user_ids = [1]
            [[discord.channels]]
            channel_id = 10
            project = "/example"
            executor = "t3"
            {follow_ups}
            "#
    ))
    .unwrap()
}

fn enabled() -> Config {
    config("[follow_ups]\nenabled = true")
}

fn origin(reference: Option<&str>) -> Origin {
    Origin {
        conversation_id: "11".into(),
        channel_id: 11,
        route_channel_id: 10,
        executor: ExecutorKind::T3,
        reference: reference.map(Into::into),
        project: "/example".into(),
    }
}

fn handled(config: &Config, store: &Store, answer: &str, now: i64) -> Handled {
    after_answer(
        &config.follow_ups,
        store,
        &origin(Some("thread-1")),
        answer,
        now,
    )
}

fn row(due_at: i64) -> FollowUp {
    FollowUp {
        conversation_id: "11".into(),
        channel_id: 11,
        route_channel_id: 10,
        due_at,
        note: "check the deploy".into(),
        run: Conversation {
            executor: ExecutorKind::T3,
            reference: "thread-1".into(),
        },
        project: "/example".into(),
        created_at: T0,
    }
}

/// Stands in for an agent: answers from a script and records the jobs.
struct Scripted {
    answers: Mutex<Vec<anyhow::Result<&'static str>>>,
    jobs: Mutex<Vec<Job>>,
    calls: AtomicUsize,
}

impl Scripted {
    fn new(answers: Vec<anyhow::Result<&'static str>>) -> Self {
        Self {
            answers: Mutex::new(answers),
            jobs: Mutex::new(Vec::new()),
            calls: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl Executor for Scripted {
    async fn run(&self, job: &Job, progress: &ProgressSender) -> anyhow::Result<RunOutput> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.jobs.lock().unwrap().push(job.clone());
        progress.send_modify(|p| {
            p.link = Some("https://app.t3.codes/threads/project-id/thread-1".into())
        });
        let reply = self.answers.lock().unwrap().remove(0)?;
        Ok(RunOutput {
            reply: reply.into(),
            reference: job.continue_from.clone(),
        })
    }
}

/// Stores a follow-up with its conversation's run, as a real answer does.
fn plant(store: &Store, follow_up: &FollowUp) {
    store
        .set_conversation(
            PLATFORM,
            &follow_up.conversation_id,
            &follow_up.run,
            &follow_up.project,
        )
        .unwrap();
    store.set_follow_up(PLATFORM, follow_up).unwrap();
}

fn firing(config: Config, executor: Arc<Scripted>, now: Arc<AtomicI64>) -> Firing {
    let mut executors = Executors::new();
    executors.insert(ExecutorKind::T3, executor as Arc<dyn Executor>);
    Firing {
        config: Arc::new(config),
        store: Arc::new(Store::open_in_memory().unwrap()),
        locks: Arc::new(ConversationLocks::default()),
        executors: Arc::new(executors),
        clock: Clock {
            now: Arc::new(move || now.load(Ordering::SeqCst)),
            local: utc,
            from_local: utc_instant,
        },
    }
}
