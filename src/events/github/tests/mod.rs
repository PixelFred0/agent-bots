//! The GitHub tests, by topic; the fixtures they share are here.

mod api;
mod handler;
mod restarts;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};

use super::*;
use crate::core::config::ChannelRoute;
use crate::core::config::Config;
use crate::core::config::Destination;
use crate::core::config::ExecutorKind;
use crate::core::poll;
use crate::core::poll::{PollHealth, Poster, RunBudget, Watcher, partition_by_budget};
use crate::core::proactive::{Message, ProactiveRunner, SILENCE_SENTINEL};
use crate::core::store::Store;
use crate::executors::claude::config::PermissionMode;
use crate::executors::{Executor, Job};
use crate::executors::{ProgressSender, RunOutput};
use std::collections::HashSet;

const REPO_VIEW_FIXTURE: &str = r#"{
        "defaultBranchRef": {
            "name": "main"
        }
    }"#;

const RUN_LIST_FIXTURE: &str = r#"[
        {
            "databaseId": 46510523707,
            "workflowName": "CI",
            "headBranch": "main",
            "displayTitle": "Add GitHub event source",
            "url": "https://github.com/owner/name/actions/runs/46510523707",
            "createdAt": "2026-12-01T00:10:00Z"
        },
        {
            "databaseId": 46510523708,
            "workflowName": "CI",
            "headBranch": "feature-x",
            "displayTitle": "WIP branch",
            "url": "https://github.com/owner/name/actions/runs/46510523708",
            "createdAt": "2026-12-01T00:15:00Z"
        }
    ]"#;

const ISSUE_LIST_FIXTURE: &str = r#"[
        {
            "number": 42,
            "title": "Crash on startup",
            "body": "Steps to reproduce...",
            "url": "https://github.com/owner/name/issues/42",
            "createdAt": "2026-12-01T00:20:00Z",
            "author": { "login": "octocat" }
        },
        {
            "number": 43,
            "title": "Ghost author issue",
            "body": "",
            "url": "https://github.com/owner/name/issues/43",
            "createdAt": "2026-12-01T00:25:00Z",
            "author": null
        }
    ]"#;

fn utc(text: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(text)
        .unwrap()
        .with_timezone(&Utc)
}

struct FakeGh {
    default_branch: &'static str,
    runs_json: &'static str,
    issues_json: &'static str,
    failed_log: &'static str,
}

#[async_trait]
impl GhClient for FakeGh {
    async fn default_branch(&self, _repo: &str) -> anyhow::Result<String> {
        parse_default_branch(self.default_branch)
    }

    async fn list_failed_runs(
        &self,
        _repo: &str,
        branch: &str,
    ) -> anyhow::Result<Vec<WorkflowRun>> {
        Ok(parse_failed_runs(self.runs_json)?
            .into_iter()
            .filter(|r| r.head_branch == branch)
            .collect())
    }

    async fn failed_run_log(
        &self,
        _repo: &str,
        _run_id: u64,
        _attempt: u32,
    ) -> anyhow::Result<String> {
        Ok(self.failed_log.into())
    }

    async fn list_open_issues(&self, _repo: &str) -> anyhow::Result<Vec<Issue>> {
        parse_open_issues(self.issues_json)
    }
}

/// `gh` that must not be asked for the default branch: for a tick that
/// should use the branch an earlier tick cached. A fetch panics, because
/// the watch loop would only log the error a fake could return.
struct CachedDefaultBranch(FakeGh);

#[async_trait]
impl GhClient for CachedDefaultBranch {
    async fn default_branch(&self, repo: &str) -> anyhow::Result<String> {
        panic!("the default branch of {repo} was fetched again instead of read from the cache")
    }

    async fn list_failed_runs(&self, repo: &str, branch: &str) -> anyhow::Result<Vec<WorkflowRun>> {
        self.0.list_failed_runs(repo, branch).await
    }

    async fn failed_run_log(
        &self,
        repo: &str,
        run_id: u64,
        attempt: u32,
    ) -> anyhow::Result<String> {
        self.0.failed_run_log(repo, run_id, attempt).await
    }

    async fn list_open_issues(&self, repo: &str) -> anyhow::Result<Vec<Issue>> {
        self.0.list_open_issues(repo).await
    }
}

struct RecordingExecutor {
    reply: String,
    reference: Option<String>,
    jobs: Mutex<Vec<Job>>,
}

#[async_trait]
impl Executor for RecordingExecutor {
    async fn run(&self, job: &Job, _progress: &ProgressSender) -> anyhow::Result<RunOutput> {
        self.jobs.lock().unwrap().push(job.clone());
        Ok(RunOutput {
            reply: self.reply.clone(),
            reference: self.reference.clone(),
        })
    }
}

fn dummy_issue(number: u64, title: &str) -> GithubEvent {
    GithubEvent::IssueOpened(Issue {
        number,
        title: title.into(),
        body: String::new(),
        url: format!("https://github.com/owner/name/issues/{number}"),
        created_at: utc("2026-12-01T00:10:00Z"),
        author: "stranger".into(),
    })
}

/// The route of Discord channel 1002 (claude) and of the cookout agent
/// `owner/shop` (claude) in [`runner`]'s config.
const PROJECT: &str = "/code/my-app";

/// A runner whose config sends Discord channel 1002 and the cookout agent
/// `owner/shop` to [`PROJECT`] on claude in plan mode, with `executor` as
/// its claude.
fn runner(executor: Arc<dyn Executor>) -> ProactiveRunner {
    let mut config: Config = toml::from_str(&format!(
        "prompt_template = \"{{task}}\"\n[discord]\nallowed_user_ids = [1]\n\
         [cookout]\nurl = \"http://127.0.0.1:4000\"\n[[cookout.agent]]\nname = \"owner/shop\"\n\
         key_env = \"COOKOUT_KEY_SHOP\"\nproject = \"{PROJECT}\"\nexecutor = \"claude\"\n"
    ))
    .unwrap();
    config.discord.channels = vec![ChannelRoute {
        require_mention: Some(true),
        channel_id: 1002,
        conversation: crate::core::config::ConversationMode::Continue,
        project: PathBuf::from(PROJECT),
        executor: ExecutorKind::Claude,
        worktree: None,
    }];
    config.executors.claude.permission_mode = PermissionMode::Plan;
    let executors = HashMap::from([(ExecutorKind::Claude, executor)]);
    crate::test_support::proactive::runner(Arc::new(config), Arc::new(executors))
}

/// A source asking `gh` for nothing but `watch`.
fn source(gh: impl GhClient + 'static, watch: &GithubWatch) -> GithubSource {
    GithubSource::with_client(Box::new(gh), vec![watch.clone()])
}

/// A `gh` with nothing to list.
fn quiet_gh() -> FakeGh {
    FakeGh {
        default_branch: REPO_VIEW_FIXTURE,
        runs_json: "[]",
        issues_json: "[]",
        failed_log: "",
    }
}

/// A watcher for `watch`, with its state in `store` (none: in memory).
async fn watcher(
    watch: &GithubWatch,
    store: Option<Arc<Store>>,
    now: DateTime<Utc>,
) -> Watcher<GithubSource> {
    let source = source(quiet_gh(), watch);
    Watcher::start(&source, watch.clone().into(), store, now).await
}

/// One poll through core's watch loop at `now`, with `gh` answering and
/// `executor` running the jobs.
async fn tick(
    watcher: &mut Watcher<GithubSource>,
    gh: impl GhClient + 'static,
    executor: Arc<dyn Executor>,
    poster: &dyn Poster,
    now: DateTime<Utc>,
) {
    let watch = watcher.watch().config.clone();
    watcher
        .tick(&source(gh, &watch), &runner(executor), poster, &|| now)
        .await
        .unwrap();
}

/// Records every posted message whole, on every platform.
#[derive(Default)]
struct MessagePoster {
    messages: Mutex<Vec<Message>>,
}

#[async_trait]
impl Poster for MessagePoster {
    async fn post(&self, _: &Destination, _: &str, message: &Message) {
        self.messages.lock().unwrap().push(message.clone());
    }
}
