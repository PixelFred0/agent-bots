//! The GitHub tests, by topic; the fixtures they share are here.

mod api;
mod handler;
mod restarts;

use std::path::PathBuf;
use std::sync::Mutex;

use chrono::{DateTime, Utc};

use super::*;
use crate::config::ChannelRoute;
use crate::config::Destination;
use crate::config::ExecutorKind;
use crate::discord;
use crate::executor::{self, Executor, Job};
use crate::executor::{ProgressSender, RunOutput};
use crate::poll;
use crate::poll::{RunBudget, partition_by_budget};
use crate::source::{Outcome, SILENCE_SENTINEL};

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
