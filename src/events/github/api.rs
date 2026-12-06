//! The parsed GitHub types, their JSON parsers, and the `gh` CLI client.

use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, bail};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::Deserialize;
use tokio::process::Command;

use crate::core::untrusted::cap_tail;
use crate::executors;

use super::config::{validate_branch, validate_repo};

/// Page size requested from `gh run list` and `gh issue list`.
pub(super) const GH_LIST_LIMIT: usize = 100;

/// The fields `gh run list --json` returns for a failed run.
const RUN_FIELDS: &str =
    "databaseId,attempt,workflowName,headBranch,displayTitle,url,createdAt,updatedAt";

/// Timeout for a single `gh` CLI invocation.
const GH_TIMEOUT: Duration = Duration::from_secs(60);

/// Checks that a GitHub id (workflow run id or issue number) is purely ASCII
/// digits before it is passed to any later command.
pub fn validate_numeric_id(id: &str) -> anyhow::Result<u64> {
    if id.is_empty() || !id.bytes().all(|b| b.is_ascii_digit()) {
        bail!("invalid numeric GitHub id `{id}`");
    }
    id.parse::<u64>()
        .with_context(|| format!("invalid numeric GitHub id `{id}`"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowRun {
    pub database_id: u64,
    pub workflow_name: String,
    pub head_branch: String,
    pub display_title: String,
    pub url: String,
    pub created_at: DateTime<Utc>,
    /// When the run last changed (for a failed run: about when it failed).
    /// A run counts as new by this time, not by `created_at`, so a run that
    /// started before a restart or the start and failed after it is reported.
    pub updated_at: DateTime<Utc>,
    /// Which attempt of the run this is: 1, or more after a re-run. A failure
    /// is identified by run id and attempt ([`EventKey::CiFailure`]).
    pub attempt: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Issue {
    pub number: u64,
    pub title: String,
    pub body: String,
    pub url: String,
    pub created_at: DateTime<Utc>,
    pub author: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawDefaultBranch {
    default_branch_ref: Option<RawBranchRef>,
}

#[derive(Debug, Deserialize)]
struct RawBranchRef {
    name: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawWorkflowRun {
    database_id: u64,
    #[serde(default)]
    workflow_name: String,
    #[serde(default)]
    head_branch: String,
    #[serde(default)]
    display_title: String,
    #[serde(default)]
    url: String,
    created_at: String,
    #[serde(default)]
    updated_at: Option<String>,
    #[serde(default)]
    attempt: Option<u32>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawIssue {
    number: u64,
    #[serde(default)]
    title: String,
    #[serde(default)]
    body: String,
    #[serde(default)]
    url: String,
    created_at: String,
    #[serde(default)]
    author: Option<RawAuthor>,
}

#[derive(Debug, Deserialize)]
struct RawAuthor {
    #[serde(default)]
    login: String,
}

/// Parses `gh repo view <repo> --json defaultBranchRef`.
pub fn parse_default_branch(json: &str) -> anyhow::Result<String> {
    let raw: RawDefaultBranch =
        serde_json::from_str(json).context("parsing `gh repo view` JSON")?;
    let name = raw
        .default_branch_ref
        .map(|r| r.name)
        .unwrap_or_default()
        .trim()
        .to_string();
    if name.is_empty() {
        bail!("repository has no default branch");
    }
    validate_branch(&name)?;
    Ok(name)
}

/// Parses `gh run list ... --json` with [`RUN_FIELDS`]. A run without
/// `updatedAt` uses its `createdAt`, one without `attempt` is attempt 1.
pub fn parse_failed_runs(json: &str) -> anyhow::Result<Vec<WorkflowRun>> {
    let raw: Vec<RawWorkflowRun> =
        serde_json::from_str(json).context("parsing `gh run list` JSON")?;
    raw.into_iter()
        .map(|r| {
            let created_at = DateTime::parse_from_rfc3339(&r.created_at)
                .with_context(|| format!("invalid createdAt `{}` in workflow run", r.created_at))?
                .with_timezone(&Utc);
            let updated_at = match &r.updated_at {
                Some(text) => DateTime::parse_from_rfc3339(text)
                    .with_context(|| format!("invalid updatedAt `{text}` in workflow run"))?
                    .with_timezone(&Utc),
                None => created_at,
            };
            Ok(WorkflowRun {
                database_id: r.database_id,
                workflow_name: r.workflow_name,
                head_branch: r.head_branch,
                display_title: r.display_title,
                url: r.url,
                created_at,
                updated_at,
                attempt: r.attempt.unwrap_or(1).max(1),
            })
        })
        .collect()
}

/// Parses `gh issue list ... --json number,title,body,url,createdAt,author`.
pub fn parse_open_issues(json: &str) -> anyhow::Result<Vec<Issue>> {
    let raw: Vec<RawIssue> = serde_json::from_str(json).context("parsing `gh issue list` JSON")?;
    raw.into_iter()
        .map(|i| {
            let created_at = DateTime::parse_from_rfc3339(&i.created_at)
                .with_context(|| format!("invalid createdAt `{}` in issue", i.created_at))?
                .with_timezone(&Utc);
            let author = i
                .author
                .map(|a| a.login)
                .filter(|login| !login.is_empty())
                .unwrap_or_else(|| "unknown".into());
            Ok(Issue {
                number: i.number,
                title: i.title,
                body: i.body,
                url: i.url,
                created_at,
                author,
            })
        })
        .collect()
}

#[async_trait]
pub trait GhClient: Send + Sync {
    async fn default_branch(&self, repo: &str) -> anyhow::Result<String>;
    async fn list_failed_runs(&self, repo: &str, branch: &str) -> anyhow::Result<Vec<WorkflowRun>>;
    async fn failed_run_log(&self, repo: &str, run_id: u64, attempt: u32)
    -> anyhow::Result<String>;
    async fn list_open_issues(&self, repo: &str) -> anyhow::Result<Vec<Issue>>;
}

pub struct GhCli {
    command: String,
    timeout: Duration,
}

impl GhCli {
    pub fn new(command: String) -> Self {
        Self {
            command,
            timeout: GH_TIMEOUT,
        }
    }

    pub(super) async fn run_gh(&self, args: &[String]) -> anyhow::Result<String> {
        // Never let the bot's own tokens reach a child process.
        let child = executors::without_secrets(&mut Command::new(&self.command))
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("could not start `{}`", self.command))?;

        let output = match tokio::time::timeout(self.timeout, child.wait_with_output()).await {
            Ok(output) => output.with_context(|| format!("waiting for `{}`", self.command))?,
            Err(_) => {
                bail!(
                    "`{}` did not finish within {}s and was stopped",
                    self.command,
                    self.timeout.as_secs()
                );
            }
        };

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let stderr = stderr.trim();
            let detail = if stderr.is_empty() {
                format!("exit status {}", output.status)
            } else {
                cap_tail(stderr, 400)
            };
            bail!("`{}` failed: {detail}", self.command);
        }

        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    }
}

#[async_trait]
impl GhClient for GhCli {
    async fn default_branch(&self, repo: &str) -> anyhow::Result<String> {
        validate_repo(repo)?;
        let args = vec![
            "repo".into(),
            "view".into(),
            repo.into(),
            "--json".into(),
            "defaultBranchRef".into(),
        ];
        let stdout = self.run_gh(&args).await?;
        parse_default_branch(&stdout)
    }

    async fn list_failed_runs(&self, repo: &str, branch: &str) -> anyhow::Result<Vec<WorkflowRun>> {
        validate_repo(repo)?;
        validate_branch(branch)?;
        let args = vec![
            "run".into(),
            "list".into(),
            "-R".into(),
            repo.into(),
            "--branch".into(),
            branch.into(),
            "--status".into(),
            "failure".into(),
            "--limit".into(),
            GH_LIST_LIMIT.to_string(),
            "--json".into(),
            RUN_FIELDS.into(),
        ];
        let stdout = self.run_gh(&args).await?;
        parse_failed_runs(&stdout)
    }

    async fn failed_run_log(
        &self,
        repo: &str,
        run_id: u64,
        attempt: u32,
    ) -> anyhow::Result<String> {
        validate_repo(repo)?;
        let id = run_id.to_string();
        validate_numeric_id(&id)?;
        let args = vec![
            "run".into(),
            "view".into(),
            id,
            "-R".into(),
            repo.into(),
            "--attempt".into(),
            attempt.to_string(),
            "--log-failed".into(),
        ];
        self.run_gh(&args).await
    }

    async fn list_open_issues(&self, repo: &str) -> anyhow::Result<Vec<Issue>> {
        validate_repo(repo)?;
        let args = vec![
            "issue".into(),
            "list".into(),
            "-R".into(),
            repo.into(),
            "--state".into(),
            "open".into(),
            "--limit".into(),
            GH_LIST_LIMIT.to_string(),
            "--json".into(),
            "number,title,body,url,createdAt,author".into(),
        ];
        let stdout = self.run_gh(&args).await?;
        parse_open_issues(&stdout)
    }
}
