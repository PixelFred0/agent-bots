//! The PostHog tests, by topic; the fixtures they share are here.

mod api;
mod config;
mod dry_run;
mod handler;

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Mutex;

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use reqwest::Url;

use super::*;
use crate::core::config::Config;
use crate::core::config::{ChannelRoute, ConversationMode, ExecutorKind};
use crate::core::http::{HttpResponse, Request, Transport};
use crate::core::poll::{self, StoredKey, Watcher};
use crate::core::proactive::{ProactiveRunner, SILENCE_SENTINEL};
use crate::core::store::Store;
use crate::executors::claude::config::PermissionMode;
use crate::executors::{Executor, Job};
use crate::executors::{ProgressSender, RunOutput};
use crate::test_support::poll::{RecordingPoster, utc};
use std::sync::Arc;

const ID_A: &str = "01890000-0000-7000-8000-00000000000a";
const ID_B: &str = "01890000-0000-7000-8000-00000000000b";
const ISSUES_PATH: &str = "/api/projects/12345/error_tracking/query/issues/";

/// Shape of the documented 200 response of "List all error tracking
/// query issues" (Error tracking API reference), with example values.
const PAGE_FIXTURE: &str = r#"{
        "results": [
            {
                "id": "01890000-0000-7000-8000-00000000000A",
                "name": "TypeError",
                "description": "Cannot read properties of undefined (reading 'id')",
                "status": "active",
                "severity": "low",
                "first_seen": "2026-11-30T08:00:00Z",
                "last_seen": "2026-12-01T09:55:00Z",
                "library": "web",
                "source": "app/handlers/user.ts",
                "assignee": {"id": "1", "type": "user"},
                "aggregations": {
                    "occurrences": 140.0,
                    "users": 2,
                    "sessions": 9,
                    "volumeRange": [0.1],
                    "volume_buckets": [{"label": "x", "value": 0}]
                }
            },
            {
                "id": "../../etc/passwd",
                "name": "hostile id",
                "aggregations": {"occurrences": 999, "users": 999, "sessions": 1}
            },
            {
                "id": "01890000-0000-7000-8000-00000000000b",
                "name": "RangeError",
                "description": "small",
                "status": "active",
                "first_seen": "not a date",
                "aggregations": {"occurrences": 3, "users": -4, "sessions": "x"}
            }
        ],
        "hasMore": false,
        "limit": 50,
        "offset": 0,
        "nextOffset": null
    }"#;

fn base() -> Url {
    validate_base_url("https://eu.posthog.com").unwrap()
}

fn watch() -> PosthogWatch {
    PosthogWatch {
        project_id: 12345,
        channel_id: Some(1002),
        slack_channel_id: None,
        cookout_agent: None,
        cookout_channel: None,
        min_occurrences: DEFAULT_MIN_OCCURRENCES,
        min_users: DEFAULT_MIN_USERS,
        window_hours: DEFAULT_WINDOW_HOURS,
        poll_secs: DEFAULT_POLL_SECS,
        max_runs_per_hour: DEFAULT_MAX_RUNS_PER_HOUR,
    }
}

fn issue(id: &str, occurrences: u64, users: u64) -> PosthogIssue {
    PosthogIssue {
        id: IssueId::parse(id).unwrap(),
        name: format!("Error {id}"),
        description: "boom".into(),
        status: "active".into(),
        library: "web".into(),
        first_seen: Some(utc("2026-11-30T08:00:00Z")),
        last_seen: Some(utc("2026-12-01T09:55:00Z")),
        occurrences,
        users,
        sessions: 1,
    }
}

fn page_json(issues: &[(&str, u64, u64)], has_more: bool, next: Option<u64>) -> String {
    let rows: Vec<serde_json::Value> = issues
        .iter()
        .map(|(id, occurrences, users)| {
            serde_json::json!({
                "id": id, "name": format!("Error {id}"), "description": "boom",
                "status": "active", "library": "web",
                "first_seen": "2026-11-30T08:00:00Z", "last_seen": "2026-12-01T09:55:00Z",
                "aggregations": {"occurrences": occurrences, "users": users, "sessions": 1}
            })
        })
        .collect();
    serde_json::json!({"results": rows, "hasMore": has_more, "nextOffset": next}).to_string()
}

fn ok(body: &str) -> PosthogResponse {
    PosthogResponse {
        status: 200,
        body: body.into(),
        ..PosthogResponse::default()
    }
}

/// Serves canned responses in order and records each request.
struct FakeTransport {
    responses: Mutex<Vec<PosthogResponse>>,
    requests: Mutex<Vec<(Url, serde_json::Value)>>,
}

impl FakeTransport {
    fn new(responses: Vec<PosthogResponse>) -> Arc<Self> {
        Arc::new(Self {
            responses: Mutex::new(responses),
            requests: Mutex::new(Vec::new()),
        })
    }

    /// The (orderBy, offset) of each request.
    fn asked(&self) -> Vec<(String, u64)> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .map(|(_, body)| {
                (
                    body["orderBy"].as_str().unwrap().to_string(),
                    body["offset"].as_u64().unwrap(),
                )
            })
            .collect()
    }
}

#[async_trait]
impl Transport for FakeTransport {
    async fn send(&self, request: Request<'_>) -> anyhow::Result<HttpResponse> {
        assert_eq!(request.method, crate::core::http::Method::Post);
        let (url, body) = (request.url, request.json.expect("a JSON body"));
        self.requests
            .lock()
            .unwrap()
            .push((url.clone(), serde_json::from_str(body).unwrap()));
        let mut responses = self.responses.lock().unwrap();
        assert!(!responses.is_empty(), "unexpected request {url} {body}");
        Ok(to_http(responses.remove(0)))
    }
}

/// The response a server would send for `response`.
fn to_http(response: PosthogResponse) -> HttpResponse {
    let mut headers = reqwest::header::HeaderMap::new();
    if let Some(retry_after) = response.retry_after {
        headers.insert("retry-after", retry_after.parse().unwrap());
    }
    HttpResponse {
        status: response.status,
        headers,
        body: response.body,
    }
}

/// Two empty pages: the answer to a poll with no big issue.
fn nothing() -> Vec<PosthogResponse> {
    vec![
        ok(&page_json(&[], false, None)),
        ok(&page_json(&[], false, None)),
    ]
}

/// One poll's responses: the same rows for both orderings.
fn both(rows: &[(&str, u64, u64)]) -> Vec<PosthogResponse> {
    let mut by_occurrences = rows.to_vec();
    by_occurrences.sort_by_key(|row| std::cmp::Reverse(row.1));
    let mut by_users = rows.to_vec();
    by_users.sort_by_key(|row| std::cmp::Reverse(row.2));
    vec![
        ok(&page_json(&by_occurrences, false, None)),
        ok(&page_json(&by_users, false, None)),
    ]
}

struct RecordingExecutor {
    reply: String,
    jobs: Mutex<Vec<Job>>,
}

#[async_trait]
impl Executor for RecordingExecutor {
    async fn run(&self, job: &Job, _progress: &ProgressSender) -> anyhow::Result<RunOutput> {
        self.jobs.lock().unwrap().push(job.clone());
        Ok(RunOutput {
            reply: self.reply.clone(),
            reference: Some("session-abc-123".into()),
        })
    }
}

fn route() -> ChannelRoute {
    ChannelRoute {
        require_mention: Some(true),
        channel_id: 1002,
        conversation: ConversationMode::Continue,
        project: PathBuf::from("/code/example-project"),
        executor: ExecutorKind::Claude,
        worktree: None,
    }
}

/// A runner whose config sends Discord channel 1002 to [`route`] (claude in
/// plan mode), with `executor` as its claude.
fn runner(executor: Arc<RecordingExecutor>) -> ProactiveRunner {
    let mut config: Config =
        toml::from_str("prompt_template = \"{task}\"\n[discord]\nallowed_user_ids = [1]").unwrap();
    config.discord.channels = vec![route()];
    config.executors.claude.permission_mode = PermissionMode::Plan;
    let executor: Arc<dyn Executor> = executor;
    let executors = HashMap::from([(ExecutorKind::Claude, executor)]);
    crate::test_support::proactive::runner(Arc::new(config), Arc::new(executors))
}

fn source(responses: Vec<PosthogResponse>) -> PosthogSource {
    PosthogSource::with_client(
        PosthogClient::new(FakeTransport::new(responses), base()),
        vec![watch()],
    )
}

/// A watcher for [`watch`] whose state lives in `dir`'s store.
async fn start_watch(dir: &tempfile::TempDir, now: DateTime<Utc>) -> Watcher<PosthogSource> {
    let store = Arc::new(Store::open(&dir.path().join("state.db")).unwrap());
    Watcher::start(&source(Vec::new()), watch(), Some(store), now).await
}

struct Poll {
    jobs: Vec<Job>,
    posts: Vec<String>,
}

/// One poll through core's watch loop at `now`, with `responses` serving
/// PostHog.
async fn poll_at(
    state: &mut Watcher<PosthogSource>,
    responses: Vec<PosthogResponse>,
    now: DateTime<Utc>,
) -> Poll {
    poll_with(
        state,
        responses,
        now,
        "`getUser` reads `user.id` before the null check.",
    )
    .await
}

/// [`poll_at`] with the agent answering `reply`.
async fn poll_with(
    state: &mut Watcher<PosthogSource>,
    responses: Vec<PosthogResponse>,
    now: DateTime<Utc>,
    reply: &str,
) -> Poll {
    let executor = Arc::new(RecordingExecutor {
        reply: reply.into(),
        jobs: Mutex::new(Vec::new()),
    });
    let poster = RecordingPoster::default();
    state
        .tick(
            &source(responses),
            &runner(executor.clone()),
            &poster,
            &|| now,
        )
        .await
        .unwrap();
    Poll {
        jobs: std::mem::take(&mut *executor.jobs.lock().unwrap()),
        posts: poster
            .posts
            .into_inner()
            .unwrap()
            .into_iter()
            .map(|(_, text)| text)
            .collect(),
    }
}
