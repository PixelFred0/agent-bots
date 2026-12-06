//! The Sentry tests, by topic; the fixtures they share are here.

mod api;
mod handler;
mod restarts;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Mutex;

use async_trait::async_trait;

use chrono::{DateTime, TimeDelta, Utc};
use reqwest::Url;

use super::*;
use crate::core::config::ChannelRoute;
use crate::core::config::Config;
use crate::core::config::{ConversationMode, ExecutorKind};
use crate::core::http::{HttpResponse, Request, Transport};
use crate::core::poll::Watcher;
use crate::core::proactive::{ProactiveRunner, SILENCE_SENTINEL};
use crate::core::store::Store;
use crate::executors::claude::config::PermissionMode;
use crate::executors::{Executor, Job};
use crate::executors::{ProgressSender, RunOutput};
use crate::test_support::poll::{RecordingPoster, utc};
use std::collections::HashSet;
use std::sync::Arc;

/// Shape from Sentry's "List an Organization's Issues" example response,
/// trimmed to the fields the source reads plus a few it ignores.
const ISSUES_FIXTURE: &str = r#"[
        {
            "id": "4507",
            "shortId": "EXAMPLE-PROJECT-2",
            "title": "TypeError: Cannot read properties of undefined (reading 'id')",
            "culprit": "app/handlers/user.ts in getUser",
            "level": "error",
            "count": "150",
            "userCount": 12,
            "firstSeen": "2026-12-01T00:20:00.123456Z",
            "lastSeen": "2026-12-01T00:25:00Z",
            "permalink": "https://example-org.sentry.io/issues/4507/",
            "status": "unresolved",
            "project": {"id": "2", "name": "example-project", "slug": "example-project", "platform": "node"},
            "stats": {"24h": [[1764547200, 3]]}
        },
        {
            "id": "4506",
            "shortId": "EXAMPLE-PROJECT-1",
            "title": "Deprecated call",
            "culprit": "app/legacy.ts",
            "level": "warning",
            "count": "3",
            "userCount": 1,
            "firstSeen": "2026-12-01T00:10:00Z",
            "permalink": "https://example-org.sentry.io/issues/4506/"
        },
        {
            "id": "4500",
            "title": "Old crash",
            "level": "fatal",
            "count": "999",
            "userCount": 50,
            "firstSeen": "2026-11-20T00:00:00Z",
            "permalink": "https://example-org.sentry.io/issues/4500/"
        },
        {
            "id": "../../etc",
            "title": "hostile id",
            "level": "error",
            "firstSeen": "2026-12-01T00:30:00Z"
        }
    ]"#;

/// Shape from Sentry's "Retrieve an Issue Event" example response.
const EVENT_FIXTURE: &str = r#"{
        "eventID": "9fac2ceed9344f2bbfdd1fdacb0ed9b1",
        "groupID": "4507",
        "title": "TypeError: Cannot read properties of undefined (reading 'id')",
        "message": "",
        "platform": "node",
        "tags": [
            {"key": "environment", "value": "production"},
            {"key": "level", "value": "error"},
            {"key": "handled", "value": "no"}
        ],
        "entries": [
            {
                "type": "exception",
                "data": {
                    "values": [
                        {
                            "type": "TypeError",
                            "value": "Cannot read properties of undefined (reading 'id')",
                            "stacktrace": {
                                "frames": [
                                    {"filename": "node:internal/process", "function": "processTicks", "lineNo": 95, "inApp": false},
                                    {"filename": "app/routes.ts", "function": "handle", "lineNo": 40, "inApp": true},
                                    {"filename": "app/handlers/user.ts", "function": "getUser", "lineNo": 12, "inApp": true}
                                ],
                                "framesOmitted": null,
                                "hasSystemFrames": true
                            },
                            "mechanism": {"type": "onunhandledrejection", "handled": false}
                        }
                    ],
                    "hasSystemFrames": true
                }
            },
            {"type": "breadcrumbs", "data": {"values": []}}
        ]
    }"#;

const ORG_ISSUES_PATH: &str = "/api/0/organizations/example-org/issues/";

fn base() -> Url {
    validate_base_url(DEFAULT_BASE_URL).unwrap()
}

fn watch() -> SentryWatch {
    SentryWatch {
        org: "example-org".into(),
        project: "example-project".into(),
        channel_id: Some(1002),
        slack_channel_id: None,
        cookout_agent: None,
        cookout_channel: None,
        environment: None,
        min_level: SentryLevel::Error,
        poll_secs: 120,
        max_runs_per_hour: DEFAULT_MAX_RUNS_PER_HOUR,
    }
}

fn issue(id: u64, title: &str, permalink: &str) -> SentryIssue {
    SentryIssue {
        id,
        short_id: format!("EXAMPLE-PROJECT-{id}"),
        title: title.into(),
        culprit: "app/x.ts".into(),
        level: "error".into(),
        count: "1".into(),
        user_count: 1,
        first_seen: utc("2026-12-01T00:10:00Z"),
        permalink: permalink.into(),
    }
}

/// Serves canned responses by path and records each requested URL.
struct FakeTransport {
    responses: Mutex<Vec<(String, SentryResponse)>>,
    requests: Mutex<Vec<Url>>,
}

impl FakeTransport {
    fn new(responses: Vec<(&str, SentryResponse)>) -> Arc<Self> {
        Arc::new(Self {
            responses: Mutex::new(
                responses
                    .into_iter()
                    .map(|(p, r)| (p.to_string(), r))
                    .collect(),
            ),
            requests: Mutex::new(Vec::new()),
        })
    }
}

#[async_trait]
impl Transport for FakeTransport {
    async fn send(&self, request: Request<'_>) -> anyhow::Result<HttpResponse> {
        assert_eq!(request.method, crate::core::http::Method::Get);
        assert_eq!(request.json, None);
        let url = request.url;
        self.requests.lock().unwrap().push(url.clone());
        let mut responses = self.responses.lock().unwrap();
        let i = responses
            .iter()
            .position(|(path, _)| path == url.path())
            .unwrap_or_else(|| panic!("unexpected request {url}"));
        Ok(to_http(responses.remove(i).1))
    }
}

/// The response a server would send for `response`: its parts as headers.
fn to_http(response: SentryResponse) -> HttpResponse {
    let mut headers = reqwest::header::HeaderMap::new();
    for (name, value) in [
        ("link", response.link),
        (
            "x-sentry-rate-limit-remaining",
            response.rate_limit_remaining,
        ),
        ("x-sentry-rate-limit-reset", response.rate_limit_reset),
        ("retry-after", response.retry_after),
    ] {
        if let Some(value) = value {
            headers.insert(name, value.parse().unwrap());
        }
    }
    HttpResponse {
        status: response.status,
        headers,
        body: response.body,
    }
}

fn ok(body: &str) -> SentryResponse {
    SentryResponse {
        status: 200,
        body: body.into(),
        ..SentryResponse::default()
    }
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

fn recording(reply: &str) -> Arc<RecordingExecutor> {
    Arc::new(RecordingExecutor {
        reply: reply.into(),
        jobs: Mutex::new(Vec::new()),
    })
}

/// One poll through core's watch loop at `now`, with `transport` serving
/// Sentry and `executor` running the jobs; returns what was posted.
async fn tick(
    watcher: &mut Watcher<SentrySource>,
    transport: Arc<FakeTransport>,
    executor: Arc<RecordingExecutor>,
    now: DateTime<Utc>,
) -> Vec<(u64, String)> {
    let source = SentrySource::with_client(SentryClient::new(transport, base()), vec![watch()]);
    let poster = RecordingPoster::default();
    watcher
        .tick(&source, &runner(executor), &poster, &|| now)
        .await
        .unwrap();
    poster.posts.into_inner().unwrap()
}

/// A watcher for [`watch`] without a store.
async fn watcher() -> Watcher<SentrySource> {
    let source = SentrySource::with_client(
        SentryClient::new(FakeTransport::new(Vec::new()), base()),
        vec![watch()],
    );
    Watcher::start(&source, watch(), None, utc("2026-12-01T00:00:00Z")).await
}
