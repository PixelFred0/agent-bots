//! The parsed PostHog types, the rate-limit backoff, and the HTTP client.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, bail};
use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use reqwest::Url;
use serde::Deserialize;

use crate::http;
use crate::poll::{POSTHOG_KEY_PREFIX, StoredKey};

use super::config::PosthogWatch;

/// Rows requested per page.
const PAGE_LIMIT: u64 = 50;
/// Pages read per ordering per poll before giving up with a warning.
pub(super) const MAX_PAGES: usize = 5;
/// Timeout for one HTTP request.
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
/// Largest response body read; anything larger is an error.
const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
/// Longest a rate-limit backoff may last, whatever the headers say.
const MAX_BACKOFF: TimeDelta = TimeDelta::hours(1);
/// Backoff after a 429 that names no wait.
const DEFAULT_BACKOFF: TimeDelta = TimeDelta::seconds(60);

/// An error-tracking issue id: a UUID, lowercased, checked before it goes
/// into a URL or the store.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct IssueId(String);

impl IssueId {
    pub fn parse(text: &str) -> Option<Self> {
        let bytes = text.as_bytes();
        let valid = bytes.len() == 36
            && bytes.iter().enumerate().all(|(i, b)| match i {
                8 | 13 | 18 | 23 => *b == b'-',
                _ => b.is_ascii_hexdigit(),
            });
        valid.then(|| Self(text.to_ascii_lowercase()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl StoredKey for IssueId {
    fn to_stored(&self) -> String {
        format!("{POSTHOG_KEY_PREFIX}{}", self.0)
    }
    fn from_stored(text: &str) -> Option<Self> {
        Self::parse(text.strip_prefix(POSTHOG_KEY_PREFIX)?)
    }
}

/// One row of the issues list, with its counts inside the window.
#[derive(Debug, Clone, PartialEq)]
pub struct PosthogIssue {
    pub id: IssueId,
    pub name: String,
    pub description: String,
    pub status: String,
    pub library: String,
    pub first_seen: Option<DateTime<Utc>>,
    pub last_seen: Option<DateTime<Utc>>,
    pub occurrences: u64,
    pub users: u64,
    pub sessions: u64,
}

/// One page of the list.
#[derive(Debug, Clone, PartialEq)]
pub struct IssuePage {
    pub issues: Vec<PosthogIssue>,
    pub has_more: bool,
    pub next_offset: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawPage {
    results: Vec<serde_json::Value>,
    #[serde(default)]
    has_more: bool,
    #[serde(default)]
    next_offset: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct RawIssue {
    id: serde_json::Value,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    library: Option<String>,
    #[serde(default)]
    first_seen: Option<String>,
    #[serde(default)]
    last_seen: Option<String>,
    #[serde(default)]
    aggregations: Option<RawAggregations>,
}

#[derive(Debug, Default, Deserialize)]
struct RawAggregations {
    #[serde(default)]
    occurrences: Option<serde_json::Value>,
    #[serde(default)]
    users: Option<serde_json::Value>,
    #[serde(default)]
    sessions: Option<serde_json::Value>,
}

/// A count from the docs' `number` fields: a non-negative finite number,
/// rounded down; anything else is 0.
fn count(value: Option<&serde_json::Value>) -> u64 {
    value
        .and_then(serde_json::Value::as_f64)
        .filter(|n| n.is_finite() && *n >= 0.0)
        .map(|n| n.min(u64::MAX as f64) as u64)
        .unwrap_or(0)
}

fn time(text: Option<&str>) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(text?)
        .ok()
        .map(|t| t.with_timezone(&Utc))
}

/// Parses one page of `error_tracking/query/issues`. Rows whose id is not a
/// UUID, or that do not parse at all, are left out with a warning rather
/// than failing the whole poll.
pub fn parse_page(json: &str) -> anyhow::Result<IssuePage> {
    let raw: RawPage = serde_json::from_str(json).context("parsing PostHog issues JSON")?;
    let mut issues = Vec::with_capacity(raw.results.len());
    for row in raw.results {
        let Ok(issue) = serde_json::from_value::<RawIssue>(row) else {
            eprintln!("warning: posthog: skipping an issue row that does not parse");
            continue;
        };
        let Some(id) = issue.id.as_str().and_then(IssueId::parse) else {
            eprintln!("warning: posthog: skipping an issue whose id is not a UUID");
            continue;
        };
        let aggregations = issue.aggregations.unwrap_or_default();
        issues.push(PosthogIssue {
            id,
            name: issue.name.unwrap_or_default(),
            description: issue.description.unwrap_or_default(),
            status: issue.status.unwrap_or_default(),
            library: issue.library.unwrap_or_default(),
            first_seen: time(issue.first_seen.as_deref()),
            last_seen: time(issue.last_seen.as_deref()),
            occurrences: count(aggregations.occurrences.as_ref()),
            users: count(aggregations.users.as_ref()),
            sessions: count(aggregations.sessions.as_ref()),
        });
    }
    Ok(IssuePage {
        issues,
        has_more: raw.has_more,
        next_offset: raw.next_offset.as_ref().and_then(serde_json::Value::as_u64),
    })
}

/// The parts of a response the client acts on.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub retry_after: Option<String>,
    pub body: String,
}

/// Until when the client must not send another request after `response`:
/// after a 429, `Retry-After` seconds, else a minute; never more than an hour.
pub fn backoff_until(response: &HttpResponse, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    if response.status != 429 {
        return None;
    }
    let wait = response
        .retry_after
        .as_deref()
        .and_then(|r| r.trim().parse::<i64>().ok())
        .map(TimeDelta::seconds)
        .unwrap_or(DEFAULT_BACKOFF)
        .clamp(TimeDelta::zero(), MAX_BACKOFF);
    Some(now + wait)
}

/// Sends one authenticated JSON POST. Errors name the path, never the
/// request.
#[async_trait]
pub trait Transport: Send + Sync {
    async fn post_json(&self, url: &Url, body: &str) -> anyhow::Result<HttpResponse>;
}

/// The real transport. The key is held here only, sent as a bearer header,
/// and never printed (no `Debug`).
pub struct ReqwestTransport {
    client: reqwest::Client,
    token: String,
}

impl ReqwestTransport {
    pub fn new(token: String) -> anyhow::Result<Self> {
        // No redirects at all: a POST carrying the key goes to the
        // configured host or nowhere.
        let client = http::client(HTTP_TIMEOUT, http::Redirects::None)?;
        Ok(Self { client, token })
    }
}

impl ReqwestTransport {
    /// The request as documented: `Authorization: Bearer <key>` and a JSON
    /// body.
    pub(super) fn request(&self, url: &Url, body: &str) -> reqwest::RequestBuilder {
        self.client
            .post(url.clone())
            .bearer_auth(&self.token)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body.to_string())
    }
}

#[async_trait]
impl Transport for ReqwestTransport {
    async fn post_json(&self, url: &Url, body: &str) -> anyhow::Result<HttpResponse> {
        let path = url.path();
        let response = self
            .request(url, body)
            .send()
            .await
            .map_err(|err| http::describe("POST", path, &err))?;
        let status = response.status().as_u16();
        let retry_after = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let body = http::read_capped(response, MAX_RESPONSE_BYTES, "POST", path).await?;
        Ok(HttpResponse {
            status,
            retry_after,
            body,
        })
    }
}

/// Which count a list request orders by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderBy {
    Occurrences,
    Users,
}

impl OrderBy {
    fn as_str(self) -> &'static str {
        match self {
            Self::Occurrences => "occurrences",
            Self::Users => "users",
        }
    }

    fn count(self, issue: &PosthogIssue) -> u64 {
        match self {
            Self::Occurrences => issue.occurrences,
            Self::Users => issue.users,
        }
    }

    fn threshold(self, watch: &PosthogWatch) -> u64 {
        match self {
            Self::Occurrences => watch.min_occurrences,
            Self::Users => watch.min_users,
        }
    }
}

/// The body of one list request: fixed text and validated numbers only.
pub fn list_body(watch: &PosthogWatch, order: OrderBy, offset: u64) -> String {
    serde_json::json!({
        "dateRange": { "date_from": format!("-{}h", watch.window_hours) },
        "status": "active",
        "orderBy": order.as_str(),
        "orderDirection": "DESC",
        "limit": PAGE_LIMIT,
        "offset": offset,
        "volumeResolution": 0,
    })
    .to_string()
}

/// The PostHog API calls the source makes, with rate-limit backoff shared by
/// all watches (PostHog counts per key).
pub struct PosthogClient {
    transport: Arc<dyn Transport>,
    base: Url,
    pub(super) not_before: Mutex<Option<DateTime<Utc>>>,
}

impl PosthogClient {
    pub fn new(transport: Arc<dyn Transport>, base: Url) -> Self {
        Self {
            transport,
            base,
            not_before: Mutex::new(None),
        }
    }

    pub fn base(&self) -> &Url {
        &self.base
    }

    fn issues_url(&self, project_id: u64) -> anyhow::Result<Url> {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("posthog.base_url cannot take a path"))?
            .clear()
            .extend([
                "api",
                "projects",
                &project_id.to_string(),
                "error_tracking",
                "query",
                "issues",
            ])
            .push("");
        Ok(url)
    }

    /// Moves the shared deadline after a rate-limited `response`, to the
    /// later of the stored and the new one. Any other response leaves it:
    /// requests run concurrently (one loop per watch), and a success that was
    /// already in flight must not clear another request's backoff.
    pub(super) fn note_backoff(&self, response: &HttpResponse, now: DateTime<Utc>) {
        if let Some(until) = backoff_until(response, now) {
            let mut not_before = self.not_before.lock().expect("not poisoned");
            *not_before = Some(not_before.map_or(until, |stored| stored.max(until)));
        }
    }

    async fn post(&self, url: &Url, body: &str) -> anyhow::Result<HttpResponse> {
        let now = Utc::now();
        if let Some(until) = *self.not_before.lock().expect("not poisoned")
            && now < until
        {
            bail!(
                "PostHog rate limit reached; not polling until {}",
                until.to_rfc3339()
            );
        }
        let response = self.transport.post_json(url, body).await?;
        self.note_backoff(&response, Utc::now());
        if response.status != 200 {
            bail!("POST {} returned HTTP {}", url.path(), response.status);
        }
        Ok(response)
    }

    /// Every issue of `watch` whose occurrences or users in the window reach
    /// the watch's thresholds, biggest first; logs a warning when some may
    /// have been left unread.
    pub async fn list_big_issues(&self, watch: &PosthogWatch) -> anyhow::Result<Vec<PosthogIssue>> {
        let (issues, warnings) = self.fetch_big_issues(watch).await?;
        for warning in warnings {
            eprintln!("warning: posthog {}: {warning}", watch.name());
        }
        Ok(issues)
    }

    /// [`Self::list_big_issues`] with the warnings returned instead of logged.
    pub(super) async fn fetch_big_issues(
        &self,
        watch: &PosthogWatch,
    ) -> anyhow::Result<(Vec<PosthogIssue>, Vec<String>)> {
        let url = self.issues_url(watch.project_id)?;
        let mut by_id: HashMap<IssueId, PosthogIssue> = HashMap::new();
        let mut warnings = Vec::new();
        for order in [OrderBy::Occurrences, OrderBy::Users] {
            let threshold = order.threshold(watch);
            let mut offset = 0;
            let mut pages = 0;
            loop {
                let response = self.post(&url, &list_body(watch, order, offset)).await?;
                let page = parse_page(&response.body)?;
                pages += 1;
                // Ordered by this count, descending: once a row is below the
                // threshold, so is every row after it.
                let reached_small = page
                    .issues
                    .last()
                    .is_none_or(|last| order.count(last) < threshold);
                let rows = page.issues.len() as u64;
                for issue in page.issues {
                    if watch.qualifies(&issue) {
                        by_id.entry(issue.id.clone()).or_insert(issue);
                    }
                }
                if reached_small || !page.has_more {
                    break;
                }
                // Prefer `nextOffset`; without a usable one, the next row
                // after this page.
                let next = page
                    .next_offset
                    .filter(|next| *next > offset)
                    .unwrap_or(offset + rows);
                if pages >= MAX_PAGES || next <= offset {
                    warnings.push(format!(
                        "more than {MAX_PAGES} pages ({PAGE_LIMIT} each) of issues ordered by {} \
                         reach the threshold; the rest were not read this poll",
                        order.as_str()
                    ));
                    break;
                }
                offset = next;
            }
        }
        let mut issues: Vec<PosthogIssue> = by_id.into_values().collect();
        issues.sort_by(|a, b| {
            (b.occurrences, b.users)
                .cmp(&(a.occurrences, a.users))
                .then_with(|| a.id.cmp(&b.id))
        });
        Ok((issues, warnings))
    }
}
