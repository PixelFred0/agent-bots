//! The parsed Sentry types, the rate-limit backoff, and the HTTP client.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, bail};
use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use reqwest::Url;
use serde::Deserialize;

use crate::core::untrusted::cap_head;
use crate::http;

use super::config::{SentryWatch, validate_slug};
use super::handler::{MAX_EXCEPTIONS, MAX_FRAMES, MAX_TAGS};

/// Page size requested from the issues endpoint (its documented maximum).
pub(super) const PAGE_LIMIT: usize = 100;
/// Pages followed per poll before giving up with a warning.
const MAX_PAGES: usize = 5;
/// Timeout for one HTTP request.
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
/// Largest response body read; anything larger is an error.
const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
/// Longest a rate-limit backoff may last, whatever the headers say.
pub(super) const MAX_BACKOFF: TimeDelta = TimeDelta::hours(1);
/// Backoff after a 429 that names no reset time.
pub(super) const DEFAULT_BACKOFF: TimeDelta = TimeDelta::seconds(60);

/// Checks an issue id from an API response (ASCII digits only) before it goes
/// into a later URL.
pub fn validate_issue_id(id: &str) -> anyhow::Result<u64> {
    if id.is_empty() || id.len() > 20 || !id.bytes().all(|b| b.is_ascii_digit()) {
        bail!(
            "invalid Sentry issue id `{}`",
            cap_head(&id.escape_debug().to_string(), 40)
        );
    }
    id.parse::<u64>()
        .with_context(|| format!("invalid Sentry issue id `{id}`"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SentryIssue {
    pub id: u64,
    pub short_id: String,
    pub title: String,
    pub culprit: String,
    pub level: String,
    /// Event count (digits only; `?` when the field was missing or odd).
    pub count: String,
    pub user_count: u64,
    pub first_seen: DateTime<Utc>,
    pub permalink: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawIssue {
    id: serde_json::Value,
    #[serde(default)]
    short_id: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    culprit: String,
    #[serde(default)]
    level: String,
    #[serde(default)]
    count: serde_json::Value,
    #[serde(default)]
    user_count: serde_json::Value,
    first_seen: String,
    #[serde(default)]
    permalink: String,
}

fn value_text(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(text) => text.clone(),
        serde_json::Value::Number(n) => n.to_string(),
        _ => String::new(),
    }
}

/// Parses the issues list. Issues whose id or `firstSeen` is malformed are
/// left out with a warning rather than failing the whole poll.
pub fn parse_issues(json: &str) -> anyhow::Result<Vec<SentryIssue>> {
    let raw: Vec<RawIssue> = serde_json::from_str(json).context("parsing Sentry issues JSON")?;
    let mut issues = Vec::with_capacity(raw.len());
    for issue in raw {
        let id = match validate_issue_id(&value_text(&issue.id)) {
            Ok(id) => id,
            Err(err) => {
                eprintln!("warning: sentry: skipping issue: {err}");
                continue;
            }
        };
        let Ok(first_seen) = DateTime::parse_from_rfc3339(&issue.first_seen) else {
            eprintln!("warning: sentry: skipping issue {id}: invalid firstSeen");
            continue;
        };
        let count = value_text(&issue.count);
        let count = if !count.is_empty()
            && count.len() <= 20
            && count.bytes().all(|b| b.is_ascii_digit())
        {
            count
        } else {
            "?".into()
        };
        issues.push(SentryIssue {
            id,
            short_id: issue.short_id,
            title: issue.title,
            culprit: issue.culprit,
            level: issue.level,
            count,
            user_count: value_text(&issue.user_count).parse().unwrap_or(0),
            first_seen: first_seen.with_timezone(&Utc),
            permalink: issue.permalink,
        });
    }
    Ok(issues)
}

/// One stack frame, as shown in the prompt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub function: String,
    pub location: String,
    pub line: Option<u64>,
    pub in_app: bool,
}

/// The parts of the latest event that go into the prompt.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LatestEvent {
    pub message: String,
    /// `(type, value)` of each exception, the main one first.
    pub exceptions: Vec<(String, String)>,
    /// Frames of the main exception, the innermost (where it was raised) first.
    pub frames: Vec<Frame>,
    pub tags: Vec<(String, String)>,
}

#[derive(Debug, Deserialize)]
struct RawEvent {
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    entries: Vec<RawEntry>,
    #[serde(default)]
    tags: Vec<RawTag>,
}

#[derive(Debug, Deserialize)]
struct RawEntry {
    #[serde(rename = "type", default)]
    kind: String,
    #[serde(default)]
    data: serde_json::Value,
}

#[derive(Debug, Deserialize)]
struct RawTag {
    #[serde(default)]
    key: String,
    #[serde(default)]
    value: serde_json::Value,
}

#[derive(Debug, Default, Deserialize)]
struct RawExceptionData {
    #[serde(default)]
    values: Vec<RawException>,
}

#[derive(Debug, Deserialize)]
struct RawException {
    #[serde(rename = "type", default)]
    kind: Option<String>,
    #[serde(default)]
    value: Option<String>,
    #[serde(default)]
    stacktrace: Option<RawStacktrace>,
}

#[derive(Debug, Deserialize)]
struct RawStacktrace {
    #[serde(default)]
    frames: Vec<RawFrame>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawFrame {
    #[serde(default)]
    function: Option<String>,
    #[serde(default)]
    filename: Option<String>,
    #[serde(default)]
    module: Option<String>,
    #[serde(default)]
    line_no: Option<u64>,
    #[serde(default)]
    in_app: Option<bool>,
}

/// Parses `GET .../issues/{id}/events/latest/`. Sentry lists exceptions and
/// frames oldest first (the raised exception and its innermost frame last),
/// so both are reversed here.
pub fn parse_latest_event(json: &str) -> anyhow::Result<LatestEvent> {
    let raw: RawEvent = serde_json::from_str(json).context("parsing Sentry event JSON")?;
    let mut event = LatestEvent {
        message: raw.message.unwrap_or_default(),
        ..LatestEvent::default()
    };
    for entry in raw.entries {
        match entry.kind.as_str() {
            "exception" => {
                let data: RawExceptionData = serde_json::from_value(entry.data).unwrap_or_default();
                if let Some(main) = data.values.iter().rev().find(|v| v.stacktrace.is_some()) {
                    let frames = &main.stacktrace.as_ref().expect("checked").frames;
                    event.frames = frames
                        .iter()
                        .rev()
                        .take(MAX_FRAMES)
                        .map(|f| Frame {
                            function: f.function.clone().unwrap_or_else(|| "?".into()),
                            location: f
                                .filename
                                .clone()
                                .or_else(|| f.module.clone())
                                .unwrap_or_else(|| "?".into()),
                            line: f.line_no,
                            in_app: f.in_app.unwrap_or(false),
                        })
                        .collect();
                }
                event.exceptions = data
                    .values
                    .iter()
                    .rev()
                    .take(MAX_EXCEPTIONS)
                    .map(|v| {
                        (
                            v.kind.clone().unwrap_or_default(),
                            v.value.clone().unwrap_or_default(),
                        )
                    })
                    .collect();
            }
            "message" if event.message.is_empty() => {
                if let Some(text) = entry
                    .data
                    .get("formatted")
                    .or_else(|| entry.data.get("message"))
                    .and_then(|v| v.as_str())
                {
                    event.message = text.to_string();
                }
            }
            _ => {}
        }
    }
    event.tags = raw
        .tags
        .into_iter()
        .take(MAX_TAGS)
        .map(|t| (t.key, value_text(&t.value)))
        .collect();
    Ok(event)
}

/// The `cursor` of the `rel="next"` entry of a `Link` header, if that entry
/// says `results="true"`. Only cursors made of digits, `:` and `-` are taken.
pub fn next_cursor(link: &str) -> Option<String> {
    for part in link.split(',') {
        let attrs: Vec<&str> = part.split(';').map(str::trim).collect();
        let attr = |name: &str| {
            attrs.iter().find_map(|a| {
                a.strip_prefix(name)
                    .and_then(|rest| rest.strip_prefix('='))
                    .map(|v| v.trim_matches('"'))
            })
        };
        if attr("rel") == Some("next") && attr("results") == Some("true") {
            // Prefer the `cursor` attribute; some documented headers carry the
            // cursor only in the next URL's query. Only the cursor value is
            // taken from that URL: the request is rebuilt on the configured
            // base URL.
            let cursor = attr("cursor").map(str::to_string).or_else(|| {
                let target = attrs.first()?.strip_prefix('<')?.strip_suffix('>')?;
                let url = Url::parse(target).ok()?;
                url.query_pairs()
                    .find(|(key, _)| key == "cursor")
                    .map(|(_, value)| value.into_owned())
            })?;
            let valid = !cursor.is_empty()
                && cursor.len() <= 100
                && cursor
                    .bytes()
                    .all(|b| b.is_ascii_digit() || matches!(b, b':' | b'-'));
            return valid.then_some(cursor);
        }
    }
    None
}

/// The headers of a response that the client acts on.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub link: Option<String>,
    pub rate_limit_remaining: Option<String>,
    pub rate_limit_reset: Option<String>,
    pub retry_after: Option<String>,
    pub body: String,
}

/// Until when the client must not send another request after `response`, if
/// at all: after a 429, or when `X-Sentry-Rate-Limit-Remaining` is 0, until
/// `X-Sentry-Rate-Limit-Reset` (epoch seconds), else `Retry-After`, else a
/// minute. Never more than an hour ahead, whatever the headers say.
pub fn backoff_until(response: &HttpResponse, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let exhausted = response.status == 429
        || response
            .rate_limit_remaining
            .as_deref()
            .is_some_and(|r| r.trim() == "0");
    if !exhausted {
        return None;
    }
    let reset = response
        .rate_limit_reset
        .as_deref()
        .and_then(|r| r.trim().parse::<i64>().ok())
        .and_then(|secs| DateTime::from_timestamp(secs, 0));
    let retry_after = response
        .retry_after
        .as_deref()
        .and_then(|r| r.trim().parse::<i64>().ok())
        .map(|secs| now + TimeDelta::seconds(secs.clamp(0, MAX_BACKOFF.num_seconds())));
    let until = match reset.or(retry_after) {
        Some(until) => until,
        None if response.status == 429 => now + DEFAULT_BACKOFF,
        None => return None,
    };
    (until > now).then(|| until.min(now + MAX_BACKOFF))
}

/// Sends one authenticated GET. Errors name the path, never the request.
#[async_trait]
pub trait Transport: Send + Sync {
    async fn get(&self, url: &Url) -> anyhow::Result<HttpResponse>;
}

/// The real transport. The token is held here only, sent as a bearer header,
/// and never printed (no `Debug`).
pub struct ReqwestTransport {
    client: reqwest::Client,
    token: String,
}

impl ReqwestTransport {
    pub fn new(token: String) -> anyhow::Result<Self> {
        let client = http::client(HTTP_TIMEOUT, http::Redirects::SameHost)?;
        Ok(Self { client, token })
    }
}

#[async_trait]
impl Transport for ReqwestTransport {
    async fn get(&self, url: &Url) -> anyhow::Result<HttpResponse> {
        let path = url.path();
        let response = self
            .client
            .get(url.clone())
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|err| http::describe("GET", path, &err))?;
        let header = |name: &str| {
            response
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        };
        let mut out = HttpResponse {
            status: response.status().as_u16(),
            link: header("link"),
            rate_limit_remaining: header("x-sentry-rate-limit-remaining"),
            rate_limit_reset: header("x-sentry-rate-limit-reset"),
            retry_after: header("retry-after"),
            body: String::new(),
        };
        out.body = http::read_capped(response, MAX_RESPONSE_BYTES, "GET", path).await?;
        Ok(out)
    }
}

/// The Sentry API calls the source makes, with rate-limit backoff shared by
/// all watches (Sentry counts per token).
pub struct SentryClient {
    transport: Arc<dyn Transport>,
    base: Url,
    pub(super) not_before: Mutex<Option<DateTime<Utc>>>,
}

impl SentryClient {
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

    fn url(&self, segments: &[&str]) -> anyhow::Result<Url> {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("sentry.base_url cannot take a path"))?
            .clear()
            .extend(segments)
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

    async fn get(&self, url: &Url) -> anyhow::Result<HttpResponse> {
        let now = Utc::now();
        if let Some(until) = *self.not_before.lock().expect("not poisoned")
            && now < until
        {
            bail!(
                "Sentry rate limit reached; not polling until {}",
                until.to_rfc3339()
            );
        }
        let response = self.transport.get(url).await?;
        self.note_backoff(&response, Utc::now());
        if response.status != 200 {
            bail!("GET {} returned HTTP {}", url.path(), response.status);
        }
        Ok(response)
    }

    /// Unresolved issues of `watch` first seen after `since`, newest first,
    /// following up to [`MAX_PAGES`] pages; logs a warning when issues may
    /// have been left unread.
    pub async fn list_new_issues(
        &self,
        watch: &SentryWatch,
        since: DateTime<Utc>,
    ) -> anyhow::Result<Vec<SentryIssue>> {
        let (issues, warning) = self.fetch_new_issues(watch, since).await?;
        if let Some(warning) = warning {
            eprintln!("warning: sentry {}: {warning}", watch.name());
        }
        Ok(issues)
    }

    /// [`Self::list_new_issues`] with the warning returned instead of logged.
    pub(super) async fn fetch_new_issues(
        &self,
        watch: &SentryWatch,
        since: DateTime<Utc>,
    ) -> anyhow::Result<(Vec<SentryIssue>, Option<String>)> {
        validate_slug(&watch.org)?;
        validate_slug(&watch.project)?;
        // Relative `firstSeen:-<minutes>m` is the documented issue search
        // syntax; one extra minute of margin, the exact cut is made locally.
        let minutes = (Utc::now() - since).num_minutes().max(0) + 2;
        // The level filter goes to the server so that lower-level issues
        // cannot fill the pages; the local check stays as a second line.
        let query = format!(
            "is:unresolved {} firstSeen:-{minutes}m",
            watch.min_level.query_filter()
        );
        let mut issues = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let mut url = self.url(&["api", "0", "organizations", &watch.org, "issues"])?;
            {
                let mut pairs = url.query_pairs_mut();
                pairs
                    .append_pair("project", &watch.project)
                    .append_pair("query", &query)
                    .append_pair("sort", "new")
                    .append_pair("limit", &PAGE_LIMIT.to_string());
                if let Some(env) = &watch.environment {
                    pairs.append_pair("environment", env);
                }
                if let Some(cursor) = &cursor {
                    pairs.append_pair("cursor", cursor);
                }
            }
            let response = self.get(&url).await?;
            let page = parse_issues(&response.body)?;
            let full = page.len() >= PAGE_LIMIT;
            issues.extend(page);
            cursor = response.link.as_deref().and_then(next_cursor);
            if cursor.is_none() {
                let warning = full.then(|| {
                    format!(
                        "a full page ({PAGE_LIMIT}) of new issues and no next page to follow; \
                         older ones may not have been read"
                    )
                });
                return Ok((issues, warning));
            }
        }
        let warning = format!(
            "more than {MAX_PAGES} full pages ({PAGE_LIMIT} each) of new issues; older ones \
             were not read this poll"
        );
        Ok((issues, Some(warning)))
    }

    pub async fn latest_event(
        &self,
        org: &str,
        issue_id: u64,
        environment: Option<&str>,
    ) -> anyhow::Result<LatestEvent> {
        validate_slug(org)?;
        let id = issue_id.to_string();
        validate_issue_id(&id)?;
        let mut url = self.url(&[
            "api",
            "0",
            "organizations",
            org,
            "issues",
            &id,
            "events",
            "latest",
        ])?;
        if let Some(env) = environment {
            url.query_pairs_mut().append_pair("environment", env);
        }
        let response = self.get(&url).await?;
        parse_latest_event(&response.body)
    }
}
