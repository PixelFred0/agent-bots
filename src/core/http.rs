//! The HTTP client settings every outside API call shares: HTTPS only, a
//! timeout, a response size cap, and errors that name the path but never the
//! full URL, a header or a token; and the one transport the event sources
//! send their requests through; and the backoff a lost connection waits
//! before it reconnects.

use std::time::Duration;

use anyhow::{Context, bail};
use async_trait::async_trait;
use reqwest::Url;
use reqwest::header::HeaderMap;

/// The wait before reconnect attempt `attempt` (1 = first after a loss):
/// doubling from `base`, capped at `max`, plus up to half again as jitter
/// (`jitter` in 0..1), never more than `max` in all.
pub fn backoff(attempt: u32, base: Duration, max: Duration, jitter: f64) -> Duration {
    let doubled = base.saturating_mul(1u32 << attempt.saturating_sub(1).min(16));
    let delay = doubled.min(max);
    (delay + delay.mul_f64(jitter.clamp(0.0, 1.0) / 2.0)).min(max)
}

/// How a client may follow redirects.
#[derive(Debug, Clone, Copy)]
pub enum Redirects {
    /// At most three, and only on the host of the first request.
    SameHost,
    /// Never.
    None,
}

pub fn client(timeout: Duration, redirects: Redirects) -> anyhow::Result<reqwest::Client> {
    builder(timeout, redirects)
        .https_only(true)
        .build()
        .context("could not build the HTTP client")
}

/// Everything [`client`] sets but HTTPS-only.
fn builder(timeout: Duration, redirects: Redirects) -> reqwest::ClientBuilder {
    let policy = match redirects {
        Redirects::None => reqwest::redirect::Policy::none(),
        Redirects::SameHost => reqwest::redirect::Policy::custom(|attempt| {
            let same_host = attempt
                .previous()
                .first()
                .is_some_and(|first| first.host_str() == attempt.url().host_str());
            if same_host && attempt.previous().len() <= 3 {
                attempt.follow()
            } else {
                attempt.stop()
            }
        }),
    };
    reqwest::Client::builder()
        .timeout(timeout)
        .redirect(policy)
        .user_agent(concat!("agent-bots/", env!("CARGO_PKG_VERSION")))
}

/// Why a request failed, without reqwest's own message (it names the URL).
pub fn describe(method: &str, path: &str, err: &reqwest::Error) -> anyhow::Error {
    let why = if err.is_timeout() {
        "timed out"
    } else if err.is_connect() {
        "could not connect"
    } else if err.is_redirect() {
        "redirect refused"
    } else {
        "request failed"
    };
    anyhow::anyhow!("{method} {path}: {why}")
}

/// Reads the body, refusing more than `max` bytes.
pub async fn read_capped(
    mut response: reqwest::Response,
    max: usize,
    method: &str,
    path: &str,
) -> anyhow::Result<String> {
    if response
        .content_length()
        .is_some_and(|len| len > max as u64)
    {
        bail!("{method} {path}: response larger than {max} bytes");
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| anyhow::anyhow!("{method} {path}: reading the response failed"))?
    {
        if body.len() + chunk.len() > max {
            bail!("{method} {path}: response larger than {max} bytes");
        }
        body.extend_from_slice(&chunk);
    }
    Ok(String::from_utf8_lossy(&body).into_owned())
}

/// One request an event source sends. The URL is built by the source from
/// its configured base URL; nothing in a response picks it.
#[derive(Debug, Clone, Copy)]
pub struct Request<'a> {
    pub method: Method,
    pub url: &'a Url,
    /// A JSON body, sent with `Content-Type: application/json`.
    pub json: Option<&'a str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    Get,
    Post,
}

impl Method {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
        }
    }
}

impl<'a> Request<'a> {
    pub fn get(url: &'a Url) -> Self {
        Self {
            method: Method::Get,
            url,
            json: None,
        }
    }

    pub fn post_json(url: &'a Url, body: &'a str) -> Self {
        Self {
            method: Method::Post,
            url,
            json: Some(body),
        }
    }
}

/// A response: its status, its headers and its body, read under the cap.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: HeaderMap,
    pub body: String,
}

impl HttpResponse {
    /// The first value of header `name`, if it is visible ASCII.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }
}

/// Sends one authenticated request. Errors name the method and path, never
/// the full URL, a header or the token.
#[async_trait]
pub trait Transport: Send + Sync {
    async fn send(&self, request: Request<'_>) -> anyhow::Result<HttpResponse>;
}

/// What a source chooses for its transport.
#[derive(Debug, Clone, Copy)]
pub struct Settings {
    pub timeout: Duration,
    pub redirects: Redirects,
    /// Largest response body read; anything larger is an error.
    pub max_body: usize,
}

/// The real transport. The token is held here only, sent as a bearer header
/// on every request, and never printed (no `Debug`). reqwest drops it from
/// any redirect that changes scheme, host or port.
pub struct ReqwestTransport {
    client: reqwest::Client,
    token: String,
    max_body: usize,
}

impl ReqwestTransport {
    pub fn new(token: String, settings: Settings) -> anyhow::Result<Self> {
        let client = client(settings.timeout, settings.redirects)?;
        Ok(Self::with_client(client, token, settings))
    }

    fn with_client(client: reqwest::Client, token: String, settings: Settings) -> Self {
        Self {
            client,
            token,
            max_body: settings.max_body,
        }
    }

    /// [`Self::new`] but over plain HTTP, for tests against a loopback
    /// server; every other setting is the same.
    #[cfg(test)]
    pub(crate) fn plain_http(token: String, settings: Settings) -> Self {
        let client = builder(settings.timeout, settings.redirects)
            .build()
            .expect("client builds");
        Self::with_client(client, token, settings)
    }

    /// The request as it goes out: `Authorization: Bearer <token>`, and the
    /// JSON body with its content type when there is one.
    pub(crate) fn request(&self, request: Request<'_>) -> reqwest::RequestBuilder {
        let method = match request.method {
            Method::Get => reqwest::Method::GET,
            Method::Post => reqwest::Method::POST,
        };
        let builder = self
            .client
            .request(method, request.url.clone())
            .bearer_auth(&self.token);
        match request.json {
            Some(body) => builder
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body.to_string()),
            None => builder,
        }
    }
}

#[async_trait]
impl Transport for ReqwestTransport {
    async fn send(&self, request: Request<'_>) -> anyhow::Result<HttpResponse> {
        let method = request.method.as_str();
        let path = request.url.path();
        let response = self
            .request(request)
            .send()
            .await
            .map_err(|err| describe(method, path, &err))?;
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let body = read_capped(response, self.max_body, method, path).await?;
        Ok(HttpResponse {
            status,
            headers,
            body,
        })
    }
}

#[cfg(test)]
mod tests;
