//! The HTTP client settings every outside API call shares: HTTPS only, a
//! timeout, a response size cap, and errors that name the path but never the
//! full URL, a header or a token.

use std::time::Duration;

use anyhow::{Context, bail};

/// How a client may follow redirects.
#[derive(Debug, Clone, Copy)]
pub enum Redirects {
    /// At most three, and only on the host of the first request.
    SameHost,
    /// Never.
    #[allow(dead_code)] // TEMP: the Slack client uses it next
    None,
}

pub fn client(timeout: Duration, redirects: Redirects) -> anyhow::Result<reqwest::Client> {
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
        .https_only(true)
        .timeout(timeout)
        .redirect(policy)
        .user_agent(concat!("agent-bots/", env!("CARGO_PKG_VERSION")))
        .build()
        .context("could not build the HTTP client")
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
