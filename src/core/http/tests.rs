//! The transport against small servers on loopback, each source with its own
//! settings. The servers speak plain HTTP, so the transport here is built
//! with [`ReqwestTransport::plain_http`]: the same client without HTTPS-only.

use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;
#[cfg(feature = "posthog")]
use crate::events::posthog;
#[cfg(feature = "sentry")]
use crate::events::sentry;

const TOKEN: &str = "test-secret-token";

/// One request a server received.
#[derive(Debug, Clone)]
struct Seen {
    path: String,
    /// Every header line, lowercased name and value as sent.
    headers: Vec<(String, String)>,
}

impl Seen {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }

    fn carries_token(&self) -> bool {
        self.headers.iter().any(|(_, v)| v.contains(TOKEN))
    }
}

/// A loopback server that records each request and answers it with the raw
/// status line, headers and body `reply` returns for its path.
struct Server {
    port: u16,
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl Server {
    async fn start(reply: impl Fn(&str) -> String + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        let reply = Arc::new(reply);
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let (log, reply) = (log.clone(), reply.clone());
                tokio::spawn(async move {
                    let Some(request) = read_request(&mut socket).await else {
                        return;
                    };
                    let answer = reply(&request.path);
                    log.lock().unwrap().push(request);
                    let _ = socket.write_all(answer.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        Self { port, seen }
    }

    fn url(&self, path: &str) -> Url {
        Url::parse(&format!("http://127.0.0.1:{}{path}", self.port)).unwrap()
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

async fn read_request(socket: &mut tokio::net::TcpStream) -> Option<Seen> {
    let mut buf = Vec::new();
    let head_end = loop {
        let mut chunk = [0u8; 1024];
        let n = socket.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let mut lines = head.split("\r\n");
    let path = lines.next()?.split(' ').nth(1)?.to_string();
    let headers: Vec<(String, String)> = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(n, v)| (n.trim().to_ascii_lowercase(), v.trim().to_string()))
        .collect();
    let length: usize = headers
        .iter()
        .find(|(n, _)| n == "content-length")
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or(0);
    while buf.len() < head_end + length {
        let mut chunk = [0u8; 1024];
        let n = socket.read(&mut chunk).await.ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    Some(Seen { path, headers })
}

fn redirect(location: &str) -> String {
    format!("HTTP/1.1 302 Found\r\nlocation: {location}\r\ncontent-length: 0\r\n\r\n")
}

fn ok(body: &str) -> String {
    format!(
        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n{body}",
        body.len()
    )
}

fn transport(settings: Settings) -> ReqwestTransport {
    ReqwestTransport::plain_http(TOKEN.into(), settings)
}

#[cfg(feature = "sentry")]
#[tokio::test]
async fn sentry_follows_a_redirect_on_its_host_but_not_to_another_host() {
    let elsewhere = Server::start(|_| ok("elsewhere")).await;
    let target = format!("http://localhost:{}/elsewhere", elsewhere.port);
    let configured = Server::start(move |path| match path {
        "/same" => redirect("/landed"),
        "/away" => redirect(&target),
        _ => ok("landed"),
    })
    .await;
    let sentry = transport(sentry::api::TRANSPORT);

    let same = sentry
        .send(Request::get(&configured.url("/same")))
        .await
        .unwrap();
    assert_eq!((same.status, same.body.as_str()), (200, "landed"));

    let away = sentry
        .send(Request::get(&configured.url("/away")))
        .await
        .unwrap();
    assert_eq!(away.status, 302);
    let paths: Vec<String> = configured.seen().into_iter().map(|s| s.path).collect();
    assert_eq!(paths, ["/same", "/landed", "/away"]);
    assert!(elsewhere.seen().is_empty(), "{:?}", elsewhere.seen());
}

#[cfg(feature = "posthog")]
#[tokio::test]
async fn posthog_follows_no_redirect_at_all() {
    let configured = Server::start(|path| match path {
        "/start" => redirect("/landed"),
        _ => ok("landed"),
    })
    .await;
    let posthog = transport(posthog::api::TRANSPORT);
    let url = configured.url("/start");
    let response = posthog.send(Request::post_json(&url, "{}")).await.unwrap();
    assert_eq!(response.status, 302);
    let paths: Vec<String> = configured.seen().into_iter().map(|s| s.path).collect();
    assert_eq!(paths, ["/start"]);
}

#[cfg(all(feature = "sentry", feature = "posthog"))]
/// Sentry's policy compares hosts only, so a redirect to another port on the
/// configured host is followed; the token must not go along.
#[tokio::test]
async fn the_token_goes_only_to_the_configured_host() {
    let other_port = Server::start(|_| ok("other port")).await;
    let target = other_port.url("/other").to_string();
    let configured = Server::start(move |_| redirect(&target)).await;

    let response = transport(sentry::api::TRANSPORT)
        .send(Request::get(&configured.url("/start")))
        .await
        .unwrap();
    assert_eq!(response.body, "other port");
    let first = &configured.seen()[0];
    assert_eq!(
        first.header("authorization"),
        Some(format!("Bearer {TOKEN}").as_str())
    );
    let followed = other_port.seen();
    assert_eq!(followed.len(), 1);
    assert!(!followed[0].carries_token(), "{followed:?}");

    // PostHog sends it to the configured host too, with the JSON body.
    let posthog = Server::start(|_| ok("{}")).await;
    let url = posthog.url("/api");
    transport(posthog::api::TRANSPORT)
        .send(Request::post_json(&url, "{}"))
        .await
        .unwrap();
    let seen = &posthog.seen()[0];
    assert_eq!(
        seen.header("authorization"),
        Some(format!("Bearer {TOKEN}").as_str())
    );
    assert_eq!(seen.header("content-type"), Some("application/json"));
}

#[cfg(all(feature = "sentry", feature = "posthog"))]
#[tokio::test]
async fn a_body_over_the_cap_is_refused() {
    let server = Server::start(|path| match path {
        "/exact" => ok(&"x".repeat(16)),
        // A length over the cap announced up front, with a short body: it
        // is refused on the announcement, before any of the body is read.
        "/announced" => "HTTP/1.1 200 OK\r\ncontent-length: 17\r\n\r\nxxx".to_string(),
        // No length: the body runs until the connection closes.
        _ => format!(
            "HTTP/1.1 200 OK\r\nconnection: close\r\n\r\n{}",
            "x".repeat(17)
        ),
    })
    .await;
    for settings in [sentry::api::TRANSPORT, posthog::api::TRANSPORT] {
        let capped = transport(Settings {
            max_body: 16,
            ..settings
        });
        let exact = capped
            .send(Request::get(&server.url("/exact")))
            .await
            .unwrap();
        assert_eq!(exact.body.len(), 16);
        for path in ["/announced", "/streamed"] {
            let err = capped
                .send(Request::get(&server.url(path)))
                .await
                .unwrap_err();
            assert_eq!(
                err.to_string(),
                format!("GET {path}: response larger than 16 bytes")
            );
        }
    }
}
