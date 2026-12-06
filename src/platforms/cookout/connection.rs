//! A cookout board's event stream: an incremental Server-Sent Events parser,
//! and an event stream that reconnects by itself and says when the caller
//! must re-read the inbox.

use std::collections::VecDeque;
use std::time::Duration;

use serde::Deserialize;

use super::api::{Client, Error, InboxItem, RefusalBody, refusal};
use crate::core::http;

/// The most one event may hold in memory (its unfinished line plus the data
/// lines read so far) before the stream counts as broken.
const MAX_EVENT_BYTES: usize = 8 * 1024 * 1024;

/// One Server-Sent Event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseEvent {
    /// The `event:` field, or `message` when the frame had none.
    pub event: String,
    /// The `data:` lines joined with `\n`.
    pub data: String,
    /// The `id:` field, when this frame carried one.
    pub id: Option<String>,
}

/// An incremental SSE parser: bytes in, events out. Lines may end in `\n`,
/// `\r\n` or `\r`, and a chunk may end anywhere, even between `\r` and `\n`.
#[derive(Debug, Default)]
pub struct SseParser {
    line: Vec<u8>,
    /// The last chunk ended in `\r`: a `\n` starting the next is part of it.
    skip_lf: bool,
    event: Option<String>,
    data: Option<String>,
    id: Option<String>,
    last_event_id: Option<String>,
}

impl SseParser {
    pub fn new() -> Self {
        Self::default()
    }

    /// The last `id:` seen on the stream, kept across events and across
    /// [`SseParser::reset`], to send as `Last-Event-ID`.
    pub fn last_event_id(&self) -> Option<&str> {
        self.last_event_id.as_deref()
    }

    /// Forgets a half-read frame (for a new connection), keeping the last ID.
    pub fn reset(&mut self) {
        self.line.clear();
        self.skip_lf = false;
        self.event = None;
        self.data = None;
        self.id = None;
    }

    /// Bytes held for the event being read: its unfinished line and the
    /// data lines before it.
    pub fn buffered(&self) -> usize {
        self.line.len() + self.data.as_ref().map_or(0, String::len)
    }

    #[cfg(test)]
    pub fn push(&mut self, bytes: &[u8]) -> Vec<SseEvent> {
        self.push_capped(bytes, usize::MAX).0
    }

    /// Like [`SseParser::push`], but stops as soon as the event being read
    /// holds more than `max` bytes, before it is dispatched. Returns the
    /// events completed before that, and whether the cap was passed; the
    /// parser must then be [`SseParser::reset`].
    pub fn push_capped(&mut self, bytes: &[u8], max: usize) -> (Vec<SseEvent>, bool) {
        let mut events = Vec::new();
        for &byte in bytes {
            if self.skip_lf {
                self.skip_lf = false;
                if byte == b'\n' {
                    continue;
                }
            }
            match byte {
                b'\n' | b'\r' => {
                    self.skip_lf = byte == b'\r';
                    let line = std::mem::take(&mut self.line);
                    if let Some(event) = self.line_done(&line) {
                        events.push(event);
                    }
                }
                _ => self.line.push(byte),
            }
            if self.buffered() > max {
                return (events, true);
            }
        }
        (events, false)
    }

    fn line_done(&mut self, line: &[u8]) -> Option<SseEvent> {
        if line.is_empty() {
            return self.dispatch();
        }
        let line = String::from_utf8_lossy(line);
        if line.starts_with(':') {
            return None;
        }
        let (field, value) = match line.split_once(':') {
            Some((field, value)) => (field, value.strip_prefix(' ').unwrap_or(value)),
            None => (line.as_ref(), ""),
        };
        match field {
            "event" => self.event = Some(value.to_string()),
            "data" => {
                let data = self.data.get_or_insert_with(String::new);
                data.push_str(value);
                data.push('\n');
            }
            // Kept as the last ID only when the frame completes: a frame
            // dropped over the cap must not be skipped on reconnect.
            "id" if !value.contains('\0') => self.id = Some(value.to_string()),
            _ => {}
        }
        None
    }

    fn dispatch(&mut self) -> Option<SseEvent> {
        let event = self.event.take();
        let id = self.id.take();
        if id.is_some() {
            self.last_event_id.clone_from(&id);
        }
        let mut data = self.data.take()?;
        data.pop(); // the `\n` after the last line
        Some(SseEvent {
            event: event
                .filter(|e| !e.is_empty())
                .unwrap_or_else(|| "message".into()),
            data,
            id,
        })
    }
}

/// Timings of the event stream. Tests shorten them.
#[derive(Debug, Clone, Copy)]
pub struct StreamConfig {
    /// Silence (no bytes, not even `: heartbeat`) after which the stream
    /// counts as dropped. The board sends a heartbeat every 15 s.
    pub heartbeat_timeout: Duration,
    /// The first wait before reconnecting; it doubles up to `backoff_max`.
    pub backoff_start: Duration,
    pub backoff_max: Duration,
    /// The most one event may hold before the connection is dropped and
    /// opened again (with backoff).
    pub max_event_bytes: usize,
    /// Opens the stream with `?as=runner`, so the board shows the agent as
    /// waking on mention.
    pub as_runner: bool,
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            heartbeat_timeout: Duration::from_secs(45),
            backoff_start: Duration::from_secs(1),
            backoff_max: Duration::from_secs(30),
            max_event_bytes: MAX_EVENT_BYTES,
            as_runner: false,
        }
    }
}

/// What the stream hands the caller.
#[derive(Debug, Clone)]
pub enum StreamEvent {
    /// A new inbox item. Filter on [`InboxItem::is_mention`].
    InboxItem(Box<InboxItem>),
    /// The stream is connected and listening. Read the inbox now: items
    /// that arrived while it was not connected are only there. After a
    /// reconnect (`reconnected: true`) the board replays inbox items with an
    /// ID, but nothing else.
    Connected { reconnected: bool },
    /// The stream ended for good. [`EventStream::next`] returns `None` after.
    Stopped(StopReason),
}

/// Why the stream stopped for good. None of these may be retried.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StopReason {
    /// The agent opened a newer stream elsewhere (`watch_replaced`).
    /// Reconnecting would make the two take turns.
    WatchReplaced,
    /// The credential is revoked, unknown or expired; the code says which.
    Credential(String),
    /// The board refused to open the stream for a reason a retry cannot fix,
    /// such as 403 `identity_kind` for a Feeder.
    Refused { status: u16, code: String },
}

/// Refusal codes that mean the credential no longer works.
const CREDENTIAL_CODES: &[&str] = &[
    "token_missing",
    "token_unknown",
    "token_revoked",
    "token_expired",
    "agent_key_expired",
    "agent_session_revoked",
    "agent_session_expired",
    "login_expired",
];

fn stop_reason(code: &str) -> Option<StopReason> {
    if code == "watch_replaced" {
        Some(StopReason::WatchReplaced)
    } else if CREDENTIAL_CODES.contains(&code) {
        Some(StopReason::Credential(code.to_string()))
    } else {
        None
    }
}

/// The caller's event stream. Call [`EventStream::next`] in a loop; it
/// connects, reconnects with `Last-Event-ID` and backoff, and yields inbox
/// items. End it with [`EventStream::close`].
#[derive(Debug)]
pub struct EventStream {
    client: Client,
    config: StreamConfig,
    parser: SseParser,
    response: Option<reqwest::Response>,
    connection_id: Option<u64>,
    /// A `connected` event arrived on some earlier connection.
    connected_before: bool,
    /// Wait `backoff` before the next connection attempt.
    must_wait: bool,
    backoff: Duration,
    pending: VecDeque<StreamEvent>,
    stopped: bool,
}

enum OpenError {
    Stop(StopReason),
    Retry,
}

impl EventStream {
    pub(super) fn new(client: Client, config: StreamConfig) -> Self {
        Self {
            client,
            config,
            parser: SseParser::new(),
            response: None,
            connection_id: None,
            connected_before: false,
            must_wait: false,
            backoff: config.backoff_start,
            pending: VecDeque::new(),
            stopped: false,
        }
    }

    /// The live connection's ID from its `connected` event.
    #[cfg_attr(not(test), allow(dead_code, reason = "read by tests"))]
    pub fn connection_id(&self) -> Option<u64> {
        self.connection_id
    }

    /// The last event ID seen, sent as `Last-Event-ID` on reconnect.
    #[cfg_attr(not(test), allow(dead_code, reason = "read by tests"))]
    pub fn last_event_id(&self) -> Option<&str> {
        self.parser.last_event_id()
    }

    /// The next event; the first call connects. Waits as long as it takes; returns `None` only after
    /// [`StreamEvent::Stopped`] was handed out.
    pub async fn next(&mut self) -> Option<StreamEvent> {
        loop {
            if let Some(event) = self.pending.pop_front() {
                return Some(event);
            }
            if self.stopped {
                return None;
            }
            if self.response.is_none() {
                if self.must_wait {
                    tokio::time::sleep(self.backoff).await;
                    self.backoff = (self.backoff * 2).min(self.config.backoff_max);
                }
                match self.open().await {
                    Ok(response) => {
                        self.parser.reset();
                        self.connection_id = None;
                        self.response = Some(response);
                    }
                    Err(OpenError::Stop(reason)) => self.stop(reason),
                    Err(OpenError::Retry) => self.must_wait = true,
                }
                continue;
            }
            let response = self.response.as_mut()?;
            let read = tokio::time::timeout(self.config.heartbeat_timeout, response.chunk()).await;
            match read {
                Ok(Ok(Some(bytes))) => {
                    let (events, over) =
                        self.parser.push_capped(&bytes, self.config.max_event_bytes);
                    for event in events {
                        self.handle(event);
                    }
                    if over {
                        self.drop_connection();
                    }
                }
                // Closed, broken, or silent for too long: reconnect.
                Ok(Ok(None)) | Ok(Err(_)) | Err(_) => self.drop_connection(),
            }
        }
    }

    /// Ends the stream on purpose: `DELETE /v1/events/:connection` first, so
    /// the end is expected, then the connection is dropped.
    pub async fn close(mut self) -> Result<(), Error> {
        self.stopped = true;
        let result = match self.connection_id {
            Some(id) if self.response.is_some() => self.client.close_events(id).await,
            _ => Ok(()),
        };
        self.response = None;
        result
    }

    async fn open(&self) -> Result<reqwest::Response, OpenError> {
        let mut request = self
            .client
            .request(
                reqwest::Method::GET,
                if self.config.as_runner {
                    "/v1/events?as=runner"
                } else {
                    "/v1/events"
                },
            )
            .header(reqwest::header::ACCEPT, "text/event-stream");
        if let Some(id) = self.parser.last_event_id() {
            request = request.header("Last-Event-ID", id);
        }
        // The board sends `: open` at once, so headers come quickly.
        let response = tokio::time::timeout(self.config.heartbeat_timeout, request.send())
            .await
            .map_err(|_| OpenError::Retry)?
            .map_err(|_| OpenError::Retry)?;
        let status = response.status().as_u16();
        if (200..300).contains(&status) {
            return Ok(response);
        }
        // The refusal body gets the same deadline as the headers. Unread in
        // time, it counts as empty: a 401 still stops, the rest retry.
        let body = tokio::time::timeout(
            self.config.heartbeat_timeout,
            http::read_capped(response, 64 * 1024, "GET", "/v1/events"),
        )
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default();
        let code = match refusal(status, &body, &self.client.key).0 {
            Error::Refused { code, .. } => code,
            _ => String::new(),
        };
        if let Some(reason) = stop_reason(&code) {
            return Err(OpenError::Stop(reason));
        }
        match status {
            401 => Err(OpenError::Stop(StopReason::Credential(code))),
            403 if code == "identity_kind" => {
                Err(OpenError::Stop(StopReason::Refused { status, code }))
            }
            _ => Err(OpenError::Retry),
        }
    }

    fn handle(&mut self, event: SseEvent) {
        match event.event.as_str() {
            "connected" => {
                #[derive(Deserialize)]
                #[serde(rename_all = "camelCase")]
                struct Connected {
                    #[serde(default)]
                    connection_id: Option<u64>,
                }
                self.connection_id = serde_json::from_str::<Connected>(&event.data)
                    .ok()
                    .and_then(|c| c.connection_id);
                self.pending.push_back(StreamEvent::Connected {
                    reconnected: self.connected_before,
                });
                self.connected_before = true;
                self.must_wait = false;
                self.backoff = self.config.backoff_start;
            }
            "inbox-item" => {
                #[derive(Deserialize)]
                struct ItemEvent {
                    item: InboxItem,
                }
                // An item this client cannot read is skipped; the inbox
                // re-read after the next reconnect still lists it.
                if let Ok(ItemEvent { item }) = serde_json::from_str(&event.data) {
                    self.pending
                        .push_back(StreamEvent::InboxItem(Box::new(item)));
                }
            }
            "refusal" => {
                let code = serde_json::from_str::<RefusalBody>(&event.data)
                    .map(|r| r.error.code)
                    .unwrap_or_default();
                match stop_reason(&code) {
                    Some(reason) => self.stop(reason),
                    None => self.drop_connection(),
                }
            }
            _ => {}
        }
    }

    fn drop_connection(&mut self) {
        self.response = None;
        self.must_wait = true;
    }

    fn stop(&mut self, reason: StopReason) {
        self.response = None;
        self.stopped = true;
        self.pending.push_back(StreamEvent::Stopped(reason));
    }
}

#[cfg(test)]
#[path = "tests/connection.rs"]
mod tests;
