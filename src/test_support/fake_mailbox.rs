//! A fake assistant mailbox on loopback, written from the protocol
//! (docs/mailbox.md): the three routes, an inbox and an outbox in memory,
//! and knobs for the failures a bridge must survive.
//!
//! Each stored message gets the reply `echo: <text>` at once, unless
//! replies are held ([`FakeMailbox::hold_replies`]) until
//! [`FakeMailbox::release`].

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::bridges::mailbox::config::valid_conversation;

/// Messages of one conversation without a reply before a post gets `503`.
pub const MAX_UNANSWERED: usize = 32;
/// Polls that may wait at once before another gets `503`.
pub const MAX_PARKED: usize = 16;
/// Items one poll returns at most.
pub const MAX_ITEMS: usize = 32;

/// A message the inbox stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stored {
    pub id: i64,
    pub conversation: String,
    pub key: String,
    pub text: Option<String>,
    pub images: Vec<String>,
    pub answered: bool,
}

/// An outbox item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutItem {
    pub id: i64,
    pub conversation: String,
    pub in_reply_to: i64,
    pub kind: String,
    pub recovered: bool,
    pub text: String,
    pub acked: bool,
    /// Sent as it is instead of the fields above (but `id` and
    /// `conversation`), for an item shaped as no known kind is.
    pub raw: Option<Value>,
}

/// A request as the fake received it.
#[derive(Debug, Clone)]
pub struct Seen {
    pub method: String,
    pub target: String,
    pub headers: Vec<(String, String)>,
    pub body: String,
}

impl Seen {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }
}

#[derive(Default)]
struct State {
    token: Option<String>,
    inbox: Vec<Stored>,
    outbox: Vec<OutItem>,
    next_outbox_id: i64,
    hold: bool,
    /// Statuses for the next posts, answered before anything is stored.
    post_failures: VecDeque<u16>,
    /// The next posts are stored and then never answered (the caller
    /// times out).
    stalled_posts: usize,
    poll_failures: VecDeque<u16>,
    ack_failures: VecDeque<u16>,
    /// Every poll is answered at once, whatever its `wait`.
    polls_at_once: bool,
    /// Acknowledgements are answered `200` and change nothing.
    acks_ignored: bool,
    parked: usize,
    seen: Vec<Seen>,
}

impl State {
    fn push_item(
        &mut self,
        conversation: &str,
        kind: &str,
        in_reply_to: i64,
        text: &str,
        recovered: bool,
    ) -> i64 {
        self.next_outbox_id += 1;
        self.outbox.push(OutItem {
            id: self.next_outbox_id,
            conversation: conversation.into(),
            in_reply_to,
            kind: kind.into(),
            recovered,
            text: text.into(),
            acked: false,
            raw: None,
        });
        self.next_outbox_id
    }

    /// Answers every stored message that has no reply yet.
    fn answer_all(&mut self) {
        let waiting: Vec<(String, i64, String)> = self
            .inbox
            .iter_mut()
            .filter(|message| !message.answered)
            .map(|message| {
                message.answered = true;
                (
                    message.conversation.clone(),
                    message.id,
                    format!("echo: {}", message.text.as_deref().unwrap_or("")),
                )
            })
            .collect();
        for (conversation, id, text) in waiting {
            self.push_item(&conversation, "reply", id, &text, false);
        }
    }
}

pub struct FakeMailbox {
    address: SocketAddr,
    state: Arc<Mutex<State>>,
}

impl FakeMailbox {
    /// Serves on a free loopback port; `token`, when given, is required as
    /// `Authorization: Bearer <token>`.
    pub async fn start(token: Option<&str>) -> Self {
        Self::start_at("127.0.0.1:0".parse().unwrap(), token).await
    }

    /// [`Self::start`] on a given address.
    pub async fn start_at(address: SocketAddr, token: Option<&str>) -> Self {
        assert!(address.ip().is_loopback(), "the fake serves loopback only");
        let listener = TcpListener::bind(address).await.unwrap();
        let address = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(State {
            token: token.map(str::to_string),
            ..State::default()
        }));
        let shared = state.clone();
        tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(serve(socket, shared.clone()));
            }
        });
        Self { address, state }
    }

    pub fn url(&self) -> String {
        format!("http://{}", self.address)
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// Stored messages get no reply until [`Self::release`].
    pub fn hold_replies(&self) {
        self.state().hold = true;
    }

    /// Replies to every message stored so far, and to later ones at once.
    pub fn release(&self) {
        let mut state = self.state();
        state.hold = false;
        state.answer_all();
    }

    /// Puts an item into the outbox, as the assistant writes one.
    pub fn push_item(&self, conversation: &str, kind: &str, in_reply_to: i64, text: &str) -> i64 {
        self.state()
            .push_item(conversation, kind, in_reply_to, text, false)
    }

    /// Like [`Self::push_item`], for a turn taken up again after a restart.
    pub fn push_recovered(&self, conversation: &str, in_reply_to: i64, text: &str) -> i64 {
        self.state()
            .push_item(conversation, "reply", in_reply_to, text, true)
    }

    /// The outbox fixture for `conversation`: a reminder the assistant
    /// wrote on its own (its `in_reply_to` is the assistant's own note,
    /// which nobody posted), then an item of a kind no bridge knows yet.
    /// Returns their ids.
    pub fn seed_fixture(&self, conversation: &str) -> (i64, i64) {
        let mut state = self.state();
        let reminder = state.push_item(
            conversation,
            "reminder",
            9001,
            "Reminder: call the dentist.",
            false,
        );
        let unknown = state.push_item(conversation, "job_result", 9002, "A job finished.", false);
        (reminder, unknown)
    }

    /// Puts `item` into the outbox as it is, with an id and
    /// `conversation` added. Returns the id.
    pub fn push_raw(&self, conversation: &str, mut item: Value) -> i64 {
        let mut state = self.state();
        let id = state.push_item(conversation, "", 0, "", false);
        item["id"] = json!(id);
        item["conversation"] = json!(conversation);
        state.outbox.last_mut().unwrap().raw = Some(item);
        id
    }

    /// Forgets the outbox and gives the next item id 1 again, as an
    /// assistant that lost its outbox would.
    pub fn restart_ids(&self) {
        let mut state = self.state();
        state.outbox.clear();
        state.next_outbox_id = 0;
    }

    /// Every later acknowledgement is answered `200` as if done, and the
    /// items stay in the outbox.
    pub fn ignore_acks(&self) {
        self.state().acks_ignored = true;
    }

    /// Every later poll is answered at once, whatever it asked to wait.
    pub fn answer_polls_at_once(&self) {
        self.state().polls_at_once = true;
    }

    /// The next posts are answered with these statuses, one each, before
    /// anything is stored.
    pub fn fail_posts(&self, statuses: &[u16]) {
        self.state().post_failures.extend(statuses);
    }

    /// The next `count` posts are stored, then never answered.
    pub fn stall_posts(&self, count: usize) {
        self.state().stalled_posts += count;
    }

    pub fn fail_polls(&self, statuses: &[u16]) {
        self.state().poll_failures.extend(statuses);
    }

    pub fn fail_acks(&self, statuses: &[u16]) {
        self.state().ack_failures.extend(statuses);
    }

    pub fn posted(&self) -> Vec<Stored> {
        self.state().inbox.clone()
    }

    pub fn outbox(&self) -> Vec<OutItem> {
        self.state().outbox.clone()
    }

    pub fn seen(&self) -> Vec<Seen> {
        self.state().seen.clone()
    }

    /// The requests to one route (`"POST /v1/outbox/ack"`, …), by method
    /// and path without the query.
    pub fn seen_on(&self, route: &str) -> Vec<Seen> {
        self.seen()
            .into_iter()
            .filter(|seen| {
                let path = seen.target.split('?').next().unwrap_or("");
                let here = format!("{} {path}", seen.method);
                here == route
                    || (route == "POST messages"
                        && seen.method == "POST"
                        && path.starts_with("/v1/conversations/"))
            })
            .collect()
    }
}

/// What a request is answered with.
enum Answer {
    Json(u16, Value),
    /// No answer at all; the connection is held open.
    Silence,
}

fn error(status: u16, message: &str) -> Answer {
    Answer::Json(status, json!({ "error": { "message": message } }))
}

async fn serve(mut socket: TcpStream, state: Arc<Mutex<State>>) {
    let Some(seen) = read_request(&mut socket).await else {
        return;
    };
    state.lock().unwrap().seen.push(seen.clone());
    let answer = route(&seen, &state).await;
    let (status, body) = match answer {
        Answer::Json(status, body) => (status, body.to_string()),
        Answer::Silence => {
            tokio::time::sleep(Duration::from_secs(60)).await;
            return;
        }
    };
    let extra = if status == 401 {
        "www-authenticate: Bearer\r\n"
    } else {
        ""
    };
    let head = format!(
        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\n{extra}connection: close\r\n\r\n",
        body.len()
    );
    let _ = socket.write_all(head.as_bytes()).await;
    let _ = socket.write_all(body.as_bytes()).await;
    let _ = socket.shutdown().await;
}

async fn read_request(socket: &mut TcpStream) -> Option<Seen> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let head_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        match socket.read(&mut chunk).await {
            Ok(0) | Err(_) => return None,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let mut lines = head.split("\r\n");
    let mut first = lines.next()?.split(' ');
    let method = first.next()?.to_string();
    let target = first.next()?.to_string();
    let headers: Vec<(String, String)> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(n, v)| (n.trim().to_ascii_lowercase(), v.trim().to_string()))
        .collect();
    let length: usize = headers
        .iter()
        .find(|(n, _)| n == "content-length")
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or(0);
    let mut body = buf[head_end + 4..].to_vec();
    while body.len() < length {
        match socket.read(&mut chunk).await {
            Ok(0) | Err(_) => return None,
            Ok(n) => body.extend_from_slice(&chunk[..n]),
        }
    }
    Some(Seen {
        method,
        target,
        headers,
        body: String::from_utf8_lossy(&body).into_owned(),
    })
}

/// `%XX` decoded; `None` for a broken escape.
fn percent_decode(segment: &str) -> Option<String> {
    let bytes = segment.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = segment.get(i + 1..i + 3)?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

async fn route(seen: &Seen, state: &Arc<Mutex<State>>) -> Answer {
    // Local clients only: a loopback Host, and no Origin (no browser).
    let host = seen.header("host").unwrap_or("");
    let loopback = ["127.0.0.1", "localhost", "[::1]"]
        .iter()
        .any(|name| host == *name || host.starts_with(&format!("{name}:")));
    if !loopback || seen.header("origin").is_some() {
        return error(403, "local clients only");
    }
    let token = state.lock().unwrap().token.clone();
    if let Some(token) = token
        && seen.header("authorization") != Some(&*format!("Bearer {token}"))
    {
        return error(401, "a bearer token is required");
    }
    let (path, query) = seen.target.split_once('?').unwrap_or((&seen.target, ""));
    match (seen.method.as_str(), path) {
        ("GET", "/v1/outbox") => poll(query, state).await,
        ("POST", "/v1/outbox/ack") => ack(&seen.body, state),
        ("POST", path) => match path
            .strip_prefix("/v1/conversations/")
            .and_then(|rest| rest.strip_suffix("/messages"))
        {
            Some(segment) if !segment.contains('/') => post(segment, seen, state),
            _ => error(404, "no such route"),
        },
        _ => error(404, "no such route"),
    }
}

fn post(segment: &str, seen: &Seen, state: &Arc<Mutex<State>>) -> Answer {
    let mut state = state.lock().unwrap();
    if let Some(status) = state.post_failures.pop_front() {
        return error(status, "failing as told");
    }
    let Some(conversation) = percent_decode(segment).filter(|name| valid_conversation(name)) else {
        return error(400, "not a conversation name");
    };
    let Some(key) = seen
        .header("idempotency-key")
        .filter(|key| (1..=256).contains(&key.len()) && key.bytes().all(|b| b.is_ascii_graphic()))
        .map(str::to_string)
    else {
        return error(
            400,
            "an Idempotency-Key of 1 to 256 visible ASCII characters is required",
        );
    };
    let Ok(Value::Object(body)) = serde_json::from_str::<Value>(&seen.body) else {
        return error(400, "the body is not a JSON object");
    };
    if body
        .keys()
        .any(|field| field != "text" && field != "images")
    {
        return error(400, "unknown field");
    }
    let text = match body.get("text") {
        None => None,
        Some(Value::String(text)) => Some(text.clone()),
        Some(_) => return error(400, "text is not a string"),
    };
    let images: Vec<String> = match body.get("images") {
        None => Vec::new(),
        Some(Value::Array(images)) if images.len() <= 16 => {
            let Some(images) = images
                .iter()
                .map(|image| image.as_str().map(str::to_string))
                .collect::<Option<Vec<_>>>()
            else {
                return error(400, "an image is not a string");
            };
            images
        }
        Some(_) => return error(400, "images is not a list of at most 16"),
    };
    if text.as_deref().unwrap_or("").is_empty() && images.is_empty() {
        return error(400, "a message needs text or an image");
    }
    if let Some(stored) = state
        .inbox
        .iter()
        .find(|m| m.conversation == conversation && m.key == key)
    {
        if stored.text == text && stored.images == images {
            return Answer::Json(202, json!({ "id": stored.id, "duplicate": true }));
        }
        return error(409, "this key was used for another message");
    }
    let unanswered = state
        .inbox
        .iter()
        .filter(|m| m.conversation == conversation && !m.answered)
        .count();
    if unanswered >= MAX_UNANSWERED {
        return error(503, "too many messages without a reply");
    }
    let id = state.inbox.len() as i64 + 1;
    state.inbox.push(Stored {
        id,
        conversation,
        key,
        text,
        images,
        answered: false,
    });
    if !state.hold {
        state.answer_all();
    }
    if state.stalled_posts > 0 {
        state.stalled_posts -= 1;
        return Answer::Silence;
    }
    Answer::Json(202, json!({ "id": id, "duplicate": false }))
}

fn pending(state: &State) -> Vec<Value> {
    state
        .outbox
        .iter()
        .filter(|item| !item.acked)
        .take(MAX_ITEMS)
        .map(|item| {
            if let Some(raw) = &item.raw {
                return raw.clone();
            }
            json!({
                "id": item.id,
                "conversation": item.conversation,
                "in_reply_to": item.in_reply_to,
                "kind": item.kind,
                "recovered": item.recovered,
                "text": item.text,
            })
        })
        .collect()
}

async fn poll(query: &str, state: &Arc<Mutex<State>>) -> Answer {
    let mut wait = 0u64;
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        match pair.split_once('=') {
            Some(("wait", value)) => match value.parse::<u64>() {
                Ok(seconds) if seconds <= 60 => wait = seconds,
                _ => return error(400, "wait is not a whole number from 0 to 60"),
            },
            _ => return error(400, "unknown query parameter"),
        }
    }
    {
        let mut state = state.lock().unwrap();
        if let Some(status) = state.poll_failures.pop_front() {
            return error(status, "failing as told");
        }
        let items = pending(&state);
        if !items.is_empty() || wait == 0 || state.polls_at_once {
            return Answer::Json(200, json!({ "messages": items }));
        }
        if state.parked >= MAX_PARKED {
            return error(503, "too many polls are waiting");
        }
        state.parked += 1;
    }
    // Woken by an item; checked often enough for a test.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(wait);
    let items = loop {
        let items = pending(&state.lock().unwrap());
        if !items.is_empty() || tokio::time::Instant::now() >= deadline {
            break items;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    state.lock().unwrap().parked -= 1;
    Answer::Json(200, json!({ "messages": items }))
}

fn ack(body: &str, state: &Arc<Mutex<State>>) -> Answer {
    let mut state = state.lock().unwrap();
    if let Some(status) = state.ack_failures.pop_front() {
        return error(status, "failing as told");
    }
    let Ok(Value::Object(body)) = serde_json::from_str::<Value>(body) else {
        return error(400, "the body is not a JSON object");
    };
    if body.len() != 2 {
        return error(400, "the body is {conversation, through}");
    }
    let (Some(conversation), Some(through)) = (
        body.get("conversation").and_then(Value::as_str),
        body.get("through").and_then(Value::as_i64),
    ) else {
        return error(400, "the body is {conversation, through}");
    };
    if through < 1 {
        return error(400, "through is below 1");
    }
    let Some(newest) = state
        .outbox
        .iter()
        .filter(|item| item.conversation == conversation)
        .map(|item| item.id)
        .max()
    else {
        return error(404, "the outbox never had an item for this conversation");
    };
    if through > newest {
        return error(409, "through is past the conversation's newest item");
    }
    let ignored = state.acks_ignored;
    for item in state
        .outbox
        .iter_mut()
        .filter(|item| item.conversation == conversation && item.id <= through && !ignored)
    {
        item.acked = true;
    }
    let conversation = conversation.to_string();
    Answer::Json(
        200,
        json!({ "conversation": conversation, "through": through }),
    )
}

/// The examples of the protocol, against the fake: so the fake answers as
/// the protocol says before any bridge test relies on it.
#[cfg(test)]
mod tests {
    use super::*;

    async fn send(
        fake: &FakeMailbox,
        method: &str,
        path: &str,
        key: Option<&str>,
        body: Option<Value>,
    ) -> (u16, Value) {
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let url = format!("{}{path}", fake.url());
        let mut request = match method {
            "GET" => client.get(url),
            _ => client.post(url),
        };
        if let Some(key) = key {
            request = request.header("idempotency-key", key);
        }
        if let Some(body) = body {
            request = request
                .header("content-type", "application/json")
                .body(body.to_string());
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        (
            status,
            serde_json::from_str(&response.text().await.unwrap()).unwrap(),
        )
    }

    #[tokio::test]
    async fn the_fake_answers_the_protocol_examples() {
        let fake = FakeMailbox::start(None).await;
        let hi = || Some(json!({ "text": "Hi" }));
        let path = "/v1/conversations/owner/messages";
        assert_eq!(
            send(&fake, "POST", path, Some("chat-msg-1"), hi()).await,
            (202, json!({ "id": 1, "duplicate": false }))
        );
        assert_eq!(
            send(&fake, "POST", path, Some("chat-msg-1"), hi()).await,
            (202, json!({ "id": 1, "duplicate": true }))
        );
        let other = Some(json!({ "text": "Hello?" }));
        assert_eq!(
            send(&fake, "POST", path, Some("chat-msg-1"), other).await.0,
            409
        );
        assert_eq!(send(&fake, "POST", path, None, hi()).await.0, 400);
        let item = json!({ "messages": [{ "id": 1, "conversation": "owner", "in_reply_to": 1,
            "kind": "reply", "recovered": false, "text": "echo: Hi" }] });
        assert_eq!(
            send(&fake, "GET", "/v1/outbox?wait=10", None, None).await,
            (200, item.clone())
        );
        assert_eq!(
            send(&fake, "GET", "/v1/outbox", None, None).await,
            (200, item)
        );
        let ack = |conversation: &str, through: i64| {
            Some(json!({ "conversation": conversation, "through": through }))
        };
        let done = json!({ "conversation": "owner", "through": 1 });
        assert_eq!(
            send(&fake, "POST", "/v1/outbox/ack", None, ack("owner", 1)).await,
            (200, done.clone())
        );
        assert_eq!(
            send(&fake, "POST", "/v1/outbox/ack", None, ack("owner", 1)).await,
            (200, done)
        );
        let past = send(&fake, "POST", "/v1/outbox/ack", None, ack("owner", 2)).await;
        assert_eq!(past.0, 409);
        let unknown = send(
            &fake,
            "POST",
            "/v1/outbox/ack",
            None,
            ack("someone-else", 1),
        )
        .await;
        assert_eq!(unknown.0, 404);
        let started = tokio::time::Instant::now();
        assert_eq!(
            send(&fake, "GET", "/v1/outbox?wait=1", None, None).await,
            (200, json!({ "messages": [] }))
        );
        assert!(started.elapsed() >= Duration::from_secs(1));
        assert_eq!(
            send(&fake, "GET", "/v1/outbox?wait=61", None, None).await.0,
            400
        );
    }

    #[tokio::test]
    async fn the_fake_wants_its_token_and_refuses_too_many_unanswered() {
        let fake = FakeMailbox::start(Some("fake-token")).await;
        assert_eq!(send(&fake, "GET", "/v1/outbox", None, None).await.0, 401);
        let fake = FakeMailbox::start(None).await;
        fake.hold_replies();
        let path = "/v1/conversations/owner/messages";
        for i in 0..MAX_UNANSWERED {
            let key = format!("m{i}");
            let body = Some(json!({ "text": "x" }));
            assert_eq!(send(&fake, "POST", path, Some(&key), body).await.0, 202);
        }
        let body = Some(json!({ "text": "x" }));
        assert_eq!(
            send(&fake, "POST", path, Some("one-more"), body).await.0,
            503
        );
    }
}
