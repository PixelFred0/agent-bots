//! The bridge against the fake mailbox on loopback
//! (`test_support::fake_mailbox`), with a recording chat side.

mod inbox;
mod outbox;
mod secrets;

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use tokio::sync::Semaphore;

use super::config::MailboxConfig;
use super::{Delivery, Mailbox, MailboxChat, Outgoing, Timing};
use crate::core::store::Store;
use crate::test_support::fake_mailbox::FakeMailbox;

/// Short backoffs, so a test with retries takes milliseconds. These tests
/// talk to the fake over real loopback sockets, where tokio's paused clock
/// would jump to the next timer (a request timeout) while a socket is
/// waited on; so they run on the real clock, with a request timeout far
/// above what a loopback answer takes and only lower bounds on time.
fn fast() -> Timing {
    Timing {
        poll_wait: Duration::from_secs(0),
        request_timeout: Duration::from_secs(10),
        backoff_base: Duration::from_millis(20),
        backoff_max: Duration::from_millis(80),
    }
}

fn config(fake: &FakeMailbox, conversations: &[&str]) -> MailboxConfig {
    MailboxConfig {
        url: fake.url(),
        token_env: None,
        conversations: conversations.iter().map(|c| c.to_string()).collect(),
    }
}

fn mailbox(fake: &FakeMailbox, conversations: &[&str], token: Option<&str>) -> Mailbox {
    Mailbox::new(
        &config(fake, conversations),
        token.map(str::to_string),
        fast(),
    )
    .unwrap()
}

/// What the chat side was handed.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Handed {
    conversation: String,
    text: String,
    delivery: Delivery,
    recovered: bool,
    earlier_attempt: Option<SystemTime>,
}

/// A chat side that records every delivery. It can fail the next
/// deliveries, answer `already_sent`, or hold every delivery until a
/// permit is added to `gate`.
#[derive(Default)]
struct Chat {
    handed: Mutex<Vec<Handed>>,
    /// Deliveries of these texts fail, once each.
    fail_once: Mutex<Vec<String>>,
    /// What `already_sent` answers, and what it was asked.
    already_sent: bool,
    asked: Mutex<Vec<(String, String, SystemTime)>>,
    gate: Option<Semaphore>,
}

impl Chat {
    fn gated() -> Self {
        Self {
            gate: Some(Semaphore::new(0)),
            ..Self::default()
        }
    }

    fn handed(&self) -> Vec<Handed> {
        self.handed.lock().unwrap().clone()
    }

    fn texts(&self) -> Vec<String> {
        self.handed().into_iter().map(|h| h.text).collect()
    }

    fn fail_once(&self, text: &str) {
        self.fail_once.lock().unwrap().push(text.into());
    }
}

#[async_trait]
impl MailboxChat for Chat {
    async fn deliver(&self, message: &Outgoing<'_>) -> anyhow::Result<()> {
        self.handed.lock().unwrap().push(Handed {
            conversation: message.conversation.into(),
            text: message.text.into(),
            delivery: message.delivery,
            recovered: message.recovered,
            earlier_attempt: message.earlier_attempt,
        });
        if let Some(gate) = &self.gate {
            gate.acquire().await.unwrap().forget();
        }
        let mut fail = self.fail_once.lock().unwrap();
        if let Some(at) = fail.iter().position(|text| text == message.text) {
            fail.remove(at);
            anyhow::bail!("the chat is down");
        }
        Ok(())
    }

    async fn already_sent(
        &self,
        conversation: &str,
        text: &str,
        since: SystemTime,
    ) -> anyhow::Result<bool> {
        self.asked
            .lock()
            .unwrap()
            .push((conversation.into(), text.into(), since));
        Ok(self.already_sent)
    }
}

/// A chat side that only implements `deliver`: `already_sent` is the
/// trait's default.
#[derive(Default)]
struct PlainChat {
    handed: Mutex<Vec<Handed>>,
}

#[async_trait]
impl MailboxChat for PlainChat {
    async fn deliver(&self, message: &Outgoing<'_>) -> anyhow::Result<()> {
        self.handed.lock().unwrap().push(Handed {
            conversation: message.conversation.into(),
            text: message.text.into(),
            delivery: message.delivery,
            recovered: message.recovered,
            earlier_attempt: message.earlier_attempt,
        });
        Ok(())
    }
}

/// A state store in a temporary folder, so a test can open it again as a
/// restarted bot would.
struct TempStore {
    _dir: tempfile::TempDir,
    path: std::path::PathBuf,
}

impl TempStore {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        Self { _dir: dir, path }
    }

    fn open(&self) -> Arc<Store> {
        Arc::new(Store::open(&self.path).unwrap())
    }
}

/// `future`'s output, failing the test if it takes over five seconds (a
/// refusal retried forever would otherwise hang).
async fn within<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), future)
        .await
        .expect("finished within five seconds")
}

/// Waits until `check` holds, for up to five seconds.
async fn until(what: &str, check: impl Fn() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !check() {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}
