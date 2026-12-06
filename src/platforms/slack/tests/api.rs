use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::core::config::ExecutorKind;
use crate::executors::Progress;
use crate::platforms::slack::handler::tests::*;
use crate::platforms::slack::render::{
    MESSAGE_LIMIT, answer_messages, message_body, render_footer,
};

#[test]
fn api_errors_carry_a_code_but_no_free_text() {
    assert!(api_result("chat.update", r#"{"ok":true,"ts":"1.2"}"#).is_ok());
    let err = api_result("chat.update", r#"{"ok":false,"error":"message_not_found"}"#)
        .unwrap_err()
        .to_string();
    assert_eq!(err, "chat.update failed: message_not_found");
    let err = api_result(
        "auth.test",
        r#"{"ok":false,"error":"token xoxb-secret <!channel>"}"#,
    )
    .unwrap_err()
    .to_string();
    assert_eq!(err, "auth.test failed: unknown_error");
    assert!(
        api_result("auth.test", "<html>xoxb-secret</html>")
            .unwrap_err()
            .to_string()
            .contains("unreadable")
    );
}

#[derive(Default)]
pub(in crate::platforms::slack) struct FakeApi {
    url: Mutex<String>,
    pub(in crate::platforms::slack) opened: AtomicUsize,
    pub(in crate::platforms::slack) posts: Mutex<Vec<Value>>,
    pub(in crate::platforms::slack) updates: Mutex<Vec<Value>>,
    pub(in crate::platforms::slack) deletes: Mutex<Vec<String>>,
    /// Post attempts (accepted or not), with the fake clock's time.
    pub(in crate::platforms::slack) attempts: Mutex<Vec<(Duration, String)>>,
    pub(in crate::platforms::slack) clock: Mutex<Option<Arc<FakeClock>>>,
    /// Reject the post attempt with this index (0-based) with a 429.
    pub(in crate::platforms::slack) limit_attempt: Mutex<Option<(usize, Duration)>>,
    pub(in crate::platforms::slack) fail_delete: std::sync::atomic::AtomicBool,
    /// Every accepted post, edit and delete, in order, with tokio's time.
    pub(in crate::platforms::slack) log: Mutex<Vec<(tokio::time::Instant, Call)>>,
}

/// A Web API request the fake accepted.
#[derive(Clone, Debug, PartialEq)]
pub(in crate::platforms::slack) enum Call {
    /// A post's text.
    Post(String),
    /// An edit's text.
    Update(String),
    /// A delete's ts.
    Delete(String),
}

/// Time that moves only when someone sleeps.
#[derive(Default)]
pub(in crate::platforms::slack) struct FakeClock {
    now: Mutex<Duration>,
    pub(in crate::platforms::slack) sleeps: Mutex<Vec<Duration>>,
}

#[async_trait]
impl Clock for FakeClock {
    fn now(&self) -> Duration {
        *self.now.lock().unwrap()
    }
    async fn sleep(&self, duration: Duration) {
        *self.now.lock().unwrap() += duration;
        self.sleeps.lock().unwrap().push(duration);
    }
}

impl FakeApi {
    pub(in crate::platforms::slack) fn new(url: &str) -> Arc<Self> {
        let api = Self::default();
        *api.url.lock().unwrap() = url.into();
        Arc::new(api)
    }

    fn record(&self, call: Call) {
        self.log
            .lock()
            .unwrap()
            .push((tokio::time::Instant::now(), call));
    }
}

fn text_of(body: &Value) -> String {
    body["text"].as_str().unwrap_or_default().to_string()
}

#[async_trait]
impl SlackApi for FakeApi {
    async fn open_connection(&self) -> anyhow::Result<String> {
        self.opened.fetch_add(1, Ordering::SeqCst);
        Ok(self.url.lock().unwrap().clone())
    }
    async fn bot_user_id(&self) -> anyhow::Result<String> {
        Ok(BOT.into())
    }
    async fn post(&self, body: Value) -> anyhow::Result<String> {
        let now = self
            .clock
            .lock()
            .unwrap()
            .as_ref()
            .map(|c| c.now())
            .unwrap_or_default();
        let index = {
            let mut attempts = self.attempts.lock().unwrap();
            attempts.push((now, body["text"].as_str().unwrap_or_default().to_string()));
            attempts.len() - 1
        };
        if let Some((limited, wait)) = *self.limit_attempt.lock().unwrap()
            && limited == index
        {
            return Err(RateLimited {
                method: "chat.postMessage".into(),
                retry_after: wait,
            }
            .into());
        }
        self.record(Call::Post(text_of(&body)));
        let mut posts = self.posts.lock().unwrap();
        posts.push(body);
        Ok(format!("1700000000.{:06}", posts.len()))
    }
    async fn update(&self, body: Value) -> anyhow::Result<()> {
        self.record(Call::Update(text_of(&body)));
        self.updates.lock().unwrap().push(body);
        Ok(())
    }
    async fn delete(&self, _channel: &str, ts: &str) -> anyhow::Result<()> {
        if self.fail_delete.load(Ordering::SeqCst) {
            anyhow::bail!("chat.delete failed: cant_delete_message");
        }
        self.record(Call::Delete(ts.into()));
        self.deletes.lock().unwrap().push(ts.into());
        Ok(())
    }
}

#[tokio::test]
async fn a_rate_limited_middle_chunk_waits_as_told_and_every_chunk_posts_in_order() {
    let api = FakeApi::new(SOCKET_URL);
    let clock = Arc::new(FakeClock::default());
    *api.clock.lock().unwrap() = Some(clock.clone());
    *api.limit_attempt.lock().unwrap() = Some((1, Duration::from_secs(7)));
    let paced = Paced::new(api.clone(), clock.clone());
    let footer = render_footer(ExecutorKind::T3, Duration::ZERO, &Progress::default());
    let messages = answer_messages(&"word ".repeat(2000), &footer, MESSAGE_LIMIT);
    assert_eq!(messages.len(), 3);
    for message in &messages {
        paced
            .post(message_body(CHANNEL, message, None, None))
            .await
            .unwrap();
    }
    // A thread of the same channel shares its pace; another channel does not.
    paced
        .post(message_body(CHANNEL, "thread", Some("1.2"), None))
        .await
        .unwrap();
    let before = clock.now();
    paced
        .post(message_body("C0EXAMPLE02", "other", None, None))
        .await
        .unwrap();
    assert_eq!(clock.now(), before, "another channel does not wait");

    let attempts = api.attempts.lock().unwrap().clone();
    let times: Vec<u64> = attempts.iter().map(|(t, _)| t.as_secs()).collect();
    // 0: first chunk; 1: second, rejected; 8: second again after 7s; 9: third; 10: thread.
    assert_eq!(times, [0, 1, 8, 9, 10, 10]);
    assert_eq!(attempts[1].1, attempts[2].1);
    let posted: Vec<String> = api
        .posts
        .lock()
        .unwrap()
        .iter()
        .map(|p| p["text"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(posted[..3], messages[..]);
    assert!(posted[2].ends_with(&footer));
}

#[tokio::test]
async fn a_call_still_rate_limited_after_the_bounded_retries_fails() {
    struct AlwaysLimited;
    #[async_trait]
    impl SlackApi for AlwaysLimited {
        async fn open_connection(&self) -> anyhow::Result<String> {
            unreachable!()
        }
        async fn bot_user_id(&self) -> anyhow::Result<String> {
            unreachable!()
        }
        async fn post(&self, _body: Value) -> anyhow::Result<String> {
            Err(RateLimited {
                method: "chat.postMessage".into(),
                retry_after: Duration::from_secs(20),
            }
            .into())
        }
        async fn update(&self, _body: Value) -> anyhow::Result<()> {
            Err(RateLimited {
                method: "chat.update".into(),
                retry_after: Duration::from_secs(120),
            }
            .into())
        }
        async fn delete(&self, _c: &str, _t: &str) -> anyhow::Result<()> {
            Ok(())
        }
    }
    let clock = Arc::new(FakeClock::default());
    let paced = Paced::new(Arc::new(AlwaysLimited), clock.clone());
    let err = paced
        .post(message_body(CHANNEL, "x", None, None))
        .await
        .unwrap_err();
    assert!(retry_after(&err).is_some());
    assert!(clock.now() <= MAX_RETRY_WAIT, "waited {:?}", clock.now());
    assert_eq!(
        clock
            .sleeps
            .lock()
            .unwrap()
            .iter()
            .filter(|d| d.as_secs() == 20)
            .count(),
        3
    );
    // A single wait beyond the cap is not waited at all.
    let start = clock.now();
    assert!(
        paced
            .update(message_body(CHANNEL, "x", None, Some("1.2")))
            .await
            .is_err()
    );
    assert!(clock.now() - start <= CHANNEL_INTERVAL);
}

#[tokio::test]
async fn a_huge_retry_after_following_an_earlier_retry_fails_without_overflow() {
    #[derive(Default)]
    struct ThenHuge(std::sync::atomic::AtomicUsize);
    #[async_trait]
    impl SlackApi for ThenHuge {
        async fn open_connection(&self) -> anyhow::Result<String> {
            unreachable!()
        }
        async fn bot_user_id(&self) -> anyhow::Result<String> {
            unreachable!()
        }
        async fn post(&self, _body: Value) -> anyhow::Result<String> {
            let first = self.0.fetch_add(1, Ordering::SeqCst) == 0;
            Err(RateLimited {
                method: "chat.postMessage".into(),
                retry_after: if first {
                    Duration::from_secs(1)
                } else {
                    Duration::MAX
                },
            }
            .into())
        }
        async fn update(&self, _body: Value) -> anyhow::Result<()> {
            unreachable!()
        }
        async fn delete(&self, _c: &str, _t: &str) -> anyhow::Result<()> {
            unreachable!()
        }
    }
    let clock = Arc::new(FakeClock::default());
    let api = Arc::new(ThenHuge::default());
    let paced = Paced::new(api.clone(), clock.clone());
    let err = paced
        .post(message_body(CHANNEL, "x", None, None))
        .await
        .unwrap_err();
    assert_eq!(retry_after(&err), Some(Duration::MAX));
    assert_eq!(api.0.load(Ordering::SeqCst), 2);
    assert!(clock.now() <= MAX_RETRY_WAIT);
}
