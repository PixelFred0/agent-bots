//! Posting into the assistant's inbox.

use std::time::Duration;

use super::*;
use crate::bridges::mailbox::{ChatMessage, PostError, Posted};

fn text(id: &'static str, text: &'static str) -> ChatMessage<'static> {
    ChatMessage {
        id,
        text,
        images: &[],
    }
}

#[tokio::test]
async fn a_message_is_posted_with_its_id_as_the_key_and_stored_once() {
    let fake = FakeMailbox::start(None).await;
    let inbox = mailbox(&fake, &["owner"], None).inbox();
    let posted = inbox
        .post("owner", &text("chat-msg-1", "Hi"))
        .await
        .unwrap();
    assert_eq!(
        posted,
        Posted {
            id: 1,
            duplicate: false
        }
    );
    // The same message again: stored before, nothing new.
    let again = inbox
        .post("owner", &text("chat-msg-1", "Hi"))
        .await
        .unwrap();
    assert_eq!(
        again,
        Posted {
            id: 1,
            duplicate: true
        }
    );
    let seen = fake.seen_on("POST messages");
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].target, "/v1/conversations/owner/messages");
    assert_eq!(seen[0].header("idempotency-key"), Some("chat-msg-1"));
    assert_eq!(seen[0].header("content-type"), Some("application/json"));
    assert_eq!(seen[0].header("authorization"), None);
    assert_eq!(seen[0].header("origin"), None);
    assert_eq!(seen[0].body, r#"{"text":"Hi"}"#);
    assert_eq!(fake.posted().len(), 1);
}

#[tokio::test]
async fn a_post_whose_answer_never_came_is_posted_again_and_stored_once() {
    let fake = FakeMailbox::start(None).await;
    // The first post is stored, and its answer never comes: the bridge
    // times out and cannot tell whether it arrived.
    fake.stall_posts(1);
    let timing = Timing {
        request_timeout: Duration::from_millis(300),
        ..fast()
    };
    let inbox = Mailbox::new(&config(&fake, &["owner"]), None, timing)
        .unwrap()
        .inbox();
    let posted = inbox
        .post("owner", &text("chat-msg-7", "Hi"))
        .await
        .unwrap();
    assert_eq!(
        posted,
        Posted {
            id: 1,
            duplicate: true
        }
    );
    let seen = fake.seen_on("POST messages");
    assert_eq!(seen.len(), 2);
    assert!(
        seen.iter()
            .all(|s| s.header("idempotency-key") == Some("chat-msg-7") && s.body == seen[0].body)
    );
    let stored = fake.posted();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].text.as_deref(), Some("Hi"));
}

#[tokio::test]
async fn busy_and_failing_answers_are_retried_with_a_growing_wait() {
    let fake = FakeMailbox::start(None).await;
    fake.fail_posts(&[503, 500, 502]);
    let inbox = mailbox(&fake, &["owner"], None).inbox();
    let started = tokio::time::Instant::now();
    let posted = inbox.post("owner", &text("m1", "Hi")).await.unwrap();
    assert_eq!(posted.id, 1);
    assert_eq!(fake.seen_on("POST messages").len(), 4);
    // 20, 40, then 80 ms (the cap), each with up to half again of
    // jitter but never past the cap.
    let waited = started.elapsed();
    assert!(waited >= Duration::from_millis(140), "{waited:?}");
    assert_eq!(fake.posted().len(), 1);
}

#[tokio::test]
async fn a_request_timeout_and_too_many_requests_are_retried() {
    let fake = FakeMailbox::start(None).await;
    fake.fail_posts(&[408, 429]);
    let inbox = mailbox(&fake, &["owner"], None).inbox();
    let posted = within(inbox.post("owner", &text("m1", "Hi")))
        .await
        .unwrap();
    assert_eq!(posted.id, 1);
    assert_eq!(fake.seen_on("POST messages").len(), 3);
}

#[tokio::test]
async fn a_lost_connection_is_retried() {
    // Nothing listens on the port at first.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let config = MailboxConfig {
        url: format!("http://{address}"),
        token_env: None,
        conversations: vec!["owner".into()],
    };
    let inbox = Mailbox::new(&config, None, fast()).unwrap().inbox();
    let post = tokio::spawn(async move { inbox.post("owner", &text("m1", "Hi")).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!post.is_finished());
    // The mailbox comes up: the post goes through.
    let fake = FakeMailbox::start_at(address, None).await;
    let posted = within(post).await.unwrap().unwrap();
    assert_eq!(posted.id, 1);
    assert_eq!(fake.posted().len(), 1);
}

#[tokio::test]
async fn a_key_used_for_another_message_and_a_bad_request_are_not_retried() {
    let fake = FakeMailbox::start(None).await;
    let inbox = mailbox(&fake, &["owner"], None).inbox();
    inbox.post("owner", &text("m1", "Hi")).await.unwrap();
    let err = within(inbox.post("owner", &text("m1", "Something else")))
        .await
        .unwrap_err();
    assert_eq!(err, PostError::Refused(409));
    fake.fail_posts(&[400]);
    let err = within(inbox.post("owner", &text("m2", "Hi")))
        .await
        .unwrap_err();
    assert_eq!(err, PostError::Refused(400));
    assert_eq!(fake.seen_on("POST messages").len(), 3);
    assert_eq!(fake.posted().len(), 1);
}

#[tokio::test]
async fn what_the_mailbox_would_refuse_is_not_sent() {
    let fake = FakeMailbox::start(None).await;
    let inbox = mailbox(&fake, &["owner"], None).inbox();
    let long = "k".repeat(257);
    let cases = [
        ("family", text("m1", "Hi"), PostError::UnknownConversation),
        ("owner", text("", "Hi"), PostError::BadId),
        ("owner", text("has space", "Hi"), PostError::BadId),
        ("owner", text("tab\t", "Hi"), PostError::BadId),
        ("owner", text("ümlaut", "Hi"), PostError::BadId),
        ("owner", text("m1", ""), PostError::Empty),
    ];
    for (conversation, message, expected) in cases {
        assert_eq!(
            within(inbox.post(conversation, &message))
                .await
                .unwrap_err(),
            expected
        );
    }
    let message = ChatMessage {
        id: &long,
        text: "Hi",
        images: &[],
    };
    assert_eq!(
        within(inbox.post("owner", &message)).await.unwrap_err(),
        PostError::BadId
    );
    // 256 visible characters are a key.
    let message = ChatMessage {
        id: &long[..256],
        text: "Hi",
        images: &[],
    };
    inbox.post("owner", &message).await.unwrap();
    assert_eq!(fake.seen().len(), 1);
}

#[tokio::test]
async fn images_go_with_the_text_and_alone() {
    let fake = FakeMailbox::start(None).await;
    let inbox = mailbox(&fake, &["owner"], None).inbox();
    let images = vec!["data:image/png;base64,AAAA".to_string()];
    let with_text = ChatMessage {
        id: "m1",
        text: "Look",
        images: &images,
    };
    inbox.post("owner", &with_text).await.unwrap();
    let alone = ChatMessage {
        id: "m2",
        text: "",
        images: &images,
    };
    inbox.post("owner", &alone).await.unwrap();
    let stored = fake.posted();
    assert_eq!(stored[0].text.as_deref(), Some("Look"));
    assert_eq!(stored[0].images, images);
    assert_eq!(stored[1].text, None);
    assert_eq!(stored[1].images, images);
}

#[tokio::test]
async fn a_name_with_slash_and_hash_is_escaped_in_the_path() {
    let fake = FakeMailbox::start(None).await;
    let name = "team/chat#1;a=b,c@d:e+f~g";
    let inbox = mailbox(&fake, &[name], None).inbox();
    inbox.post(name, &text("m1", "Hi")).await.unwrap();
    assert_eq!(
        fake.seen()[0].target,
        "/v1/conversations/team%2Fchat%231;a=b,c@d:e+f~g/messages"
    );
    assert_eq!(fake.posted()[0].conversation, name);
}

#[tokio::test]
async fn the_token_is_sent_as_a_bearer_and_a_wrong_one_is_refused_once() {
    let fake = FakeMailbox::start(Some("good-token")).await;
    let inbox = mailbox(&fake, &["owner"], Some("good-token")).inbox();
    inbox.post("owner", &text("m1", "Hi")).await.unwrap();
    assert_eq!(
        fake.seen()[0].header("authorization"),
        Some("Bearer good-token")
    );
    let inbox = mailbox(&fake, &["owner"], Some("wrong-token")).inbox();
    let err = within(inbox.post("owner", &text("m2", "Hi")))
        .await
        .unwrap_err();
    assert_eq!(err, PostError::Refused(401));
    assert!(!err.to_string().contains("wrong-token"));
    assert_eq!(fake.seen().len(), 2);
}
