use super::*;
use crate::platforms::slack::handler::tests::*;

fn hostile_progress(link: &str) -> Progress {
    Progress {
        link: Some(link.into()),
        latest: Some(HOSTILE.into()),
        waiting_for_input: false,
        reference: None,
    }
}

pub(in crate::platforms::slack) const OUR_LINK: &str =
    "https://app.t3.codes/threads/project-id/mcp%3Athread-1";

/// What Slack would parse: the posted JSON with the bot's own link removed.
pub(in crate::platforms::slack) fn without_our_link(body: &Value) -> String {
    body.to_string()
        .replace(&format!("<{OUR_LINK}|open in T3>"), "")
}

#[test]
fn hostile_text_in_every_outside_field_posts_no_unescaped_angle_bracket() {
    for link in [
        OUR_LINK,
        "https://app.t3.codes/threads/x|<!channel>",
        "https://app.t3.codes/threads/x>|<!here",
        "https://evil.example/threads/x",
    ] {
        let progress = hostile_progress(link);
        let mut texts = vec![
            render_status(ExecutorKind::T3, HOSTILE, Duration::ZERO, &progress, None),
            render_status(
                ExecutorKind::T3,
                HOSTILE,
                Duration::ZERO,
                &progress,
                Some(false),
            ),
        ];
        let footer = render_footer(ExecutorKind::T3, Duration::ZERO, &progress);
        texts.extend(answer_messages(
            &HOSTILE.repeat(300),
            &footer,
            MESSAGE_LIMIT,
        ));
        texts.extend(answer_messages(
            &format!("The run failed: {HOSTILE}"),
            &footer,
            MESSAGE_LIMIT,
        ));
        for text in &texts {
            for body in [
                message_body(CHANNEL, text, Some("1.2"), None),
                message_body(CHANNEL, text, None, Some("1.2")),
            ] {
                assert!(!without_our_link(&body).contains('<'), "{body}");
                assert_eq!(body["link_names"], json!(false));
                assert_eq!(body["parse"], json!("none"));
            }
        }
        let ours = texts.iter().any(|t| t.contains("|open in T3>"));
        assert_eq!(ours, link == OUR_LINK, "{link}");
    }
    assert_eq!(escape("a & <b> &amp;"), "a &amp; &lt;b&gt; &amp;amp;");
}

#[test]
fn splitting_stays_below_the_limit_and_never_cuts_an_entity() {
    let text = escape(&"<&>x".repeat(4000));
    for limit in [6, 7, 9, 100, MESSAGE_LIMIT] {
        let chunks = split_escaped(&text, limit);
        assert_eq!(chunks.concat(), text);
        for chunk in &chunks {
            assert!(chunk.chars().count() <= limit);
            let unescaped = chunk
                .replace("&amp;", "")
                .replace("&lt;", "")
                .replace("&gt;", "");
            assert!(!unescaped.contains('&'), "cut entity in {chunk:?}");
        }
    }
    let lines = (0..2000)
        .map(|i| format!("line {i} ünï"))
        .collect::<Vec<_>>()
        .join("\n");
    let footer = render_footer(
        ExecutorKind::Claude,
        Duration::from_secs(75),
        &Progress::default(),
    );
    assert_eq!(footer, "`claude` · 1:15");
    let messages = answer_messages(&lines, &footer, MESSAGE_LIMIT);
    assert!(messages.len() > 1);
    assert!(messages.iter().all(|m| m.chars().count() <= MESSAGE_LIMIT));
    assert!(messages.last().unwrap().ends_with(&format!("\n\n{footer}")));
    assert!(!messages[0].contains(&footer));
    assert_eq!(
        answer_messages("short", &footer, MESSAGE_LIMIT),
        vec![format!("short\n\n{footer}")]
    );
}

#[test]
fn status_text_running_waiting_and_final() {
    let progress = Progress {
        link: Some(OUR_LINK.into()),
        latest: Some("Reading  the\ncode".into()),
        waiting_for_input: false,
        reference: None,
    };
    assert_eq!(
        render_status(
            ExecutorKind::T3,
            "my-app",
            Duration::from_secs(65),
            &progress,
            None
        ),
        format!(
            ":hourglass_flowing_sand: `t3` is working in `my-app` · 1:05 · <{OUR_LINK}|open in T3>\n> Reading the code"
        )
    );
    let waiting = Progress {
        waiting_for_input: true,
        ..progress.clone()
    };
    assert!(
        render_status(ExecutorKind::T3, "p", Duration::ZERO, &waiting, None)
            .contains("is waiting for you")
    );
    assert_eq!(
        render_status(
            ExecutorKind::T3,
            "my-app",
            Duration::from_secs(3725),
            &progress,
            Some(true)
        ),
        format!(
            ":white_check_mark: `t3` finished in `my-app` after 1:02:05 · <{OUR_LINK}|open in T3>"
        )
    );
    assert_eq!(
        render_status(
            ExecutorKind::Claude,
            "p",
            Duration::from_secs(1),
            &Progress::default(),
            Some(false)
        ),
        ":x: `claude` failed in `p` after 0:01"
    );
}
