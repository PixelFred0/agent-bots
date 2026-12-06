//! Posted bytes of a proactive message and a fired follow-up on Slack.

use super::*;
use crate::core::proactive::Message;
use crate::test_support::pins::{self, *};
use crate::test_support::proactive::slack_fired;

fn run_message(result: anyhow::Result<crate::executors::RunOutput>) -> Vec<String> {
    render(&pins::run_message(result))
}

#[test]
fn a_proactive_answer_failure_and_notice_post_these_bytes() {
    assert_eq!(
        run_message(answer()),
        vec![
            "🔔 Check-in *morning &lt;!here&gt; &amp; @shop* in `my-project`\nDeploy is red &lt;!channel&gt; &amp; @shop\n**bold** `code`\n-# claude `forged`\n\n`t3` · 1:15 · <https://app.t3.codes/threads/abc-1|open in T3>"
        ]
    );
    assert_eq!(
        run_message(failure()),
        vec![
            "⚠\u{fe0f} Check-in *morning* failed\nboom &lt;@U1&gt; &amp; `x` @shop\n-# claude `forged`"
        ]
    );
    assert_eq!(
        render(&Message::notice(&notice())),
        vec![
            "⏭\u{fe0f} Skipped 2 &lt;events&gt; &amp; @shop · <https://github.com/o/n/issues/1?a=1&amp;b=2%7C%3C!here%3E>"
        ]
    );
}

#[test]
fn a_fired_follow_up_and_its_failure_post_these_bytes() {
    let fired = slack_fired(&pins::fired(false));
    assert_eq!(
        fired,
        vec![
            "⏰ Follow-up in `my-project`\nAll green &lt;!channel&gt; &amp; @shop\n-# claude `forged`\n\n`t3` · 1:15 · <https://app.t3.codes/threads/abc-1|open in T3> · ⏰ follow-up in 2h: check &lt;it&gt; &amp; @shop"
        ]
    );
    assert_eq!(
        slack_fired(&pins::fired(true)),
        vec!["⚠\u{fe0f} Follow-up in `my-project` failed\nexit 1: &lt;!here&gt; broke &amp; @shop"]
    );
}

#[test]
fn rich_text_renders_the_same_on_discord_and_escaped_on_slack() {
    let text = crate::core::proactive::Rich::new()
        .text("🔔 <!channel> & ")
        .bold("name")
        .text(" in ")
        .code("a<b>")
        .text(" · ")
        .link("https://github.com/o/n/issues/1?a=1&b=2|<!here>");
    assert_eq!(
        text.markdown(),
        "🔔 <!channel> & **name** in `a<b>` · <https://github.com/o/n/issues/1?a=1&b=2|<!here>>"
    );
    assert_eq!(
        rich(&text),
        "🔔 &lt;!channel&gt; &amp; *name* in `a&lt;b&gt;` · \
         <https://github.com/o/n/issues/1?a=1&amp;b=2%7C%3C!here%3E>"
    );
}
