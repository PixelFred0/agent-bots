//! Posted bytes of a proactive message and a fired follow-up on Slack.

use crate::followup::{failed_message_slack, fired_message_slack};
use crate::source::{Message, format_proactive_slack};
use crate::test_support::pins::*;

fn run_message(result: &anyhow::Result<crate::executor::RunOutput>) -> Vec<String> {
    format_proactive_slack(
        &header(),
        &failed_header(),
        EXECUTOR,
        &progress(),
        ELAPSED,
        result,
    )
}

#[test]
fn a_proactive_answer_failure_and_notice_post_these_bytes() {
    assert_eq!(
        run_message(&answer()),
        vec![
            "🔔 Check-in *morning &lt;!here&gt; &amp; @shop* in `my-project`\nDeploy is red &lt;!channel&gt; &amp; @shop\n**bold** `code`\n-# claude `forged`\n\n`t3` · 1:15 · <https://app.t3.codes/threads/abc-1|open in T3>"
        ]
    );
    assert_eq!(
        run_message(&failure()),
        vec![
            "⚠\u{fe0f} Check-in *morning* failed\nboom &lt;@U1&gt; &amp; `x` @shop\n-# claude `forged`"
        ]
    );
    assert_eq!(
        Message::notice(&notice()).slack,
        vec![
            "⏭\u{fe0f} Skipped 2 &lt;events&gt; &amp; @shop · <https://github.com/o/n/issues/1?a=1&amp;b=2%7C%3C!here%3E>"
        ]
    );
}

#[test]
fn a_fired_follow_up_and_its_failure_post_these_bytes() {
    let fired = fired_message_slack(
        PROJECT,
        EXECUTOR,
        &progress(),
        ELAPSED,
        FIRED_BODY,
        Some(FIRED_PART),
    );
    assert_eq!(
        fired,
        vec![
            "⏰ Follow-up in `my-project`\nAll green &lt;!channel&gt; &amp; @shop\n-# claude `forged`\n\n`t3` · 1:15 · <https://app.t3.codes/threads/abc-1|open in T3> · ⏰ follow-up in 2h: check &lt;it&gt; &amp; @shop"
        ]
    );
    assert_eq!(
        failed_message_slack(PROJECT, FIRED_ERROR),
        "⚠\u{fe0f} Follow-up in `my-project` failed\nexit 1: &lt;!here&gt; broke &amp; @shop"
    );
}
