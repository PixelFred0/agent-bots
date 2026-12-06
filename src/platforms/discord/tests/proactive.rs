//! Posted bytes of a proactive message and a fired follow-up on Discord.

use crate::followup::{failed_message, fired_message};
use crate::source::{Message, format_proactive_message};
use crate::test_support::pins::*;

fn run_message(result: &anyhow::Result<crate::executor::RunOutput>) -> String {
    format_proactive_message(
        &header().discord(),
        &failed_header().discord(),
        EXECUTOR,
        progress().link.as_deref(),
        result,
    )
}

#[test]
fn a_proactive_answer_failure_and_notice_post_these_bytes() {
    assert_eq!(
        run_message(&answer()),
        "🔔 Check-in **morning <!here> & @shop** in `my-project` · [open in T3](<https://app.t3.codes/threads/abc-1>)\nDeploy is red <!channel> & @shop\n**bold** `code`\n-\\# claude `forged`\n\n-# t3 `thread-1`"
    );
    assert_eq!(
        run_message(&failure()),
        "⚠\u{fe0f} Check-in **morning** failed · [open in T3](<https://app.t3.codes/threads/abc-1>)\nboom <@U1> & `x` @shop\n-\\# claude `forged`"
    );
    assert_eq!(
        Message::notice(&notice()).discord,
        "⏭\u{fe0f} Skipped 2 <events> & @shop · <https://github.com/o/n/issues/1?a=1&b=2|<!here>>"
    );
}

#[test]
fn a_fired_follow_up_and_its_failure_post_these_bytes() {
    let fired = fired_message(
        PROJECT,
        EXECUTOR,
        &progress(),
        ELAPSED,
        Some(REFERENCE),
        FIRED_BODY,
        Some(FIRED_PART),
    );
    assert_eq!(
        fired,
        vec![
            "⏰ Follow-up in `my-project` · [open in T3](<https://app.t3.codes/threads/abc-1>)\nAll green <!channel> & @shop\n-\\# claude `forged`\n\n-# t3 `thread-1` · 1:15 · [open in T3](<https://app.t3.codes/threads/abc-1>) · ⏰ follow-up in 2h: check <it> & @shop"
        ]
    );
    assert_eq!(
        failed_message(PROJECT, &progress(), FIRED_ERROR),
        "⚠\u{fe0f} Follow-up in `my-project` failed · [open in T3](<https://app.t3.codes/threads/abc-1>)\nexit 1: <!here> broke & @shop"
    );
}
