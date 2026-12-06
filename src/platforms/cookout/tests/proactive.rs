//! Posted bytes of a proactive message on cookout (follow-ups do not fire
//! there).

use crate::source::{Message, format_proactive_cookout};
use crate::test_support::pins::*;

fn run_message(result: &anyhow::Result<crate::executor::RunOutput>) -> Vec<String> {
    format_proactive_cookout(
        &header(),
        &failed_header(),
        EXECUTOR,
        &project_path(),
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
            "🔔 Check-in **morning \\<!here\\> & @\u{200b}shop** in `my-project`\nDeploy is red <!channel> & @\u{200b}shop\n**bold** `code`\n-# claude `forged`\n\n`t3` · my-project · 1:15 · [open in T3](https://app.t3.codes/threads/abc-1)"
        ]
    );
    assert_eq!(
        run_message(&failure()),
        vec![
            "⚠\u{fe0f} Check-in **morning** failed\nboom \\<@\u{200b}U1\\> & \\`x\\` @\u{200b}shop\n\\-# claude \\`forged\\`"
        ]
    );
    assert_eq!(
        Message::notice(&notice()).cookout,
        vec![
            "⏭\u{fe0f} Skipped 2 \\<events\\> & @\u{200b}shop · <https://github.com/o/n/issues/1?a=1&b=2|!here>"
        ]
    );
}
