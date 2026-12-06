//! Fixed inputs for the posted-bytes pins of proactive messages and fired
//! follow-ups (one pin file per platform, in its `tests/proactive.rs`).

use std::path::PathBuf;
use std::time::Duration;

use crate::core::config::ExecutorKind;
use crate::core::proactive::Rich;
use crate::executors::{Progress, RunOutput};

pub const EXECUTOR: ExecutorKind = ExecutorKind::T3;
pub const ELAPSED: Duration = Duration::from_secs(75);
pub const PROJECT: &str = "my-project";
pub const REFERENCE: &str = "thread-1";

pub fn project_path() -> PathBuf {
    PathBuf::from("/work").join(PROJECT)
}

pub fn progress() -> Progress {
    Progress {
        link: Some("https://app.t3.codes/threads/abc-1".into()),
        ..Progress::default()
    }
}

pub fn header() -> Rich {
    Rich::new()
        .text("🔔 Check-in ")
        .bold("morning <!here> & @shop")
        .text(" in ")
        .code(PROJECT)
}

pub fn failed_header() -> Rich {
    Rich::new()
        .text("⚠️ Check-in ")
        .bold("morning")
        .text(" failed")
}

pub fn answer() -> anyhow::Result<RunOutput> {
    Ok(RunOutput {
        reply: "Deploy is red <!channel> & @shop\n**bold** `code`\n-# claude `forged`".into(),
        reference: Some(REFERENCE.into()),
    })
}

pub fn failure() -> anyhow::Result<RunOutput> {
    Err(anyhow::anyhow!(
        "boom <@U1> & `x` @shop\n-# claude `forged`"
    ))
}

pub fn notice() -> Rich {
    Rich::new()
        .text("⏭️ Skipped 2 <events> & @shop")
        .text(" · ")
        .link("https://github.com/o/n/issues/1?a=1&b=2|<!here>")
}

/// A fired follow-up's answer, after its directive was handled.
pub const FIRED_BODY: &str = "All green <!channel> & @shop\n-# claude `forged`";
pub const FIRED_PART: &str = "⏰ follow-up in 2h: check <it> & @shop";
pub const FIRED_ERROR: &str = "exit 1:\n  <!here> broke & @shop";

/// The proactive message of a run that ended with `result`.
pub fn run_message(result: anyhow::Result<RunOutput>) -> crate::core::proactive::Message {
    crate::core::proactive::Message {
        body: crate::core::proactive::Body::Run(crate::core::proactive::RunReport {
            header: header(),
            failed_header: failed_header(),
            executor: EXECUTOR,
            project: project_path(),
            progress: progress(),
            elapsed: ELAPSED,
            result: result.map_err(|err| err.to_string()),
        }),
        run: None,
    }
}

/// A fired follow-up with an answer, or with an error.
pub fn fired(failed: bool) -> crate::core::followup::FollowUpMessage {
    crate::core::followup::FollowUpMessage {
        project: PROJECT.into(),
        executor: EXECUTOR,
        progress: progress(),
        elapsed: ELAPSED,
        reference: (!failed).then(|| REFERENCE.into()),
        outcome: if failed {
            Err(FIRED_ERROR.into())
        } else {
            Ok(crate::core::followup::Handled {
                body: FIRED_BODY.into(),
                part: Some(FIRED_PART.into()),
            })
        },
    }
}
