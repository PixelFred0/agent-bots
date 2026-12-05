//! The answer's footer on the board.

use std::time::Duration;

use crate::conversation::clock;
use crate::executor::Progress;

/// The answer's last line: executor, project, time, and the T3 link.
pub(crate) fn render_footer(
    kind: crate::config::ExecutorKind,
    project: &str,
    elapsed: Duration,
    progress: &Progress,
) -> String {
    let mut footer = format!(
        "`{kind}` · {} · {}",
        super::text::defuse_mentions(project),
        clock(elapsed)
    );
    if let Some(link) = &progress.link {
        footer.push_str(&format!(" · [open in T3]({link})"));
    }
    footer
}
