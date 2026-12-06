//! The bot-rendered text: the status message and the answer footer.

use std::time::Duration;

use crate::core::config::ExecutorKind;
#[cfg(test)]
use crate::core::conversation::{self, Platform};
use crate::core::conversation::{clock, one_line};
use crate::executors::Progress;

pub(super) fn reference_in_link(text: &str) -> Option<String> {
    let after = text.split("app.t3.codes/threads/").nth(1)?;
    let path = after.split(['>', ')', ' ', '\n']).next()?;
    percent_decode(path.split('/').nth(1)?)
}

/// The bot-owned last line: metadata and an optional continuation reference.
pub fn render_footer(
    kind: ExecutorKind,
    elapsed: Duration,
    progress: &Progress,
    reference: Option<&str>,
) -> String {
    let from_link = progress.link.as_deref().and_then(reference_in_link);
    let reference = reference.or(from_link.as_deref());
    let mut footer = format!("-# {kind}");
    if let Some(reference) = reference {
        footer.push_str(&format!(" `{reference}`"));
    }
    footer.push_str(&format!(" · {}", clock(elapsed)));
    if let Some(link) = &progress.link {
        footer.push_str(&format!(" · [open in T3](<{link}>)"));
    }
    footer
}

fn percent_decode(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = std::str::from_utf8(bytes.get(i + 1..i + 3)?).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// The status message shown while a run is going and after it ends.
///
/// The start time is a Discord timestamp (`<t:…:R>`), which every client keeps
/// current on its own, so the message only needs editing when progress changes.
pub fn render_status(
    executor: ExecutorKind,
    project: &str,
    started_unix: u64,
    elapsed: Duration,
    progress: &Progress,
    outcome: Option<bool>,
) -> String {
    let mut text = match outcome {
        None if progress.waiting_for_input => format!(
            "⏸️ `{executor}` in `{project}` is waiting for you: answer in T3 Code · started <t:{started_unix}:R>"
        ),
        None => format!("⏳ `{executor}` is working in `{project}` · started <t:{started_unix}:R>"),
        Some(true) => format!(
            "✅ `{executor}` finished in `{project}` after {}",
            clock(elapsed)
        ),
        Some(false) => format!(
            "❌ `{executor}` failed in `{project}` after {}",
            clock(elapsed)
        ),
    };
    if let Some(link) = &progress.link {
        text.push_str(&format!(" · [open in T3](<{link}>)"));
    }
    if outcome.is_none()
        && let Some(latest) = progress
            .latest
            .as_deref()
            .map(one_line)
            .filter(|l| !l.is_empty())
    {
        text.push_str("\n> ");
        text.push_str(&latest);
    }
    text
}

#[cfg(test)]
fn title_for(task: &str) -> String {
    conversation::title_for(Platform::DISCORD, task)
}

#[cfg(test)]
#[path = "tests/render.rs"]
mod tests;
