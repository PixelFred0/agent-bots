//! Stands in for `claude -p --output-format json` while `budgets` measures the
//! bot: reads the prompt, answers at once, and writes how long it took itself
//! (nanoseconds) to `agent-nanos` in its working folder, the project, so the
//! measurement can take the agent's own time out.

use std::io::{self, Write};
use std::time::Instant;

fn main() -> io::Result<()> {
    let started = Instant::now();
    io::copy(&mut io::stdin().lock(), &mut io::sink())?;
    io::stdout().write_all(
        br#"{"type":"result","subtype":"success","is_error":false,"result":"done","session_id":"budgets-session"}"#,
    )?;
    let nanos = started.elapsed().as_nanos();
    std::fs::write("agent-nanos.tmp", nanos.to_string())?;
    std::fs::rename("agent-nanos.tmp", "agent-nanos")
}
