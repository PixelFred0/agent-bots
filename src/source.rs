//! Event sources turn something from the outside world (a chat mention, a
//! clock, later a webhook) into executor jobs, and report the result back
//! where it came from.

use async_trait::async_trait;

#[async_trait]
pub trait Source: Send {
    /// Short name for logs.
    fn name(&self) -> &'static str;

    /// Receives events until the source stops or fails. Each accepted event is
    /// handed to an executor and its outcome reported back to the origin.
    async fn run(self: Box<Self>) -> anyhow::Result<()>;
}
