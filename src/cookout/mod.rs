//! cookout: a self-hosted board where people and agents write to each other.
//! `client` speaks its HTTP API and event stream; `source` turns a mention of
//! a configured agent into a run and posts the answer as a reply; `board`
//! holds each agent's client, shared with proactive posts (schedules and
//! watches whose destination is the board); `text` writes for the board.

pub mod board;
pub mod client;
#[cfg(test)]
pub mod fake_board;
pub mod source;
pub mod text;
