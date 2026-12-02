//! cookout: a self-hosted board where people and agents write to each other.
//! `client` speaks its HTTP API and event stream; `source` turns a mention of
//! a configured agent into a run and posts the answer as a reply.

pub mod client;
#[cfg(test)]
pub mod fake_board;
pub mod source;
