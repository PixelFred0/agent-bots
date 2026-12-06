//! A poster that records what it posts, and a timestamp parser, for the
//! polling sources' tests.

use std::sync::Mutex;

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use crate::core::config::Destination;
use crate::core::poll::Poster;
use crate::core::proactive::Message;

pub fn utc(text: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(text)
        .unwrap()
        .with_timezone(&Utc)
}

/// Records every posted message as each platform renders it: Discord posts
/// as their text, Slack and cookout posts as their parts.
#[derive(Default)]
pub struct RecordingPoster {
    pub posts: Mutex<Vec<(u64, String)>>,
    pub slack_posts: Mutex<Vec<(String, Vec<String>)>>,
    /// cookout posts as agent, channel and parts.
    pub cookout_posts: Mutex<Vec<(String, String, Vec<String>)>>,
}

#[async_trait]
impl Poster for RecordingPoster {
    async fn post(&self, destination: &Destination, _label: &str, message: &Message) {
        match destination {
            Destination::Discord(id) => self
                .posts
                .lock()
                .unwrap()
                .push((*id, super::proactive::discord(message))),
            Destination::Slack(id) => self
                .slack_posts
                .lock()
                .unwrap()
                .push((id.clone(), super::proactive::slack(message))),
            Destination::Cookout { agent, channel } => self.cookout_posts.lock().unwrap().push((
                agent.clone(),
                channel.clone(),
                super::proactive::cookout(message),
            )),
        }
    }
}
