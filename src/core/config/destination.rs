//! Where a schedule or watch posts.

use anyhow::bail;

/// Where a schedule or watch posts: `channel_id` (Discord),
/// `slack_channel_id` (Slack) or `cookout_agent` with `cookout_channel`
/// (cookout), exactly one of the three.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Destination {
    Discord(u64),
    Slack(String),
    /// A channel on the cookout board, posted to by a configured agent.
    Cookout {
        agent: String,
        channel: String,
    },
}

impl std::fmt::Display for Destination {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Destination::Discord(id) => write!(f, "Discord channel {id}"),
            Destination::Slack(id) => write!(f, "Slack channel {id}"),
            Destination::Cookout { agent, channel } => {
                write!(f, "cookout channel {channel} as {agent}")
            }
        }
    }
}

/// The destination fields of a schedule or watch, as written.
#[derive(Debug, Clone, Copy, Default)]
pub struct DestinationFields<'a> {
    pub channel_id: Option<u64>,
    pub slack_channel_id: Option<&'a str>,
    pub cookout_agent: Option<&'a str>,
    pub cookout_channel: Option<&'a str>,
}

/// The destination of the config entry `what`, from its fields.
pub fn destination(what: &str, fields: DestinationFields) -> anyhow::Result<Destination> {
    let cookout = match (fields.cookout_agent, fields.cookout_channel) {
        (Some(agent), Some(channel)) => Some(Destination::Cookout {
            agent: agent.to_string(),
            channel: channel.to_string(),
        }),
        (None, None) => None,
        _ => bail!("{what} needs both `cookout_agent` and `cookout_channel`, or neither"),
    };
    let discord = fields.channel_id.map(Destination::Discord);
    let slack = fields
        .slack_channel_id
        .map(|id| Destination::Slack(id.to_string()));
    let mut given = [discord, slack, cookout].into_iter().flatten();
    match (given.next(), given.next()) {
        (Some(destination), None) => Ok(destination),
        _ => bail!(
            "{what} needs exactly one of `channel_id` (Discord), `slack_channel_id` (Slack) and \
             `cookout_agent` with `cookout_channel` (cookout)"
        ),
    }
}

/// A cookout channel name: 1 to 80 lowercase letters, digits or `-`.
pub fn valid_cookout_channel(name: &str) -> bool {
    (1..=80).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}
