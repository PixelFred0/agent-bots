//! The few Discord objects the bot reads, as minimal serde structs: only the
//! fields the code uses, every other field ignored, so a field Discord adds
//! cannot break parsing. Ids are snowflakes, sent as strings
//! (<https://discord.com/developers/docs/reference#snowflakes>).
//!
//! Fields that only matter by their presence (`webhook_id`, `interaction`,
//! ...) are read as [`IgnoredAny`]: any value at all counts, so a message
//! whose shape changes there is still treated as not typed by a person.

use std::ops::BitOr;

use serde::de::{self, IgnoredAny};
use serde::{Deserialize, Deserializer};

/// A snowflake as a string (as Discord sends it) or a number.
fn snowflake<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Raw<'a> {
        Number(u64),
        Text(&'a str),
        Owned(String),
    }
    match Raw::deserialize(deserializer)? {
        Raw::Number(id) => Ok(id),
        Raw::Text(text) => text.parse().map_err(de::Error::custom),
        Raw::Owned(text) => text.parse().map_err(de::Error::custom),
    }
}

fn optional_snowflake<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    #[derive(Deserialize)]
    struct Wrap(#[serde(deserialize_with = "snowflake")] u64);
    Ok(Option::<Wrap>::deserialize(deserializer)?.map(|Wrap(id)| id))
}

/// Gateway intents, a bit set
/// (<https://discord.com/developers/docs/events/gateway#gateway-intents>).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GatewayIntents(u64);

impl GatewayIntents {
    pub const GUILDS: Self = Self(1 << 0);
    pub const GUILD_MESSAGES: Self = Self(1 << 9);
    /// Privileged: needs the switch in the Developer Portal.
    pub const MESSAGE_CONTENT: Self = Self(1 << 15);

    pub fn bits(self) -> u64 {
        self.0
    }

    pub fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }
}

impl BitOr for GatewayIntents {
    type Output = Self;
    fn bitor(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct User {
    #[serde(deserialize_with = "snowflake")]
    pub id: u64,
    #[serde(default)]
    pub username: String,
    /// Absent for people.
    #[serde(default)]
    pub bot: bool,
}

/// A message's `type`; only the ones the code or its tests name are listed
/// (<https://discord.com/developers/docs/resources/message#message-object-message-types>).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(from = "u8")]
pub enum MessageType {
    Regular,
    PinsAdd,
    MemberJoin,
    ThreadCreated,
    InlineReply,
    Other(u8),
}

impl From<u8> for MessageType {
    fn from(kind: u8) -> Self {
        match kind {
            0 => Self::Regular,
            6 => Self::PinsAdd,
            7 => Self::MemberJoin,
            18 => Self::ThreadCreated,
            19 => Self::InlineReply,
            other => Self::Other(other),
        }
    }
}

/// A message's `flags`
/// (<https://discord.com/developers/docs/resources/message#message-object-message-flags>).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub struct MessageFlags(u64);

impl MessageFlags {
    /// Published to a channel that follows an announcement channel.
    pub const IS_CROSSPOST: Self = Self(1 << 1);

    pub fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }
}

/// A message reference's `type`, `DEFAULT` when absent
/// (<https://discord.com/developers/docs/resources/message#message-reference-types>).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(from = "u8")]
pub enum MessageReferenceKind {
    #[default]
    Default,
    Forward,
    Other(u8),
}

impl From<u8> for MessageReferenceKind {
    fn from(kind: u8) -> Self {
        match kind {
            0 => Self::Default,
            1 => Self::Forward,
            other => Self::Other(other),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct MessageReference {
    #[serde(rename = "type", default)]
    pub kind: MessageReferenceKind,
}

/// A message, as `MESSAGE_CREATE` and the REST API send it
/// (<https://discord.com/developers/docs/resources/message#message-object>).
#[derive(Debug, Clone, Deserialize)]
pub struct Message {
    #[serde(deserialize_with = "snowflake")]
    pub id: u64,
    #[serde(deserialize_with = "snowflake")]
    pub channel_id: u64,
    /// Sent in gateway events for guild messages; echoed in a reply's
    /// reference.
    #[serde(default, deserialize_with = "optional_snowflake")]
    pub guild_id: Option<u64>,
    pub author: User,
    #[serde(default)]
    pub content: String,
    /// Required: a message whose type is unknown is never read as ordinary.
    #[serde(rename = "type")]
    pub kind: MessageType,
    #[serde(default)]
    pub mentions: Vec<User>,
    #[serde(default)]
    pub flags: Option<MessageFlags>,
    #[serde(default)]
    pub webhook_id: Option<IgnoredAny>,
    #[serde(default)]
    pub application_id: Option<IgnoredAny>,
    #[serde(default)]
    pub interaction_metadata: Option<IgnoredAny>,
    /// Deprecated by Discord, still sent on older messages.
    #[serde(default)]
    pub interaction: Option<IgnoredAny>,
    #[serde(default)]
    pub message_reference: Option<MessageReference>,
    #[serde(default)]
    pub message_snapshots: Option<Vec<IgnoredAny>>,
    #[serde(default)]
    pub referenced_message: Option<Box<Message>>,
}

/// A channel's `type`; only the ones the code names are listed
/// (<https://discord.com/developers/docs/resources/channel#channel-object-channel-types>).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(from = "u8")]
pub enum ChannelType {
    Text,
    Private,
    Voice,
    GroupDm,
    Category,
    News,
    NewsThread,
    PublicThread,
    PrivateThread,
    Stage,
    Directory,
    Forum,
    Other(u8),
}

impl From<u8> for ChannelType {
    fn from(kind: u8) -> Self {
        match kind {
            0 => Self::Text,
            1 => Self::Private,
            2 => Self::Voice,
            3 => Self::GroupDm,
            4 => Self::Category,
            5 => Self::News,
            10 => Self::NewsThread,
            11 => Self::PublicThread,
            12 => Self::PrivateThread,
            13 => Self::Stage,
            14 => Self::Directory,
            15 => Self::Forum,
            other => Self::Other(other),
        }
    }
}

/// A channel as the REST API sends it.
#[derive(Debug, Clone, Deserialize)]
pub struct Channel {
    #[serde(deserialize_with = "snowflake")]
    pub id: u64,
    #[serde(rename = "type")]
    pub kind: ChannelType,
    #[serde(default, deserialize_with = "optional_snowflake")]
    pub guild_id: Option<u64>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default, deserialize_with = "optional_snowflake")]
    pub parent_id: Option<u64>,
}

/// A channel in a server.
#[derive(Debug, Clone)]
pub struct GuildChannel {
    pub id: u64,
    pub kind: ChannelType,
    pub guild_id: u64,
    pub name: String,
    /// A thread's channel, or a channel's category.
    pub parent_id: Option<u64>,
}

impl Channel {
    /// The channel when it belongs to a server: one of the server channel
    /// types, with its server's id. Direct messages and types this code does
    /// not know are not.
    pub fn guild(self) -> Option<GuildChannel> {
        let server_kind = matches!(
            self.kind,
            ChannelType::Text
                | ChannelType::Voice
                | ChannelType::Category
                | ChannelType::News
                | ChannelType::NewsThread
                | ChannelType::PublicThread
                | ChannelType::PrivateThread
                | ChannelType::Stage
                | ChannelType::Directory
                | ChannelType::Forum
        );
        Some(GuildChannel {
            id: self.id,
            kind: self.kind,
            guild_id: self.guild_id.filter(|_| server_kind)?,
            name: self.name.unwrap_or_default(),
            parent_id: self.parent_id,
        })
    }
}

/// The `READY` dispatch: who the bot is and how to resume
/// (<https://discord.com/developers/docs/events/gateway-events#ready>).
#[derive(Debug, Clone, Deserialize)]
pub struct Ready {
    pub user: User,
    pub session_id: String,
    pub resume_gateway_url: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_parse_from_strings_and_numbers_and_unknown_fields_are_ignored() {
        let message: Message = serde_json::from_value(serde_json::json!({
            "id": "334385199974967042",
            "channel_id": 290926798999357250u64,
            "author": {"id": "1", "username": "Mason", "global_name": "new field"},
            "type": 0,
            "a_field_discord_adds_later": {"nested": [1, 2, 3]},
        }))
        .unwrap();
        assert_eq!(message.id, 334385199974967042);
        assert_eq!(message.channel_id, 290926798999357250);
        assert_eq!(message.author.id, 1);
        assert!(!message.author.bot);
        assert_eq!(message.kind, MessageType::Regular);
        assert_eq!(message.content, "");
        assert!(message.guild_id.is_none() && message.referenced_message.is_none());
    }

    #[test]
    fn a_message_without_a_type_or_author_does_not_parse() {
        for missing in ["type", "author", "id", "channel_id"] {
            let mut value = serde_json::json!({
                "id": "2", "channel_id": "3", "author": {"id": "1"}, "type": 0,
            });
            value.as_object_mut().unwrap().remove(missing);
            assert!(
                serde_json::from_value::<Message>(value).is_err(),
                "{missing}"
            );
        }
    }

    #[test]
    fn presence_only_fields_count_whatever_their_shape_and_null_is_absent() {
        let message: Message = serde_json::from_value(serde_json::json!({
            "id": "2", "channel_id": "3", "author": {"id": "1"}, "type": 99,
            "webhook_id": {"unexpected": true},
            "application_id": null,
            "message_snapshots": null,
        }))
        .unwrap();
        assert!(message.webhook_id.is_some());
        assert!(message.application_id.is_none());
        assert!(message.message_snapshots.is_none());
        assert_eq!(message.kind, MessageType::Other(99));
    }

    #[test]
    fn only_server_channels_with_a_server_id_are_guild_channels() {
        let channel =
            |value: serde_json::Value| -> Channel { serde_json::from_value(value).unwrap() };
        let thread = channel(serde_json::json!({
            "id": "5", "type": 11, "guild_id": "7", "name": "post", "parent_id": "6",
        }))
        .guild()
        .unwrap();
        assert_eq!(
            (thread.kind, thread.guild_id, thread.parent_id),
            (ChannelType::PublicThread, 7, Some(6))
        );
        assert!(
            channel(serde_json::json!({"id": "5", "type": 1}))
                .guild()
                .is_none()
        );
        assert!(
            channel(serde_json::json!({"id": "5", "type": 0}))
                .guild()
                .is_none()
        );
        assert!(
            channel(serde_json::json!({"id": "5", "type": 16, "guild_id": "7"}))
                .guild()
                .is_none()
        );
    }

    #[test]
    fn intents_combine_and_contain() {
        let base = GatewayIntents::GUILDS | GatewayIntents::GUILD_MESSAGES;
        assert_eq!(base.bits(), 513);
        assert!(!base.contains(GatewayIntents::MESSAGE_CONTENT));
        assert!((base | GatewayIntents::MESSAGE_CONTENT).contains(GatewayIntents::MESSAGE_CONTENT));
        assert_eq!((base | GatewayIntents::MESSAGE_CONTENT).bits(), 33281);
    }
}
