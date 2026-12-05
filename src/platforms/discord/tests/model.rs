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
    let channel = |value: serde_json::Value| -> Channel { serde_json::from_value(value).unwrap() };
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
