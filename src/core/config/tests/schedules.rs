//! `[[schedules]]`.

use super::*;

fn with_schedule(body: &str) -> String {
    format!("{}\n[[schedules]]\n{body}\n", sample())
}

#[cfg(feature = "discord")]
#[test]
fn parses_schedules() {
    let text = with_schedule(
        "name = \"morning\"\nchannel_id = 1001\nat = \"08:00\"\nweekdays = [\"mon\", \"fri\"]\nprompt = \"check CI\"",
    ) + "\n[[schedules]]\nname = \"pulse\"\nchannel_id = 1002\nevery_minutes = 30\nquiet_hours = \"22:00-07:00\"\nprompt = \"look\"\n";
    let config = Config::parse(&text).unwrap();
    assert_eq!(config.schedules.len(), 2);
    assert_eq!(config.schedules[0].name, "morning");
    assert_eq!(config.schedules[1].target, Destination::Discord(1002));
}

#[cfg(feature = "discord")]
#[test]
fn no_schedules_is_fine() {
    assert!(Config::parse(&sample()).unwrap().schedules.is_empty());
}

#[cfg(feature = "discord")]
#[test]
fn rejects_schedule_for_an_unconfigured_channel() {
    let text = with_schedule("name = \"m\"\nchannel_id = 9999\nat = \"08:00\"\nprompt = \"x\"");
    let err = Config::parse(&text).unwrap_err().to_string();
    assert!(err.contains("not listed under discord.channels"), "{err}");
}

#[cfg(feature = "discord")]
#[test]
fn rejects_duplicate_schedule_names() {
    let one = "name = \"m\"\nchannel_id = 1001\nat = \"08:00\"\nprompt = \"x\"";
    let text = with_schedule(one) + "\n[[schedules]]\n" + one + "\n";
    let err = Config::parse(&text).unwrap_err().to_string();
    assert!(err.contains("twice"), "{err}");
}

#[test]
fn rejects_malformed_schedules() {
    for (body, why) in [
        ("name = \"m\"\nchannel_id = 1001\nprompt = \"x\"", "no time"),
        (
            "name = \"m\"\nchannel_id = 1001\nat = \"08:00\"\nevery_minutes = 5\nprompt = \"x\"",
            "two times",
        ),
        (
            "name = \"m\"\nchannel_id = 1001\nat = \"25:00\"\nprompt = \"x\"",
            "bad time",
        ),
        (
            "name = \"--help\"\nchannel_id = 1001\nat = \"08:00\"\nprompt = \"x\"",
            "name like a flag",
        ),
        (
            "name = \"m\"\nchannel_id = 1001\nat = \"08:00\"\nprompt = \"x\"\ncron = \"* * * * *\"",
            "unknown key",
        ),
    ] {
        assert!(Config::parse(&with_schedule(body)).is_err(), "{why}");
    }
}
