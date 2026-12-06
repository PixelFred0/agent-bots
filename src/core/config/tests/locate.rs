//! Errors name a place, never a value.

use super::*;

#[cfg(all(
    feature = "discord",
    feature = "slack",
    feature = "cookout",
    feature = "github",
    feature = "sentry",
    feature = "posthog",
    feature = "mailbox"
))]
#[test]
fn no_error_quotes_a_value_from_the_file() {
    const TOKEN: &str = "xoxb-0000000000-SECRETVALUE";
    const NUMBER: &str = "987654321987";
    // The token as TOML strings that try to break out of a sanitizer.
    let tokens = [
        format!("\"{TOKEN}\""),
        format!("\"`{TOKEN}`\""),
        format!("\"`…`{TOKEN}`…`\""),
        format!("'{TOKEN}'"),
        format!("\"'{TOKEN}'\""),
        format!("\"\\\"{TOKEN}\\\"\""),
        format!("\"{TOKEN}\\nx\""),
        format!("\"\"\"\n{TOKEN}\n\"\"\""),
    ];
    let text = full_config();
    Config::parse(&text).unwrap();
    let mut tried = 0;
    let mut failed = 0;
    for (n, line) in text.lines().enumerate() {
        let Some((key, value)) = line.split_once(" = ") else {
            continue;
        };
        let mut values = Vec::new();
        for token in &tokens {
            // Each string literal on the line, then the whole value.
            for literal in value.split('"').skip(1).step_by(2) {
                values.push(value.replacen(&format!("\"{literal}\""), token, 1));
            }
            values.push(token.clone());
        }
        // A recognisable number in place of every number.
        let numbers: Vec<&str> = value
            .split(|c: char| !c.is_ascii_digit())
            .filter(|part| !part.is_empty())
            .collect();
        for number in numbers {
            values.push(value.replacen(number, NUMBER, 1));
        }
        values.push(NUMBER.to_string());
        for value in values {
            let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
            lines[n] = format!("{key} = {value}");
            tried += 1;
            if let Err(err) = Config::parse(&lines.join("\n")) {
                failed += 1;
                let err = format!("{err:#} {err:?}");
                assert!(
                    !err.contains("SECRET") && !err.contains(NUMBER),
                    "line {}: {err}",
                    n + 1
                );
                // A line is named: the key's own, its table's header, or
                // that of an entry referring to the changed value.
                assert!(err.contains("line "), "line {}: {err}", n + 1);
            }
        }
    }
    assert!(
        tried > 500 && failed > 300,
        "{tried} tried, {failed} failed"
    );
}

#[cfg(all(
    feature = "discord",
    feature = "slack",
    feature = "cookout",
    feature = "github",
    feature = "sentry",
    feature = "posthog",
    feature = "mailbox"
))]
#[test]
fn errors_name_table_key_and_line() {
    let text = full_config().replace("repo = \"owner/name\"", "repo = \"nope\"");
    let err = Config::parse(&text).unwrap_err().to_string();
    assert!(err.starts_with("github.watch[0].repo (line "), "{err}");
    let text = full_config().replace("executor = \"claude\"", "executor = \"cluade\"");
    let err = Config::parse(&text).unwrap_err().to_string();
    assert!(
        err.ends_with(
            ", discord.channels.executor: not one of the allowed values; accepted: `t3` or `claude`"
        ),
        "{err}"
    );
}

#[cfg(all(feature = "discord", feature = "slack"))]
#[test]
fn config_errors_name_the_key_and_line_but_never_the_value() {
    let secret = "xoxb-0000-EXAMPLE-SECRET";
    for body in [
        format!("[slack]\nbot_token = \"{secret}\""),
        format!("[slack]\nallowed_user_ids = \"{secret}\""),
        format!("[slack]\nallowed_user_ids = [\"{secret}\"]"),
        format!("[slack]\nteam_id = \"{secret}\""),
        format!("[slack]\n{}", slack_channel(secret, "")),
        format!("[discord]\ntoken = \"{secret}\""),
        format!("[sentry]\nauth_token = \"{secret}\""),
        format!("[github]\ntoken = \"{secret}\""),
        format!("token = \"{secret}\" junk"),
    ] {
        let err = Config::parse(&with_slack(&body)).unwrap_err();
        let text = format!("{err:#} {err:?}");
        assert!(!text.contains("SECRET"), "{text}");
    }
    let err = Config::parse(&with_slack("[slack]\nbot_token = \"x\"")).unwrap_err();
    let text = format!("{err:#}");
    // An unknown key's name is text from the file: only its line is named.
    assert!(
        text.contains("[slack]: unknown key") && text.contains("line "),
        "{text}"
    );
}
