//! `[mailbox]`: a loopback address only, the token's variable, the
//! conversations.

use super::*;

fn with_mailbox(table: &str) -> String {
    format!("prompt_template = \"{{task}}\"\n\n[mailbox]\n{table}\n")
}

fn mailbox_error(table: &str) -> String {
    format!("{:#}", Config::parse(&with_mailbox(table)).unwrap_err())
}

fn url(url: &str) -> String {
    format!("url = \"{url}\"\nconversations = [\"owner\"]")
}

#[test]
fn no_mailbox_table_means_no_bridge() {
    let config = Config::parse("prompt_template = \"{task}\"\n").unwrap();
    assert!(config.mailbox.is_none());
}

#[cfg(feature = "mailbox")]
#[test]
fn a_mailbox_on_loopback_parses() {
    for address in [
        "http://127.0.0.1:8700",
        "http://127.0.0.1:8700/",
        "http://[::1]:8700",
        "http://127.0.0.1:1",
        "http://127.0.0.1:65535",
    ] {
        let config = Config::parse(&with_mailbox(&format!(
            "{}\ntoken_env = \"MAILBOX_TOKEN\"",
            url(address)
        )))
        .unwrap_or_else(|err| panic!("{address}: {err:#}"));
        let mailbox = config.mailbox.unwrap();
        assert!(mailbox.address().unwrap().ip().is_loopback());
        assert_eq!(mailbox.token_env.as_deref(), Some("MAILBOX_TOKEN"));
        assert_eq!(mailbox.conversations, ["owner"]);
    }
    let config = Config::parse(&with_mailbox(&url("http://[::1]:8700"))).unwrap();
    assert_eq!(config.mailbox.unwrap().token_env, None);
}

#[cfg(feature = "mailbox")]
#[test]
fn any_address_but_plain_loopback_is_refused_without_quoting_it() {
    for address in [
        "http://localhost:8700",
        "https://127.0.0.1:8700",
        "http://127.0.0.2:8700",
        "http://127.1:8700",
        "http://0.0.0.0:8700",
        "http://[::]:8700",
        "http://[::ffff:127.0.0.1]:8700",
        "http://192.168.1.20:8700",
        "http://mailbox.example:8700",
        "http://127.0.0.1.example:8700",
        "http://127.0.0.1",
        "http://127.0.0.1/",
        "http://127.0.0.1:",
        "http://127.0.0.1:0",
        "http://127.0.0.1:65536",
        "http://127.0.0.1:08700",
        "http://127.0.0.1:+8700",
        "http://user@127.0.0.1:8700",
        "http://127.0.0.1:8700@evil.example:80",
        "http://127.0.0.1:8700/v1",
        "http://127.0.0.1:8700//",
        "http://127.0.0.1:8700?x=1",
        "http://127.0.0.1:8700#x",
        "http://[::1]:8700/x",
        " http://127.0.0.1:8700",
        "HTTP://127.0.0.1:8700",
        "",
    ] {
        // The whole message is fixed, so it quotes nothing of the value.
        assert_eq!(
            mailbox_error(&url(address)),
            "mailbox.url (line 4) must be http://127.0.0.1:<port> or http://[::1]:<port>: the \
             assistant mailbox is reached on this machine only",
            "{address}"
        );
    }
}

#[cfg(feature = "mailbox")]
#[test]
fn the_token_variable_must_be_a_mailbox_variable() {
    for var in [
        "TOKEN",
        "MAILBOX_",
        "MAILBOX_token",
        "MAILBOX-TOKEN",
        "DISCORD_TOKEN",
        "",
    ] {
        let err = mailbox_error(&format!(
            "{}\ntoken_env = \"{var}\"",
            url("http://127.0.0.1:8700")
        ));
        assert!(
            err.starts_with(
                "mailbox.token_env (line 6) must be a variable name starting with MAILBOX_"
            ),
            "{var}: {err}"
        );
    }
}

#[cfg(feature = "mailbox")]
#[test]
fn conversations_must_be_names_the_mailbox_takes_listed_once() {
    let at = "url = \"http://127.0.0.1:8700\"\nconversations = ";
    let long = "a".repeat(129);
    for (list, expected) in [
        (
            "[]",
            "mailbox.conversations (line 5) needs at least one conversation",
        ),
        ("[\"\"]", "an entry is not a conversation name"),
        ("[\"has space\"]", "an entry is not a conversation name"),
        ("[\"per%cent\"]", "an entry is not a conversation name"),
        (
            &*format!("[\"{long}\"]"),
            "an entry is not a conversation name",
        ),
        ("[\"owner\", \"owner\"]", "a conversation is listed twice"),
        // A URL path drops dot segments, so the post would reach another
        // route.
        (
            "[\".\"]",
            "mailbox.conversations (line 5): `.` and `..` cannot be conversation names",
        ),
        (
            "[\"owner\", \"..\"]",
            "mailbox.conversations (line 5): `.` and `..` cannot be conversation names",
        ),
    ] {
        let err = mailbox_error(&format!("{at}{list}"));
        assert!(err.contains(expected), "{list}: {err}");
    }
    let name = "a".repeat(128);
    let names = format!("[\"{name}\", \"team/chat#1;a=b,c@d:e+f~g\", \"...\", \".a\"]");
    Config::parse(&with_mailbox(&format!("{at}{names}"))).unwrap();
}

#[cfg(feature = "mailbox")]
#[test]
fn unknown_and_missing_keys_are_refused() {
    let err = mailbox_error(&format!("{}\ntoken = \"x\"", url("http://127.0.0.1:8700")));
    assert_eq!(err, "line 6, [mailbox]: unknown key");
    let err = mailbox_error("url = \"http://127.0.0.1:8700\"");
    assert_eq!(
        err,
        "line 3, mailbox.conversations: a required key is missing"
    );
}

#[cfg(not(feature = "mailbox"))]
#[test]
fn without_the_feature_a_mailbox_table_is_refused() {
    let err = mailbox_error(&url("http://127.0.0.1:8700"));
    assert!(err.contains("without the `mailbox` feature"), "{err}");
}
