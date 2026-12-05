use super::*;

fn mentions(text: &str) -> Vec<String> {
    board_mentions(text)
}

#[test]
fn outside_text_mentions_nobody() {
    let hostile = "ping @bob and @owner/shop, (@carol) mail a@b.c `@dave` **@eve**";
    assert_eq!(
        mentions(hostile),
        ["bob", "owner/shop", "carol", "dave", "eve"]
    );
    for rendered in [
        defuse_mentions(hostile),
        plain(hostile),
        code(hostile),
        link("https://example.com/@bob"),
    ] {
        assert!(mentions(&rendered).is_empty(), "{rendered}");
    }
    // It still reads the same.
    assert_eq!(defuse_mentions("@bob").replace(MENTION_BREAK, ""), "@bob");
    assert_eq!(defuse_mentions("a @ b, x@"), "a @ b, x@");
}

#[test]
fn links_keep_their_target_and_mention_nobody() {
    let answer = "See [the package](https://www.npmjs.com/package/@scope/x), \
                  <https://example.com/@bob> and https://git:pw@host/@carol then @dave";
    let rendered = defuse_mentions(answer);
    assert_eq!(
        rendered,
        "See [the package](https://www.npmjs.com/package/%40scope/x), \
         <https://example.com/%40bob> and https://git:pw%40host/%40carol then @\u{200B}dave"
    );
    assert!(mentions(&rendered).is_empty(), "{rendered}");
}

#[test]
fn a_split_url_does_not_start_a_part_with_a_mention() {
    let answer = format!("https://{}@bob", "a".repeat(MAX_TEXT_CHARS - 8));
    let parts = split(&defuse_mentions(&answer), Some("footer"));
    assert!(parts.len() >= 2);
    for part in &parts {
        assert!(mentions(part).is_empty(), "{part}");
    }
}

#[test]
fn plain_text_cannot_add_markdown() {
    assert_eq!(
        plain("**x** [a](b) <img> # h-i"),
        "\\*\\*x\\*\\* \\[a\\](b) \\<img\\> # h-i"
    );
    assert_eq!(plain("# h\n- item\n  + x"), "\\# h\n\\- item\n  \\+ x");
    assert_eq!(code("a`b"), "``a`b``");
    assert_eq!(code("`a"), "`` `a ``");
    assert_eq!(link("https://x/<y>"), "<https://x/y>");
}

#[test]
fn long_text_is_split_under_the_limit_with_the_footer_last() {
    let text = "word ".repeat(20_000);
    let parts = split(&text, Some("footer"));
    assert!(parts.len() >= 3);
    assert!(parts.iter().all(|p| p.chars().count() <= MAX_TEXT_CHARS));
    assert!(parts.last().unwrap().ends_with("\n\nfooter"));
    assert_eq!(split("short", None), ["short"]);
}
