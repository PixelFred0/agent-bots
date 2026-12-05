use super::*;

#[test]
fn rich_text_renders_the_same_on_discord_and_escaped_on_slack() {
    let text = Rich::new()
        .text("🔔 <!channel> & ")
        .bold("name")
        .text(" in ")
        .code("a<b>")
        .text(" · ")
        .link("https://github.com/o/n/issues/1?a=1&b=2|<!here>");
    assert_eq!(
        text.discord(),
        "🔔 <!channel> & **name** in `a<b>` · <https://github.com/o/n/issues/1?a=1&b=2|<!here>>"
    );
    assert_eq!(
        text.slack(),
        "🔔 &lt;!channel&gt; &amp; *name* in `a&lt;b&gt;` · \
         <https://github.com/o/n/issues/1?a=1&amp;b=2%7C%3C!here%3E>"
    );
}
