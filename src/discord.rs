//! Discord source: a gateway bot that turns an @mention from an allowed user in
//! a configured channel into a job, and replies with the agent's answer.

use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use serenity::Client;
use serenity::all::{
    Context as Ctx, CreateAllowedMentions, CreateMessage, EventHandler, GatewayIntents, Message,
    Ready, UserId,
};

use crate::config::{ChannelRoute, Config, DiscordConfig};
use crate::executor::{Executors, Job};
use crate::source::Source;

/// Discord rejects messages longer than this many characters.
pub const MESSAGE_LIMIT: usize = 2000;

/// `GUILD_MESSAGES` delivers message events; Discord fills in `content` for
/// messages that mention the bot without the privileged `MESSAGE_CONTENT` intent.
fn intents() -> GatewayIntents {
    GatewayIntents::GUILDS | GatewayIntents::GUILD_MESSAGES
}

pub struct DiscordSource {
    token: String,
    config: Arc<Config>,
    executors: Arc<Executors>,
}

impl DiscordSource {
    pub fn new(token: String, config: Arc<Config>, executors: Arc<Executors>) -> Self {
        Self {
            token,
            config,
            executors,
        }
    }
}

#[async_trait]
impl Source for DiscordSource {
    fn name(&self) -> &'static str {
        "discord"
    }

    async fn run(self: Box<Self>) -> anyhow::Result<()> {
        let handler = Handler {
            config: self.config,
            executors: self.executors,
            bot_id: OnceLock::new(),
        };
        let mut client = Client::builder(&self.token, intents())
            .event_handler(handler)
            .await?;
        client.start().await?;
        Ok(())
    }
}

struct Handler {
    config: Arc<Config>,
    executors: Arc<Executors>,
    bot_id: OnceLock<UserId>,
}

#[async_trait]
impl EventHandler for Handler {
    async fn ready(&self, _ctx: Ctx, ready: Ready) {
        let _ = self.bot_id.set(ready.user.id);
        eprintln!(
            "discord: connected as {} ({}), watching {} channel(s)",
            ready.user.name,
            ready.user.id,
            self.config.discord.channels.len()
        );
    }

    async fn message(&self, ctx: Ctx, msg: Message) {
        let Some(bot_id) = self.bot_id.get().copied() else {
            return;
        };
        let mentions_bot = msg.mentions.iter().any(|user| user.id == bot_id);
        let Some(route) = route_for(
            &self.config.discord,
            msg.author.id.get(),
            msg.author.bot,
            msg.channel_id.get(),
            mentions_bot,
        ) else {
            return;
        };

        let task = strip_mention(&msg.content, bot_id.get());
        if task.is_empty() {
            reply(
                &ctx,
                &msg,
                "Mention me together with a task, for example: `@bot fix the failing test`.",
            )
            .await;
            return;
        }
        let Some(executor) = self.executors.get(&route.executor).cloned() else {
            reply(
                &ctx,
                &msg,
                &format!("No `{}` executor is available.", route.executor),
            )
            .await;
            return;
        };

        let job = Job {
            project: route.project.clone(),
            prompt: self.config.render_prompt(&task),
            title: title_for(&task),
            worktree: route.worktree.clone(),
        };
        let project_name = job
            .project
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| job.project.display().to_string());

        eprintln!(
            "discord: user {} in channel {}: running {} in {}",
            msg.author.id,
            msg.channel_id,
            route.executor,
            job.project.display()
        );
        reply(
            &ctx,
            &msg,
            &format!(
                "Started: `{}` is working in `{project_name}`.",
                route.executor
            ),
        )
        .await;

        let _typing = msg.channel_id.start_typing(&ctx.http);
        let answer = match executor.run(&job).await {
            Ok(out) => {
                let reply = if out.reply.trim().is_empty() {
                    "(the agent gave no answer)".into()
                } else {
                    out.reply
                };
                match out.reference {
                    Some(reference) => format!("{reply}\n\n-# {} `{reference}`", route.executor),
                    None => reply,
                }
            }
            Err(err) => {
                eprintln!("discord: run failed: {err:#}");
                format!("The run failed: {err}")
            }
        };
        reply(&ctx, &msg, &answer).await;
    }
}

/// Posts `text` as replies to `msg`, split to Discord's length limit, with all
/// pings disabled so agent output cannot mention @everyone or users.
async fn reply(ctx: &Ctx, msg: &Message, text: &str) {
    for chunk in split_message(text, MESSAGE_LIMIT) {
        let message = CreateMessage::new()
            .content(chunk)
            .reference_message(msg)
            .allowed_mentions(CreateAllowedMentions::new());
        if let Err(err) = msg.channel_id.send_message(&ctx.http, message).await {
            eprintln!("discord: could not send reply in {}: {err}", msg.channel_id);
            return;
        }
    }
}

/// The route to run for a message, or `None` to ignore it silently.
///
/// Acts only on human messages that mention the bot, come from an allowlisted
/// user and arrive in a configured channel. An empty allowlist allows nobody.
pub fn route_for(
    config: &DiscordConfig,
    author_id: u64,
    author_is_bot: bool,
    channel_id: u64,
    mentions_bot: bool,
) -> Option<&ChannelRoute> {
    if author_is_bot || !mentions_bot || !config.allowed_user_ids.contains(&author_id) {
        return None;
    }
    config
        .channels
        .iter()
        .find(|route| route.channel_id == channel_id)
}

/// Removes every mention of the bot (`<@id>` and the older `<@!id>`) and trims.
pub fn strip_mention(content: &str, bot_id: u64) -> String {
    content
        .replace(&format!("<@{bot_id}>"), "")
        .replace(&format!("<@!{bot_id}>"), "")
        .trim()
        .to_string()
}

/// Splits `text` into pieces of at most `limit` characters, preferring to break
/// at a newline, then at a space, and only then mid-word.
pub fn split_message(text: &str, limit: usize) -> Vec<String> {
    assert!(limit > 0);
    let mut chunks = Vec::new();
    let mut rest = text;
    loop {
        let Some((cut, _)) = rest.char_indices().nth(limit) else {
            if !rest.trim().is_empty() || chunks.is_empty() {
                chunks.push(rest.to_string());
            }
            return chunks;
        };
        let window = &rest[..cut];
        let (end, next) = match window.rfind('\n').or_else(|| window.rfind(' ')) {
            Some(i) if i > 0 => (i, i + 1),
            _ => (cut, cut),
        };
        chunks.push(rest[..end].to_string());
        rest = &rest[next..];
    }
}

/// A short title for the run: the task's first line, cut to 60 characters.
fn title_for(task: &str) -> String {
    let first = task.lines().next().unwrap_or("").trim();
    let mut title: String = first.chars().take(60).collect();
    if first.chars().count() > 60 {
        title.push('…');
    }
    format!("Discord: {title}")
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::config::ExecutorKind;

    fn discord(allowed: Vec<u64>) -> DiscordConfig {
        DiscordConfig {
            allowed_user_ids: allowed,
            channels: vec![ChannelRoute {
                channel_id: 10,
                project: PathBuf::from("/p"),
                executor: ExecutorKind::T3,
                worktree: None,
            }],
        }
    }

    #[test]
    fn allowed_user_mentioning_bot_in_configured_channel_is_routed() {
        let config = discord(vec![1]);
        let route = route_for(&config, 1, false, 10, true).unwrap();
        assert_eq!(route.channel_id, 10);
    }

    #[test]
    fn everything_else_is_ignored() {
        let config = discord(vec![1]);
        assert!(
            route_for(&config, 2, false, 10, true).is_none(),
            "user not on allowlist"
        );
        assert!(
            route_for(&config, 1, false, 11, true).is_none(),
            "channel not configured"
        );
        assert!(
            route_for(&config, 1, false, 10, false).is_none(),
            "bot not mentioned"
        );
        assert!(
            route_for(&config, 1, true, 10, true).is_none(),
            "author is a bot"
        );
    }

    #[test]
    fn empty_allowlist_allows_nobody() {
        let config = discord(vec![]);
        assert!(route_for(&config, 1, false, 10, true).is_none());
        assert!(route_for(&config, 0, false, 10, true).is_none());
    }

    #[test]
    fn strips_both_mention_forms_anywhere() {
        assert_eq!(strip_mention("<@42> fix the build", 42), "fix the build");
        assert_eq!(strip_mention("<@!42>   fix it  ", 42), "fix it");
        assert_eq!(strip_mention("please <@42> look", 42), "please  look");
        assert_eq!(strip_mention("<@42>", 42), "");
        // Other users' mentions stay: they may be part of the task.
        assert_eq!(strip_mention("<@42> ask <@7>", 42), "ask <@7>");
    }

    #[test]
    fn short_message_is_one_chunk() {
        assert_eq!(split_message("hello", 2000), vec!["hello"]);
        assert_eq!(split_message("", 2000), vec![""]);
    }

    #[test]
    fn splits_at_newlines_then_spaces_then_hard() {
        assert_eq!(
            split_message("aaaa\nbbbb\ncc", 10),
            vec!["aaaa\nbbbb", "cc"]
        );
        assert_eq!(split_message("aaa bbb ccc", 8), vec!["aaa bbb", "ccc"]);
        assert_eq!(split_message("abcdefghij", 4), vec!["abcd", "efgh", "ij"]);
    }

    #[test]
    fn long_text_respects_limit_and_keeps_content() {
        let text = (0..800)
            .map(|i| format!("line {i} with ünïcödé ✓"))
            .collect::<Vec<_>>()
            .join("\n");
        let chunks = split_message(&text, MESSAGE_LIMIT);
        assert!(chunks.len() > 1);
        for chunk in &chunks {
            assert!(chunk.chars().count() <= MESSAGE_LIMIT);
        }
        assert_eq!(chunks.join("\n"), text);
    }

    #[test]
    fn title_uses_first_line() {
        assert_eq!(title_for("fix it\nmore detail"), "Discord: fix it");
        let long = "x".repeat(80);
        assert_eq!(title_for(&long), format!("Discord: {}…", "x".repeat(60)));
    }
}
