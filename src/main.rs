//! agent-bots: an allowed user mentions the bot in Discord, a coding agent
//! (T3 Code or Claude Code) works on the task in the mapped project, and the
//! answer is posted back in Discord.

mod config;
mod discord;
mod executor;
mod source;

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;

use crate::config::Config;
use crate::discord::DiscordSource;
use crate::source::Source;

const USAGE: &str =
    "usage: agent-bots [CONFIG]   (default: agent-bots.toml; DISCORD_TOKEN must be set)";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut args = std::env::args().skip(1);
    let config_path = match args.next() {
        Some(flag) if flag == "-h" || flag == "--help" => {
            println!("{USAGE}");
            return Ok(());
        }
        Some(path) => PathBuf::from(path),
        None => PathBuf::from("agent-bots.toml"),
    };
    if args.next().is_some() {
        anyhow::bail!("{USAGE}");
    }

    let config = Arc::new(Config::load(&config_path)?);
    let token = std::env::var(executor::DISCORD_TOKEN_VAR).context("DISCORD_TOKEN is not set")?;
    let executors = Arc::new(executor::from_config(&config));

    if config.discord.allowed_user_ids.is_empty() {
        eprintln!("warning: discord.allowed_user_ids is empty, so the bot will ignore everyone");
    }

    let source: Box<dyn Source> = Box::new(DiscordSource::new(token, config, executors));
    let name = source.name();
    eprintln!("agent-bots: starting source {name}");
    tokio::select! {
        result = source.run() => result.with_context(|| format!("source {name} stopped")),
        _ = tokio::signal::ctrl_c() => {
            eprintln!("agent-bots: shutting down");
            Ok(())
        }
    }
}
