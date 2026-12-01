//! agent-bots: an allowed user mentions the bot in Discord, or a schedule
//! comes due; a coding agent (T3 Code or Claude Code) works on the task in the
//! mapped project, and the answer is posted in Discord.

mod config;
mod discord;
mod executor;
mod schedule;
mod source;
mod store;

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use tokio::task::JoinSet;

use crate::config::Config;
use crate::discord::DiscordSource;
use crate::schedule::ScheduleSource;
use crate::source::Source;

const USAGE: &str = "usage: agent-bots [CONFIG] [--run-schedule NAME]
  CONFIG                the config file (default: agent-bots.toml)
  --run-schedule NAME   run that schedule's check-in once, now, and exit
DISCORD_TOKEN must be set.";

/// What the command line asked for.
#[derive(Debug, PartialEq, Eq)]
enum Command {
    Help,
    Serve { config: PathBuf },
    RunSchedule { config: PathBuf, name: String },
}

fn parse_args(args: impl IntoIterator<Item = String>) -> anyhow::Result<Command> {
    let mut args = args.into_iter();
    let mut config = None;
    let mut schedule = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => return Ok(Command::Help),
            "--run-schedule" if schedule.is_none() => {
                schedule = Some(args.next().context(USAGE)?);
            }
            path if !path.starts_with('-') && config.is_none() => {
                config = Some(PathBuf::from(path));
            }
            _ => anyhow::bail!("{USAGE}"),
        }
    }
    let config = config.unwrap_or_else(|| PathBuf::from("agent-bots.toml"));
    Ok(match schedule {
        Some(name) => Command::RunSchedule { config, name },
        None => Command::Serve { config },
    })
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let (config_path, run_schedule) = match parse_args(std::env::args().skip(1))? {
        Command::Help => {
            println!("{USAGE}");
            return Ok(());
        }
        Command::Serve { config } => (config, None),
        Command::RunSchedule { config, name } => (config, Some(name)),
    };

    let config = Arc::new(Config::load(&config_path)?);
    let token = std::env::var(executor::DISCORD_TOKEN_VAR).context("DISCORD_TOKEN is not set")?;
    let executors = Arc::new(executor::from_config(&config));

    if let Some(name) = run_schedule {
        return schedule::run_once(&token, config, executors, &name).await;
    }

    if config.discord.allowed_user_ids.is_empty() {
        eprintln!("warning: discord.allowed_user_ids is empty, so the bot will ignore everyone");
    }

    let mut sources: Vec<Box<dyn Source>> = Vec::new();
    if !config.schedules.is_empty() {
        sources.push(Box::new(ScheduleSource::new(
            &token,
            config.clone(),
            executors.clone(),
        )));
    }
    let store = Arc::new(store::Store::open(&config.state_path)?);
    sources.push(Box::new(DiscordSource::new(
        token, config, executors, store,
    )));

    // Sources run side by side; the first one to stop takes the bot down, and
    // whatever supervises it (launchd) starts it again.
    let mut running = JoinSet::new();
    for source in sources {
        let name = source.name();
        eprintln!("agent-bots: starting source {name}");
        running.spawn(async move {
            source
                .run()
                .await
                .with_context(|| format!("source {name} stopped"))
        });
    }
    tokio::select! {
        Some(stopped) = running.join_next() => stopped.context("a source crashed")?,
        _ = tokio::signal::ctrl_c() => {
            eprintln!("agent-bots: shutting down");
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> anyhow::Result<Command> {
        parse_args(args.iter().map(|a| a.to_string()))
    }

    #[test]
    fn serves_the_default_or_the_given_config() {
        assert_eq!(
            parse(&[]).unwrap(),
            Command::Serve {
                config: "agent-bots.toml".into()
            }
        );
        assert_eq!(
            parse(&["my.toml"]).unwrap(),
            Command::Serve {
                config: "my.toml".into()
            }
        );
        assert_eq!(parse(&["--help"]).unwrap(), Command::Help);
    }

    #[test]
    fn runs_one_schedule_with_the_flag_before_or_after_the_config() {
        let expected = Command::RunSchedule {
            config: "my.toml".into(),
            name: "morning".into(),
        };
        assert_eq!(
            parse(&["my.toml", "--run-schedule", "morning"]).unwrap(),
            expected
        );
        assert_eq!(
            parse(&["--run-schedule", "morning", "my.toml"]).unwrap(),
            expected
        );
    }

    #[test]
    fn refuses_what_it_does_not_understand() {
        assert!(parse(&["a.toml", "b.toml"]).is_err());
        assert!(parse(&["--run-schedule"]).is_err());
        assert!(parse(&["--verbose"]).is_err());
    }
}
