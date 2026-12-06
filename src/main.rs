//! agent-bots: an allowed user mentions the bot in Discord, or a schedule
//! comes due; a coding agent (T3 Code or Claude Code) works on the task in the
//! mapped project, and the answer is posted in Discord (or Slack).

mod core;
mod events;
mod executors;
mod platforms;
#[cfg(test)]
mod test_support;

// Old paths for modules that moved into core/, events/, executors/ and
// platforms/, so `crate::store::...`, `crate::discord::...` and the like still
// resolve.
// The last slice of stage 2 removes these.
use crate::core::proactive as source;
use crate::core::{config, conversation, followup, http, poll, store};
use crate::events::{github, posthog, schedule, sentry};
use crate::executors as executor;
use crate::platforms::discord::{self, register};
use crate::platforms::{cookout, slack};

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use tokio::task::JoinSet;

use crate::config::Config;
use crate::cookout::CookoutSource;
use crate::discord::DiscordSource;
use crate::github::GithubSource;
use crate::posthog::PosthogSource;
use crate::schedule::ScheduleSource;
use crate::sentry::SentrySource;
use crate::slack::SlackSource;
use crate::source::{ProactiveRunner, Source};

const USAGE: &str =
    "usage: agent-bots [CONFIG] [--run-schedule NAME | --poll-github-once | --poll-sentry-once |
                   --poll-posthog-once]
  CONFIG                the config file (default: agent-bots.toml)
  --run-schedule NAME   run that schedule's check-in once, now, and exit
  --poll-github-once    poll every GitHub watch once (24h window), print matches, and exit
  --poll-sentry-once    poll every Sentry watch once (24h window), print matches, and exit
  --poll-posthog-once   poll every PostHog watch once, print the big issues, and exit
DISCORD_TOKEN must be set when [discord] is configured (not needed for the --poll-*-once flags).
SENTRY_AUTH_TOKEN must be set when [[sentry.watch]] entries are configured.
POSTHOG_API_KEY must be set when [[posthog.watch]] entries are configured.
SLACK_APP_TOKEN and SLACK_BOT_TOKEN must be set when [slack] is configured.
Each [[cookout.agent]]'s key_env (COOKOUT_KEY_…) must be set when [cookout] is configured.";

/// What the command line asked for.
#[derive(Debug, PartialEq, Eq)]
enum Command {
    Help,
    Serve { config: PathBuf },
    RunSchedule { config: PathBuf, name: String },
    PollGithubOnce { config: PathBuf },
    PollSentryOnce { config: PathBuf },
    PollPosthogOnce { config: PathBuf },
}

fn parse_args(args: impl IntoIterator<Item = String>) -> anyhow::Result<Command> {
    let mut args = args.into_iter();
    let mut config = None;
    let mut schedule = None;
    let mut poll_github_once = false;
    let mut poll_sentry_once = false;
    let mut poll_posthog_once = false;
    while let Some(arg) = args.next() {
        // At most one of the mode flags.
        let free =
            schedule.is_none() && !poll_github_once && !poll_sentry_once && !poll_posthog_once;
        match arg.as_str() {
            "-h" | "--help" => return Ok(Command::Help),
            "--run-schedule" if free => {
                schedule = Some(args.next().context(USAGE)?);
            }
            "--poll-github-once" if free => poll_github_once = true,
            "--poll-sentry-once" if free => poll_sentry_once = true,
            "--poll-posthog-once" if free => poll_posthog_once = true,
            path if !path.starts_with('-') && config.is_none() => {
                config = Some(PathBuf::from(path));
            }
            _ => anyhow::bail!("{USAGE}"),
        }
    }
    let config = config.unwrap_or_else(|| PathBuf::from("agent-bots.toml"));
    Ok(if poll_github_once {
        Command::PollGithubOnce { config }
    } else if poll_sentry_once {
        Command::PollSentryOnce { config }
    } else if poll_posthog_once {
        Command::PollPosthogOnce { config }
    } else if let Some(name) = schedule {
        Command::RunSchedule { config, name }
    } else {
        Command::Serve { config }
    })
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let command = parse_args(std::env::args().skip(1))?;
    let (config_path, run_schedule) = match command {
        Command::Help => {
            println!("{USAGE}");
            return Ok(());
        }
        Command::PollGithubOnce { config } => {
            let config = Config::load(&config)?;
            return github::poll_once(&config).await;
        }
        Command::PollSentryOnce { config } => {
            let config = Config::load(&config)?;
            if config.sentry.watch.is_empty() {
                return sentry::poll_once(&config, String::new()).await;
            }
            let token = sentry::token_from_env(|var| std::env::var(var).ok())?;
            return sentry::poll_once(&config, token).await;
        }
        Command::PollPosthogOnce { config } => {
            let config = Config::load(&config)?;
            if config.posthog_watches().is_empty() {
                return posthog::poll_once(&config, String::new()).await;
            }
            let token = posthog::token_from_env(|var| std::env::var(var).ok())?;
            return posthog::poll_once(&config, token).await;
        }
        Command::Serve { config } => (config, None),
        Command::RunSchedule { config, name } => (config, Some(name)),
    };

    let config = Arc::new(Config::load(&config_path)?);
    let sentry_token = if config.sentry.watch.is_empty() {
        None
    } else {
        Some(sentry::token_from_env(|var| std::env::var(var).ok())?)
    };
    let posthog_token = if config.posthog_watches().is_empty() {
        None
    } else {
        Some(posthog::token_from_env(|var| std::env::var(var).ok())?)
    };
    let slack_tokens = if config.slack.is_some() {
        Some(slack::tokens_from_env(|var| std::env::var(var).ok())?)
    } else {
        None
    };
    let cookout_keys = config
        .cookout
        .as_ref()
        .map(|cookout| cookout::keys_from_env(cookout, |var| std::env::var(var).ok()))
        .transpose()?;
    // Without a [discord] table the bot runs only its other sources.
    let token = if config.discord_configured {
        Some(std::env::var(executor::DISCORD_TOKEN_VAR).context("DISCORD_TOKEN is not set")?)
    } else {
        None
    };
    let executors = Arc::new(executor::from_config(&config));
    // A store that cannot be opened is logged once and does not stop the
    // daemon: check-ins still run, and what needs the store waits for it.
    let store = Arc::new(store::Store::open_or_unavailable(&config.state_path));
    // Shared so a follow-up or a proactive post never runs beside a user's run
    // in its conversation.
    let locks = Arc::new(conversation::ConversationLocks::default());
    let slack_api = slack_tokens.map(slack::web_api).transpose()?;
    // One client per cookout agent, shared by the adapter (which holds each
    // agent's only event stream) and proactive posts.
    let cookout_board = match (&config.cookout, cookout_keys) {
        (Some(cookout), Some(keys)) => Some(Arc::new(cookout::board::Board::new(cookout, keys)?)),
        _ => None,
    };
    // One client for every proactive post: Discord over REST, Slack over the
    // Web API, so they go out even while a gateway or socket is down.
    let proactive = Arc::new(
        // Without [discord] no destination can be a Discord channel (config
        // load refuses one), so the empty token is never sent.
        ProactiveRunner::new(config.clone(), executors.clone())
            .with_platform(discord::DiscordPosts::new(
                token.as_deref().unwrap_or_default(),
            ))
            .with_platform(slack::SlackPosts::new(
                slack_api.as_ref().map(|(_, paced)| paced.clone()),
            ))
            .with_platform(cookout::CookoutPosts::new(cookout_board.clone()))
            .with_store(store.clone())
            .with_locks(locks.clone()),
    );

    if let Some(name) = run_schedule {
        return schedule::run_once(proactive, &name).await;
    }

    if !store.is_open() {
        tokio::spawn(keep_reopening(store.clone()));
    }

    if token.is_some() && config.discord.allowed_user_ids.is_empty() {
        eprintln!("warning: discord.allowed_user_ids is empty, so the bot will ignore everyone");
    }

    let mut sources: Vec<Box<dyn Source>> = Vec::new();
    if !config.schedules.is_empty() {
        sources.push(Box::new(ScheduleSource::new(proactive.clone())));
    }
    if !config.github.watch.is_empty() {
        sources.push(Box::new(poll::WatchLoop::new(
            GithubSource::new(&config),
            proactive.clone(),
            store.clone(),
        )));
    }
    if let Some(sentry_token) = sentry_token {
        sources.push(Box::new(poll::WatchLoop::new(
            SentrySource::new(&config, sentry_token)?,
            proactive.clone(),
            store.clone(),
        )));
    }
    if let Some(posthog_token) = posthog_token {
        sources.push(Box::new(poll::WatchLoop::new(
            PosthogSource::new(&config, posthog_token)?,
            proactive.clone(),
            store.clone(),
        )));
    }
    if config.follow_ups.enabled {
        sources.push(Box::new(followup::FollowUpSource::new(
            proactive.clone(),
            store.clone(),
            locks.clone(),
        )));
    }
    if let Some((api, paced)) = slack_api {
        if config
            .slack
            .as_ref()
            .is_some_and(|slack| slack.allowed_user_ids.is_empty())
        {
            eprintln!("warning: slack.allowed_user_ids is empty, so Slack mentions are ignored");
        }
        sources.push(Box::new(SlackSource::new(
            api,
            paced,
            config.clone(),
            executors.clone(),
            store.clone(),
            locks.clone(),
        )));
    }
    // Turns true at shutdown, so cookout closes its streams cleanly; the
    // sender sees when every receiver is gone.
    let (shutdown, shutdown_rx) = tokio::sync::watch::channel(false);
    if let Some(board) = cookout_board {
        if config
            .cookout
            .as_ref()
            .is_some_and(|cookout| cookout.allowed_humans.is_empty())
        {
            eprintln!("warning: cookout.allowed_humans is empty, so cookout mentions are ignored");
        }
        sources.push(Box::new(CookoutSource::new(
            config.clone(),
            executors.clone(),
            store.clone(),
            locks.clone(),
            board,
            shutdown_rx,
        )));
    } else {
        drop(shutdown_rx);
    }
    if let Some(token) = token {
        sources.push(Box::new(DiscordSource::new(
            token, config, executors, store, locks,
        )));
    }
    if sources.is_empty() {
        anyhow::bail!(
            "nothing to run: the config has no [discord], [slack] or [cookout] table, schedule, \
             watch or follow-ups"
        );
    }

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
            let _ = shutdown.send(true);
            let _ = tokio::time::timeout(Duration::from_secs(5), shutdown.closed()).await;
            Ok(())
        }
    }
}

/// Tries to open a store that could not be opened, every
/// [`store::REOPEN_EVERY`], until it opens.
async fn keep_reopening(store: Arc<store::Store>) {
    loop {
        tokio::time::sleep(store::REOPEN_EVERY).await;
        let store = store.clone();
        if tokio::task::spawn_blocking(move || store.try_reopen())
            .await
            .unwrap_or(false)
        {
            return;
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
    fn polls_github_once_with_the_flag_before_or_after_the_config() {
        let expected = Command::PollGithubOnce {
            config: "my.toml".into(),
        };
        assert_eq!(parse(&["my.toml", "--poll-github-once"]).unwrap(), expected);
        assert_eq!(parse(&["--poll-github-once", "my.toml"]).unwrap(), expected);
        assert_eq!(
            parse(&["--poll-github-once"]).unwrap(),
            Command::PollGithubOnce {
                config: "agent-bots.toml".into(),
            }
        );
    }

    #[test]
    fn polls_sentry_once_with_the_flag_before_or_after_the_config() {
        let expected = Command::PollSentryOnce {
            config: "my.toml".into(),
        };
        assert_eq!(parse(&["my.toml", "--poll-sentry-once"]).unwrap(), expected);
        assert_eq!(parse(&["--poll-sentry-once", "my.toml"]).unwrap(), expected);
    }

    #[test]
    fn polls_posthog_once_with_the_flag_before_or_after_the_config() {
        let expected = Command::PollPosthogOnce {
            config: "my.toml".into(),
        };
        assert_eq!(
            parse(&["my.toml", "--poll-posthog-once"]).unwrap(),
            expected
        );
        assert_eq!(
            parse(&["--poll-posthog-once", "my.toml"]).unwrap(),
            expected
        );
    }

    #[test]
    fn refuses_what_it_does_not_understand() {
        assert!(parse(&["a.toml", "b.toml"]).is_err());
        assert!(parse(&["--run-schedule"]).is_err());
        assert!(parse(&["--run-schedule", "m", "--poll-github-once"]).is_err());
        assert!(parse(&["--poll-github-once", "--poll-github-once"]).is_err());
        assert!(parse(&["--poll-github-once", "--poll-sentry-once"]).is_err());
        assert!(parse(&["--poll-sentry-once", "--run-schedule", "m"]).is_err());
        assert!(parse(&["--poll-posthog-once", "--poll-sentry-once"]).is_err());
        assert!(parse(&["--poll-posthog-once", "--poll-posthog-once"]).is_err());
        assert!(parse(&["--run-schedule", "m", "--poll-posthog-once"]).is_err());
        assert!(parse(&["--verbose"]).is_err());
    }
}
