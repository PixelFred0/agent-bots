# agent-bots

> [!WARNING]
> **Work in progress.** This is an early personal tool, shared as it is being
> built. Config keys, behaviour and the code layout change without notice, and
> nothing here is supported. It turns chat messages and external events into
> coding-agent runs on your own machine, so read [Security](#security) and
> [docs/security.md](docs/security.md) before you run it.

Proactive agent bots: an event from outside (a chat message, a schedule, a CI
failure, or an error report) starts a coding-agent run in the right project on
your machine, and the answer goes back to where the event came from.

Tested on macOS with T3 Code, Claude Code, and `gh` installed. Planned: more
external event sources.

## What it does today

**Chat platforms** (conversations persist in SQLite across restarts, with
per-conversation queuing and explicit `@bot new` resets):

- **[Discord](docs/discord.md):** `@mention` in configured channels, mention-free
  forum posts or `require_mention = false` channels, live status, reply
  continuation, and channel auto-registration.
- **[Slack](docs/slack.md):** outbound Socket Mode connection (no public URL),
  channel and thread conversations, live status, optional `require_mention = false`,
  and proactive delivery.
- **[cookout](docs/cookout.md):** self-hosted board over SSE/HTTP, one agent per
  project, thread conversations, and proactive delivery.

**Event sources and proactive runs** (post to Discord, Slack, or cookout; silent
when the agent answers `NOTHING_TO_REPORT`):

- **[Scheduled check-ins](docs/schedules.md):** local-time cron-like prompts
  (`at` or `every_minutes`, `weekdays`, `quiet_hours`).
- **[GitHub](docs/github.md):** polls watched repositories through the signed-in
  `gh` CLI for failed CI runs and newly opened issues (read-only triage).
- **[Sentry](docs/sentry.md):** polls watched Sentry projects over the REST API
  for new unresolved issues (read-only triage).
- **[PostHog](docs/posthog.md):** polls error-tracking issues that cross an
  occurrence or user threshold inside a window (read-only triage).
- **[Follow-ups](docs/follow-ups.md):** off by default; lets the agent schedule
  a later check (`FOLLOW_UP_IN: 2h | …`) in the same Discord or Slack
  conversation.

**Bridges:**

- **[Assistant mailbox](docs/mailbox.md):** carries a chat conversation to a
  separate assistant on this machine over its loopback mailbox (idempotent
  posts in, an outbox of replies and reminders out, acknowledged after
  delivery). The core is built; no chat platform is wired to it yet.

**Executors:**

- **[`t3` and `claude`](docs/executors.md):** T3 Code threads (`t3 thread start`
  / `t3 thread show`, with optional git worktrees) and headless Claude Code
  (`claude -p --output-format json`, with configurable permission modes).

## Install

Prebuilt macOS binaries will be published on
[GitHub Releases](https://github.com/PixelFred0/agent-bots/releases) once
releases begin. Until then, build from source with Rust:

```sh
cargo build --release --locked
```

Copy the example config (`agent-bots.toml` is git-ignored), export the needed
environment variables (never in the config file), and run:

```sh
cp agent-bots.example.toml agent-bots.toml
export DISCORD_TOKEN='...'   # only with a [discord] table
./target/release/agent-bots agent-bots.toml
```

## Minimal config

`[discord]` is optional; without it, `agent-bots` opens no Discord connection
and runs whatever else is configured (`[slack]`, `[cookout]`, schedules,
watches).

```toml
prompt_template = """
A request arrived from Discord. Work on it in this project and finish with a
short answer suitable for a chat message.

Request:
{task}
"""

[discord]
allowed_user_ids = [123456789012345678]

[[discord.channels]]
channel_id = 234567890123456789
project = "~/software-projects/agent-bots"
executor = "t3"

[executors.t3]
command = "t3"
timeout_secs = 3600

[executors.claude]
command = "claude"
permission_mode = "acceptEdits"
timeout_secs = 3600
```

See [docs/configuration.md](docs/configuration.md) for the full configuration
reference, CLI flags, environment variables, proactive targets, and local state.

## Budgets

agent-bots is meant to be small and fast. These are limits, checked in CI by
`scripts/budgets`, not aspirations:

| What | Limit |
|---|---|
| Release binary | under 8 MB |
| Memory when idle | under 14 MB resident |
| Start to ready | under 50 ms |
| Overhead per message, on top of the agent | under 20 ms |

MB means 10^6 bytes. Memory, start and per-message overhead are measured on a
bot with only the cookout board configured, against a fake board and a fake
agent on loopback, so they are not figures for a Discord or Slack connection.
Run every check in one command:

```sh
cargo fmt --check && cargo clippy --all-targets --locked -- -D warnings && cargo test --locked && scripts/budgets
```

## Security

Chat messages and external events become coding-agent runs on your machine as
your user:

- **Allow-lists:** only listed users in configured (or auto-registered) channels
  can start runs; empty allow-lists allow nobody; bots are ignored.
- **Read-only event runs:** GitHub, Sentry, and PostHog watches are enforced
  read-only (`claude` with `permission_mode = "plan"`), and stranger text is
  capped, escaped, and wrapped in untrusted-data blocks.
- **No shell, no leaked secrets, no pings:** prompts go over stdin, all declared
  tokens (`DISCORD_TOKEN`, `SLACK_*`, `COOKOUT_*`, `MAILBOX_*`,
  `SENTRY_AUTH_TOKEN`, `POSTHOG_API_KEY`) are stripped from child processes, and replies cannot ping
  or forge continuation markers.

Read the full threat model and what is not covered live yet in
[docs/security.md](docs/security.md). Report vulnerabilities privately per
[SECURITY.md](SECURITY.md).

## Documentation & contributing

- **[docs/configuration.md](docs/configuration.md)** — full config reference,
  CLI flags, proactive destinations, SQLite state, and restart catch-up.
- **[docs/architecture.md](docs/architecture.md)** — module layout, traits
  (`ChatPlatform`, `EventSource`, `Executor`), type guarantees, and walkthroughs
  for adding a chat platform or event source.
- **[CONTRIBUTING.md](CONTRIBUTING.md)** — local checks, budget rules, testing
  policy, and PR expectations.
- **[AGENTS.md](AGENTS.md)** — working rules for coding agents in this repo.

## License

[MIT](LICENSE)
