# Configuration reference

Copy the example config to get started (`agent-bots.toml` is git-ignored):

```sh
cp agent-bots.example.toml agent-bots.toml
```

## Example config

```toml
prompt_template = """
A request arrived from Discord. Work on it in this project and finish with a
short answer suitable for a chat message.

Request:
{task}
"""

# state_path = "~/Library/Application Support/agent-bots/state.db"

[discord]
allowed_user_ids = [123456789012345678]          # your user ID

[[discord.channels]]
channel_id = 234567890123456789
project = "~/software-projects/agent-bots"
executor = "t3"                                   # or "claude"
# worktree = "main"                               # t3 only: fresh git worktree from this ref
# conversation = "continue"                       # default; or "fresh"

[[schedules]]                                     # optional, any number
name = "morning-check"
channel_id = 234567890123456789                   # a channel from above
# slack_channel_id = "C0EXAMPLE01"                # or a Slack channel
# cookout_agent = "owner/shop"                    # or a cookout agent ...
# cookout_channel = "ops"                         # ... and its channel
at = "08:00"                                      # or: every_minutes = 30
weekdays = ["mon", "tue", "wed", "thu", "fri"]    # left out: every day
# quiet_hours = "22:00-07:00"
prompt = """
Look at this project's GitHub repository with the gh CLI, read-only: is CI
failing on the default branch, and are there open pull requests waiting for
the owner's review or answer? Do not change anything.
"""

[executors.t3]
command = "t3"
# provider = "claudeAgent"                        # needs model
# model = "claude-opus-5-5"
timeout_secs = 3600

[executors.claude]
command = "claude"
permission_mode = "acceptEdits"                   # acceptEdits | plan | dontAsk | auto | manual | bypassPermissions
# model = "sonnet"
timeout_secs = 3600
```

See the individual pages for each section's full options:
[Discord](discord.md), [Slack](slack.md), [cookout](cookout.md),
[Scheduled check-ins](schedules.md), [Follow-ups](follow-ups.md),
[GitHub](github.md), [Sentry](sentry.md), [PostHog](posthog.md), and
[Executors](executors.md).

## Startup validation

The config is checked at startup:

- `{task}` must appear in `prompt_template`.
- Each channel may appear once.
- Every `project` must be an existing folder (`~` is expanded).
- Unknown keys are errors (so a token pasted into the config file fails to
  load). Config errors name the table, key and line, never a value from the
  file.
- A schedule needs a unique name, a configured target, exactly one of `at` and
  `every_minutes`, and at least one time that is not inside its quiet hours.
  Times are local time.
- `[discord]` is optional. Without it the bot opens no Discord connection and
  needs no `DISCORD_TOKEN`; it runs only what else the config has (`[slack]`,
  `[cookout]`, schedules, watches). A schedule or watch that posts to a
  `channel_id` still needs that channel under `[discord]`, and a config with
  nothing to run is refused at startup.

## Environment variables

Secrets are never read from the config file. Every variable below is removed
from the environment of child processes (`t3`, `claude`, `gh`):

| Variable | Required when |
|---|---|
| `DISCORD_TOKEN` | `[discord]` is configured (not needed for `--poll-*-once`) |
| `SLACK_APP_TOKEN` | `[slack]` is configured (`xapp-…`, `connections:write`) |
| `SLACK_BOT_TOKEN` | `[slack]` is configured (`xoxb-…`, `app_mentions:read`, `chat:write`) |
| `COOKOUT_KEY_*` | `[cookout]` is configured (each agent's `key_env`; every `COOKOUT_*` var is stripped from children) |
| `MAILBOX_*` | `[mailbox]` names it in `token_env` (every `MAILBOX_*` var is stripped from children); see [mailbox.md](mailbox.md) |
| `SENTRY_AUTH_TOKEN` | `[[sentry.watch]]` is configured (`event:read`) |
| `POSTHOG_API_KEY` | `[[posthog.watch]]` is configured (`error_tracking:read`) |

## Command-line flags

```text
agent-bots [CONFIG] [--run-schedule NAME | --poll-github-once | --poll-sentry-once | --poll-posthog-once]
```

- `CONFIG`: path to the TOML config file (default: `agent-bots.toml`).
- `--run-schedule NAME`: run that schedule's check-in once, now, and exit.
- `--poll-github-once`: poll every GitHub watch once (24h window), print
  matches, and exit.
- `--poll-sentry-once`: poll every Sentry watch once (24h window), print
  matches, and exit.
- `--poll-posthog-once`: poll every PostHog watch once, print the big issues,
  and exit.

## Where proactive messages go

Everything the bot does on its own (scheduled check-ins, GitHub, Sentry and
PostHog events, follow-ups) posts to a **target**, and the target's route gives
the project folder and the executor. Each `[[schedules]]`, `[[github.watch]]`,
`[[sentry.watch]]` and `[[posthog.watch]]` entry names exactly one of:

- `channel_id = 234567890123456789`: a Discord channel. Either one under
  `[[discord.channels]]`, or, when `[discord.auto_register]` is set, a channel
  that registers itself (see below).
- `slack_channel_id = "C0EXAMPLE01"`: a Slack channel under
  `[[slack.channels]]`. Without a `[slack]` table this is a startup error.
- `cookout_agent = "owner/shop"` with `cookout_channel = "ops"`: a channel on
  the cookout board, written to by that `[[cookout.agent]]`, whose project and
  run settings the job uses (see
  [cookout as a destination](cookout.md#cookout-as-a-destination)).

A Discord forum takes no messages, only posts: a check-in or event aimed at a
forum opens a new post titled after its source (for example `schedule morning`),
with the message as the post's first message. Replying in that post is
mention-free like any post in a routed forum.

None or more than one is a startup error that names the entry, and so is
`cookout_agent` without `cookout_channel` or the other way round. Follow-ups
need no target: they come back to the conversation that scheduled them, on
Discord or on Slack.

**A Discord channel that is not in the config file** (issue #17). Without
`[discord.auto_register]` an unknown `channel_id` is a startup error. With it,
the entry is accepted and resolved while the daemon runs, before every run:

- Found among the registrations, it is used with the registration's project
  and executor. A channel in the config file wins over a registration for the
  same id.
- Not registered (yet): the daemon logs one line saying so, and the schedule or
  watch stays idle (a watch does not even poll) until the channel registers.
  The daemon does not exit.
- A registration that disappears later: the next run is skipped with one log
  line and no message anywhere; it resumes once the channel registers again.

**Event runs stay read-only on every target.** A GitHub, Sentry or PostHog
watch runs only when its target's executor is `claude` and
`executors.claude.permission_mode = "plan"`. A Discord, Slack or cookout target
from the config file is checked at startup. A registered channel takes its
executor from `[discord.auto_register]`, so it is checked when it is resolved
and again before each run; a registered channel that fails the check keeps the
watch idle (logged once).

**On Slack** a proactive message follows Slack's rules: every outside text is
escaped (`&`, `<`, `>`), names are not linked, posts are paced and retried on
rate limits like answers to mentions, long messages are split below 3,500
characters, links are written `<url>`, and the last line carries executor,
duration and the T3 link. There is no run reference in the text. Instead the
run becomes the conversation of the thread under the message (under its first
part, when it was split), so **to continue a proactive message on Slack, reply
in its thread and mention the bot**. The channel's own conversation (and its
pending follow-up) is left alone: a plain mention in the channel continues your
own run as before. Posting uses Slack's Web API, so proactive messages go out
even while the Socket Mode connection is down. On Discord nothing changes:
reply to the message to continue its run.

## Local state

Conversation references are saved in SQLite at
`~/Library/Application Support/agent-bots/state.db`, so they survive restarts.
Override it with the top-level `state_path` config key; `~` is expanded. When
the containing folder does not exist, the daemon creates it with mode 0700; an
existing folder keeps its permissions (a warning is logged when other users can
read it). The file gets mode 0600 at startup. `state_path` may not sit directly
in the home folder or a filesystem root. The versioned schema currently stores
the platform, conversation ID, executor, reference and last update time, plus
registered channels (channel ID, project path, executor, worktree) and pending
registration questions, and the assistant mailbox's delivery marks (an item's
id and a hash of its text, see [mailbox.md](mailbox.md#after-a-restart)). It
does not store message text. Deleting a conversation
with `new` does not delete the agent's underlying thread or session.

**A store that cannot be opened** (a folder in the way, a full disk, a broken
file) does not stop the daemon. It logs one error naming the path and the
reason and keeps running without it: scheduled check-ins still run and post;
conversation memory is off, so every mention starts a fresh run and the
answer's last line says `conversation memory is unavailable` (replying to an
answer still continues the run it names, as before the store existed); channels
do not register themselves; follow-ups are neither scheduled nor fired; GitHub
and Sentry watches keep their seen events and run count in memory for this
process. The daemon tries to open the store again every five minutes and, once
it opens, all of these are on again without a restart (the watches then save
what they see from that point on).

## Event sources across restarts

The GitHub and Sentry watches keep their state in the same SQLite file as the
conversations (`state_path`): the events they have acted on or skipped, the
runs they started in the last hour, and for each watch the time up to which it
has looked (its cutoff, the start of its last successful poll). (PostHog uses
the same store with its own 35-day seen retention and first-poll baseline; see
[PostHog](posthog.md#behaviour).)

- **Restart.** At startup a watch loads its seen events and the last hour's
  runs, so nothing is triaged twice and `max_runs_per_hour` still counts the
  runs from before the restart.
- **Catch-up, at most 24 hours.** A watch with a stored cutoff resumes ten
  minutes before it (the overlap catches events the provider lists late, or
  stamped in the cutoff's own second; the seen events drop what was already
  handled), so events from a restart or a short outage are picked up at the
  first poll. The cutoff reaches back at most 24 hours: after a longer outage
  only the last day is looked at, so old events are not replayed in bulk. The
  run cap applies to the catch-up like to any poll, with the same
  skipped-events message. A watch seen for the first time starts from now;
  because of the overlap, its first restart can triage events from up to ten
  minutes before that first start. While running, a watch also ignores events
  older than 24 hours.
- **A crash or kill mid-poll.** An event is stored as seen when its run starts
  (with its charge), skipped ones when their notice is posted, and the cutoff
  moves only once every event of the poll was started or skipped. Events not
  yet started are picked up at the next start. The event whose run was in
  progress stays seen and is not retried: a second paid run on a triage that
  may have finished is the worse outcome.
- **Cleanup.** Seen events (other than failed CI attempts, below) are kept 25
  hours (longer than the 24-hour window plus the ten-minute overlap, the rest
  as margin for clock skew) and run records one hour; older rows are deleted at
  startup and then at most once an hour, from the file and from memory.
- **A store that fails** (a full disk, a locked file) is logged and does not
  stop the watch: the event still runs once in this process, it is just not
  remembered across the next restart. A store that could not be opened at all
  is logged once at startup (see [Local state](#local-state)); the watches run
  on in-memory state until it opens.
- **Clocks.** The cutoff is this Mac's clock, compared with the creation times
  in GitHub's and Sentry's responses. If this Mac's clock runs ahead of the
  provider's by more than the ten-minute overlap, events from just before a
  stored cutoff can be missed; for a new watch, events in the first *d* after
  startup are missed; if it runs behind by *d*, a new watch triages events from
  up to *d* before startup (after that the seen events prevent repeats). With
  the system clock synced (macOS does this by default) *d* is well under a
  second, so in practice nothing is missed or repeated. Taking the cutoff from
  the providers' timestamps instead was not simpler: `gh` reports no response
  time, and the newest creation time seen would stand still when Sentry returns
  no issues.
- **CI runs count by when they failed.** A run is compared by its `updatedAt`
  (about when it failed), not when it started, so a run that started before a
  restart or the first start and failed after it is reported, once.
- **One report per failed attempt.** A CI failure is identified by its run id
  and attempt number, so each failed attempt is reported once, whenever it
  happens: a re-run that fails again is a new failure, a later update of an
  attempt already reported is not. An attempt counts by when it failed, however
  long ago it started (one that waited for an approval is still reported). Seen
  CI attempts are kept 35 days instead of 25 hours, since GitHub lets a run be
  re-run for about 30 days. Rows from builds before this one hold the run id
  alone; they count as that run's first attempt, so after the upgrade an
  attempt 2 or 3 that the previous build already reported can be reported once
  more.
- **The cutoff never moves back.** When the wall clock jumps backwards, the
  stored cutoff keeps the later of the stored and the new time. A stored cutoff
  in the future (the clock was ahead and has been corrected) is replaced by the
  start time when a watch starts, so restarts still catch up on downtime.

## Local install (macOS)

```sh
./scripts/install-local   # install to ~/.cargo/bin, sign, restart the launchd service
```

`scripts/install-local` signs the binary with a local certificate named
`agent-bots local signing` when the keychain has one. A fixed signature keeps
the binary's identity stable across builds, so macOS keeps a Full Disk Access
grant (needed when projects live on an external volume) instead of asking again
after every update.
