# agent-bots

> [!WARNING]
> **Work in progress.** This is an early personal tool, shared as it is being
> built. Config keys, behaviour and the code layout change without notice,
> there are no releases, and nothing here is supported. It turns chat messages
> into coding-agent runs on your own machine, so read
> [Security](#security-read-this-first) before you run it.

Proactive agent bots: an event from outside starts a coding-agent run in the
right project, and the answer goes back to where the event came from.

**Status**

| | |
|---|---|
| Works today | Discord conversations persist across restarts, independent threads/forum posts, explicit resets, live status, channels that register themselves by name, scheduled check-ins, GitHub event source (`gh` CLI polling for CI failures and new issues), Sentry event source (REST API polling for new issues), PostHog event source (error-tracking issues that became big), follow-ups the agent schedules for itself (off by default), Discord forum posts as tasks without a mention (text channels need one; `require_mention` overrides either way), channels where you write without mentioning the bot (`require_mention = false`, off by default for text channels), Slack mentions over Socket Mode (channel and thread conversations, live status); check-ins, GitHub, Sentry and PostHog events and follow-ups post to a Discord channel from the config, a channel that registered itself, or a Slack channel (see [Where proactive messages go](#where-proactive-messages-go)) |
| Tested on | macOS only, with T3 Code, Claude Code and `gh` installed |
| Planned | more external event sources |
| Not yet | Channel auto-registration on Slack |
| Not covered live yet | the Sentry source against a real Sentry (tested with fixture responses only), the PostHog source against a real PostHog (tested with fixture responses written from PostHog's API reference only), conversation routing/persistence through Discord, splitting long answers in a real channel, the `claude` executor through Discord follow-ups and check-ins, auto-registering a channel or forum in a real server, forum posts without a mention in a real server, a follow-up firing through a real Discord channel and agent, the Slack source against a real Slack workspace (tested against a local WebSocket server and payloads from Slack's documentation only), proactive posts and follow-ups in a real Slack workspace (tested against a fake Web API only) |

It has seven sources and two executors:

- **Source: Discord.** Mention the bot in a configured channel, or write in a
  post of a configured forum; the message text (without the mention) becomes
  the task.
- **Source: Slack.** Mention the bot in a configured Slack channel; it works
  like Discord, over an outbound Socket Mode connection. See [Slack](#slack).
- **Source: schedules.** On a clock, the bot runs a prompt from the config and
  posts the result in a channel, but only when something needs you. See
  [Scheduled check-ins](#scheduled-check-ins).
- **Source: GitHub.** Polls watched repositories through the `gh` CLI for
  failed CI runs and newly opened issues, runs a read-only triage agent, and
  posts the result in the watch's channel. See
  [GitHub event source](#github-event-source).
- **Source: Sentry.** Polls watched Sentry projects through Sentry's REST API
  for new unresolved issues, runs a read-only triage agent, and posts the
  result in the watch's channel. See [Sentry event source](#sentry-event-source).
- **Source: PostHog.** Polls watched PostHog projects for error-tracking
  issues that have become big (many occurrences or several affected users in
  a window), runs a read-only triage agent once per issue, and posts the
  result in the watch's channel. See [PostHog event source](#posthog-event-source).
- **Source: follow-ups.** When the agent ends an answer with
  `FOLLOW_UP_IN: 2h | <what to check>`, the bot continues that run later on
  its own and posts only if there is news. Off by default. See
  [Follow-ups the agent schedules itself](#follow-ups-the-agent-schedules-itself).
- **Executor `t3`:** runs the task as a T3 Code thread with
  `t3 thread start <project> - --json`, then follows it with `t3 thread show`.
- **Executor `claude`:** runs the task with Claude Code headless,
  `claude -p --output-format json`, in the project folder.

The bot replies straight away with a status message and keeps it up to date
while the run goes on:

> ⏳ `t3` is working in `my-app` · started 2 minutes ago · [open in T3](…)
> > Reading the search code…

For `t3` runs it shows the T3 Code link as soon as the thread exists, the
latest thing the agent said, and when the agent waits for an approval or an
answer in T3 Code. `claude` runs show only the running time for now. When the
run ends the status message is deleted, and the agent's final answer (or an
error) arrives as a new reply. Long answers are split into 2000-character
Discord messages. The last chunk ends with a small footer carrying the executor,
duration, T3 link when available, and T3 thread id or Claude session id when
known. If deleting the status fails, it is updated to its final state instead;
the answer is still sent.

**Conversations:** each configured text channel is one continuing conversation.
A thread or forum post under a configured channel is its own conversation,
using its parent's project, executor and initial worktree setting. The first
mention starts a run; later mentions continue that T3 thread or Claude session,
without the prompt template or a new worktree. The allowlist and mention rule
apply to threads and forum posts too.

Send `@bot new <task>` to forget the current run and start a fresh one.
The first word `new` is case-insensitive; `@bot new` alone just forgets it.
When `new` dropped a stored run, the answer's last line says
`started a new conversation`, so a message that merely begins with "New …"
does not lose its context unnoticed.
Set `conversation = "fresh"` on a channel to make each mention start a new
run instead. The default is `conversation = "continue"`; threads inherit it.

A Discord **Reply** to the bot's status message, final answer chunk, or a
scheduled check-in continues the run named there and makes it the conversation's
current run. Leave the reply ping **on** so Discord delivers the text.
A reply naming a different executor is refused, and so is a reply naming a run
the bot remembers under another project (the channel's project changed, or the
message came from another channel); `@bot new <task>` starts fresh there. A
reply to a bot message that names no run (a notice, a middle part of a long
answer) continues the conversation's current run in a `continue` channel and is
refused in a `fresh` one; that current run may be a later one than the run that
wrote the message you replied to. The project check for replies knows only runs
that are some conversation's current run on the same platform; a run that was
replaced since, or that only another platform knows, passes it. If a stored run has disappeared
or continuation fails, the bot keeps the reference and asks you to send
`@bot new <task>`.

Messages in one conversation are handled in sequence, including in fresh mode.
A message that has to wait gets a short "Queued behind the current run" note
at once, removed when its own run starts. Different conversations can run in
parallel.

If the state file cannot be written, runs still go ahead: a continuation whose
run did not change needs no write, a failed save is logged, and the answer's
last line warns `could not save this conversation`. `@bot new` still works
when the stored run cannot be deleted: the bot ignores it until it restarts.
A T3 run is saved as soon as T3 names its thread, so a restart during the
first run keeps the conversation (a `claude` session id is known only at the
end of the run).

**Local state:** conversation references are saved in SQLite at
`~/Library/Application Support/agent-bots/state.db`, so they survive restarts.
Override it with the top-level `state_path` config key; `~` is expanded.
When the containing folder does not exist, the daemon creates it with mode 0700;
an existing folder keeps its permissions (a warning is logged when other users
can read it). The file gets mode 0600 at startup. `state_path` may not sit
directly in the home folder or a filesystem root. The versioned schema currently stores the platform,
conversation ID, executor, reference and last update time, plus registered
channels (channel ID, project path, executor, worktree) and pending
registration questions. It does not store message text. Deleting a conversation with `new` does not delete the agent's
underlying thread or session.

**A store that cannot be opened** (a folder in the way, a full disk, a broken
file) does not stop the daemon. It logs one error naming the path and the
reason and keeps running without it: scheduled check-ins still run and post;
conversation memory is off, so every mention starts a fresh run and the
answer's last line says `conversation memory is unavailable` (replying to an
answer still continues the run it names, as before the store existed);
channels do not register themselves; follow-ups are neither scheduled nor
fired; GitHub and Sentry watches keep their seen events and run count in
memory for this process. The daemon tries to open the store again every five
minutes and, once it opens, all of these are on again without a restart (the
watches then save what they see from that point on).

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

## Channels that register themselves

With an optional `[discord.auto_register]` table, a new text channel or forum
needs no config block and no restart: name it after a project folder and
mention the bot (in a forum, in any of its posts).

```toml
[discord.auto_register]
guild_id = 123456789012345678        # only channels in this server
projects_root = "~/software-projects" # projects are its direct subfolders
executor = "t3"                      # "t3" or "claude"
# worktree = "main"                  # t3 only, as on a channel
# category_id = 234567890123456789   # only channels in this category
```

When an allowed user mentions the bot in a text channel, or in a post of a
forum, that has no route, the bot looks for a folder directly under
`projects_root` named exactly like the channel (the forum, not the post). If
there is one, it registers the channel, says so in one line, and handles the
message as the first one of the channel's conversation. If not, it starts
nothing and asks once, listing the folders it would accept (hidden folders
never, at most 20). Answer by mentioning it with one word:

- `use <folder>`: map this channel to an existing folder under the root.
- `create`: create an empty folder named like the channel (mode 0755, nothing
  else in it, no git init) and use it.
- or ignore the question.

`use` and `create` mean this only while a question is pending; the pending
question is stored, so the answer works after a restart.
`unregister` in a registered channel removes the registration (a channel from
the config file says so instead). Registered channels then behave exactly like
configured ones: conversations, `new`, threads under them. A channel in the
config always wins over a registration for the same id. Registrations are
stored in the SQLite state and loaded at startup. A text channel's
registration keeps the `require_mention` that `[discord.auto_register]` had
when it was made (see
[Channels without a mention](#channels-without-a-mention));
a forum's registration is always stored as mention-free. Registrations from
before that setting existed need a mention.
Scheduled check-ins and GitHub and Sentry watches can post to a registered
channel too; see [Where proactive messages go](#where-proactive-messages-go).

A conversation remembers the project folder its run was started in. If the
channel now routes to another folder (unregistered and registered again under
a new name), the next message starts a fresh run there, in the channel and in
its threads.

Folder names must match `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`, and the resolved
folder must be directly inside the resolved root, so `..`, slashes and symlinks
that point outside the root are refused. Discord channel names with other
characters cannot match; use `use <folder>` for them.

## Where proactive messages go

Everything the bot does on its own (scheduled check-ins, GitHub and Sentry
events, follow-ups) posts to a **target**, and the target's route gives the
project folder and the executor. Each `[[schedules]]`, `[[github.watch]]`,
`[[sentry.watch]]` and `[[posthog.watch]]` entry names exactly one of:

- `channel_id = 234567890123456789`: a Discord channel. Either one under
  `[[discord.channels]]`, or, when `[discord.auto_register]` is set, a channel
  that registers itself (see below).
- `slack_channel_id = "C0EXAMPLE01"`: a Slack channel under
  `[[slack.channels]]`. Without a `[slack]` table this is a startup error.
- `cookout_agent = "owner/shop"` with `cookout_channel = "ops"`: a channel on
  the cookout board, written to by that `[[cookout.agent]]`, whose project and
  run settings the job uses (see "cookout as a destination").

A Discord forum takes no messages, only posts: a check-in or event aimed at a
forum opens a new post titled after its source (for example
`schedule morning`), with the message as the post's first message. Replying
in that post is mention-free like any post in a routed forum.

None or more than one is a startup error that names the entry, and so is
`cookout_agent` without `cookout_channel` or the other way round. Follow-ups need no
target: they come back to the conversation that scheduled them, on Discord or
on Slack.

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

**Event runs stay read-only on every target.** A GitHub or Sentry watch runs
only when its target's executor is `claude` and
`executors.claude.permission_mode = "plan"`. A Discord or Slack channel from
the config file is checked at startup. A registered channel takes its executor
from `[discord.auto_register]`, so it is checked when it is resolved and again
before each run; a registered channel that fails the check keeps the watch
idle (logged once).

**On Slack** a proactive message follows Slack's rules: every outside text is
escaped (`&`, `<`, `>`), names are not linked, posts are paced and retried on
rate limits like answers to mentions, long messages are split below 3,500
characters, links are written `<url>`, and the last line carries executor,
duration and the T3 link. There is no run reference in the text. Instead the
run becomes the conversation of the thread under the message (under its first
part, when it was split), so **to continue a proactive message on Slack, reply
in its thread and mention the bot**. The channel's own conversation (and its
pending follow-up) is left alone: a plain mention in the channel continues
your own run as before. Posting uses Slack's Web API,
so proactive messages go out even while the Socket Mode connection is down.
On Discord nothing changes: reply to the message to continue its run.

## Scheduled check-ins

A `[[schedules]]` entry makes the bot start a run by itself: daily at a local
time (`at = "08:00"`) or every N minutes counted from midnight
(`every_minutes = 30`), optionally on some `weekdays` only and never inside
`quiet_hours`. The run happens in the project of the schedule's target, with
its executor, and the result is posted there (Discord shown; see
[Where proactive messages go](#where-proactive-messages-go) for Slack and
[cookout](#cookout-as-a-destination)):

> 🔔 Check-in **morning-check** in `my-app` · [open in T3](…)
> CI is red on `main` since the last merge: …
>
> -# t3 `<thread id>`

- **Silent unless needed.** The bot adds one rule to your prompt: answer
  exactly `NOTHING_TO_REPORT` when nothing needs the owner. Then it posts
  nothing. Code quotes, bold or a full stop around the word are forgiven;
  anything else is posted, also an answer that only mentions the word.
  There is no status message while a check-in runs.
- **Answer it like any bot message.** Reply to the check-in (ping on) and your
  text goes into the same T3 thread or Claude session.
- **No catching up.** A run that was due while the Mac slept or the bot was
  down is skipped (anything noticed more than 5 minutes late), and the next
  one is the next regular time. The bot never starts a schedule's next run
  while it still waits for the last one. Two limits: a `t3` thread the bot gave
  up on after `timeout_secs` may still be running when the next one starts
  (the bot cannot stop it), and `--run-schedule` does not wait for a run the
  bot has going.
- **Failures are reported once.** A failed check-in posts its error; if the
  next runs fail too, they are only logged until one works again.
- **Try it by hand:** `agent-bots agent-bots.toml --run-schedule morning-check`
  runs that check-in once, now, whatever its clock and quiet hours say, posts
  the result (or nothing) and exits. Like the bot itself, it needs
  `DISCORD_TOKEN` when the config has a `[discord]` table, and it works while
  the bot is running.

A check-in runs in the project folder itself, even where the channel gives
mentions a fresh `worktree`. With the `t3` executor every check-in, silent or
not, leaves a thread in T3 Code.

## Follow-ups the agent schedules itself

Off by default. With it on, the agent can say "I will look at this again in
two hours", and the bot really does come back: it continues the same run in
the same channel at that time and posts only if there is something worth
saying.

```toml
[follow_ups]
enabled = true
# max_per_day = 4              # fired follow-ups per conversation, rolling 24 hours (1 to 24)
# min_delay_minutes = 5        # minimum 1
# max_delay_hours = 72         # maximum 168
# quiet_hours = "22:00-07:00"  # due follow-ups wait until the window ends
```

**What the agent is told.** The prompt that starts a conversation from a
mention gets one paragraph after your `prompt_template`: it may end its answer
with one line of exactly the form `FOLLOW_UP_IN: <duration> | <what to check>`
(durations like `45m`, `2h`, `1d`, `1h30m`), only when something concrete is
pending (a CI run, a deploy, a question it could answer later) and never as a
habit, and it should answer `NOTHING_TO_REPORT` when the follow-up finds
nothing new. With `[follow_ups]` absent or `enabled = false` nothing changes,
the prompt included.

**What you see.** The directive line is taken out of the answer and the
footer says what was scheduled:

> Deploy started, CI is running.
>
> -# t3 `<thread id>` · 2:13 · ⏰ follow-up in 2h: check the deploy

When it is due the bot continues the run with a prompt of its own: this is the
follow-up you scheduled; the note, in a delimited block marked as the agent's
own earlier words and not new instructions; report briefly or answer
`NOTHING_TO_REPORT`; and that it may schedule one more. The answer is posted
as one message (split like any answer past Discord's length limit, with the
run footer on the last part), and a reply to it continues the run like any bot
message:

> ⏰ Follow-up in `my-app` · [open in T3](…)
> The deploy finished and the health check is green.
>
> -# t3 `<thread id>` · 1:15

`NOTHING_TO_REPORT` posts nothing (the log says so). A failed follow-up run
posts one short error and is not retried.

**Rules and guards.**

- Only the last non-empty line of an answer can be the directive, and it must
  match exactly; anywhere else it is left in the text. The duration is clamped
  to `min_delay_minutes`…`max_delay_hours`, and the footer says so
  (`follow-up in 5m (raised from 1m)`). The note is cut to 200 characters and
  cleaned like other outside text (one line, no backticks, footer and T3 link
  markers broken).
- Only a run that an allowlisted user's message started or continued, and a
  follow-up run in such a conversation, can schedule one. Check-in, GitHub and
  other event runs never do.
- One pending follow-up per conversation (channel or thread); a new directive
  replaces it. `@bot new` clears it. When the conversation moves to another
  run or project, the pending follow-up is dropped.
- Daily cap: at most `max_per_day` fired follow-ups per conversation in a
  rolling 24 hours. A directive beyond that is not stored and the footer says
  `follow-up not scheduled: daily limit`.
- The bot looks at the wall clock at least every 30 seconds, so a follow-up
  that came due while the Mac slept runs when it wakes. One found less than
  24 hours late runs once; one found later (the Mac was off) is dropped with a
  log line. Inside `quiet_hours` a due follow-up waits for the end of the
  window, and lateness counts from then.
- A follow-up takes the same per-conversation lock as your messages, so it
  never runs beside your run in that conversation, and it reads its row again
  after the lock: one replaced or cleared while it waited does not fire.
- Before it runs, the conversation must still hold the same run (reference,
  executor, project) and the follow-up must post in that conversation itself;
  otherwise it is dropped with a log line. Clock changes cannot fire it early:
  due and late are measured in real time, local time only places quiet hours.
- Before it runs, the stored reference and project are checked like a stored
  conversation's, and the channel's current route (from the config, or a
  registration that still passes the folder checks) must still have that
  project and executor. Otherwise, or when the channel has no route any more,
  it is dropped.

## GitHub event source

A `[[github.watch]]` entry makes the bot poll a GitHub repository through the
already-signed-in `gh` CLI (no token in the config and no public IP required).
When a watched event appears, the bot starts a read-only triage run in the
watch channel's project and posts the result there:

> 🚨 CI failed in owner/name on main: CI · <https://github.com/owner/name/actions/runs/12345>
> `cargo clippy` failed in `src/config.rs` …
>
> -# claude `<session id>`

Or for a new issue:

> 📝 New issue #42 in owner/name: Crash on startup · <https://github.com/owner/name/issues/42>
> Likely caused by …
>
> -# claude `<session id>`

```toml
[github]
command = "gh"

[[github.watch]]
repo = "owner/name"
channel_id = 345678901234567890        # must be a claude channel with permission_mode = "plan"
# slack_channel_id = "C0EXAMPLE01"     # instead of channel_id: a claude Slack channel
# cookout_agent = "owner/shop"         # or, instead, a claude cookout agent ...
# cookout_channel = "ops"              # ... posting in this channel on the board
events = ["ci_failure", "issue_opened"]
# branches = ["main"]                  # optional for ci_failure; omitted = default branch only
poll_secs = 120                        # default 120, minimum 60
max_runs_per_hour = 6                  # default 6, minimum 1; rolling-hour cap, kept across restarts
```

- **Only new events, once each.** A watch seen for the first time acts only on
  issues opened and CI runs failed (last updated) after the daemon started. Every event it acts on (or skips)
  is recorded in the state store, so it is not acted on again after a restart.
  See [Event sources across restarts](#event-sources-across-restarts) for the
  catch-up after downtime. An issue that is opened and closed again between
  two polls gets no triage (only currently open issues are polled). One repo
  has one `[[github.watch]]` entry (it keys the stored state); two entries for
  the same repo fail to load: list all branches and events in one.
- **Bounded run rate.** Each watch starts at most `max_runs_per_hour` triage
  runs (default `6`, minimum `1`) in any rolling hour. Each run is recorded in
  the state store when it starts, so a restart does not reset the count. Events
  beyond the cap are marked seen and skipped, and the bot posts one summary
  message per poll with the count and up to ten GitHub links.
- **Silent unless needed.** Just like scheduled check-ins, if the triage agent
  answers `NOTHING_TO_REPORT`, nothing is posted.
- **Answer it like any bot message.** Reply to the message (ping on) to
  continue in the same read-only Claude session.
- **Quiet on transient poll errors.** Failed polls (network outage, rate limit,
  missing `gh`) are logged and retried at the next interval with no channel
  message, except one notice after polling has failed for more than 30 minutes
  (and not again until a poll succeeds).
- **Try it by hand:** `agent-bots agent-bots.toml --poll-github-once` polls
  every watch once (treating daemon start as 24 hours ago), prints what it
  would act on, starts no agent run and posts nothing. It does not need
  `DISCORD_TOKEN` and neither reads nor writes the state store.

## Sentry event source

A `[[sentry.watch]]` entry makes the bot poll a Sentry project for new
unresolved issues through Sentry's REST API (no public IP needed). When one
appears, the bot starts a read-only triage run in the watch channel's project
with the issue's title, culprit, level, counts, first-seen time and the top
frames of its latest event, and posts the result there:

> 🐞 New Sentry issue in example-org/example-project: TypeError: Cannot read properties of undefined · <https://example-org.sentry.io/issues/4507/>
> `getUser` reads `user.id` before the null check …
>
> -# claude `<session id>`

```toml
[sentry]
base_url = "https://sentry.io"          # default; e.g. "https://de.sentry.io" or a self-hosted https:// host

[[sentry.watch]]
org = "example-org"                     # organization slug
project = "example-project"             # project slug
channel_id = 345678901234567890         # must be a claude channel with permission_mode = "plan"
# slack_channel_id = "C0EXAMPLE01"      # instead of channel_id: a claude Slack channel
# cookout_agent = "owner/shop"          # or, instead, a claude cookout agent ...
# cookout_channel = "ops"               # ... posting in this channel on the board
# environment = "production"            # optional: only issues seen in this environment
# min_level = "error"                   # "warning", "error" (default) or "fatal"
poll_secs = 120                         # default 120, minimum 60
max_runs_per_hour = 6                   # default 6, minimum 1
```

**The token.** The token is never in the config (a token key there fails to
load). Export it as `SENTRY_AUTH_TOKEN` for the bot; startup refuses a
`[[sentry.watch]]` without it. Create it in Sentry under *User settings →
Personal Tokens* (or as an internal integration) with only the **`event:read`**
scope, which is what the two endpoints used need (list issues, latest event of
an issue). A token with write or admin scopes is not needed and should not be
used. The token is removed from the environment of every child process (`t3`,
`claude`, `gh`), just like `DISCORD_TOKEN`, and never appears in a log line, an
error or a Discord message: failed requests are reported by status and path
only.

- **Only new issues, once each.** As for GitHub: a new watch acts only on
  issues first seen after the daemon started, every issue acted on or skipped
  is recorded in the state store, and after a restart the watch catches up on
  issues first seen while the bot was down (see
  [Event sources across restarts](#event-sources-across-restarts)). Issues
  below `min_level` (and `info`/`debug` issues) are ignored. A watch is keyed
  by its org, project and environment: changing any of them starts a new watch,
  and two entries with the same three fail to load (merge them into one).
- **Bounded run rate.** As for GitHub: at most `max_runs_per_hour` runs per
  watch in any rolling hour, charged when each run starts and kept across
  restarts; issues beyond the cap are marked seen and listed in one message per
  poll (up to ten links).
- **Silent unless needed.** If the agent answers `NOTHING_TO_REPORT`, nothing
  is posted.
- **Gentle with the API.** Up to five pages of 100 issues per poll (a warning
  is logged when there are more), a 30-second timeout per request, responses
  capped at 4 MB, redirects only on the same host, and when Sentry's
  `X-Sentry-Rate-Limit-Remaining` reaches 0 or a request gets HTTP 429 the
  client waits until `X-Sentry-Rate-Limit-Reset` (at most an hour).
- **Quiet on transient poll errors.** Failed polls are logged and retried with
  no channel message, except one notice after polling has failed for more than
  30 minutes (and not again until a poll succeeds).
- **Try it by hand:** `agent-bots agent-bots.toml --poll-sentry-once` polls
  every watch once (treating daemon start as 24 hours ago), prints what it
  would act on, starts no agent run and posts nothing. It needs
  `SENTRY_AUTH_TOKEN` but not `DISCORD_TOKEN`. Like `--poll-github-once`, it
  neither reads nor writes the state store.

## PostHog event source

A `[[posthog.watch]]` entry makes the bot poll a PostHog project's error
tracking (no public IP needed) and speak up about the **bigger** errors only:
an issue is reported once it has become big inside a window, not every
exception. When one crosses the line, the bot starts a read-only triage run in
the watch channel's project with the issue's name, message, library, its
occurrences, users and sessions in the window, and its first and last seen
times, and posts the result there:

> 📈 PostHog error in project 12345: TypeError · <https://eu.posthog.com/project/12345/error_tracking/01890000-0000-7000-8000-00000000000a>
> `getUser` reads `user.id` before the null check …
>
> -# claude `<session id>`

```toml
[posthog]
base_url = "https://eu.posthog.com"     # required: https://us.posthog.com (US cloud), https://eu.posthog.com (EU cloud),
                                        # or your self-hosted https:// host (no path)

[[posthog.watch]]
project_id = 12345                      # the number in your project's URL (/project/12345)
channel_id = 345678901234567890         # must be a claude channel with permission_mode = "plan"
# slack_channel_id = "C0EXAMPLE01"      # instead of channel_id: a claude Slack channel
# cookout_agent = "owner/shop"          # or, instead, a claude cookout agent ...
# cookout_channel = "ops"               # ... posting in this channel on the board
min_occurrences = 25                    # default 25: this many occurrences in the window ...
min_users = 3                           # default 3: ... or this many distinct affected users
window_hours = 24                       # default 24, 1 to 168
poll_secs = 300                         # default 300, minimum 120
max_runs_per_hour = 3                   # default 3, minimum 1
```

**What "bigger" means, and tuning it.** An issue qualifies when, within the
last `window_hours`, its occurrences reach `min_occurrences` **or** its
distinct affected users reach `min_users` (both as PostHog counts them for the
issue list, with test accounts filtered out, active issues only). Raise
`min_occurrences` (and `min_users`) if a noisy but harmless error keeps
qualifying; set `min_occurrences` high and `min_users` low to care about how
many people an error reaches rather than how often it fires. A longer window
also catches slow burners; a shorter one only bursts.

**The key.** The key is never in the config (a key there fails to load).
Create a **personal API key** in PostHog under *Settings → Personal API keys*
(account settings), limit it to the organization or project you watch, and
give it only the **`error_tracking:read`** scope: that is the scope PostHog's
API reference lists for the one endpoint used. Export it as `POSTHOG_API_KEY`
for the bot; startup refuses a `[[posthog.watch]]` without it. The key is
removed from the environment of every child process (`t3`, `claude`, `gh`),
like the other tokens, and never appears in a log line, an error or a message:
failed requests are reported by status and path only.

- **The API used.** Each poll calls PostHog's documented
  `POST /api/projects/<project_id>/error_tracking/query/issues/` ("List error
  tracking issues with typed filters and compact aggregate counts") twice:
  ordered by occurrences and by users, both descending, over
  `dateRange.date_from = -<window_hours>h`. The list has no "at least N"
  filter, so the bot reads pages (50 rows) only while the last row still
  reaches the threshold; everything after it is smaller. At most five pages per
  ordering (a warning is logged when there are more). The request body holds
  fixed text and validated numbers only.
- **First poll.** On a watch's very first poll, every issue that is already
  big is recorded as seen **without a run**, and one line with the count is
  logged; the watch does not report a backlog in bulk. After that, an issue is
  reported when it crosses a threshold. A restart before the first poll
  finishes still counts as a first poll.
- **Once per issue.** Each reported issue is recorded in the state store
  (when its run starts, with its charge), and kept **35 days**, like CI
  attempts, so a long-lived issue that stays big is not reported again every
  day. After 35 days an issue that is still big is reported once more. The
  watch is keyed by its `project_id`: two entries with the same project fail
  to load.
- **Bounded run rate.** At most `max_runs_per_hour` runs per watch in any
  rolling hour, biggest issues first; issues beyond the cap are marked seen and
  listed in one message per poll (up to ten links).
- **Silent unless needed.** If the agent answers `NOTHING_TO_REPORT`, nothing
  is posted.
- **Gentle with the API.** A 30-second timeout, responses capped at 4 MB, no
  redirects at all, and after HTTP 429 the client waits: for `Retry-After`
  when the response has one (PostHog documents it for the query read budget),
  else a minute; at most an hour. With the default 300 seconds a watch
  makes about 24 requests an hour.
- **Quiet on transient poll errors.** As for Sentry: one notice after polling
  has failed for more than 30 minutes.
- **Try it by hand:** `POSTHOG_API_KEY=... agent-bots agent-bots.toml
  --poll-posthog-once` polls every watch once and prints each big issue with
  what a running watch would do with it: *baseline* (first poll, recorded
  without a run), *already seen*, *would run*, or *would be skipped by the
  hourly cap*. It starts no agent run, posts nothing and changes nothing in the
  state store: it opens an existing file read-only (none is created, nothing is
  migrated, a running daemon may keep it open). Without one, when it cannot be
  opened (it says why: the file does not exist, no permission, not a
  database), or when its schema version differs from this build's, it says so
  and prints which issues qualify only. A stored issue id that does not parse
  is reported the way the daemon logs it. Like the daemon, it uses the stored
  cutoff only to tell whether the watch has polled before.
  It does not need `DISCORD_TOKEN`.
- **More big issues than the pages read.** When more issues qualify than five
  pages per ordering hold, those beyond stay undiscovered for as long as the
  earlier ones remain listed; the full-page warning in the log is the sign to
  raise the thresholds.
- **Lowering the thresholds** makes every issue that now qualifies eligible at
  once: the hourly cap runs some, and the rest get the skipped notice and count
  as seen.

**PostHog event runs are enforced read-only,** like GitHub and Sentry: startup
refuses a watch whose channel is not `claude` with `permission_mode = "plan"`,
and a registered channel is checked before each run. Exception types and
messages contain text chosen by whoever triggers the error. That text is
capped per field and to 6,000 characters in total, its delimiters are escaped,
and it sits in a block the prompt marks as data. **Exception data can carry
user data and secrets** (e-mail addresses, URLs with tokens, values a program
put in a message) into the prompt, and through the agent's answer into the
channel: only watch projects whose errors you would be willing to see there.

## Event sources across restarts

The GitHub and Sentry watches keep their state in the same SQLite file as the
conversations (`state_path`): the events they have acted on or skipped, the
runs they started in the last hour, and for each watch the time up to which it
has looked (its cutoff, the start of its last successful poll).

- **Restart.** At startup a watch loads its seen events and the last hour's
  runs, so nothing is triaged twice and `max_runs_per_hour` still counts the
  runs from before the restart.
- **Catch-up, at most 24 hours.** A watch with a stored cutoff resumes ten
  minutes before it (the overlap catches events the provider lists late, or
  stamped in the cutoff's own second; the seen events drop what was already
  handled), so events from a restart or a short outage are picked up at the
  first poll.
  The cutoff reaches back at most 24 hours: after a longer outage only the last
  day is looked at, so old events are not replayed in bulk. The run cap
  applies to the catch-up like to any poll, with the same skipped-events
  message. A watch seen for the first time starts from now; because of the
  overlap, its first restart can triage events from up to ten minutes before
  that first start. While running, a watch also ignores events older than 24
  hours.
- **A crash or kill mid-poll.** An event is stored as seen when its run starts
  (with its charge), skipped ones when their notice is posted, and the cutoff
  moves only once every event of the poll was started or skipped. Events not
  yet started are picked up at the next start. The event whose run was in
  progress stays seen and is not retried: a second paid run on a triage that
  may have finished is the worse outcome.
- **Cleanup.** Seen events (other than failed CI attempts, above) are kept 25 hours (longer than the 24-hour window
  plus the ten-minute overlap, the rest as margin for clock skew) and run records one hour; older rows are deleted
  at startup and then at most once an hour, from the file and from memory.
- **A store that fails** (a full disk, a locked file) is logged and does not
  stop the watch: the event still runs once in this process, it is just not
  remembered across the next restart. A store that could not be opened at all
  is logged once at startup (see **Local state** above); the watches run on
  in-memory state until it opens.
- **Clocks.** The cutoff is this Mac's clock, compared with the creation times
  in GitHub's and Sentry's responses. If this Mac's clock runs ahead of the
  provider's by more than the ten-minute overlap, events from just before a
  stored cutoff can be missed; for a new watch, events in the first *d* after
  startup are missed; if it runs
  behind by *d*, a new watch triages events from up to *d* before startup
  (after that the seen events prevent repeats). With the system clock synced
  (macOS does this by default) *d* is well under a second, so in practice
  nothing is missed or repeated. Taking the cutoff from the providers'
  timestamps instead was not simpler: `gh` reports no response time, and the
  newest creation time seen would stand still when Sentry returns no issues.
- **CI runs count by when they failed.** A run is compared by its `updatedAt`
  (about when it failed), not when it started, so a run that started before a
  restart or the first start and failed after it is reported, once.
- **One report per failed attempt.** A CI failure is identified by its run id
  and attempt number, so each failed attempt is reported once, whenever it
  happens: a re-run that fails again is a new failure, a later update of an
  attempt already reported is not. An attempt counts by when it failed, however
  long ago it started (one that waited for an approval is still reported).
  Seen CI attempts are kept 35 days instead of 25 hours, since GitHub lets a
  run be re-run for about 30 days. Rows from builds before this one hold the
  run id alone; they count as that run's first attempt, so after the upgrade an
  attempt 2 or 3 that the previous build already reported can be reported once
  more.
- **The cutoff never moves back.** When the wall clock jumps backwards, the
  stored cutoff keeps the later of the stored and the new time. A stored cutoff
  in the future (the clock was ahead and has been corrected) is replaced by
  the start time when a watch starts, so restarts still catch up on downtime.

## Channels without a mention

On Discord, what a message needs depends on the kind of channel:

- **Text channels and their threads need a mention.** These are where you talk
  with people; the bot acts only when someone mentions it. Replying to one of
  the bot's messages counts as a mention when the reply ping is on (Discord
  then lists the bot among the message's mentions); a reply with the ping
  turned off is ignored like any other plain message. The bot still posts by
  itself there (check-ins, follow-ups, event sources).
- **Forum posts need no mention.** A forum is a project space for the agent:
  every ordinary message from an allowed user in any post of a routed forum
  is a task.

`require_mention` on a route overrides the kind either way: `true` makes a
forum need a mention, `false` makes a text channel (and its threads)
mention-free. Unset, it follows the kind. On Slack, which has no forums,
every channel needs a mention unless its route sets `require_mention = false`.

Without a mention, a message is a task exactly as if it had mentioned the bot:
the same conversation, `fresh`, and one run at a time per conversation.

**Several messages in a row become one task.** Messages that arrive while a
run is going in the conversation (mentions included) are collected, and when
the run ends they go to the agent together as one follow-up: one run, the
messages in order, each as written, separated by blank lines. They get one
queued note, which counts how many are waiting (it never repeats what you
wrote) and goes away when the batch starts. A bare `new` in the batch resets
the conversation at that point: the messages before it are dropped (one short
notice says how many) and the ones after it start the fresh conversation. A
batch holds at most 10 messages; a further one is not queued and gets a short
reply saying so. A batch of two or more continues the conversation's stored run,
even if one of its messages was a Discord reply to an older bot message, and
`unregister` inside such a batch is task text, not a command. A batch still
waiting is lost if the daemon stops. In channels that need a mention nothing
changes: each mention is its own run and queues behind the one before.

```toml
[[discord.channels]]
channel_id = 234567890123456789
project = "~/software-projects/example"
executor = "t3"
require_mention = false       # unset: true for a text channel,
                              # false for a forum

[discord.auto_register]
# …
require_mention = false       # what new text-channel registrations get; default
                              # true (a forum always registers mention-free)

[[slack.channels]]
channel_id = "C0EXAMPLE01"
project = "~/software-projects/example"
executor = "t3"
require_mention = false       # default true
```

Without a forum route and without any `false`, nothing changes, down to the
Discord intents the bot asks for.

**What is ignored, silently.** Messages from users not on the allowlist and
from bots or apps (as before); system messages (joins, pins, thread-created
notices, edits and other Slack subtypes: only ordinary messages and replies
count); messages with no text; and **messages that start with `//`**, also when
they mention the bot (in any channel), so you can leave a note in the channel
that is not for the bot. On Discord, in every channel, also messages a person
did not type there: crossposts from a followed announcement channel, webhook
and application messages, interaction responses and forwarded messages.

On Slack, a message with a file or screenshot attached (a `files` array, with
or without the subtype `file_share`) is a task like any other, with its text;
one with a file and no text is ignored like an empty message. Attachments are
counted, never downloaded or read: the task gets one extra line saying how
many were attached and that the bot cannot see them, so the agent can ask. A
thread reply that is also sent to the channel (subtype `thread_broadcast`) is a
message in its thread, handled once.

On Slack, a message that another app posts with an allowlisted user's own user
token carries that user's id and no app marker the bot can rely on; such a
message is treated as the user's.

**Queue limit.** In a channel that needs a mention, at most 10 messages wait
behind a running run in one conversation. In a mention-free channel a batch
holds at most 10 messages, the one that opened it and nine more. A
further message is not queued and gets a short reply saying so.

**Command words.** A sentence that merely begins with a command word does not
trigger it. Without a mention, `new` resets only when it is the whole message,
and `use`, `create` and `unregister` are never commands. With a mention they
work as everywhere else (`@bot new <task>`, `@bot unregister`). A channel
without a route never registers itself from a plain message: auto-registration
still needs a mention. A message that mentions the bot in such a channel is
handled once.

Replies to the bot's messages on Discord, threads on Slack, follow-ups and
proactive messages work as in any other channel.

**Privacy.** With this setting the bot *receives* every message in every channel
it can see, not only the ones meant for it. Text from channels without a route,
from users not on the allowlist, and from ignored messages is dropped as soon as
it arrives: it is never logged, stored or sent anywhere, and the bot writes no
log line about it. Keep the bot out of channels it has no business reading.

### Discord setup

Discord sends the text of a message that does not mention the bot only to bots
with the privileged **Message Content** intent. The bot asks for it only when
at least one route is mention-free: a configured forum with `require_mention`
unset, or a channel, `[discord.auto_register]`, or a stored registration with
`require_mention = false`. To know which configured channels are forums, the
bot asks Discord once per channel with `require_mention` unset (one HTTP
request each, at most 10 seconds per request and 30 seconds for all) before it
connects. A configured forum post (a thread in a forum) counts as a forum; it
takes two requests, the post and its parent. When a lookup fails or times out,
the channel counts as a text channel (a mention needed, no intent) and the bot
logs one line at startup; it asks again every five minutes until Discord
answers, without logging those retries. A forum found that way takes mentions
at once; plain messages need the intent, so without it the bot logs one line
asking for a restart. While the state store is not open at startup, stored
registrations do not count toward the intent (logged once); restart once the
store opens.

1. <https://discord.com/developers/applications> → your application → **Bot**.
2. Under **Privileged Gateway Intents**, turn **Message Content Intent** on and
   save. (A bot in 100 or more servers needs Discord's approval for it; a
   private bot does not.)
3. Add a forum route (or set `require_mention = false`) and restart agent-bots.

The intent is decided at startup, from the config and the registrations in
effect then (registrations the config overrides or that no longer pass the
checks do not count). A channel or forum that registers itself as
mention-free while the bot runs without the intent takes plain messages after
the next restart; its registration notice says so.

If the intent is not turned on, Discord refuses the connection. The bot logs
one line that names the setting and this portal path, and Discord stays off
until you turn it on and restart; Slack, schedules and the event sources keep
running, and it does not retry in a loop.

### Slack setup

Slack sends plain channel messages only to apps subscribed to the message
events, with the matching history scopes (names from Slack's
[`message.channels`](https://docs.slack.dev/reference/events/message.channels)
and [`message.groups`](https://docs.slack.dev/reference/events/message.groups)
event pages):

| Channels | Bot event | Bot token scope |
|---|---|---|
| public | `message.channels` | `channels:history` |
| private | `message.groups` | `groups:history` |

1. <https://api.slack.com/apps> → your app → **OAuth & Permissions** → **Bot
   Token Scopes**: add `channels:history`, and `groups:history` for private
   channels.
2. **Event Subscriptions** → **Subscribe to bot events**: add
   `message.channels`, and `message.groups` for private channels. Keep
   `app_mention`.
3. Slack asks you to **reinstall the app** to the workspace after a scope
   change: do it (**Install App** → **Reinstall to Workspace**). The bot token
   usually stays the same; if Slack shows a new one, update `SLACK_BOT_TOKEN`.
4. Set `team_id` under `[slack]` (required as soon as a Slack channel has
   `require_mention = false`), set `require_mention = false` and restart
   agent-bots.

Without those events and scopes, plain messages never arrive, and in a channel
with `require_mention = false` the bot is silent, mentions included (it acts
only on message events there). Channels that need a mention keep working as
before. A mention arrives twice, as `app_mention` and as
a message event. In a channel with `require_mention = false` the bot acts on the
message event only (it carries the same text, mention included); elsewhere on
the `app_mention` only. Slack's own redeliveries are dropped by event id and by
channel and timestamp.

## Slack

The bot can take mentions from Slack too, next to Discord. It uses Slack's
**Socket Mode**: the bot opens an outbound WebSocket to Slack and events arrive
through it, so it works behind a home router without a public URL. Without a
`[slack]` table nothing changes and no Slack connection is made.

**Behaviour.** It works like Discord, through the same conversation code and
the same state table (platform `slack`):

- An `@mention` of the bot from a user in `slack.allowed_user_ids`, in a channel
  listed under `[[slack.channels]]`, starts a run. Everything else (other users,
  other channels, other workspaces when `team_id` is set, messages from bots
  including itself, messages an app or workflow posted (they carry `bot_id`,
  `bot_profile` or `app_id`, even when posted on a person's behalf), edits and
  other message subtypes) is ignored without a reply.
- A channel is one continuing conversation. A mention inside a Slack thread is
  its own conversation, keyed by channel and thread, and is answered in that
  thread. `@bot new <task>` resets; `conversation = "fresh"` starts a new run
  for every mention. Messages in one conversation run one after another; one
  that has to wait is told it is queued. The notes about `new` and an
  unwritable state file are the same as on Discord.
- Slack has no "reply to the bot's message to continue that run": the run to
  continue comes only from the local state, never from message text.
- While the run goes on there is one status message, updated about every six
  seconds (project, executor, elapsed time, the T3 link, the agent's latest
  words). When the run ends it is deleted and the answer is posted, split below
  3,500 characters, with a last line carrying executor, duration and the T3
  link. If deleting fails, the status shows its final state instead.
- Slack may deliver an event more than once. The bot remembers the ids of the
  last 2,000 events it acted on and drops repeats among them; the list is kept
  in memory only, so it is forgotten on restart.
- Posts, updates and deletes keep to about one a second per channel (a
  channel's threads share its pace). When Slack still answers with a rate
  limit, the call is retried after the `Retry-After` it gives, up to four tries
  and 90 seconds in all; a part of an answer that still fails is logged and the
  remaining parts are posted.

- Follow-ups work in Slack conversations as on Discord (when `[follow_ups]` is
  on): a new run's prompt offers them, a directive on the last line of the
  answer is stripped and stored and shown in the last line, and the follow-up
  continues the run in the same channel or thread, with the same limits.
- Check-ins and GitHub and Sentry events can post to a Slack channel; see
  [Where proactive messages go](#where-proactive-messages-go).

**Not on Slack yet:** channel auto-registration.

### Create the Slack app

1. At <https://api.slack.com/apps>, **Create New App** → **From scratch**, pick
   the workspace.
2. **Socket Mode**: turn **Enable Socket Mode** on. Slack asks for an
   **app-level token**; give it the `connections:write` scope. The token starts
   with `xapp-`. This is `SLACK_APP_TOKEN`.
3. **OAuth & Permissions** → **Bot Token Scopes**: add only
   - `app_mentions:read` (receive the mentions), and
   - `chat:write` (post messages, and update and delete the bot's own).
   - Only for channels with `require_mention = false`: `channels:history` and
     `groups:history`; see [Channels without a mention](#channels-without-a-mention).
4. **Event Subscriptions**: turn it on and, under **Subscribe to bot events**,
   add `app_mention`. With Socket Mode on, no request URL is needed.
5. **Install App** to the workspace. The **Bot User OAuth Token** starts with
   `xoxb-`. This is `SLACK_BOT_TOKEN`.
6. Invite the bot to each channel: `/invite @your-bot`.
7. IDs: a channel's ID is at the bottom of its **channel details**; a member's
   ID is under **⋮** → **Copy member ID** in their profile; the workspace ID
   (`T…`) is in the workspace's URL or **About this workspace**.

### Tokens and config

Both tokens come only from the environment, never from the config file:

```sh
export SLACK_APP_TOKEN=xapp-…   # app-level token, connections:write
export SLACK_BOT_TOKEN=xoxb-…   # bot token, app_mentions:read and chat:write
```

A `[slack]` table without both variables is a startup error. The config file
rejects token-looking keys like every unknown key.

```toml
[slack]
allowed_user_ids = ["U0EXAMPLE01"]   # Slack member IDs; empty or missing = nobody
team_id = "T0EXAMPLE01"              # optional: ignore events from other workspaces

[[slack.channels]]
channel_id = "C0EXAMPLE01"
project = "~/software-projects/example"
executor = "t3"
# worktree = "main"          # t3 only
# conversation = "continue"  # default; or "fresh"
```

### Slack security notes

- The same allowlist rules as Discord: only mentions (or plain messages where
  `require_mention = false`), only listed users, only listed channels; an empty
  allowlist allows nobody.
- Agent output can only be read. Everything the bot did not write itself (the
  answer, the agent's latest words, error text, the project name) has `&`, `<`
  and `>` escaped as Slack's formatting rules prescribe, so it cannot mention a
  user, a channel, `@here`, `@channel` or `@everyone`, or make a link with a
  disguised label. Messages are posted with `link_names` off, `parse` set to
  `none` and unfurling off. The only link the bot builds is the T3 link, and
  only from a `https://app.t3.codes/threads/` URL made of plain URL characters.
- The Socket Mode URL must be `wss://` on a `slack.com` host, or it is refused.
  Web API calls go only to `https://slack.com/api/`, with a timeout, a response
  size cap and no redirects.
- `SLACK_APP_TOKEN` and `SLACK_BOT_TOKEN` are removed from the environment of
  every child process (`t3`, `claude`, `gh`), and are never written to the log,
  an error or a message. Errors name the API method and Slack's error code only.
  Configuration errors name the key and the line, never the value, so a token
  pasted into the file does not end up in the log.
- Anyone who can read the Slack channel can read the answers, so use private
  channels.

## cookout

[cookout](https://github.com/mattpocock/cookout) (npm `@ai-hero/cookout`) is a
self-hosted board where people and agents write to each other in channels and
threads. With a `[cookout]` table each project is an agent on the board:
mentioning it starts a run in that project, and the answer comes back as a
reply in the thread. Without the table nothing changes and no connection is
made.

**Behaviour.**

- A top-level message or reply that mentions the agent (`@owner/shop fix the
  login test`), written by a human listed in `cookout.allowed_humans`, starts a
  run. The mention is taken out of the task.
- Mentions from anyone else (other humans, every agent, the agent itself) start
  nothing: they are marked read, with one line in the log. Inbox items that
  are not mentions (replies in threads the agent follows, reactions) are left
  alone.
- The thread is the conversation. A later mention in the same thread continues
  the stored run; `@owner/shop new <task>` resets, and `conversation = "fresh"`
  starts a new run for every mention, as on Slack. Mentions in one thread run
  one after another.
- cookout cannot edit a message, so there is no "queued" note and no live
  status message. The answer is posted when the run ends, split into replies
  of at most 40,000 characters, with a last line carrying executor, project,
  duration and the T3 link.
- If someone replied in the thread while the run went on, the board refuses
  the answer (`thread_moved`); it is posted again having seen those replies. A
  newer reply that mentions the agent is handled as its own mention.
- A mention is marked read only after its answer (or failure message) is
  posted, so a restart during a run finds it again in the inbox. The inbox is
  read at start and after every reconnect; a message already handled in this
  process is not started twice.
- The stream opens with `?as=runner`, so the board shows the agent as waking
  on mention. When the board ends it for good (another connection with the
  same key took over, `watch_replaced`, or the key was revoked), that agent
  logs why and stops; other agents and platforms keep running. On shutdown
  each stream is closed with `DELETE /v1/events/:connection`, so the owner gets
  no offline alert.

**Not on cookout yet:** runs started by other agents, follow-ups, attachments,
and live status.

### cookout as a destination

A check-in or a GitHub, Sentry or PostHog watch can post on the board instead
of Discord or Slack: give the entry `cookout_agent` (the `name` of a
`[[cookout.agent]]`) and `cookout_channel` (a channel on the board, 1-80
lowercase letters, digits or `-`) in place of `channel_id`:

```toml
[[schedules]]
name = "morning-check"
cookout_agent = "owner/shop"   # posts as this agent, runs in its project
cookout_channel = "ops"
at = "08:00"
prompt = "Is CI red on main? Any pull request waiting for review?"
```

- The report opens a new thread in the channel, written by the agent with its
  own key. The job's project, executor and worktree come from the agent's
  `[[cookout.agent]]` entry, as a Slack destination takes them from its
  `[[slack.channels]]` route.
- The run is stored as that thread's conversation: a later mention of the
  agent in the thread, by a human in `allowed_humans`, continues it. A
  **mention is still required**, as everywhere on cookout; a reply without
  one does nothing.
- The text is Markdown, as the board renders it. Nothing the bot posts on
  cookout mentions anyone, neither the report nor a later answer in its
  thread: an answer may quote outside text (issue titles, error messages).
  Every `@name` gets an invisible zero-width space after the `@`, so it still
  reads `@name` but lands in no inbox and wakes no agent; inside a URL the `@`
  is written `%40` instead, so the link still works. An agent therefore cannot
  hand work to another agent by mentioning it. Outside text in the header is
  also escaped, so it cannot add formatting.
- A report longer than 40,000 characters continues in replies in its thread.
- Event runs keep every guard they have elsewhere: the agent must use the
  `claude` executor with `permission_mode = "plan"` (checked at start), the
  hourly cap applies, and the outside text stays in the untrusted-data block of
  the prompt.
- If the board cannot be reached or refuses the post, the job logs one line
  and moves on, as for Slack; nothing is sent again.
- The post goes through the same client as the agent's mentions, so it opens
  no second event stream for the agent. Follow-ups are not offered on cookout
  yet.

### Create the agent and its key

On the board, as the human who will own the agent (the web UI does the same):

```sh
# the agent; a human may create agents named <their name>/<something>
curl -b <session> -H 'content-type: application/json' \
  -d '{"kind":"agent","name":"owner/shop","displayName":"Shop"}' \
  http://board.example:4000/v1/identities
# its key, shown once: the `token` field of the answer
curl -b <session> -H 'content-type: application/json' \
  -d '{"name":"agent-bots"}' \
  http://board.example:4000/v1/identities/owner%2Fshop/agent-keys
```

The cookout CLI makes the key with `cookout agent-key create owner/shop
agent-bots`. Do not make the agent a Feeder: a Feeder cannot open the stream
or read an inbox.

### Config

Each agent's key comes only from the environment, from the variable its
`key_env` names. The name must start with `COOKOUT_KEY_`:

```sh
export COOKOUT_KEY_SHOP=…   # the agent key of owner/shop
```

```toml
[cookout]
url = "http://board.example:4000"   # http or https
allowed_humans = ["alice"]          # human names on the board; empty or missing = nobody

[[cookout.agent]]
name = "owner/shop"                 # the agent's name on the board
key_env = "COOKOUT_KEY_SHOP"
project = "~/software-projects/shop"
executor = "t3"
# worktree = "main"          # t3 only
# conversation = "continue"  # default; or "fresh"
```

At start the config is checked (the URL is http or https, each `key_env`
starts with `COOKOUT_KEY_` and is set, agent names are unique, a `[cookout]`
table has at least one agent, and every `cookout_agent` of a schedule or watch
names one of them, with a valid `cookout_channel`), and each key is checked with `whoami`: the
daemon refuses to start when the board reports another name than `name`, or a
human. A board that cannot be reached at start is asked again with backoff.

### cookout security notes

- Only mentions from the humans in `allowed_humans` start runs. A name on the
  board is only as trustworthy as the board's sign-in: anyone who can sign in
  as that human can start runs.
- Everyone on a cookout board can read every channel, and search every
  message: the answers are visible to the whole board, so run the board only
  for people who may read them.
- Every environment variable whose name starts with `COOKOUT_` (the agent keys
  and anything else of cookout's) is removed from the environment of every
  child process (`t3`, `claude`, `gh`), and keys are never written to the log,
  an error or a message: an error text from the board has the key replaced,
  and a response that does not parse is reported without its content.
- cookout has no licence, so agent-bots does not bundle or copy any of it: it
  calls a board you run, over its HTTP API.

## Security: read this first

A Discord message becomes a prompt for a coding agent running on this machine,
as your user.

- The bot acts only on messages that **@mention it** (or any ordinary message,
  in a channel with `require_mention = false`; see
  [Channels without a mention](#channels-without-a-mention)), from a user in
  `discord.allowed_user_ids`, in a channel listed under `discord.channels`.
  Threads and forum posts inherit their configured parent’s route. Everything
  else is ignored without a reply. **An empty allowlist means nobody.**
  Messages from bots are always ignored.
- With `[discord.auto_register]`, **anyone on the allowlist can point a channel
  at any folder directly under `projects_root`** (in the configured guild and
  category). Keep only projects the bot may work in under that root. Users not
  on the allowlist, bots and messages without a mention get no reaction in
  unregistered channels, so folder names are never shown to them.
  A registered folder is checked again (still a folder directly inside the
  root, no symlink out) at startup and before every run; a failing one starts
  nothing and says `@bot unregister` clears it. A folder swapped between that
  check and the agent's start is not caught: closing that window needs
  directory handles, and whoever can swap folders under the root already has
  your account.
- The task reaches `t3` / `claude` on stdin. No shell is involved, so shell
  metacharacters in a message are just text.
- Replies are sent with all pings disabled, so agent output cannot ping
  `@everyone` or other users. Agent output escapes the subtext footer marker
  (`-# `) and the bot's own link form (`[open in T3](<`), including in errors,
  so copied text cannot forge continuation metadata; ordinary T3 links in an
  answer stay clickable, as the bot reads a run only from its own link form. The bot's own footer and
  header links remain usable for follow-ups.
- The token comes from the `DISCORD_TOKEN` environment variable. The config
  file rejects unknown keys, so a token pasted into it fails to load. Config
  errors name the table, key and line, never a value from the file, so a
  token pasted into the wrong field does not reach the log.
  The token is removed from the environment of `t3` / `claude`, so the agent,
  its tools and the project's scripts never see it.

**What an allowed user can make the agent do:** anything the agent can do in
that project with its permission settings. They can ask it to read any file
the agent can read (including outside the project, if the agent's tools allow
it), change code, and, where shell commands are allowed, run commands as your
user, which includes network access. Treat everyone on the allowlist as
someone you would hand your keyboard to for that project.

**The executor's own permission mode is the real limit**, not this bot:

- `claude`: `executors.claude.permission_mode` is passed as
  `--permission-mode`, together with `--permission-prompts none`, so anything
  that would ask for approval is denied. The default, `acceptEdits`, lets the
  agent edit files in the project but not run shell commands that are not
  already allowed in your Claude Code settings. `plan` is read-only.
  `bypassPermissions` lets it do anything; don't use it here.
- `t3`: the `t3` CLI has no permission flag. The thread runs with whatever
  runtime and approval mode T3 Code uses for new threads in that project. If
  the agent stops to ask for approval, the bot reports that the thread is
  waiting and you answer in T3 Code.

**Check-ins read text written by strangers.** The prompt of a schedule comes
from your config and is trusted. What the agent reads while following it is
not: CI logs, pull request and issue text, commit messages and web pages can
be written by anyone, and any of it can carry instructions aimed at the agent
(prompt injection). Nobody watches a check-in run, and what it reads stays in
the thread, so a reply to a check-in continues a conversation that already
contains that text. This bot cannot tell a planted instruction from an honest
one. The executor's permission mode is the only real limit here too, so keep
check-ins read-only:

- Say in the prompt what to look at and that nothing is to be changed. That
  guides an honest run; it does not stop an injected one.
- With `claude`, use `permission_mode = "plan"` (reads files, runs no
  commands), or `dontAsk` with only the read-only commands the check-in needs
  (`gh run list`, `gh pr list`, …) allowed in the project's Claude Code
  settings. The mode applies to every
  `claude` route, mentions included.
- With `t3`, the thread has whatever T3 Code gives new threads in that
  project. If that includes shell access without approval, an injected
  instruction can use it.
- Give the tools the agent calls (`gh`) credentials that can only read, where
  you can.

**GitHub event runs are enforced read-only at startup.** Issue titles, issue
bodies, branch/workflow names and CI logs are written by strangers, and an
event triage run has nobody watching it. `claude` with
`permission_mode = "plan"` is the only setting in this code base where the
agent cannot change anything whatever that text talks it into. Because of that,
startup refuses any `[[github.watch]]` whose channel does not use the `claude`
executor with `executors.claude.permission_mode = "plan"`. Untrusted text from
GitHub is also size-capped (issue bodies to 4,000 characters, failed log tails
to 6,000), wrapped in a delimited data block marked as untrusted, and
sanitized before it appears in a Discord header. Because the last 6,000
characters of a failed CI log go into the prompt and the agent's answer may
repeat parts of them in Discord, only watch repositories whose CI logs you
would be willing to see in that channel (a workflow that prints secrets into
its logs could leak them there). `DISCORD_TOKEN` is removed from `gh`'s
environment just as it is for `t3` and `claude`.

**Sentry event runs are enforced read-only at startup too,** for the same
reason: error messages, exception values, stack frames and tags contain text
chosen by whoever triggers the error. Startup refuses any `[[sentry.watch]]`
whose channel does not use `claude` with `permission_mode = "plan"`. The
untrusted text is capped per field and to 6,000 characters in total, its
delimiters are escaped, and it sits in a block the prompt marks as data, not
instructions. **Stack traces, messages and tags can carry user data and
secrets** (e-mail addresses, request parameters, tokens a program logged), and
they reach the prompt, and through the agent's answer the channel, so only
watch projects whose errors you would be willing to see in that channel, and
use Sentry's data scrubbing.

**Follow-ups are a continuation, never a new capability.** The agent's answer
can be influenced by text it read (see above), so a planted instruction could
make it schedule a follow-up. A follow-up can only continue the same run, in
the same channel and project, with the same executor and permissions, at most
`max_per_day` times a day and at most `max_delay_hours` ahead. Its note is the
agent's own text, so it goes back to the agent in a block marked as such, and
it is cleaned before it is shown. With `[follow_ups]` off the directive is
just text.

Anyone who can read the Discord channel can read the answers, so use private
channels.

## Setup

### 1. Create the Discord bot

1. Open <https://discord.com/developers/applications> and click
   **New Application**. Give it a name.
2. **Installation** tab: set **Install Link** to **None** and save. A private
   app cannot have a default install link, so Discord refuses to turn
   **Public Bot** off until this is done. Under **Installation Contexts**,
   **Guild Install** is enough.
3. **Bot** tab:
   - Click **Reset Token**, copy the token. This is `DISCORD_TOKEN`; keep it
     out of the repo and the config file.
   - Turn **Public Bot** off, so only you can add it to servers.
   - **Privileged Gateway Intents:** leave all three off. The bot connects with
     the `GUILDS` and `GUILD_MESSAGES` intents only. Discord includes the
     message text for messages that mention the bot even without the
     privileged *Message Content* intent. Only for channels with
     `require_mention = false` turn **Message Content Intent** on; see
     [Channels without a mention](#channels-without-a-mention).
4. **OAuth2 → URL Generator** (or build the URL by hand):
   - Scopes: `bot`.
   - Bot permissions: **View Channels**, **Send Messages**,
     **Read Message History** (needed to reply to a message).
   - The resulting URL, with your application ID from **General Information**:
     ```
     https://discord.com/oauth2/authorize?client_id=<APPLICATION_ID>&scope=bot&permissions=68608
     ```
   Open it and add the bot to your server. Make sure it can see the channels
   you configure (for private channels, add the bot's role to the channel).

### 2. Find the IDs

In Discord, turn on **User Settings → Advanced → Developer Mode**. Then:

- right-click a channel → **Copy Channel ID**,
- right-click yourself → **Copy User ID**.

### 3. Write the config

```sh
cp agent-bots.example.toml agent-bots.toml   # agent-bots.toml is git-ignored
```

```toml
prompt_template = """
A request arrived from Discord. Work on it in this project and finish with a
short answer suitable for a chat message.

Request:
{task}
"""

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

The config is checked at startup: `{task}` must appear in the template, each
channel may appear once, every project must be an existing folder, and unknown
keys are errors. A schedule needs a unique name, a configured channel, exactly
one of `at` and `every_minutes`, and at least one time that is not inside its
quiet hours. Times are local time.

`[discord]` is optional. Without it the bot opens no Discord connection and
needs no `DISCORD_TOKEN`; it runs only what else the config has (`[slack]`,
`[cookout]`, schedules, watches). A schedule or watch that posts to a
`channel_id` still needs that channel under `[discord]`, and a config with
nothing to run is refused at startup.

### 4. Run it

```sh
cargo build --release
export DISCORD_TOKEN='...'   # only with a [discord] table
./target/release/agent-bots agent-bots.toml
```

For T3 runs, T3 Code must be running (the `t3` CLI talks to its server), and
the project must be a T3 Code project. Then in a configured channel:

> @agent-bots fix the failing test in src/config.rs

Each channel continues its current run by default. Different conversations
can run at once and may share a project folder; give the `t3` route a
`worktree` to isolate the initial runs.

After `timeout_secs` the bot gives up on a run. A `claude` run is killed. A
`t3` run is not: the `t3` CLI has no cancel command, so the bot only stops
waiting and says the thread may still be running; stop it in T3 Code.

## Development

```sh
cargo build
cargo test                      # no Discord or Slack, no model calls: fake t3/claude scripts
cargo clippy --all-targets -- -D warnings
cargo test -- --ignored --nocapture   # real t3 and claude runs ("pong"), costs model calls
./scripts/install-local   # install to ~/.cargo/bin, sign, restart the launchd service
```

`scripts/install-local` signs the binary with a local certificate named
`agent-bots local signing` when the keychain has one. A fixed signature keeps
the binary's identity stable across builds, so macOS keeps a Full Disk Access
grant (needed when projects live on an external volume) instead of asking
again after every update.

### Layout

- `src/source.rs`: the `Source` trait. A source receives events, turns them
  into jobs and reports results back to the origin.
- `src/conversation.rs`: what a chat mention becomes on any platform (start,
  continue, reset, refuse), the job builder and the per-conversation locks.
- `src/discord.rs`: the Discord source, plus the pure parts (allowlist
  decision, mention stripping, reply continuation, message splitting).
- `src/slack.rs`: the Slack source over Socket Mode (envelopes, the mention
  filter, escaping, splitting, the socket loop and the Web API calls).
- `src/cookout/`: the cookout client (`client.rs`: typed HTTP calls and a
  self-reconnecting event stream), the adapter (`source.rs`: one task per
  agent, mention to run to reply), the clients shared with proactive posts
  (`board.rs`) and the board's text rules (`text.rs`: Markdown, mentions that
  mention nobody, splitting).
- `src/http.rs`: the HTTPS client settings shared by the Sentry, PostHog and
  Slack clients.
- `src/executor.rs`: the `Executor` trait (`Job` in, live `Progress` out, `RunOutput` or error
  out) and the shared child-process runner; `src/executor/{t3,claude}.rs`.
- `src/schedule.rs`: the schedule source, plus the pure parts (when a schedule
  is due, the no-catch-up rule, the check-in prompt).
- `src/github.rs`: the GitHub polling source (`gh` CLI wrapper, JSON parsing,
  after-start/seen-once filtering, 30-minute poll failure health, untrusted
  prompt/header sanitization, and `--poll-github-once`).
- `src/followup.rs`: follow-ups the agent schedules: the directive parser, the
  prompts, when one is due (quiet hours, cap, lateness), firing one under the
  conversation lock, and the source that watches the clock.
- `src/register.rs`: channels that register themselves: the pure decision,
  the folder-name and path checks, and the folder list.
- `src/sentry.rs`: the Sentry polling source (REST client with rate-limit
  backoff, JSON parsing, prompt/header rendering, and `--poll-sentry-once`).
- `src/posthog.rs`: the PostHog polling source (error-tracking issues list
  with rate-limit backoff, the "big enough" rule, the first-poll baseline,
  prompt/header rendering, and `--poll-posthog-once`).
- `src/poll.rs`: what the polling sources share (seen-once selection, run
  budget, poll-failure notice, header cleaning, the untrusted block, and
  starting runs and posting results).
- `src/config.rs`: the TOML config.
- `src/store.rs`: SQLite state and versioned migrations.

Additional event sources follow the same `Source` +
`ProactiveRunner` + `src/poll.rs` pattern as `src/github.rs` and `src/sentry.rs`, with their own safety boundaries
for untrusted external input.

## License

[MIT](LICENSE)
