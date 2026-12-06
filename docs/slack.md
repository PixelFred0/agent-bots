# Slack

The bot can take mentions from Slack too, next to Discord. It uses Slack's
**Socket Mode**: the bot opens an outbound WebSocket to Slack and events arrive
through it, so it works behind a home router without a public URL. Without a
`[slack]` table nothing changes and no Slack connection is made.

## Behaviour

It works like Discord, through the same conversation code and the same state
table (platform `slack`):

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
  unwritable state file are the same as on [Discord](discord.md#conversations).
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
  continues the run in the same channel or thread, with the same limits. See
  [Follow-ups](follow-ups.md).
- Check-ins and GitHub, Sentry and PostHog events can post to a Slack channel;
  see [Where proactive messages go](configuration.md#where-proactive-messages-go).

**Not on Slack yet:** channel auto-registration.

## Channels without a mention

On Slack, which has no forums, every channel needs a mention unless its route
sets `require_mention = false`:

```toml
[[slack.channels]]
channel_id = "C0EXAMPLE01"
project = "~/software-projects/example"
executor = "t3"
require_mention = false       # default true
```

Batching, queue limits, `//` notes, command words and privacy rules work as
described in [Discord — Channels without a mention](discord.md#channels-without-a-mention).

Slack-specific rules:

- A message with a file or screenshot attached (a `files` array, with or without
  the subtype `file_share`) is a task like any other, with its text; one with a
  file and no text is ignored like an empty message. Attachments are counted,
  never downloaded or read: the task gets one extra line saying how many were
  attached and that the bot cannot see them, so the agent can ask.
- A thread reply that is also sent to the channel (subtype `thread_broadcast`)
  is a message in its thread, handled once.
- A message that another app posts with an allowlisted user's own user token
  carries that user's id and no app marker the bot can rely on; such a message
  is treated as the user's.

### Slack setup for mention-free channels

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
before. A mention arrives twice, as `app_mention` and as a message event. In a
channel with `require_mention = false` the bot acts on the message event only
(it carries the same text, mention included); elsewhere on the `app_mention`
only. Slack's own redeliveries are dropped by event id and by channel and
timestamp.

## Create the Slack app

1. At <https://api.slack.com/apps>, **Create New App** → **From scratch**, pick
   the workspace.
2. **Socket Mode**: turn **Enable Socket Mode** on. Slack asks for an
   **app-level token**; give it the `connections:write` scope. The token starts
   with `xapp-`. This is `SLACK_APP_TOKEN`.
3. **OAuth & Permissions** → **Bot Token Scopes**: add only
   - `app_mentions:read` (receive the mentions), and
   - `chat:write` (post messages, and update and delete the bot's own).
   - Only for channels with `require_mention = false`: `channels:history` and
     `groups:history`; see
     [Channels without a mention](#channels-without-a-mention).
4. **Event Subscriptions**: turn it on and, under **Subscribe to bot events**,
   add `app_mention`. With Socket Mode on, no request URL is needed.
5. **Install App** to the workspace. The **Bot User OAuth Token** starts with
   `xoxb-`. This is `SLACK_BOT_TOKEN`.
6. Invite the bot to each channel: `/invite @your-bot`.
7. IDs: a channel's ID is at the bottom of its **channel details**; a member's
   ID is under **⋮** → **Copy member ID** in their profile; the workspace ID
   (`T…`) is in the workspace's URL or **About this workspace**.

## Tokens and config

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

## Security notes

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

See [Security](security.md) for the full threat model.
