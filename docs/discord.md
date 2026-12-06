# Discord

Mention the bot in a configured channel, or write in a post of a configured
forum; the message text (without the mention) becomes the task.

`[discord]` is optional. Without it the bot opens no Discord connection and
needs no `DISCORD_TOKEN`; it runs only what else the config has (`[slack]`,
`[cookout]`, schedules, watches). A schedule or watch that posts to a
`channel_id` still needs that channel under `[discord]`.

## Status messages and answers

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

## Conversations

Each configured text channel is one continuing conversation. A thread or forum
post under a configured channel is its own conversation, using its parent's
project, executor and initial worktree setting. The first mention starts a run;
later mentions continue that T3 thread or Claude session, without the prompt
template or a new worktree. The allowlist and mention rule apply to threads and
forum posts too.

Send `@bot new <task>` to forget the current run and start a fresh one. The
first word `new` is case-insensitive; `@bot new` alone just forgets it. When
`new` dropped a stored run, the answer's last line says
`started a new conversation`, so a message that merely begins with "New …" does
not lose its context unnoticed. Set `conversation = "fresh"` on a channel to
make each mention start a new run instead. The default is
`conversation = "continue"`; threads inherit it.

A Discord **Reply** to the bot's status message, final answer chunk, or a
scheduled check-in continues the run named there and makes it the conversation's
current run. Leave the reply ping **on** so Discord delivers the text. A reply
naming a different executor is refused, and so is a reply naming a run the bot
remembers under another project (the channel's project changed, or the message
came from another channel); `@bot new <task>` starts fresh there. A reply to a
bot message that names no run (a notice, a middle part of a long answer)
continues the conversation's current run in a `continue` channel and is refused
in a `fresh` one; that current run may be a later one than the run that wrote
the message you replied to. The project check for replies knows only runs that
are some conversation's current run on the same platform; a run that was
replaced since, or that only another platform knows, passes it. If a stored run
has disappeared or continuation fails, the bot keeps the reference and asks you
to send `@bot new <task>`.

Messages in one conversation are handled in sequence, including in fresh mode. A
message that has to wait gets a short "Queued behind the current run" note at
once, removed when its own run starts. Different conversations can run in
parallel (give a `t3` route a `worktree` to isolate initial runs in a shared
project folder).

If the state file cannot be written, runs still go ahead: a continuation whose
run did not change needs no write, a failed save is logged, and the answer's
last line warns `could not save this conversation`. `@bot new` still works when
the stored run cannot be deleted: the bot ignores it until it restarts. A T3 run
is saved as soon as T3 names its thread, so a restart during the first run keeps
the conversation (a `claude` session id is known only at the end of the run).
See [Local state](configuration.md#local-state) for where conversation
references are stored and what happens when the store cannot be opened.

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
question is stored, so the answer works after a restart. `unregister` in a
registered channel removes the registration (a channel from the config file says
so instead). Registered channels then behave exactly like configured ones:
conversations, `new`, threads under them. A channel in the config always wins
over a registration for the same id. Registrations are stored in the SQLite
state and loaded at startup. A text channel's registration keeps the
`require_mention` that `[discord.auto_register]` had when it was made (see
[Channels without a mention](#channels-without-a-mention)); a forum's
registration is always stored as mention-free. Registrations from before that
setting existed need a mention. Scheduled check-ins and GitHub and Sentry
watches can post to a registered channel too; see
[Where proactive messages go](configuration.md#where-proactive-messages-go).

A conversation remembers the project folder its run was started in. If the
channel now routes to another folder (unregistered and registered again under a
new name), the next message starts a fresh run there, in the channel and in its
threads.

Folder names must match `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`, and the resolved
folder must be directly inside the resolved root, so `..`, slashes and symlinks
that point outside the root are refused. Discord channel names with other
characters cannot match; use `use <folder>` for them.

## Channels without a mention

On Discord, what a message needs depends on the kind of channel:

- **Text channels and their threads need a mention.** These are where you talk
  with people; the bot acts only when someone mentions it. Replying to one of
  the bot's messages counts as a mention when the reply ping is on (Discord
  then lists the bot among the message's mentions); a reply with the ping
  turned off is ignored like any other plain message. The bot still posts by
  itself there (check-ins, follow-ups, event sources).
- **Forum posts need no mention.** A forum is a project space for the agent:
  every ordinary message from an allowed user in any post of a routed forum is
  a task.

`require_mention` on a route overrides the kind either way: `true` makes a forum
need a mention, `false` makes a text channel (and its threads) mention-free.
Unset, it follows the kind. (See [Slack](slack.md#channels-without-a-mention)
for Slack's setup.)

Without a mention, a message is a task exactly as if it had mentioned the bot:
the same conversation, `fresh`, and one run at a time per conversation.

**Several messages in a row become one task.** Messages that arrive while a run
is going in the conversation (mentions included) are collected, and when the run
ends they go to the agent together as one follow-up: one run, the messages in
order, each as written, separated by blank lines. They get one queued note,
which counts how many are waiting (it never repeats what you wrote) and goes
away when the batch starts. A bare `new` in the batch resets the conversation at
that point: the messages before it are dropped (one short notice says how many)
and the ones after it start the fresh conversation. A batch holds at most 10
messages; a further one is not queued and gets a short reply saying so. A batch
of two or more continues the conversation's stored run, even if one of its
messages was a Discord reply to an older bot message, and `unregister` inside
such a batch is task text, not a command. A batch still waiting is lost if the
daemon stops. In channels that need a mention nothing changes: each mention is
its own run and queues behind the one before.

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
```

Without a forum route and without any `false`, nothing changes, down to the
Discord intents the bot asks for.

**What is ignored, silently.** Messages from users not on the allowlist and from
bots or apps (as before); system messages (joins, pins, thread-created notices,
edits and other subtypes: only ordinary messages and replies count); messages
with no text; and **messages that start with `//`**, also when they mention the
bot (in any channel), so you can leave a note in the channel that is not for the
bot. On Discord, in every channel, also messages a person did not type there:
crossposts from a followed announcement channel, webhook and application
messages, interaction responses and forwarded messages.

**Queue limit.** In a channel that needs a mention, at most 10 messages wait
behind a running run in one conversation. In a mention-free channel a batch
holds at most 10 messages, the one that opened it and nine more. A further
message is not queued and gets a short reply saying so.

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

### Message Content intent setup

Discord sends the text of a message that does not mention the bot only to bots
with the privileged **Message Content** intent. The bot asks for it only when at
least one route is mention-free: a configured forum with `require_mention`
unset, or a channel, `[discord.auto_register]`, or a stored registration with
`require_mention = false`. To know which configured channels are forums, the bot
asks Discord once per channel with `require_mention` unset (one HTTP request
each, at most 10 seconds per request and 30 seconds for all) before it connects.
A configured forum post (a thread in a forum) counts as a forum; it takes two
requests, the post and its parent. When a lookup fails or times out, the channel
counts as a text channel (a mention needed, no intent) and the bot logs one line
at startup; it asks again every five minutes until Discord answers, without
logging those retries. A forum found that way takes mentions at once; plain
messages need the intent, so without it the bot logs one line asking for a
restart. While the state store is not open at startup, stored registrations do
not count toward the intent (logged once); restart once the store opens.

1. <https://discord.com/developers/applications> → your application → **Bot**.
2. Under **Privileged Gateway Intents**, turn **Message Content Intent** on and
   save. (A bot in 100 or more servers needs Discord's approval for it; a
   private bot does not.)
3. Add a forum route (or set `require_mention = false`) and restart agent-bots.

The intent is decided at startup, from the config and the registrations in
effect then (registrations the config overrides or that no longer pass the
checks do not count). A channel or forum that registers itself as mention-free
while the bot runs without the intent takes plain messages after the next
restart; its registration notice says so.

If the intent is not turned on, Discord refuses the connection. The bot logs one
line that names the setting and this portal path, and Discord stays off until
you turn it on and restart; Slack, schedules and the event sources keep running,
and it does not retry in a loop.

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
     message text for messages that mention the bot even without the privileged
     *Message Content* intent. Only for channels with `require_mention = false`
     turn **Message Content Intent** on; see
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

### 3. Token and config

Export `DISCORD_TOKEN` in the environment (never in the config file) and add a
`[discord]` section to `agent-bots.toml`:

```sh
export DISCORD_TOKEN='...'   # only with a [discord] table
```

```toml
[discord]
allowed_user_ids = [123456789012345678]          # your user ID

[[discord.channels]]
channel_id = 234567890123456789
project = "~/software-projects/agent-bots"
executor = "t3"                                   # or "claude"
# worktree = "main"                               # t3 only: fresh git worktree from this ref
# conversation = "continue"                       # default; or "fresh"
```

Then in a configured channel:

> @agent-bots fix the failing test in src/config.rs

See [Configuration](configuration.md) for all keys and
[Security](security.md) for the allowlist, auto-register, and token rules.
