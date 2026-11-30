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
| Works today | Discord mentions start runs, live status message, follow-ups by reply |
| Tested on | macOS only, with T3 Code and Claude Code installed |
| Planned | scheduled check-ins (the bot messages first), webhook sources (GitHub CI, Sentry) |
| Not covered live yet | splitting long answers in a real channel, the `claude` executor through Discord follow-ups |

It has one source and two executors:

- **Source: Discord.** Mention the bot in a configured channel; the message
  text (without the mention) becomes the task.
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
run ends the status turns into ✅ or ❌ with the duration, and the agent's final
answer arrives as a new reply (split into 2000-character Discord messages), or
a plain error message. The answer ends with the T3 thread id or Claude session id.

**Follow-ups:** reply to the bot's status message or to the end of its answer
(Discord's *Reply*, with the ping left **on**), and your text goes into the same
T3 thread (`t3 thread send`) or Claude session (`claude --resume`) instead of
starting a new run. It gets its own live status message. The bot reads the
thread or session id from the message you reply to, so follow-ups keep working
after a restart. A follow-up is sent as you wrote it, without the prompt
template. If the T3 thread is still busy, T3 queues the message as its next turn
and the bot says so. With the reply ping turned off, Discord doesn't deliver
the text to the bot and it does nothing.

## Security: read this first

A Discord message becomes a prompt for a coding agent running on this machine,
as your user.

- The bot acts only on messages that **@mention it**, from a user in
  `discord.allowed_user_ids`, in a channel listed under `discord.channels`.
  Everything else is ignored without a reply. **An empty allowlist means
  nobody.** Messages from bots are always ignored, and messages in a thread
  under a configured channel are ignored too (a thread has its own channel ID).
- The task reaches `t3` / `claude` on stdin. No shell is involved, so shell
  metacharacters in a message are just text.
- Replies are sent with all pings disabled, so agent output cannot ping
  `@everyone` or other users.
- The token comes from the `DISCORD_TOKEN` environment variable. The config
  file rejects unknown keys, so a token pasted into it fails to load.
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
     privileged *Message Content* intent, and the bot only acts on mentions.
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
keys are errors.

### 4. Run it

```sh
cargo build --release
export DISCORD_TOKEN='...'
./target/release/agent-bots agent-bots.toml
```

For T3 runs, T3 Code must be running (the `t3` CLI talks to its server), and
the project must be a T3 Code project. Then in a configured channel:

> @agent-bots fix the failing test in src/config.rs

Each mention starts its own run; several can run at once. Two runs in the same
project folder can step on each other, so for busy channels give the `t3`
route a `worktree`.

After `timeout_secs` the bot gives up on a run. A `claude` run is killed. A
`t3` run is not: the `t3` CLI has no cancel command, so the bot only stops
waiting and says the thread may still be running; stop it in T3 Code.

## Development

```sh
cargo build
cargo test                      # no Discord, no model calls: fake t3/claude scripts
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
- `src/discord.rs`: the Discord source, plus the pure parts (allowlist
  decision, mention stripping, message splitting).
- `src/executor.rs`: the `Executor` trait (`Job` in, live `Progress` out, `RunOutput` or error
  out) and the shared child-process runner; `src/executor/{t3,claude}.rs`.
- `src/config.rs`: the TOML config.

A webhook source (Sentry, GitHub, PostHog) is a new `Source` implementation
plus a config section for its routes; the executors don't change.

## License

[MIT](LICENSE)
