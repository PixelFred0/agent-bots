# Security

> To report a vulnerability privately, see [SECURITY.md](../SECURITY.md).

A chat message or external event becomes a prompt for a coding agent running on
this machine, as your user. Read this page before running `agent-bots`.

## Allow-lists, intake, and secrets

- The bot acts only on messages that **@mention it** (or any ordinary message,
  in a channel with `require_mention = false`; see
  [Channels without a mention](discord.md#channels-without-a-mention)), from a
  user in `discord.allowed_user_ids`, in a channel listed under
  `discord.channels`. Threads and forum posts inherit their configured parent's
  route. Everything else is ignored without a reply. **An empty allowlist means
  nobody.** Messages from bots are always ignored. The same allowlist rules
  apply on [Slack](slack.md#security-notes) (`slack.allowed_user_ids`) and
  [cookout](cookout.md#security-notes) (`cookout.allowed_humans`).
- With `[discord.auto_register]`, **anyone on the allowlist can point a channel
  at any folder directly under `projects_root`** (in the configured guild and
  category). Keep only projects the bot may work in under that root. Users not
  on the allowlist, bots and messages without a mention get no reaction in
  unregistered channels, so folder names are never shown to them. A registered
  folder is checked again (still a folder directly inside the root, no symlink
  out) at startup and before every run; a failing one starts nothing and says
  `@bot unregister` clears it. A folder swapped between that check and the
  agent's start is not caught: closing that window needs directory handles, and
  whoever can swap folders under the root already has your account.
- The task reaches `t3` / `claude` on stdin. No shell is involved, so shell
  metacharacters in a message are just text.
- Replies are sent with all pings disabled, so agent output cannot ping
  `@everyone` or other users. Agent output escapes the subtext footer marker
  (`-# `) and the bot's own link form (`[open in T3](<`), including in errors,
  so copied text cannot forge continuation metadata; ordinary T3 links in an
  answer stay clickable, as the bot reads a run only from its own link form.
  The bot's own footer and header links remain usable for follow-ups.
- Tokens and API keys come only from environment variables (`DISCORD_TOKEN`,
  `SLACK_APP_TOKEN`, `SLACK_BOT_TOKEN`, `COOKOUT_KEY_*`, `MAILBOX_*`,
  `SENTRY_AUTH_TOKEN`, `POSTHOG_API_KEY`). The config file rejects unknown
  keys, so a token pasted into it fails to load. Config errors name the
  table, key and line, never a value from the file, so a token pasted into
  the wrong field does not reach the log. Every declared secret variable (and
  every `COOKOUT_*` and `MAILBOX_*` variable) is removed from the environment
  of `t3`, `claude`, and `gh`, so the agent, its tools and the project's
  scripts never see them.

## Allowed users

**What an allowed user can make the agent do:** anything the agent can do in
that project with its permission settings. They can ask it to read any file the
agent can read (including outside the project, if the agent's tools allow it),
change code, and, where shell commands are allowed, run commands as your user,
which includes network access. Treat everyone on the allowlist as someone you
would hand your keyboard to for that project.

Anyone who can read a channel (or a cookout board) can read the answers, so use
private channels.

## Executors and permission modes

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

## Check-ins and prompt injection

**Check-ins read text written by strangers.** The prompt of a schedule comes
from your config and is trusted. What the agent reads while following it is
not: CI logs, pull request and issue text, commit messages and web pages can be
written by anyone, and any of it can carry instructions aimed at the agent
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
  settings. The mode applies to every `claude` route, mentions included.
- With `t3`, the thread has whatever T3 Code gives new threads in that project.
  If that includes shell access without approval, an injected instruction can
  use it.
- Give the tools the agent calls (`gh`) credentials that can only read, where
  you can.

## GitHub event runs

**GitHub event runs are enforced read-only at startup.** Issue titles, issue
bodies, branch/workflow names and CI logs are written by strangers, and an
event triage run has nobody watching it. `claude` with
`permission_mode = "plan"` is the only setting in this code base where the
agent cannot change anything whatever that text talks it into. Because of that,
startup refuses any `[[github.watch]]` whose channel does not use the `claude`
executor with `executors.claude.permission_mode = "plan"`. Untrusted text from
GitHub is also size-capped (issue bodies to 4,000 characters, failed log tails
to 6,000), wrapped in a delimited data block marked as untrusted, and sanitized
before it appears in a header. Because the last 6,000 characters of a failed CI
log go into the prompt and the agent's answer may repeat parts of them in the
channel, only watch repositories whose CI logs you would be willing to see in
that channel (a workflow that prints secrets into its logs could leak them
there). `DISCORD_TOKEN` (and all other declared bot secrets) is removed from
`gh`'s environment just as it is for `t3` and `claude`.

## Sentry event runs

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

## PostHog event runs

**PostHog event runs are enforced read-only,** like GitHub and Sentry: startup
refuses a watch whose channel is not `claude` with `permission_mode = "plan"`,
and a registered channel is checked before each run. Exception types and
messages contain text chosen by whoever triggers the error. That text is capped
per field and to 6,000 characters in total, its delimiters are escaped, and it
sits in a block the prompt marks as data. **Exception data can carry user data
and secrets** (e-mail addresses, URLs with tokens, values a program put in a
message) into the prompt, and through the agent's answer into the channel: only
watch projects whose errors you would be willing to see there.

## Follow-ups

**Follow-ups are a continuation, never a new capability.** The agent's answer
can be influenced by text it read (see above), so a planted instruction could
make it schedule a follow-up. A follow-up can only continue the same run, in
the same channel and project, with the same executor and permissions, at most
`max_per_day` times a day and at most `max_delay_hours` ahead. Its note is the
agent's own text, so it goes back to the agent in a block marked as such, and
it is cleaned before it is shown. With `[follow_ups]` off the directive is just
text.

## Platform-specific security notes

- [Slack security notes](slack.md#security-notes) (escaping, `link_names` off,
  `wss://*.slack.com` and `https://slack.com/api/` host checks, token stripping)
- [cookout security notes](cookout.md#security-notes) (`allowed_humans`, board
  visibility, `@name` defusing, `COOKOUT_*` stripping)
- [Assistant mailbox](mailbox.md) (loopback address only, no proxy, the token
  and message text never logged, `MAILBOX_*` stripping)

## What is not covered live yet

Default tests and CI run against local fakes on loopback and never call a paid
model API or external service. The following paths have not been verified
against real live services yet:

- the Sentry source against a real Sentry (tested with fixture responses only),
- the PostHog source against a real PostHog (tested with fixture responses
  written from PostHog's API reference only),
- conversation routing/persistence through Discord,
- splitting long answers in a real channel,
- the `claude` executor through Discord follow-ups and check-ins,
- auto-registering a channel or forum in a real server,
- forum posts without a mention in a real server,
- a follow-up firing through a real Discord channel and agent,
- the Slack source against a real Slack workspace (tested against a local
  WebSocket server and payloads from Slack's documentation only),
- proactive posts and follow-ups in a real Slack workspace (tested against a
  fake Web API only).
