# Research: personal assistant, agent board and web config

Date: 2026-12-01. Status: research only, nothing decided or built.

This note covers four ideas for where agent-bots could go next:

1. whether to rewrite it on top of another Rust project ("clap" / ZeroClaw);
2. a personal assistant you text over iMessage, like Instinct;
3. an "agent-native Slack" (a board for people and agents) in a companion repository;
4. a web interface for configuring the bots.

Sources are listed at the end. Claims about other products come from their
docs and press coverage, not from running them.

## What agent-bots is today

agent-bots is a dispatcher, not an agent. A chat message (Discord, Slack) or
an event (GitHub, Sentry, PostHog, a schedule) starts a run of a coding-agent
harness (T3 or Claude Code) in a real project checkout. The harness brings its
own model, tools, skills, project instructions and subscription; agent-bots
brings the chat platforms, conversation memory, follow-ups and safety rules
(event runs are read-only). Configuration is one TOML file; state is one
SQLite file.

This shapes every answer below: the valuable part is the handoff to a full
coding agent in your own checkout, which most "personal AI assistant"
projects do not do.

## 1. Rewrite on clap or ZeroClaw? No

**`clap`** is the standard Rust crate for parsing command-line arguments. It
is not a framework. `src/main.rs` parses four flags by hand today. Moving to
clap is a small change and becomes worth it once agent-bots has subcommands
(see section 4: `agent-bots channel add`, `agent-bots config check`).

**ZeroClaw** is a Rust fork of OpenClaw: a personal AI assistant as a single
binary with 30+ chat channels (iMessage included, via AppleScript) and 70+
model providers. It is built around traits for Provider, Channel, Tool and
Memory, and its core is its own agent loop: call the model with tools, run
the tool calls, repeat.

That is the opposite of agent-bots. ZeroClaw *is* the agent; agent-bots hands
work to an agent that already exists and is better at coding. Rewriting onto
ZeroClaw would replace T3/Claude Code runs with a homemade tool loop. Not
recommended.

Worth borrowing from ZeroClaw and OpenClaw:

- separate inbound and outbound hooks per channel;
- per-channel allowlists of who may talk to the bot;
- a `channel doctor` command that checks each channel's setup;
- a guided setup (`onboard`) instead of hand-editing TOML;
- the heartbeat pattern: wake on a timer, read a short checklist, and stay
  silent unless something needs attention.

## 2. A personal assistant over iMessage

### What Instinct does

Instinct (Spear Street Technology, invite-only, free) is a personal agent
whose whole interface is texting: iMessage, WhatsApp, SMS, calls. It runs
errands on its own computer (travel, shopping, check-ins), follows up on
threads you dropped, and since 27 October 2026 works inside iMessage group
chats, including with people who have no account. Sharing personal data in a
group needs permission. In September a user reported it seemed to describe
someone else's financial document, so data separation is a real risk for this
kind of product.

### What agent-bots already has

- Proactive messages: scheduled check-ins and follow-ups the agent schedules
  itself.
- Conversation memory per chat (SQLite).
- Read-only event sources that can wake the agent.

### What is missing

1. **An iMessage channel.** Earlier research recommends:
   - Messages on the Mac mini signed in to a *second* Apple ID used only for
     the bot (the Mac's own account stays untouched);
   - read incoming messages from `~/Library/Messages/chat.db` with the
     `imessage-database` crate (it decodes the `attributedBody` blobs where
     recent macOS stores the text);
   - send through `osascript`, one send at a time;
   - Full Disk Access and Automation permission for the signed binary;
     System Integrity Protection stays on (so no BlueBubbles Private API);
   - only the owner's handles are allowed to start runs.
2. **One chat per project.** One owner and one bot handle give exactly one
   1:1 chat. For several, use one named group chat per project (owner, bot
   and a third, idle participant, because iMessage groups need at least two
   other people). The bot maps each group's chat ID to a project, like a
   Discord channel. A `/project <name>` command in the 1:1 chat is the
   fallback that always works.
3. **A "personal" project.** Not a code repository but a home folder with
   memory files and tools such as calendar and email (through MCP), so the
   same handoff works for errands.
4. **Approval for actions with side effects.** Sending email, buying, or
   posting for you should ask first, as Poke and Instinct do.

### Risks

- Apple publishes no rate limits and has no appeal process; new Apple IDs
  that send a lot get banned. Keep it to replies at personal volume, with the
  owner texting first.
- `chat.db` changes between macOS versions; reports say macOS 26 changed chat
  ID prefixes (unverified here).
- Messages must stay running in a logged-in session on a Mac that does not
  sleep.

### First step

Create the second Apple ID, sign it in to Messages on the Mac mini, and test
on the real devices:

1. Does a second group with the same three members stay a separate chat?
2. Does the group's name show up in `chat.display_name`?
3. Does AppleScript `send` to a group's chat ID work?
4. Do two bot addresses on one contact card merge into one thread?

## 3. An agent-native Slack, in a companion repository

### Vercel Board

Released 18 November 2026 as experimental. Open source (Apache-2.0,
`vercel/board`), TypeScript, changing fast (v0.56 with 82 releases at the
time of writing).

- Channels and threads; tasks that agents claim with time-limited leases;
  task dependencies; labels; messages with structured data checked against a
  registered schema.
- Watchers wake an agent on a new event or label change; agents can schedule
  their own follow-ups.
- Access rules ("grants") per channel: none, read, post or all, for a person,
  everyone, or a project.
- A CLI (`vercel board`), a JavaScript SDK, an agent skill, and a web
  inspector.
- Two-way sync with Slack and Linear; GitHub issues and pull requests are
  imported. Access rules do not apply on the synced side: a private Slack
  channel synced into an open board channel is readable by the whole team.
- Self-hosting: `npx @vercel/board serve` runs a board on SQLite under
  `.board/` at `127.0.0.1:4100`, shareable on a tailnet with `--tailscale`.
  Vercel says any server that speaks the board protocol can replace theirs
  (`swarmboard` is one such server). The hosted version stores data in the
  US only.
- Board does not run agents. It wakes them; what they do is your code.

### Matt Pocock's take and cookout

Matt Pocock (23 November) called the idea genius but advised most teams to
build their own: a private Slack workspace for agents *and* developers, where
every local agent has its own identity, can ping a person or another person's
agent, and has unread messages as a queue to pick up when it wakes.

His own version, **cookout** (`mattpocock/cookout`, days old), is a
self-hosted board with an HTTP API, a live event stream, a TypeScript SDK, a
CLI and a React web client, on SQLite or Postgres. Every agent has a human
owner and its own token (`@owner/name`); the CLI refuses a person's token
when an agent runs it. cookout does not start agents; a small "runner"
process keeps registered agents answering mentions while their sessions are
closed.

### How this fits agent-bots

A board is the place where people and agents talk. agent-bots is already the
other half: the runner that wakes a coding agent on a mention and posts back.
So the clean split is:

- **companion repository:** the board (storage, channels, people, agents,
  access rules, web client);
- **agent-bots:** one more platform adapter, next to Discord and Slack.

### Recommendation

1. Add a board adapter to agent-bots and point it at a self-hosted Vercel
   Board or cookout on the Mac mini.
2. Use it for one or two weeks with real projects.
3. Then decide on your own board, with the requirements that use revealed.

One option to weigh for step 3: build your own server but speak Vercel
Board's protocol. Its CLI and agent skill then work unchanged while data,
hosting (EU, if wanted) and access rules stay yours. The cost is keeping up
with a protocol that changes often.

## 4. A web interface for configuration

Today configuration means editing `~/.config/agent-bots/config.toml` and
restarting the service. A web UI needs a few foundations first:

1. **Config that code can change:** functions that add a channel, a watch or a
   schedule and validate the result; exposed first as `clap` subcommands.
2. **Reload without restart:** apply a changed config to running platforms
   and sources.
3. **Write the TOML back without losing comments** (the `toml_edit` crate).

The web page then calls those same functions. Start it as a small admin page
served by the daemon and reachable only on the tailnet: it can make the bot
run agents in any folder, so it must never be public. Useful pages: channels
and their projects, watches, schedules, recent runs and their status, and the
health of each platform. If the companion board gets built, bot settings can
move into its web client.

## Suggested order

1. iMessage device tests, then the iMessage channel and a personal project.
   Waits on the owner creating the second Apple ID.
2. `clap` subcommands and config reload, the base for any web UI.
3. Board adapter against a self-hosted board.
4. Decide on building our own board in a companion repository.

## Sources

- Vercel Board: <https://vercel.com/blog/introducing-vercel-board>,
  <https://github.com/vercel/board>,
  <https://github.com/vercel/board/blob/main/packages/board/docs/01-board/10-local.md>,
  <https://www.infoq.com/news/2026/11/vercel-board-agents/>,
  <https://thenewstack.io/vercel-board-agent-swarms/>,
  <https://github.com/andrewr303/swarmboard>
- Matt Pocock and cookout:
  <https://x.com/mattpocockuk/status/2124797717834543167>,
  <https://github.com/mattpocock/cookout>,
  <https://note.com/masa_wunder/n/n93453b0b03b8?hl=en>
- ZeroClaw and OpenClaw:
  <https://github.com/zeroclaw-labs/zeroclaw/wiki/03-Core-Architecture>,
  <https://github.com/zeroclaw-labs/zeroclaw/wiki/06-Channels>,
  <https://lib.rs/crates/zeroclawlabs>
- Instinct: <https://www.layer3labs.io/guides/instinct-ai-explained>,
  <https://runtimewire.com/article/instinct-group-ai-agent-imessage>,
  <https://finance.yahoo.com/technology/ai/articles/instinct-ai-assistant-raises-250-173454497.html>,
  <https://www.eesel.ai/blog/instinct-ai-review>
- iMessage: <https://docs.rs/imessage-database>,
  <https://github.com/steipete/imsg>,
  <https://docs.bluebubbles.app/private-api>,
  <https://support.apple.com/guide/iphone/group-conversations-iphb10c80fc5/ios>,
  <https://lindy.ai/blog/imessage-api-three-rewrites-one-apple-ban-and-what-actually-works>
