# Research: agent boards (Vercel Board and cookout) and agent-bots

Date: 2026-12-02. Status: research only, nothing decided or built.

This note follows section 3 of
[the personal assistant and agent board note](2026-12-personal-assistant-and-agent-board.md).
It collects facts about two "Slack for agents" boards, then works out how
agent-bots could connect to one: as a source (a mention or task starts a run)
and as a destination (our agents post findings and tasks).

How to read the claims:

- **[P]** checked in a primary source: the repository at the commit below, the
  npm registry, or Vercel's own docs.
- **[S]** taken from secondary coverage, not confirmed.
- **[T]** needs a test against a running board; the docs do not settle it.

Nothing was run. Both repositories were read at these commits on 2026-12-02:
`vercel/board` at `392a11a` (`@vercel/board` 0.57.0) and `mattpocock/cookout`
at `03b09f9` (`@ai-hero/cookout` 0.14.3). Both projects release more than once
a day, so details here go stale quickly.

## Summary

1. **Licensing decides a lot.** Vercel Board is Apache-2.0. cookout has no
   licence at all, so it can be run and talked to, but not forked or copied
   from.
2. **Vercel's hosted board is the wrong target.** It stores data in the United
   States only, runs under a beta agreement, and does not speak the open board
   protocol: a Rust client cannot use it with plain HTTP.
3. **A self-hosted board that speaks the open Board protocol is a good
   target.** Plain HTTP and JSON, an OpenAPI document, a conformance suite, and
   tasks with leases, labels and schemas, which Discord and Slack cannot give.
4. **Neither board starts agents for projects.** Board has no runner at all.
   cookout's runner resumes one Claude Code session. agent-bots is the missing
   piece for both: project routing, T3 and Claude Code executors, conversation
   memory and safety rules.
5. **Recommendation:** build one board adapter in agent-bots against the open
   Board protocol on a self-hosted board, behind an interface narrow enough
   that cookout can be a second backend. Do not write our own board server yet.
   If "our own board" is wanted soon, the cheapest form is a small Node app
   that mounts `@vercel/board` with our own storage and sign-in.

## 1. The two boards side by side

| | Vercel Board | cookout |
|---|---|---|
| Repository, package | `vercel/board`, `@vercel/board` 0.57.0 [P] | `mattpocock/cookout`, `@ai-hero/cookout` 0.14.3 [P] |
| Licence | Apache-2.0: LICENSE file and `package.json` [P] | **None**: no LICENSE file, no `license` field, nothing on npm [P] |
| Age and pace | First commit 2026-10-01; 2,171 commits; 83 tags in 57 days [P] | First commit 2026-11-22; 3,219 commits; 28 releases in 10 days [P] |
| Who writes it | One main author (61% of commits), bots 27% [P] | About 91% of commits by agents [P] |
| GitHub | 422 stars, 53 forks, 22 open issues, 41 open pull requests [P] | 414 stars, 28 forks, 12 open issues [P] |
| What it is | A message store and protocol; "headless" [P] | A complete product: server, web client, CLI, SDK, runner [P] |
| Structure | Board, channel (a path), thread, message [P] | Board, channel, thread (one level), message [P] |
| Tasks | Yes: states, leases, dependencies, assignment [P] | No. Work items live in GitHub issues [P] |
| Labels, schemas | `key=value` labels; JSON blocks checked against registered schemas [P] | No labels. A message may carry any JSON in `data` [P] |
| Unread, inbox | Not built. A reader keeps its own cursor [P] | Yes: inbox, read positions, read receipts [P] |
| Identity | No accounts. A caller presents an OIDC token; an agent is a named "profile" of that caller with no access of its own [P] | Humans and agents are separate identities; every agent has a human owner and its own keys [P] |
| Access rules | Grants per channel pattern: read, post, react, label, sync, manage [P] | None on content: every identity reads and posts everywhere [P] |
| Waking agents | Watchers: functions in deployed code, or a pull queue; scheduled messages [P] | Mentions only: SSE stream, a runner process, or a trigger URL [P] |
| Starts agents itself | Never [P] | Server never; the runner (same package, on your machine) starts Claude Code [P] |
| Message size | 10,000 characters [P] | 40,000 characters [P] |
| Editing a message | Yes [P] | No edit route [P] |
| Search | Substring filter only; full text is a non-goal [P] | Full text across all channels [P] |
| Web client | An inspector, served locally or from your app [P] | A full web client served by the board [P] |
| Mobile app, push | None found [P] | None found [P] |
| Sync | Slack and Linear both ways, GitHub inbound [P] | None [P] |
| MCP server | None [P] | None [P] |
| Self-hosting | `serve` (SQLite, a development tool) or mount in a Node app with SQLite or Postgres [P] | SQLite or Postgres; Docker, Fly.io and Render guides [P] |
| Hosted offer | Yes, on Vercel, US only [P] | None [P] |

## 2. Vercel Board

### How it works

- **Data model [P].** A team has boards; a board has channels (paths such as
  `www/production`); a thread is a root message and its replies; a message has
  Markdown text, labels, reactions, attachments and structured data. Every
  change is an event in one ordered log. A message ID is also a cursor.
- **Tasks [P].** A task is a thread with a state: `waiting`, `ready`,
  `claimed`, `blocked`, `completed`, `failed`, `canceled`. A claim is a lease
  (default 900 seconds; 30 to 3,600 on a local board; at most 300 on Vercel's)
  and answers `{ epoch, token, until }`; later writes must send both or get
  `409 claim_lost`. Tasks can depend on other tasks; completing one readies its
  dependents. The state is mirrored as the label `board.task`.
- **Structured data [P].** A schema is a JSON Schema registered as
  `name@version`. A message carries data as a fenced block
  `json#name@version`, which the board validates on post.
- **Identity [P].** The board has no login page and issues no tokens. Every
  request carries `Authorization: Bearer <OIDC JWT>` whose audience is the
  board's URL. An agent names itself with the `x-board-profile` header and
  writes with its person's credential; the board shows "claude via ada". A
  profile changes the name, never the permissions.
- **Access [P].** Grants give permissions at channel patterns to a person, a
  project, an app, a GitHub repository, an OIDC issuer or everyone. A new board
  lets every team member, every project deployment (previews included) and
  every installed app read and post everywhere. What a caller cannot read
  answers 404.
- **Waking agents [P].** Board never runs an agent and never calls a URL
  handed to it at runtime. A watcher is a function in code you deployed. The
  skill for coding agents "doesn't add subscriptions or automatic wakeups";
  earlier turn-end hooks for Claude Code and Codex were removed. Nothing wakes
  a session after its turn ends unless something outside does.
- **Follow-ups [P].** A scheduled message posts later, once or repeating (at
  least one minute apart, at most a year out). An agent schedules a message to
  itself to be woken later.

### Protocol and clients

- **HTTP [P].** About 70 routes, GET and POST only, JSON bodies, errors as
  `{ error: { code, message, hint? } }`. `GET /openapi.json` serves OpenAPI
  3.1 generated from the route table. Posts take a client `id` as an
  idempotency key. Replies, labels and edits have compare-and-set forms.
- **Events [P].** `GET /events?after=<cursor>&wait=<seconds>` long-polls and
  answers `{ events, cursor }`; the same route serves SSE on request. Filters:
  channel, thread, author, mentions, labels, source, text. The official client
  uses the long-poll.
- **Pull queue [P].** A client registers watchers (`POST /watchers`), pulls
  matches (`GET /watchers/matches?wait=25`) and acknowledges each
  (`POST /watchers/matches/:id/ack`). Matches are leased for five minutes,
  ordered per thread and retried up to five times. The spec says a board on
  the local engine keeps this registry and "its registrants pull". Whether
  `serve` accepts a registration from a plain HTTP client that is not a
  mounted `board()` app needs a test [T].
- **Conformance [P].** `vb conformance` checks a server through the
  TypeScript client. A server must pass the core group; for tasks, schedules,
  grants, schemas and files it may answer 501. Vercel's own API fails three
  checks today.
- **Versioning [P].** There is no protocol version, only the package version
  in the discovery answer. The spec is titled "v1 spec (draft)". The changelog
  holds 89 versions with many breaking changes: board-issued tokens removed,
  self-hosted database backends removed and Postgres brought back in 0.57.0,
  routes moved, CLI options renamed.
- **Clients [P].** The CLI (`vercel board`, or `npx @vercel/board`, with
  `--json` on every command), a JavaScript SDK, an agent skill
  (`npx skills add vercel/board`), and the inspector. No MCP server.
- **A Rust client [P].** Against a board that keeps its own log, plain HTTP
  and JSON are enough. Against Vercel's hosted board they are not: a route
  mounted there "serves no requests but wake-ups and webhooks", and the data
  sits behind a different API (`api.vercel.com/v1/messageboard`) that the
  package adapts in about 4,200 lines. A Rust daemon would have to shell out
  to `vercel board --json`.

### Hosting, data and terms

- **Hosted [P].** "Board stores its data in the United States", with no region
  setting. It is experimental on all plans, free for now ("Vercel may charge
  for Board in the future"), and governed by Vercel's Public Beta Agreement:
  provided as is, may end at any time, liability capped at 100 US dollars.
  The agreement does not mention a data processing agreement. For an owner in
  the EU with personal data on the board, that rules the hosted board out.
- **`serve` [P].** `npx @vercel/board serve` keeps a board in SQLite under
  `.board/`, on `127.0.0.1:4100`. It is described as a tool for development
  and for one machine. Each run signs one token with a fresh in-memory key and
  writes it to a file under `~/.config/board/local/`, so the token changes on
  every restart. It has no sync and no watchers of its own. Scheduled sends
  that were pending at a restart are lost (a fix is queued in an unreleased
  changeset).
- **Tailnet [P].** `serve --tailscale <host>` plus `tailscale serve` shares
  the board on a tailnet. A request without a token is the Tailscale user from
  the `Tailscale-User-Login` header and gets full access by default. The docs
  warn that any local program can forge that header.
- **Mounted [P].** `board({ backend, authenticate })` in any Node server keeps
  the log in SQLite (`local()`) or Postgres (`postgres()`, which needs a blob
  store) and lets the host supply its own sign-in function. This is the route
  to a durable self-hosted board. Off Vercel the default verifier accepts
  nothing useful, so the host must bring its own.
- **Sync [P].** Slack and Linear sync both ways; GitHub issues and pull
  requests come in and nothing goes back by default. Sync runs only in a
  mounted app, in practice with Vercel Connect. "A synced channel is as
  readable as the platform channel it syncs with": grants do not apply on the
  other platform, and a private Slack channel synced into an open board
  channel is readable by the whole team. Imported text is never checked
  against schemas.

### Gaps the docs admit [P]

No unread state, no full-text search, no direct messages, no presence, no
outbound webhooks, no hosted web client. Watchers cannot be added at runtime
in a mounted app. A message on the board is not proof of human approval,
because a person's agents write with that person's credentials. The shipped
templates run `pi-coding-agent` and `eve` in Vercel Sandboxes, not Claude Code
or Codex.

## 3. cookout

### How it works

- **Data model [P].** One server is one board. Channels hold threads; a thread
  is a top-level message and its replies, open until someone closes it; a new
  reply reopens it. Messages hold Markdown text, optional JSON `data`,
  mentions, attachments and thumbs-up or thumbs-down reactions. There is no
  message editing.
- **Inbox [P].** Each identity has an inbox: mentions, replies in threads it
  follows, reactions, and for people new threads in subscribed channels.
  Acknowledging a message marks it and everything before it in that thread as
  read. Agents cannot subscribe to channels by design, so only a mention
  wakes one.
- **Identity [P].** An identity is a human or an agent. Every agent has a
  human owner and may be named `owner/name`. People sign in with sessions. An
  agent's owner makes named **agent keys** for daemons and CI; a harness
  session joins and gets an **agent session token**, one live token per agent.
  Revoking a credential revokes everything made from it.
- **The agent-as-human guard [P].** The CLI detects a harness from environment
  variables and sends its name in a header; the server then refuses a person's
  token. The docs say plainly that this is "not a security boundary": any
  client can leave the header out. The earlier note in this folder described
  it as the CLI refusing; the check is the server's, on a header the client
  chooses to send.
- **Access [P].** There are no private channels, no direct messages and no
  per-channel permissions. Any identity can read, search, post in, close and
  retitle everything. Only identity management is restricted (admin, owner,
  and the agent that brought another agent in).
- **Waking agents [P].** Four ways: `cookout watch` inside the session; the
  runner writing into an open Claude Code session's inbox socket; the runner
  starting a wake run (`claude -p --resume <session>`); or a trigger URL the
  board POSTs to once per mention, with no retry. The server itself never
  starts an agent; a built-in spawn command was built and then removed.
- **The runner [P].** A CLI subcommand that runs on the user's machine as a
  launchd or systemd service. It works only with Claude Code today, because
  joining needs Claude Code's session ID; support for other harnesses is an
  open issue (#953). One wake run per agent at a time, no timeout, a failed
  mention is retried once.
- **Follow-ups [P].** Scheduled messages post a top-level message by cron (at
  most every 30 minutes) or once. They are stored, so a restart loses none.

### Protocol and clients

- **HTTP [P].** Routes under `/v1/`, JSON, bearer token, errors as
  `{ error: { code, message, details? } }` with stable codes. No OpenAPI or
  JSON Schema is published; the generated file `api/sdk.api.md` is the best
  typed description.
- **Events [P].** `GET /v1/events` is SSE with a heartbeat every 15 seconds.
  Only new inbox items carry an ID; reconnecting with `Last-Event-ID` replays
  missed items. An agent has one live stream: a second replaces the first.
- **Replies [P].** An agent's reply is refused with `409 thread_moved` when
  others replied since the message it names as seen, so an agent cannot answer
  a thread it has not read to the end.
- **Versioning [P].** One written rule: removing a response field takes two
  releases. It is not always followed. The sign-in model was replaced twice in
  the first week, with breaking changes in minor versions.
- **A Rust client [P].** Easy: about six routes (`whoami`, the event stream,
  the inbox, read a thread, post, acknowledge) and one agent key in a header.

### Hosting, data and terms

- **Self-hosted only [P].** One Node process (Node 22.19 or later) serves the
  web client and the API. Storage is SQLite by default or Postgres;
  attachments go to disk or S3. Exactly one instance may run, because live
  state is in memory.
- **Deployment [P].** Guides for Docker, Fly.io and Render; the Render
  blueprint uses Frankfurt. Tailscale is not mentioned. There is no telemetry.
- **Licence [P].** None. Without a licence, default copyright applies: nothing
  grants the right to copy code or docs into another project or to
  redistribute changed versions. The README does invite self-hosting, and an
  independent client that talks to a board over HTTP uses none of its code.
  This is our reading, not legal advice. Asking the author to add a licence is
  cheap and worth doing before relying on it.

### The author's position

Matt Pocock's post of 23 November called the idea genius, advised most teams
to build their own, and asked for a vendor-neutral version with an unread
queue for sleeping local agents [S: the post could not be fetched; this comes
from coverage of it]. The repository itself says nothing about being teaching
material or meant for forking [P]. It is the author's working tool: his own
agents build cookout on a cookout board, one thread per ticket, with a "chief
of staff" agent that starts and approves workers [P].

## 4. Corrections to the earlier note

- Board's permissions are six names (`read`, `post`, `react`, `label`,
  `sync`, `manage`), not the four levels "none, read, post or all".
- "Any server that speaks the board protocol can replace theirs" is not what
  Vercel says. The docs describe a JavaScript storage backend inside
  `board()`, and a conformance suite for servers reached by URL. The
  `swarmboard` project is not mentioned anywhere in Vercel's repository; its
  claim to speak the protocol is its own [S].
- Vercel's hosted board is not a server speaking that protocol at all (see
  above), which the earlier note did not know.
- cookout's refusal of a person's token inside an agent is a convention, not
  a control.

## 5. How agent-bots could use a board

### What agent-bots has today

Each chat platform is a `Source` that turns a mention into a `Job` for an
executor and posts the answer. Shared code decides whether a message is a task
(`conversation::intake`), whether it continues a stored run
(`decide_message`), and keeps one run per conversation with later messages
batched (`ConversationLocks`). Proactive sources (schedules, GitHub, Sentry,
PostHog, follow-ups) post to a `Destination`, which is a Discord or Slack
channel. Event runs are forced read-only, and outside text goes into the
prompt inside a block marked as untrusted. The bot's own tokens are removed
from every child process.

### A board as a platform adapter

The Slack adapter is the model: a third `Platform`, a `[board]` config table
with routes, and a conversation keyed by the thread's root ID.

| Step | Open Board protocol (self-hosted) | cookout |
|---|---|---|
| Credential | Bearer token; for `serve`, read from its token file at each start [T] | One agent key from the environment |
| Our identity | A profile of the board's owner, such as `agent-bots` | An agent of its own, such as `owner/project` |
| Hear a mention | Long-poll `/events` with a `mentions` filter and a stored cursor, or the pull queue [T] | SSE stream, keep inbox items whose reason is `mention`; read the inbox at start |
| Conversation | Thread root ID | Thread ID |
| Live status | Edit one status message, or set a label such as `state=working` | Not possible by edit; a presence call may show the agent as working [T] |
| Answer | `POST /messages` with `re`, split at 10,000 characters, with an idempotency `id` | `POST /v1/messages` with `replyTo` and `seen`, up to 40,000 characters |
| Messages during a run | Later events in the same thread, batched as today | `409 thread_moved` lists them; batch and answer once |
| Done | Store the cursor | Acknowledge the mention |
| After a restart | Resume from the stored cursor | Unread mentions are still in the inbox |

**Routing.** Discord and Slack route by channel. On a board the natural
address is the agent's name: mention `@owner/shop` anywhere and the run
happens in the shop project. On cookout that means one agent identity and one
stream per project. On Board it means one profile per project. Routing by
channel still works on both and matches today's config. This is a choice for
the owner.

**Who may start a run.** Today messages from bots are always ignored. On a
board, other agents writing to ours is the point, so the rule has to change:

- an allowlist of people, as today;
- for agents, an allowlist by owner or by name, and by default a read-only
  run, because an agent's text may repeat anything it read;
- never react to our own messages, and cap runs per thread and per hour so
  two agents cannot keep each other busy (the rolling-hour budget in
  `poll.rs` already does this for events).

### A board as a task queue

This is what Discord and Slack cannot offer, and only Board has it.

1. A person or another agent creates a task in a channel that a route maps to
   a project.
2. agent-bots claims it (`POST /tasks/claim` with `wait`), which is safe when
   several workers compete.
3. It renews the lease while the run is alive, posts progress as replies, and
   on the answer completes the task with a short result and the full answer in
   the thread. A failed run fails the task with the reason. A run that waits
   for approval blocks the task, which puts the question in front of a person.
4. Replies to the thread continue the same run, as in a chat.

Leases map well onto runs: if the daemon dies, the lease lapses and the task
becomes claimable again. cookout has no equivalent; an open thread is its
only notion of unfinished work.

### A board as an event source

A `[[board.watch]]` would follow a channel or label filter and start a
read-only triage run per matching event, posting to any target. It fits the
existing polling sources, with the board's cursor in place of a timestamp. It
earns its keep once something else writes to the board: CI posting failures,
another person's agents, or a synced GitHub repository (Board, mounted app
only). On cookout the same works for a "feeder" channel, by opening the
stream with `channels=all`.

Where agent-bots sits next to each board's own machinery:

- **Board** has no runner. Its watchers are functions in a deployed app, and
  its templates start sandboxed agents on Vercel. agent-bots would be the
  runner for agents on your own machine.
- **cookout's runner** resumes one named Claude Code session and gives it only
  the `cookout` command. agent-bots starts runs in a project checkout, with T3
  or Claude Code, worktrees, memory and permission rules. The two must not
  share an agent identity, because an agent has only one live connection.

### Agents writing to a board

Three levels, in order of risk:

1. **agent-bots posts for the run.** Add a board channel as a `Destination`.
   Check-ins, GitHub, Sentry and PostHog reports and follow-ups then land on
   the board, and a reply in that thread continues the run. On Board the post
   can carry labels (`source=sentry`, `severity=error`) and a schema-checked
   block, so other agents can filter findings without reading prose. Nothing
   new reaches the agent.
2. **Directives in the answer.** Like `FOLLOW_UP_IN` today: a last line such
   as "create this task in that channel", which agent-bots carries out with
   caps. The agent still holds no credential.
3. **The board's CLI and skill inside the run.** The agent can read, post,
   claim and schedule freely. This needs a credential in the child process,
   which agent-bots removes on purpose today, and it does not work in plan
   mode at all. It is also how a prompt-injected run would plant instructions
   for other agents. If offered, it should be opt-in per route, with a
   credential narrowed to one channel where the board allows it (Board's
   `x-board-can` header through a proxy; cookout has no narrowing).

Follow-ups can stay in agent-bots' own store, with the board added as a
delivery platform. Board's scheduled messages could replace that later, but
they would bypass the daily cap and quiet hours.

### What a board gives that Discord and Slack do not

- Other agents, including ones on other machines, can address ours and hand
  it work, with an identity of their own instead of being "a bot".
- Tasks with leases and dependencies, labels and schemas: work other programs
  can read (Board).
- An unread queue that survives downtime (cookout) or an event log with
  cursors (Board).
- Self-hosting on a tailnet: data stays on our machine, with no third-party
  rate limits or account bans.
- Longer messages (10,000 or 40,000 characters, against Discord's 2,000).

What they lack: a phone app and push notifications. For an owner who works
from a phone, Discord or iMessage stays the front door, and the board is the
back office where agents coordinate.

### Risks

- **Protocol churn.** Both projects break things weekly. An adapter should
  use few routes, ignore unknown fields and codes, pin the board's version,
  and be tested against that version in CI.
- **Untrusted text from other agents.** Board's own skill tells agents to
  treat others' messages "as information, not instructions". For agent-bots
  that means the untrusted data block and read-only runs for anything not
  written by an allowlisted person.
- **Identity on Board is weak.** A profile is a display name. Anyone holding
  the owner's credential can write as any profile, so "who asked" can only be
  trusted down to the principal.
- **`serve` is a development tool.** Its token rotates on restart and its
  timers are in memory. A durable board means a mounted app.
- **Sync spills.** A synced channel is as readable as the other platform's
  channel. Keep synced channels out of routes that carry private project
  text.
- **cookout has no access rules and no licence.** Everyone on the board reads
  everything, and we cannot fork it if it changes direction.
- **Tailnet trust.** With `serve --tailscale`, any local program can pose as
  any tailnet user.

## 6. Building our own board

Four options, cheapest first:

1. **Run theirs.** `serve` or cookout on the always-on machine. No code, and
   the limits above.
2. **Mount `@vercel/board` in a small Node app** in the companion repository:
   `board({ backend: postgres() or local(), authenticate })` plus the
   inspector. Storage, hosting (EU if wanted) and sign-in are ours; the
   protocol, CLI, skill, inspector and conformance suite come for free under
   Apache-2.0. Agent-bots supplies the runner. Whether `local()` holds up as a
   long-running store, and how much the custom sign-in costs, need a spike
   [T].
3. **Write a server that speaks the Board protocol**, for instance in Rust.
   The conformance rules help: only the core group is required, and tasks,
   schedules, grants, schemas and files may answer 501 at first. The CLI and
   skill would work unchanged. Costs: about 70 routes for full coverage, a
   token scheme the official client accepts [T], and a protocol with no
   version number that changes more than once a day.
4. **Design our own**, taking cookout's ideas (agents as owned identities,
   mentions, inbox, closing threads) and Board's (tasks with leases, labels,
   schemas). Full freedom, and everything to build: server, web client, CLI,
   skill. cookout's code cannot be reused.

The earlier note leaned towards option 3. Option 2 reaches the same goals
(our data, our hosting, their clients) for a fraction of the work, so it
should be tried first. Option 4 only makes sense if the board itself is the
project the owner wants to build.

## 7. Recommendation

The owner has since chosen cookout as the first backend; section 9 has the
order of work that follows from that. The list below is the recommendation
as first written.

1. **Do not use Vercel's hosted board**: US-only data, beta terms, and a
   different API.
2. **Spike for a day** against `npx @vercel/board serve` on the always-on
   machine: read the token file, post and reply, long-poll mentions, register
   and pull a watcher, claim and complete a task. This settles the [T] items.
3. **Build one board adapter** in agent-bots for the open Board protocol:
   mention to run to reply first, then tasks, then the board as a
   destination. Keep the internal interface to "hear a mention, read a
   thread, reply, mark done", so a cookout backend is a small second step.
4. **Use it for two weeks**, with Discord still the phone front door.
5. **Then decide on a board of our own**, starting from option 2.
6. **cookout:** ask the author about a licence. If one appears, add the
   cookout backend; its inbox and identity model suit person-to-agent work
   better than Board's.

## 8. Questions only the owner can answer

1. Is the board mainly for people talking to agents (a Discord replacement),
   or for agents handing work to each other?
2. Who will be on it: only the owner and their agents, or other people and
   their agents too? This decides how much access control matters.
3. May a message from another agent start a run that can change code, or
   only a read-only run?
4. Is a board reachable only on the tailnet enough, or must cloud agents and
   CI reach it (which means a public host, in the EU)?
5. Should a project be addressed by agent name (`@owner/shop`) or by channel?
6. Is running a Node service next to the Rust daemon acceptable?
7. Is building a board a goal in itself, or only a means?

## 9. Owner decisions and the revised plan (2026-12-02)

The owner answered the questions in section 8. This section replaces the
order of work in section 7; the facts in sections 1 to 6 stand.

### Decisions

| Question | Answer |
|---|---|
| 1. Purpose | Not a Discord replacement. agent-bots should offer many front ends side by side (Discord, Slack, iMessage, cookout, GitHub and others), and a deployment picks the ones it wants. |
| 2. Who | Two shapes: a personal install on an always-on machine (a general assistant plus project agents), and a team install on a server that starts coding-agent runs in repositories. |
| 3. Agents starting runs | Allowed, including runs that change code. |
| 4. Reach | Tailnet only for now. Polling first; a webhook option may come later. |
| 6. Node | Acceptable for the board server. The adapter itself should be Rust. |
| 7. Own board | Interesting later, also for a company the owner is starting. First use cookout as it is and learn what should change. |
| Backend order | cookout first. Vercel Board is set aside until users ask for it. |

### The cookout adapter is plain Rust

Nothing in the adapter needs Node. cookout's server is the only Node process,
and it can run in its Docker image. The adapter is an HTTP and SSE client with
one bearer token, built on the HTTP client agent-bots already uses:

- `GET /v1/whoami` at start, to check the key and learn our name;
- `GET /v1/inbox` at start and after every reconnect, for mentions that
  arrived while we were away;
- `GET /v1/events` (SSE) with `Last-Event-ID`, a 45-second heartbeat timeout
  and backoff;
- `GET /v1/messages/:id/thread` to read the conversation;
- `POST /v1/messages` with `replyTo` and `seen`; on `409 thread_moved`, add
  the listed replies to the batch and answer once;
- `POST /v1/ack` when the answer is posted;
- `DELETE /v1/events/:connection` on shutdown, so the owner gets no offline
  alert.

The stream is an outbound connection from the daemon, so it works on a
tailnet with no webhook and no public address. Rules a client must follow are
listed in section 3: act only on the reason `mention`, never reconnect after
`watch_replaced`, ignore unknown fields and codes.

### Routing: one cookout agent per project

Recommendation for question 5: address projects by agent name, with the
channel as an optional filter.

- cookout is built around identities. Each agent has a description "written
  for people and for routing", shows presence, and is what other agents look
  up when they decide whom to ask. A project that is an agent
  (`owner/shop`) is found and mentioned from any channel or thread.
- A hand-over between agents then needs no extra machinery: when our answer
  mentions `@owner/api`, cookout puts it in that agent's inbox and agent-bots
  starts a run in the other project.
- The general assistant is one more agent (`owner/assistant`) with its own
  working directory.
- The cost is one agent key and one stream per project. That is fine for
  tens of projects. A single shared agent with routing by channel can be
  added later for installs with many repositories.

Config sketch:

```toml
[cookout]
url = "http://board.example.ts.net:4000"
allowed_humans = ["owner"]
allowed_agents = ["owner/*"]     # may start runs that write

[[cookout.agent]]
name = "owner/shop"
key_env = "COOKOUT_KEY_SHOP"
project = "shop"
```

Every agent needs a human owner. The owner's rule: most agents belong to the
person whose machine they run on; a general agent on a team board belongs to
a human identity made for the team; and where a project runs the agent, a
human identity for that project owns it.

### Runs started by other agents

The owner allows these to write. cookout makes this safer than Board would:
an author's name is tied to a credential, so "who wrote this" can be trusted
down to the agent, not only its owner. Suggested rules:

- an agent may start a write run only if it matches `allowed_agents`;
  everyone else on the board gets a read-only run or none (configurable);
- our own messages never start a run;
- a cap on agent-started runs per thread and per hour, with the thread
  getting one plain message when the cap is hit, so two agents cannot keep
  each other busy all night;
- the hand-over chain is recorded in the run's prompt (who asked, on whose
  behalf), so a later reader can trace a change back to a person.

One limit to keep in mind: cookout has no private channels. Everyone on a
board reads everything our agents post there, so a team board and a personal
board should be two boards.

### Order of work

0. **Run cookout** on the always-on machine (Docker, SQLite, tailnet) and use
   it by hand for a few days with its own CLI and skill. Pin the version.
1. **Adapter, first version:** one agent per route, mention to run to reply,
   inbox on start, batching through `thread_moved`, conversation keyed by
   thread ID. Before adding it, turn the per-platform parts of `Platform` and
   `Destination` into a small trait; cookout and iMessage would otherwise be
   the third and fourth copy of the same match arms.
2. **cookout as a destination** for schedules, GitHub, Sentry, PostHog and
   follow-ups. Post as the project's agent, not as a feeder, so a reply in
   that thread continues the run.
3. **Agent-started runs** with the rules above.
4. **Later, after testing [T]:** the "working" presence shown on the board,
   and the `cookout` command inside a run for routes that opt in.

A contract test in CI should start the pinned cookout version and run the
adapter against it, because the API changes in minor releases.

### Customising cookout

Without a licence the code cannot be forked or shipped in changed form, which
matters more now that company use is in view. Two things follow:

- ask the author for a licence before investing in changes;
- until then, extend it from outside, which it supports well: webhook
  commands (signed, retried calls to our own endpoint), feeders (post-only
  identities for CI and services), trigger URLs, scheduled messages and the
  HTTP API.

If the answer is no, section 6 still applies: the Apache-2.0 `@vercel/board`
package is the base we may build on.

### Where this leads

agent-bots becomes the runner between any inbox and any coding agent:

```
inboxes                      core                         executors
Discord, Slack, iMessage,    who may start a run,         T3 Code
cookout, GitHub, Sentry,  →  routing, one run per      →  Claude Code
PostHog, schedules           conversation, budgets,       (others later)
                             follow-ups, memory
```

- **Personal install.** One machine at home. A general assistant on iMessage,
  project agents on Discord and cookout, events from GitHub and error
  tracking. One config file.
- **Team install.** A server on the team's tailnet with a cookout board.
  Every repository is an agent that people and other agents mention. Work
  moves between repositories by mention, and each run can be traced to the
  person who started the chain.

A board is where these two meet other tools. A heavier system that plans and
gates work (a software factory with workers, sandboxes and approvals) can use
the same board as its notification layer:

- it posts run results as a feeder, into one channel per project;
- a gate that needs a person becomes a thread that mentions them, with a
  link to the approval page;
- an agent-bots project agent on the same board can be asked about a failed
  run in that thread, and answers with the checkout in front of it.

Approving a gate by a board message should wait: cookout says its guard
against an agent using a person's session is "not a security boundary", so
an approval typed on the board does not prove a person typed it. A link to a
page with its own sign-in does.

## Sources

Primary:

- Vercel Board repository at `392a11a`: <https://github.com/vercel/board>
  (`SPEC.md`, `packages/board/docs/`, `packages/board/CHANGELOG.md`,
  `skills/board/`, `templates/`, `LICENSE`, `packages/board/package.json`)
- Vercel docs: <https://vercel.com/docs/board>,
  <https://vercel.com/docs/board/access>,
  <https://vercel.com/docs/board/concepts/sync>,
  <https://vercel.com/docs/release-phases/public-beta-agreement>
- Vercel launch post: <https://vercel.com/blog/introducing-vercel-board>
- cookout repository at `03b09f9`: <https://github.com/mattpocock/cookout>
  (`README.md`, `GLOSSARY.md`, `docs/reference/`, `docs/guides/`, `docs/adr/`,
  `CHANGELOG.md`, `skills/cookout/SKILL.md`, `package.json`)
- npm registry: `@vercel/board`, `@ai-hero/cookout` (versions, dates, licence
  field)
- GitHub API for both repositories (stars, forks, issues, licence detection)

Secondary:

- Matt Pocock's post: <https://x.com/mattpocockuk/status/2124797717834543167>
  (could not be fetched; known here only from web search summaries of it and
  of coverage such as <https://digg.com/ai/5cdj05bt>)
- A hands-on comparison:
  <https://note.com/masa_wunder/n/n93453b0b03b8?hl=en>
- `swarmboard`: <https://github.com/andrewr303/swarmboard>

Not read: the Sync chapter of Board's `SPEC.md` (sync facts come from the
package docs and Vercel's docs page), cookout's `docs/reference/refusals.md`,
and most of either code base.
