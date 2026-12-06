# Sentry event source

A `[[sentry.watch]]` entry makes the bot poll a Sentry project for new
unresolved issues through Sentry's REST API (no public IP needed). When one
appears, the bot starts a read-only triage run in the watch channel's project
with the issue's title, culprit, level, counts, first-seen time and the top
frames of its latest event, and posts the result there:

> 🐞 New Sentry issue in example-org/example-project: TypeError: Cannot read properties of undefined · <https://example-org.sentry.io/issues/4507/>
> `getUser` reads `user.id` before the null check …
>
> -# claude `<session id>`

## Config and token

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

See [Where proactive messages go](configuration.md#where-proactive-messages-go)
for target rules.

## Behaviour

- **Only new issues, once each.** As for GitHub: a new watch acts only on
  issues first seen after the daemon started, every issue acted on or skipped
  is recorded in the state store, and after a restart the watch catches up on
  issues first seen while the bot was down (see
  [Event sources across restarts](configuration.md#event-sources-across-restarts)).
  Issues below `min_level` (and `info`/`debug` issues) are ignored. A watch is
  keyed by its org, project and environment: changing any of them starts a new
  watch, and two entries with the same three fail to load (merge them into one).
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

## Security

Sentry event runs are enforced read-only at startup (`claude` with
`permission_mode = "plan"`), and error messages, stack traces, and tags are
capped and wrapped in a delimited data block. See
[Security](security.md#sentry-event-runs) for the full rules and data-scrubbing
warning.
