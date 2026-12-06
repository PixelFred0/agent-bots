# GitHub event source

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

## Config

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

See [Where proactive messages go](configuration.md#where-proactive-messages-go)
for target rules (including Discord auto-registered channels, Slack, and
cookout).

## Behaviour

- **Only new events, once each.** A watch seen for the first time acts only on
  issues opened and CI runs failed (last updated) after the daemon started.
  Every event it acts on (or skips) is recorded in the state store, so it is
  not acted on again after a restart. See
  [Event sources across restarts](configuration.md#event-sources-across-restarts)
  for the catch-up after downtime, CI failure attempt tracking, and retention.
  An issue that is opened and closed again between two polls gets no triage
  (only currently open issues are polled). One repo has one `[[github.watch]]`
  entry (it keys the stored state); two entries for the same repo fail to load:
  list all branches and events in one.
- **Bounded run rate.** Each watch starts at most `max_runs_per_hour` triage
  runs (default `6`, minimum `1`) in any rolling hour. Each run is recorded in
  the state store when it starts, so a restart does not reset the count. Events
  beyond the cap are marked seen and skipped, and the bot posts one summary
  message per poll with the count and up to ten GitHub links.
- **Silent unless needed.** Just like scheduled check-ins, if the triage agent
  answers `NOTHING_TO_REPORT`, nothing is posted.
- **Answer it like any bot message.** Reply to the message (ping on on Discord,
  or in its thread on Slack / cookout) to continue in the same read-only Claude
  session.
- **Quiet on transient poll errors.** Failed polls (network outage, rate limit,
  missing `gh`) are logged and retried at the next interval with no channel
  message, except one notice after polling has failed for more than 30 minutes
  (and not again until a poll succeeds).
- **Try it by hand:** `agent-bots agent-bots.toml --poll-github-once` polls
  every watch once (treating daemon start as 24 hours ago), prints what it
  would act on, starts no agent run and posts nothing. It does not need
  `DISCORD_TOKEN` and neither reads nor writes the state store.

## Security

GitHub event runs are enforced read-only at startup (`claude` with
`permission_mode = "plan"`), and untrusted text (issue titles/bodies, workflow
names, CI log tails) is capped and wrapped in a delimited data block. See
[Security](security.md#github-event-runs) for the full rules.
