# Scheduled check-ins

A `[[schedules]]` entry makes the bot start a run by itself: daily at a local
time (`at = "08:00"`) or every N minutes counted from midnight
(`every_minutes = 30`), optionally on some `weekdays` only and never inside
`quiet_hours`. The run happens in the project of the schedule's target, with
its executor, and the result is posted there (Discord shown; see
[Where proactive messages go](configuration.md#where-proactive-messages-go) for
Slack and [cookout](cookout.md#cookout-as-a-destination)):

> 🔔 Check-in **morning-check** in `my-app` · [open in T3](…)
> CI is red on `main` since the last merge: …
>
> -# t3 `<thread id>`

## Config

```toml
[[schedules]]                                     # optional, any number
name = "morning-check"
channel_id = 234567890123456789                   # a configured or auto-registered Discord channel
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
```

A schedule needs a unique name, a configured target (see
[Where proactive messages go](configuration.md#where-proactive-messages-go)),
exactly one of `at` and `every_minutes`, and at least one time that is not
inside its quiet hours. Times are local time.

## Behaviour

- **Silent unless needed.** The bot adds one rule to your prompt: answer
  exactly `NOTHING_TO_REPORT` when nothing needs the owner. Then it posts
  nothing. Code quotes, bold or a full stop around the word are forgiven;
  anything else is posted, also an answer that only mentions the word.
  There is no status message while a check-in runs.
- **Answer it like any bot message.** Reply to the check-in (ping on on
  Discord, or in its thread on Slack / cookout) and your text goes into the
  same T3 thread or Claude session.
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

## Security

Check-ins read text written by strangers (CI logs, pull requests, issues,
commit messages). Keep check-ins read-only; see
[Security](security.md#check-ins-and-prompt-injection) for the full guidance.
