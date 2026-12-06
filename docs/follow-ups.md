# Follow-ups

Off by default. With it on, the agent can say "I will look at this again in
two hours", and the bot really does come back: it continues the same run in
the same channel at that time and posts only if there is something worth
saying.

Follow-ups work in Discord and Slack conversations (not on cookout yet). They
need no target in the config: they come back to the conversation that scheduled
them.

## Config

```toml
[follow_ups]
enabled = true
# max_per_day = 4              # fired follow-ups per conversation, rolling 24 hours (1 to 24)
# min_delay_minutes = 5        # minimum 1
# max_delay_hours = 72         # maximum 168
# quiet_hours = "22:00-07:00"  # due follow-ups wait until the window ends
```

## What the agent is told

The prompt that starts a conversation from a mention gets one paragraph after
your `prompt_template`: it may end its answer with one line of exactly the form
`FOLLOW_UP_IN: <duration> | <what to check>` (durations like `45m`, `2h`, `1d`,
`1h30m`), only when something concrete is pending (a CI run, a deploy, a
question it could answer later) and never as a habit, and it should answer
`NOTHING_TO_REPORT` when the follow-up finds nothing new. With `[follow_ups]`
absent or `enabled = false` nothing changes, the prompt included.

## What you see

The directive line is taken out of the answer and the footer says what was
scheduled:

> Deploy started, CI is running.
>
> -# t3 `<thread id>` · 2:13 · ⏰ follow-up in 2h: check the deploy

When it is due the bot continues the run with a prompt of its own: this is the
follow-up you scheduled; the note, in a delimited block marked as the agent's
own earlier words and not new instructions; report briefly or answer
`NOTHING_TO_REPORT`; and that it may schedule one more. The answer is posted
as one message (split like any answer past the platform's length limit, with
the run footer on the last part), and a reply to it continues the run like any
bot message:

> ⏰ Follow-up in `my-app` · [open in T3](…)
> The deploy finished and the health check is green.
>
> -# t3 `<thread id>` · 1:15

`NOTHING_TO_REPORT` posts nothing (the log says so). A failed follow-up run
posts one short error and is not retried.

## Rules and guards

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

See [Security](security.md#follow-ups) for why follow-ups cannot escalate
permissions.
