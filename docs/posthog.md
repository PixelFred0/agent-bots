# PostHog event source

A `[[posthog.watch]]` entry makes the bot poll a PostHog project's error
tracking (no public IP needed) and speak up about the **bigger** errors only:
an issue is reported once it has become big inside a window, not every
exception. When one crosses the line, the bot starts a read-only triage run in
the watch channel's project with the issue's name, message, library, its
occurrences, users and sessions in the window, and its first and last seen
times, and posts the result there:

> 📈 PostHog error in project 12345: TypeError · <https://eu.posthog.com/project/12345/error_tracking/01890000-0000-7000-8000-00000000000a>
> `getUser` reads `user.id` before the null check …
>
> -# claude `<session id>`

## Config and key

```toml
[posthog]
base_url = "https://eu.posthog.com"     # required: https://us.posthog.com (US cloud), https://eu.posthog.com (EU cloud),
                                        # or your self-hosted https:// host (no path)

[[posthog.watch]]
project_id = 12345                      # the number in your project's URL (/project/12345)
channel_id = 345678901234567890         # must be a claude channel with permission_mode = "plan"
# slack_channel_id = "C0EXAMPLE01"      # instead of channel_id: a claude Slack channel
# cookout_agent = "owner/shop"          # or, instead, a claude cookout agent ...
# cookout_channel = "ops"               # ... posting in this channel on the board
min_occurrences = 25                    # default 25: this many occurrences in the window ...
min_users = 3                           # default 3: ... or this many distinct affected users
window_hours = 24                       # default 24, 1 to 168
poll_secs = 300                         # default 300, minimum 120
max_runs_per_hour = 3                   # default 3, minimum 1
```

**What "bigger" means, and tuning it.** An issue qualifies when, within the
last `window_hours`, its occurrences reach `min_occurrences` **or** its
distinct affected users reach `min_users` (both as PostHog counts them for the
issue list, with test accounts filtered out, active issues only). Raise
`min_occurrences` (and `min_users`) if a noisy but harmless error keeps
qualifying; set `min_occurrences` high and `min_users` low to care about how
many people an error reaches rather than how often it fires. A longer window
also catches slow burners; a shorter one only bursts.

**The key.** The key is never in the config (a key there fails to load).
Create a **personal API key** in PostHog under *Settings → Personal API keys*
(account settings), limit it to the organization or project you watch, and
give it only the **`error_tracking:read`** scope: that is the scope PostHog's
API reference lists for the one endpoint used. Export it as `POSTHOG_API_KEY`
for the bot; startup refuses a `[[posthog.watch]]` without it. The key is
removed from the environment of every child process (`t3`, `claude`, `gh`),
like the other tokens, and never appears in a log line, an error or a message:
failed requests are reported by status and path only.

See [Where proactive messages go](configuration.md#where-proactive-messages-go)
for target rules.

## Behaviour

- **The API used.** Each poll calls PostHog's documented
  `POST /api/projects/<project_id>/error_tracking/query/issues/` ("List error
  tracking issues with typed filters and compact aggregate counts") twice:
  ordered by occurrences and by users, both descending, over
  `dateRange.date_from = -<window_hours>h`. The list has no "at least N"
  filter, so the bot reads pages (50 rows) only while the last row still
  reaches the threshold; everything after it is smaller. At most five pages per
  ordering (a warning is logged when there are more). The request body holds
  fixed text and validated numbers only.
- **First poll.** On a watch's very first poll, every issue that is already
  big is recorded as seen **without a run**, and one line with the count is
  logged; the watch does not report a backlog in bulk. After that, an issue is
  reported when it crosses a threshold. A restart before the first poll
  finishes still counts as a first poll.
- **Once per issue.** Each reported issue is recorded in the state store
  (when its run starts, with its charge), and kept **35 days**, like CI
  attempts, so a long-lived issue that stays big is not reported again every
  day. After 35 days an issue that is still big is reported once more. The
  watch is keyed by its `project_id`: two entries with the same project fail
  to load.
- **Bounded run rate.** At most `max_runs_per_hour` runs per watch in any
  rolling hour, biggest issues first; issues beyond the cap are marked seen and
  listed in one message per poll (up to ten links).
- **Silent unless needed.** If the agent answers `NOTHING_TO_REPORT`, nothing
  is posted.
- **Gentle with the API.** A 30-second timeout, responses capped at 4 MB, no
  redirects at all, and after HTTP 429 the client waits: for `Retry-After`
  when the response has one (PostHog documents it for the query read budget),
  else a minute; at most an hour. With the default 300 seconds a watch
  makes about 24 requests an hour.
- **Quiet on transient poll errors.** As for Sentry: one notice after polling
  has failed for more than 30 minutes.
- **Try it by hand:** `POSTHOG_API_KEY=... agent-bots agent-bots.toml
  --poll-posthog-once` polls every watch once and prints each big issue with
  what a running watch would do with it: *baseline* (first poll, recorded
  without a run), *already seen*, *would run*, or *would be skipped by the
  hourly cap*. It starts no agent run, posts nothing and changes nothing in the
  state store: it opens an existing file read-only (none is created, nothing is
  migrated, a running daemon may keep it open). Without one, when it cannot be
  opened (it says why: the file does not exist, no permission, not a
  database), or when its schema version differs from this build's, it says so
  and prints which issues qualify only. A stored issue id that does not parse
  is reported the way the daemon logs it. Like the daemon, it uses the stored
  cutoff only to tell whether the watch has polled before. It does not need
  `DISCORD_TOKEN`.
- **More big issues than the pages read.** When more issues qualify than five
  pages per ordering hold, those beyond stay undiscovered for as long as the
  earlier ones remain listed; the full-page warning in the log is the sign to
  raise the thresholds.
- **Lowering the thresholds** makes every issue that now qualifies eligible at
  once: the hourly cap runs some, and the rest get the skipped notice and count
  as seen.

## Security

**PostHog event runs are enforced read-only,** like GitHub and Sentry: startup
refuses a watch whose channel is not `claude` with `permission_mode = "plan"`,
and a registered channel is checked before each run. Exception types and
messages contain text chosen by whoever triggers the error. That text is
capped per field and to 6,000 characters in total, its delimiters are escaped,
and it sits in a block the prompt marks as data. **Exception data can carry
user data and secrets** (e-mail addresses, URLs with tokens, values a program
put in a message) into the prompt, and through the agent's answer into the
channel: only watch projects whose errors you would be willing to see there.

See [Security](security.md) for the full threat model.
