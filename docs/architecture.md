# Architecture

`agent-bots` turns incoming chat messages and external events into coding-agent
runs on the owner's machine and posts the answers back. Core owns the shared flows, concurrency locks, state store, read-only
enforcement, and secret stripping; platforms, event sources, and executors plug
into core through small, focused traits so the shared execution flows (answer
flow, watch loop, proactive posting) depend only on the traits, while
configuration (`src/core/config/`) still names every platform, event source,
and executor.

## Codebase layout

```text
src/
├── main.rs            CLI, secret loading, ProactiveRunner wiring, Source JoinSet
├── core/              Shared engine (platform- and service-independent)
│   ├── config/        TOML loading, startup validation, Destination enum
│   ├── conversation/  ChatPlatform, TurnNotes, intake, locking, batching, answer flow
│   ├── followup/      FOLLOW_UP_IN parsing, scheduling, firing, FollowUpSource
│   ├── poll/          EventSource, WatchLoop, seen-event store, hourly budget
│   ├── proactive/     Source, ProactivePlatform, ProactiveRunner, Message/Rich, read-only check
│   ├── store/         SQLite state and versioned migrations
│   ├── http.rs        Shared HTTPS client settings and Transport trait
│   ├── secrets.rs     SecretEnv declarations and child-process env stripping
│   ├── text.rs        Message splitting helpers
│   └── untrusted.rs   UntrustedBlock delimiters, header sanitization, marker defusing
├── platforms/         Chat platform adapters (one folder each) + SECRET_ENV registry
│   ├── discord/       Gateway/REST adapter, auto-registration, DiscordPosts
│   ├── slack/         Socket Mode/Web API adapter, SlackPosts
│   └── cookout/       Board SSE/HTTP adapter, shared Board client, CookoutPosts
├── events/            External event sources (one folder each) + SECRET_ENV registry
│   ├── github/        gh CLI polling (CI failures, new issues)
│   ├── sentry/        Sentry REST API polling (new unresolved issues)
│   ├── posthog/       PostHog error-tracking polling (threshold-based, baseline first poll)
│   └── schedule/      Cron-like local-time check-ins (ScheduleSource)
├── bridges/           Links to another local program, both ways (one folder each) + SECRET_ENV registry
│   └── mailbox/       Assistant mailbox: inbox posts, outbox loop, MailboxChat seam
├── executors/         Coding-agent runners + SECRET_ENV registry
│   ├── mod.rs         Executor trait, Job/RunOutput/Progress, shared run_process()
│   ├── claude/        Claude Code headless (`claude -p --output-format json`)
│   └── t3/            T3 Code CLI (`t3 thread start` / `t3 thread show`)
└── test_support/      #[cfg(test)] helpers shared across modules
    ├── executor.rs    Fake command scripts for child-process tests
    ├── fake_board.rs  Loopback fake cookout server
    ├── fake_mailbox.rs Loopback fake assistant mailbox (the three routes)
    ├── forgery.rs     Continuation-marker forgery corpora
    ├── pins.rs        Fixed inputs for proactive/follow-up posted-bytes pin tests
    ├── poll.rs        Polling and fake poster helpers
    ├── proactive.rs   ProactiveRunner test harness
    └── probe.rs       Subprocess test runner (used for env-stripping probes)
```

Every long-running component — chat platforms, `WatchLoop<S>`, `ScheduleSource`,
and `FollowUpSource` — implements `Source` (`src/core/proactive/mod.rs`) and
runs concurrently inside a `JoinSet` in `src/main.rs`. The first source to stop
takes the daemon down so the supervisor (`launchd`) restarts it.

## Extension points

### 1. `ChatPlatform` (`src/core/conversation/platform.rs`)

A chat platform's side of a request-and-answer conversation. It extends
`TurnNotes` (`src/core/conversation/mod.rs`) and handles only platform-specific
formatting and I/O:

- **`TurnNotes`**: defines `const PLATFORM: Platform`, `type Message`,
  `type Note`, `type Intake: IntakeKey<Message = Self::Message>`, `escape()`,
  and `say()` / `update()` / `remove()` for queued and system notes.
- **`ChatPlatform`**: defines `type Route: Route`, `const STATUS_EDIT_EVERY`,
  `log_run()`, `status()`, `post_status()`, `edit_status()`, `delete_status()`,
  `answer_parts()`, `post_answer()`, plus optional `typing()`,
  `follow_up_channels()`, and `run_failed()`.

The platform owns its connection loop (as a `Source`) and hands every admitted
message (`TurnItem<Self::Intake>`) to `Conversations::answer` (or `take_turn` +
`Conversations::answer_turn`). A route kind that is not request-and-answer
(such as a mailbox bridge) implements `Source` directly rather than
`ChatPlatform`.

To also receive proactive messages (schedules, event watches, follow-ups), a
platform implements `ProactivePlatform` (`src/core/proactive/platform.rs`) and
registers it with `ProactiveRunner::with_platform` in `src/main.rs`.

### 2. `EventSource` (`src/core/poll/event_source.rs`)

A polling external event source (GitHub, Sentry, PostHog). The source only
polls its upstream API and formats what it found:

- Associated constants: `NAME`, `TITLE`, and `BASELINE_FIRST_POLL` (default
  `false`; set `true` for threshold sources like PostHog whose first poll only
  records existing items as seen).
- Associated types: `Watch`, `Event`, and `Key: StoredKey`.
- Methods: `watches()`, `settings()`, `poll()`, `key()`, `describe()`,
  `job()` (returning `EventJob` with prompt, title, and `Rich` headers), and
  `skipped_notice()`.

An `EventSource` never sees an executor, a route, or the read-only check.
`WatchLoop::new(source, proactive, store)` (`src/core/poll/watch_loop.rs`)
wraps it into a `Source` and runs one task per watch.

### 3. Bridges: `MailboxChat` (`src/bridges/mailbox/chat.rs`)

A bridge carries a chat conversation to another program on this machine and
back, on that program's time rather than as request and answer, so it does
not go through an `Executor` or the shared answer flow. The assistant mailbox
([mailbox.md](mailbox.md)) is the first: its `OutboxLoop` is a `Source` that
long-polls the assistant's outbox and hands each item to the chat platform's
`MailboxChat` (`deliver`, and optionally `already_sent` for an item an
earlier attempt may have delivered); the platform posts what it receives with
`Inbox::post` (`src/bridges/mailbox/inbox.rs`). No platform implements
`MailboxChat` yet, so `[mailbox]` is refused at startup.

### 4. `Executor` (`src/executors/mod.rs`)

A coding-agent runner:

```rust
#[async_trait]
pub trait Executor: Send + Sync {
    async fn run(&self, job: &Job, progress: &ProgressSender) -> anyhow::Result<RunOutput>;
}
```

`Job` carries the project path, rendered prompt, short title, optional
worktree ref, and optional `continue_from` reference. `ProgressSender` is a
`tokio::sync::watch::Sender<Progress>` used to stream live links, latest output,
approval waits, and early run references. Child processes must be spawned
through `run_process` (`src/executors/mod.rs`), which pipes the prompt on stdin
(no shell), strips all declared secrets via `without_secrets`, and enforces the
timeout with `kill_on_drop(true)`.

## What core owns

- **Shared answer flow (`src/core/conversation/answer.rs`)**:
  `Conversations::answer` and `Conversations::answer_turn` drive every chat
  turn: reading the stored run, deciding start/continue/reset/refuse
  (`decide_message`), building the `Job` (`job_for`), eagerly saving a reply's
  chosen continuation, posting and periodically editing the live status
  message, saving the run reference as soon as `Progress::reference` arrives,
  stripping and storing `FOLLOW_UP_IN` directives, and rendering/posting the
  final answer with footer notes.
- **Conversation locks and batching (`src/core/conversation/mod.rs`)**:
  `ConversationLocks` holds one `tokio::sync::Mutex<()>` per `(Platform, id)`
  shared across every chat adapter, proactive posting, and `FollowUpSource`,
  plus an in-memory forgotten-resets list (`MAX_FORGOTTEN`) when the store
  cannot delete a row. `Batches` and `take_turn` enforce `MAX_WAITING` (10) and
  combine messages that arrive during a run in mention-free routes.
- **Watch loop and read-only enforcement (`src/core/poll/watch_loop.rs`,
  `src/core/proactive/target.rs`)**:
  `WatchLoop` / `Watcher` own per-watch timers, SQLite-backed seen-event
  deduplication and catch-up cutoffs (`WatchStore`), rolling-hour run budgets
  (`act_on_events_at`), 30-minute poll-failure health notices, and target
  resolution. Every event run passes through `ProactiveRunner::target_for(...,
  events = true, ...)` and `read_only_problem()` — requiring `claude` with
  `executors.claude.permission_mode = "plan"` — both before polling and again
  via `TargetRecheck` immediately before each individual event run.
- **Proactive posting (`src/core/proactive/`)**:
  Schedules, event sources, and follow-ups build platform-neutral `Message` and
  `Rich` values (`src/core/proactive/message.rs`). `ProactiveRunner` runs the
  job (`run_proactive_job`, honoring `NOTHING_TO_REPORT`), looks up the
  registered `ProactivePosting` that owns the `Destination`, renders the
  message into `Escaped<P>`, and posts it.
- **Secret list and stripping (`src/core/secrets.rs`)**:
  `DECLARED` collects `SecretEnv` slices from `src/platforms/mod.rs`,
  `src/events/mod.rs`, `src/bridges/mod.rs`, and `src/executors/mod.rs`. `without_secrets()` removes
  every listed variable and every variable matching a declared prefix
  (`COOKOUT_`, `MAILBOX_`) from every child process (`t3`, `claude`, `gh`). Unit tests in
  `src/core/secrets.rs` scan production sources to verify that every
  `*_from_env` reader and every `env::var` read (other than `HOME` and passed
  lookups) names a stripped variable, and run a subprocess probe confirming no
  token leaks to children.

## Type-level platform guarantees

Three invariants are enforced by types in `src/core/conversation/` rather than
by convention:

1. **Intake key (`IntakeKey` + `admit` + `TurnItem<K>` in
   `src/core/conversation/intake.rs` and `mod.rs`)**:
   `Conversations::answer` and `take_turn` accept only a `TurnItem<P::Intake>`.
   `TurnItem`'s fields are private to `core::conversation`, and its only
   constructor is `conversation::admit(key, facts, msg, task, mentions_bot)`.
   Each platform defines its own `IntakeKey` struct with a private field inside
   a private `mod intake` submodule (for example `SlackIntake(())` in
   `src/platforms/slack/handler.rs`, `DiscordIntake(())` in
   `src/platforms/discord/handler.rs`, `CookoutIntake(())` in
   `src/platforms/cookout/handler.rs`). No other module can construct that key,
   so no message can enter the answer flow without passing the platform's
   allow-list, bot/self, channel, and deduplication checks and asserting
   `Admission { allowlisted: true, from_bot: false, first_delivery: true }`.
2. **Escaped text (`Escaped<P>` in `src/core/conversation/platform.rs`)**:
   Every posting method on `TurnNotes` (`say`, `update`), `ChatPlatform`
   (`post_status`, `edit_status`, `post_answer`), and `ProactivePlatform`
   (`post`, `post_follow_up`) takes `Escaped<Self>` rather than `&str`.
   `Escaped<P>`'s inner `String` and `new()` are private; the only public
   constructors (`Escaped::note`, `Escaped::status`, `Escaped::answer`,
   `Escaped::proactive`, `Escaped::follow_up`) run platform `P`'s own escaping
   or rendering function first. Raw text cannot be posted through the shared
   flow, and text escaped for one platform cannot be posted on another.
3. **Checked reply (`CheckedReply` + `check_reply` in
   `src/core/conversation/notes.rs`)**:
   `Conversations::answer_turn` accepts `Option<CheckedReply>` when a platform
   supports replying to an earlier bot message to continue a specific run
   (Discord). `CheckedReply`'s inner `Conversation` is private; the only
   constructor is `conversation::check_reply(store, platform, run, project)`,
   which verifies the store does not know that run under another project.
   Message-level authenticity checks (single message, not a reset, bot-authored
   parent, parsed from the bot's own footer/link marker) remain the platform's
   responsibility before calling `check_reply`.

---

## Walkthrough: add a chat platform

Suppose you are adding a chat platform named `example`.

### 1. Create the platform folder

Create `src/platforms/example/` following the structure of
`src/platforms/slack/`:

- `src/platforms/example/mod.rs`: `SECRET_ENV`, `*_from_env` credential reader,
  `ExampleSource` implementing `Source` (`src/core/proactive/mod.rs`).
- `src/platforms/example/config.rs`: `#[serde(deny_unknown_fields)]` config
  structs, route struct implementing `Route`
  (`src/core/conversation/intake.rs`), and startup validation.
- `src/platforms/example/api.rs`: HTTP/WebSocket client using `src/core/http.rs`
  (no redirects, bounded responses, timeouts) behind a trait so tests can
  inject a fake.
- `src/platforms/example/connection.rs`: reconnect/event loop.
- `src/platforms/example/render.rs`: escaping (neutralizing mentions, links,
  and any continuation markers), status/footer rendering, and message splitting
  (using `src/core/text.rs`).
- `src/platforms/example/handler.rs`:
  - `Platform::EXAMPLE` constant (`Platform::new("example", "Example", false)`).
  - Private `mod intake` containing `pub struct ExampleIntake(())`,
    `impl IntakeKey for ExampleIntake`, and the sole function that checks
    allow-list, bot/self, channel, and deduplication before calling
    `conversation::admit(...)` to produce `TurnItem<ExampleIntake>`.
  - `impl TurnNotes for Example` and `impl ChatPlatform for Example`.
  - Handler type `Conversations<Example>` calling `self.answer(...)`.
- `src/platforms/example/proactive.rs` (if the platform can be a destination
  for schedules/watches/follow-ups): `ExamplePosts` implementing
  `ProactivePlatform` (`src/core/proactive/platform.rs`).

### 2. Declare secrets and register the module

1. In `src/platforms/example/mod.rs`, declare:
   ```rust
   pub const SECRET_ENV: SecretEnv = SecretEnv {
       vars: &["EXAMPLE_TOKEN"],
       prefix: None,
   };
   ```
   and read credentials only through a `*_from_env(lookup: impl Fn(&str) -> Option<String>)` function.
2. In `src/platforms/mod.rs`, add `pub mod example;` and append
   `example::SECRET_ENV` to `pub const SECRET_ENV: &[SecretEnv]`.
3. In `src/core/secrets.rs`, add the new variable(s) to
   `the_stripped_variables_are_exactly_these`, add the `*_from_env` reader to
   `every_credential_read_names_a_stripped_variable` and `CHECKED_READERS`,
   and include the variable in `probe_child_env`.

### 3. Wire config, destinations, and `main.rs`

1. In `src/core/config/mod.rs`, add the optional `[example]` field to `Config`
   and call its validator during `Config::parse_with_env`.
2. If the platform receives proactive messages:
   - Add its variant to `Destination` and field(s) to `DestinationFields` in
     `src/core/config/destination.rs`, and validate destinations in
     `src/core/config/checks.rs`.
   - Each schedule and watch config struct declares its own destination keys
     with `#[serde(deny_unknown_fields)]` and constructs `DestinationFields`
     itself. Add the new destination field(s) to `RawSchedule`
     (`src/events/schedule/config.rs`), `GithubWatch`
     (`src/events/github/config.rs`), `SentryWatch`
     (`src/events/sentry/config.rs`), and `PosthogWatch`
     (`src/events/posthog/config.rs`), pass them through each struct's
     `DestinationFields` conversion (`destination_fields()` on the three watch
     structs and the `DestinationFields` literal in `src/events/schedule/config.rs`),
     and update any struct literals (including in tests).
3. In `src/main.rs`:
   - Load credentials via `example::token_from_env(|var| std::env::var(var).ok())`
     only when `config.example.is_some()`.
   - Register `.with_platform(example::ExamplePosts::new(...))` on
     `ProactiveRunner` (if proactive).
   - Push `Box::new(ExampleSource::new(...))` into `sources`.

### 4. Write tests (loopback fakes and pin tests)

Default tests must never leave loopback or call a real service:

- **Intake tests (`tests/handler.rs`)**: verify empty allow-list allows nobody,
  bots/apps/self are ignored, `//` notes are ignored, and redeliveries are
  dropped.
- **End-to-end answer pin tests (`tests/answer.rs`)**: run
  `Conversations<Example>` against a loopback fake server or fake `api` trait
  and a fake executor (`src/test_support/executor.rs`) to pin status edits,
  answer splitting, footer text, resets, and queuing.
- **Proactive posted-bytes pin tests (`tests/proactive.rs`)**: feed the shared
  fixtures from `src/test_support/pins.rs` (`run_message`, `notice`, `fired`)
  through `ExamplePosts` and pin the exact rendered bytes, verifying mentions
  and continuation markers from untrusted text are neutralized (see
  `src/test_support/forgery.rs`).
- **Config tests (`src/core/config/tests/example.rs`)**: verify unknown keys
  fail without echoing values, and invalid destinations/routes are rejected.

---

## Walkthrough: add an event source

Suppose you are adding a polling event source named `acme`.

### 1. Create the event source folder

Create `src/events/acme/` following `src/events/sentry/` or
`src/events/posthog/`:

- `src/events/acme/mod.rs`: `SECRET_ENV`, `token_from_env` (if the service uses
  an API token), `AcmeSource` struct, and `poll_once` for `--poll-acme-once`.
- `src/events/acme/config.rs`: `AcmeConfig` and `AcmeWatch` with
  `#[serde(deny_unknown_fields)]`, `DestinationFields`, poll interval and
  `max_runs_per_hour` minimums, and duplicate-watch checks.
- `src/events/acme/api.rs`: HTTP client built over `crate::core::http::Transport`
  (timeouts, response size cap, redirect policy, rate-limit backoff) so tests
  feed fixture responses without touching the network.
- `src/events/acme/handler.rs`:
  - `impl EventSource for AcmeSource` (`src/core/poll/event_source.rs`).
  - Define an `UntrustedBlock` (`src/core/untrusted.rs`) with distinct start
    and end delimiters (e.g. `<<<UNTRUSTED_ACME_DATA>>>` /
    `<<<END_UNTRUSTED_ACME_DATA>>>`). Cap every untrusted field (`cap_head` /
    `cap_tail`), escape delimiters with `UntrustedBlock::escape`, sanitize
    header fields with `sanitize_header_field`, and validate links with
    `clean_link` + host/scheme checks.
  - Build `EventJob` headers and `skipped_notice` using `Rich`
    (`src/core/proactive/message.rs`) so every chat platform renders and
    escapes them safely.

### 2. Declare secrets and register the module

1. In `src/events/acme/mod.rs`, declare `pub const SECRET_ENV: SecretEnv` (or
   `SecretEnv::NONE` if it uses an external signed-in CLI like `gh`).
2. In `src/events/mod.rs`, add `pub mod acme;` and append `acme::SECRET_ENV` to
   `pub const SECRET_ENV: &[SecretEnv]`.
3. If it reads an env var, update the tests in `src/core/secrets.rs`
   (`the_stripped_variables_are_exactly_these`,
   `every_credential_read_names_a_stripped_variable`, `CHECKED_READERS`, and
   `probe_child_env`).

### 3. Wire config and `main.rs`

1. In `src/core/config/mod.rs`, add `acme` to `Config`, validate its watches
   at startup, and enforce the read-only rule (`read_only_problem` via
   `src/core/config/checks.rs`) on every configured watch destination.
2. In `src/main.rs`:
   - Add `--poll-acme-once` to `Command` and `parse_args` (optional but
     recommended for manual testing without side effects).
   - Load the token when watches are configured.
   - Wrap the source in core's watch loop:
     ```rust
     sources.push(Box::new(poll::WatchLoop::new(
         AcmeSource::new(&config, acme_token)?,
         proactive.clone(),
         store.clone(),
     )));
     ```

### 4. Write tests

- **API & client tests (`tests/api.rs`)**: test response parsing, pagination,
  rate-limit backoff, error redaction (never log the token), and redirect/host
  checks against a fake `Transport` or loopback server.
- **Handler & untrusted-text tests (`tests/handler.rs`)**: verify selection
  ordering, delimiter escaping, field/total length caps, link validation, and
  `skipped_notice` formatting.
- **Restart & watch-loop pin tests (`tests/restarts.rs`)**: drive
  `Watcher::<AcmeSource>::start` and `Watcher::tick` against a fake `Transport`,
  fake `Poster` (`src/test_support/poll.rs`), and temporary `Store` to verify
  deduplication across restarts, catch-up cutoffs, hourly caps, and read-only
  enforcement.
- **Config tests (`src/core/config/tests/acme.rs` and `read_only.rs`)**: verify
  non-`claude` or non-`plan` targets are refused at startup, unknown keys fail,
  and duplicate watches are rejected.

Run all checks — including the binary size, memory, startup, and per-message
budgets — in one command:

```sh
cargo fmt --check && cargo clippy --all-targets --locked -- -D warnings && cargo test --locked && scripts/budgets
```
