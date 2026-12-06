# Executors

`agent-bots` ships with two coding-agent executors: `t3` and `claude`. Each
route (Discord channel, Slack channel, or cookout agent) picks one with
`executor = "t3"` or `executor = "claude"`.

The task always reaches the child process on stdin — no shell is involved — and
every declared bot secret is removed from the child process's environment.

## `t3` (T3 Code)

Runs the task as a T3 Code thread with `t3 thread start <project> - --json`,
then follows it with `t3 thread show`.

```toml
[executors.t3]
command = "t3"
# provider = "claudeAgent"                        # needs model
# model = "claude-opus-5-5"
timeout_secs = 3600
```

- **Requirements:** T3 Code must be running (the `t3` CLI talks to its server),
  and the project must be a T3 Code project.
- **Live status:** shows the T3 Code link as soon as the thread exists, the
  latest thing the agent said, and when the agent waits for an approval or an
  answer in T3 Code.
- **Early save:** a `t3` run is saved as soon as T3 names its thread, so a
  restart during the first run keeps the conversation.
- **Worktrees:** give a `t3` route `worktree = "<ref>"` to isolate initial runs
  in a fresh git worktree (continuations and scheduled check-ins run without a
  new worktree).
- **Permissions:** the `t3` CLI has no permission flag. The thread runs with
  whatever runtime and approval mode T3 Code uses for new threads in that
  project. If the agent stops to ask for approval, the bot reports that the
  thread is waiting and you answer in T3 Code.
- **Timeouts:** after `timeout_secs` the bot gives up on a run. A `t3` run is
  **not** killed: the `t3` CLI has no cancel command, so the bot only stops
  waiting and says the thread may still be running; stop it in T3 Code.
- **Check-ins:** with the `t3` executor, every scheduled check-in, silent or
  not, leaves a thread in T3 Code.

## `claude` (Claude Code headless)

Runs the task with Claude Code headless, `claude -p --output-format json`, in
the project folder.

```toml
[executors.claude]
command = "claude"
permission_mode = "acceptEdits"                   # acceptEdits | plan | dontAsk | auto | manual | bypassPermissions
# model = "sonnet"
timeout_secs = 3600
```

- **Live status:** `claude` runs show only the running time for now.
- **Session id:** a `claude` session id is known only at the end of the run.
- **Permissions:** `executors.claude.permission_mode` is passed as
  `--permission-mode`, together with `--permission-prompts none`, so anything
  that would ask for approval is denied:
  - `acceptEdits` (default): lets the agent edit files in the project, but not
    run shell commands that are not already allowed in your Claude Code
    settings.
  - `plan`: read-only. Required for all external event runs (GitHub, Sentry,
    PostHog) and recommended for scheduled check-ins.
  - `dontAsk`: allows only commands already permitted in the project's Claude
    Code settings.
  - `bypassPermissions`: lets it do anything; avoid using it here.
  - The configured mode applies to every `claude` route, mentions included.
- **Timeouts:** after `timeout_secs` the bot gives up on the run and kills the
  `claude` child process.

See [Security](security.md#executors-and-permission-modes) for how executor
permission modes enforce the security boundary.
