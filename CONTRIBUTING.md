# Contributing to agent-bots

Thanks for considering a contribution. Read [AGENTS.md](AGENTS.md) for the
project's working rules and the **Security** section of [README.md](README.md)
before changing how events become runs.

## Building and running checks

`agent-bots` is a Rust workspace (`agent-bots` and `tools/budgets`) tested on
macOS. Run every required check in one command before opening or updating a PR:

```sh
cargo fmt --check && cargo clippy --all-targets --locked -- -D warnings && cargo test --locked && scripts/budgets
```

## Budgets

The limits in the **Budgets** table of [README.md](README.md) (release binary
size, idle memory, start time, and per-message overhead) are enforced in CI by
`scripts/budgets`. If a change needs more room, say so in the PR and update the
limit in the same PR so the owner can decide. See [AGENTS.md](AGENTS.md) for
rules on adding crate dependencies.

## Tests

- Default checks and CI never leave loopback and never call a paid model API;
  they run against local fakes.
- Live tests that reach a real service or model are marked `#[ignore]`, require
  their own credentials, and run only on request:

```sh
cargo test -- --ignored --nocapture
```

Follow that pattern for any new live test.

## Public repository rules

This repository is public. Never include personal IDs (Discord, Slack, or
otherwise), API keys, hostnames, home-directory paths, or private project names
in code, tests, docs, commits, or PR text. Use placeholders in examples and
fixtures.

## Where the code lives

The codebase is organized into four areas under `src/`:

- `src/core/`: config, conversation flow, SQLite state store, HTTP transport,
  polling, proactive delivery, and follow-ups.
- `src/platforms/`: chat platform adapters (Discord, Slack, cookout).
- `src/events/`: external event sources (GitHub, Sentry, PostHog, schedules).
- `src/executors/`: coding-agent executors (`t3`, `claude`).

For the traits, boundaries, and invariants connecting these modules, see
`docs/architecture.md`.

## Features

Each chat platform and event source is a cargo feature named after its folder
and its config section: `discord`, `slack`, `cookout`, `github`, `sentry` and
`posthog`. All are on by default. Schedules, follow-ups and both executors are
always built. A smaller build leaves the others out:

```sh
cargo build --release --no-default-features --features slack
```

A build without a feature refuses, at startup, a config that has that section,
and names the feature. Every platform's and source's credential variables are
still removed from child processes. Inside a folder, `mod.rs` holds what every
build needs (the `config` module, the credential variables and the platform's
name); `source.rs` and the other modules are built only with the feature. A
test that needs a platform or source other than its own is marked
`#[cfg(feature = "...")]`. CI runs `cargo clippy` with no features and with
each feature alone; run the same before a PR that touches more than one folder:

```sh
for f in "" discord slack cookout github sentry posthog mailbox; do cargo clippy --all-targets --locked --no-default-features --features "$f" -- -D warnings || break; done
```

## Pull requests

- Keep PRs small and focused on one concern.
- Include concrete evidence in the PR body: the commands or tests you ran,
  before/after output when fixing a bug, and any budget or binary-size impact.
- Do not loosen event-run read-only enforcement, allow-lists, or untrusted-text
  quoting. For security issues, follow [SECURITY.md](SECURITY.md) instead of
  opening a public PR.
