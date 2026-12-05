# Working on agent-bots

agent-bots turns events from chat platforms and outside services into
coding-agent runs on the owner's machine. The README describes what it does;
read its Security section before changing how events become runs.

- **Budgets are requirements.** The README lists limits for binary size, idle
  memory, start time and per-message overhead. `scripts/budgets` measures them
  and CI fails when one is exceeded. A change that needs more room says so in
  the PR and changes the limit in the same PR, so the owner decides it.
- **Every dependency costs binary size and start time.** Before adding a crate,
  check what it adds to the release binary (`cargo bloat --release --crates`)
  and turn off default features you do not use. Prefer the standard library
  and the crates already present.
- **Event runs are read-only, and event text comes from strangers.** Issues,
  CI logs, error reports and chat messages are untrusted input. No change may
  loosen the read-only executor mode for event runs, the allow-lists, or the
  quoting of untrusted text in prompts.
- **This repository is public.** No personal ids (Discord, Slack or otherwise),
  API keys, hostnames, home-directory paths or private project names in code,
  tests, docs, commits or PR text. Examples use placeholders.
- **Tests never reach a host other than loopback** and never call a paid model
  API. They run against fakes.
- **Checks:** run them in one command before a PR:
  `cargo fmt --check && cargo clippy --all-targets --locked -- -D warnings && cargo test --locked && scripts/budgets`
