# Security Policy

## Reporting a vulnerability

Report security vulnerabilities privately through GitHub's private vulnerability
reporting for this repository:
<https://github.com/PixelFred0/agent-bots/security/advisories/new>
(or open the **Security** tab and choose **Report a vulnerability**).

Do not open a public issue or pull request for an undisclosed security issue.
Include enough detail to reproduce the problem: the affected version or commit,
the relevant configuration (with any tokens or IDs redacted), and the steps or
input that trigger it.

## Supported versions

There are no releases yet. Until the first release, security fixes land on
`main`; once releases begin, only the latest release is supported with security
fixes.

## Scope

`agent-bots` turns chat messages and external events into coding-agent runs on
the owner's machine. See the **Security** section of [README.md](README.md) for
the full threat model.

**In scope:** anything that lets text from a stranger (an unallowed user, an
issue, a CI log, an error report, or an external API response):

- start a run that is not read-only,
- reach a bot token, API key, or other secret,
- bypass user, channel, workspace, or folder allow-lists,
- forge a run continuation or cross project/executor boundaries, or
- make the bot ping users, roles, or channels.

**Out of scope:**

- Actions an allow-listed user asks an agent to perform within the executor's
  configured permissions (everyone on an allow-list is trusted as if given the
  keyboard for that project).
- Prompt injection inside an already read-only run that stays within the
  executor's read-only mode; the executor's permission mode is the boundary.
- Sensitive data already present in CI logs, Sentry events, or PostHog errors
  that the owner chose to watch.
- Vulnerabilities in upstream executors (`t3`, `claude`), chat platforms, or
  third-party dependencies unless they break `agent-bots`'s own security
  boundaries.
