# Assistant mailbox

The assistant mailbox lets agent-bots carry a chat conversation to an
assistant: a separate program on the same machine that keeps its own
conversations and serves a mailbox over loopback HTTP. agent-bots posts each
chat message into the assistant's inbox, and takes what the assistant writes
(replies, reminders, later other messages nobody asked for) from its outbox
and delivers it to the chat.

This is not request and answer. A reply comes when the assistant has one, a
reminder comes when it is due, and either may come while agent-bots was
stopped. So the bridge does not run a coding agent, does not go through the
executors or the shared chat answer flow, and has no live status message,
footer or `FOLLOW_UP_IN`. Any assistant can implement the protocol below.

**Status:** the bridge is built, but no chat platform carries it yet. A
config with `[mailbox]` is refused at startup with "no chat platform supports
the assistant mailbox yet". The code is in `src/bridges/mailbox/`; the seam a
platform implements is `MailboxChat`, and the entry point it calls is
`Inbox::post` ([architecture.md](architecture.md)).

## Config

```toml
[mailbox]
url = "http://127.0.0.1:8700"      # or http://[::1]:8700; nothing else
token_env = "MAILBOX_TOKEN"        # optional: the variable holding the token
conversations = ["owner"]          # the conversations the bridge carries
```

- `url` must be exactly `http://127.0.0.1:<port>` or `http://[::1]:<port>`,
  with an optional trailing `/`. `localhost` (a hosts file can point it
  anywhere), another address, `https`, a user, a path, a query or a port
  written with a leading zero are refused at startup. Requests never go
  through a proxy from the environment, so the token and the messages stay
  on this machine.
- `token_env` names the environment variable that holds the bearer token,
  when the assistant wants one. It must start with `MAILBOX_`; every
  `MAILBOX_*` variable is removed from child processes, like the other
  tokens. Without `token_env` no token is sent. The token is never logged
  and never in an error.
- `conversations` are names as the assistant takes them: 1 to 128 ASCII
  letters, digits and `- _ . : ; @ + = / # ~ ,`, each listed once. `.` and
  `..` are refused: a URL path drops them, so their posts would reach
  another route.
- A build without the `mailbox` cargo feature (on by default) refuses the
  section.

## The protocol, as agent-bots uses it

Three routes. Every body is JSON; every error is
`{"error": {"message": "..."}}`. With a token, every request carries
`Authorization: Bearer <token>`; a missing or wrong one is answered `401`.

### Posting a message

```
POST /v1/conversations/{conversation}/messages
Idempotency-Key: <the chat message's id>

{"text": "Can you book a table for two?", "images": ["data:image/jpeg;base64,..."]}
```

In the path, `/` is sent as `%2F` and `#` as `%23`. The key is the chat's own
id of the message, 1 to 256 visible ASCII characters, the same on every
retry. `text`, `images` (up to 16), or both.

| Answer | What the bridge does |
|---|---|
| `202 {"id": 41, "duplicate": false}` | stored; `id` is what the reply's `in_reply_to` names |
| `202 {"id": 41, "duplicate": true}` | stored before under this key; nothing new |
| `400` | not such a message: logged and dropped |
| `409` | the key was used for another message of this conversation: logged and dropped |
| `401` | the token: logged and dropped |
| `503` | too many messages without a reply, or the assistant is stopping: posted again later, same key |
| `5xx`, a timeout, a lost connection | posted again, same key |

Posting again waits 1 s, then twice as long each time up to 60 s, plus up to
half again as jitter (never past 60 s), and goes on until the mailbox
answers. Because the key stays the same, a post whose answer was lost is
stored once: its retry is answered `duplicate: true`. Into the assistant,
delivery is therefore effectively once per conversation and key. A log line
names the conversation and the message's id, never its text.

A post still being retried lives only in the caller's task: when agent-bots
stops, it is gone. So the chat platform that carries the mailbox must keep
each received message durably until `Inbox::post` returned, and after its
own restart post every one whose post may not have completed again, under
the same message id. The mailbox then stores it once, or answers
`duplicate: true` for one it had.

### Taking the outbox

```
GET /v1/outbox?wait=30
```

```json
{"messages": [{"id": 17, "conversation": "owner", "in_reply_to": 41,
               "kind": "reply", "recovered": false, "text": "Done: a table for two at eight."}]}
```

Every item not yet acknowledged, oldest first, at most 32. With none, the
poll waits up to `wait` seconds (0 to 60) for one. `503` when too many polls
wait already. The bridge keeps one poll waiting (`wait=30`), and polls again
as soon as it is answered.

| Item | What the bridge does |
|---|---|
| `kind: "reply"` | delivered to the conversation's chat as a reply to the message the inbox stored as `in_reply_to` |
| an item without an integer `id` or a string `conversation` | cannot be acknowledged: logged, and the loop waits before polling again |
| `kind: "reminder"` | delivered as a new message of its own, like a reply but replying to nothing; its `in_reply_to` is the assistant's own note, which the bridge never posted, so it is never looked up and never an error |
| any other `kind` | skipped and acknowledged, whatever shape its other fields have: a later kind this bridge does not know yet |
| a conversation not in `conversations` | skipped and acknowledged, with a log line |
| `recovered: true` | delivered as usual; the chat side is told, since the owner saw nothing of the turn before the assistant's restart |

### Acknowledging

```
POST /v1/outbox/ack

{"conversation": "owner", "through": 17}
```

Marks every item of the conversation up to `through` as delivered.
Acknowledging what is acknowledged already changes nothing. `404`: the
outbox never had an item for this conversation; `409`: `through` is past its
newest item. Both mean the mailbox no longer has these items (it was reset),
so the bridge forgets them.

## Order and acknowledgement

Out of the assistant, delivery is at least once and in order per
conversation:

- The items of one poll are handed to the chat one at a time, oldest first.
- An item is acknowledged only after the chat accepted it, with one
  cumulative acknowledgement per conversation after the poll's items.
- When the chat does not take an item, it is not acknowledged, and the
  conversation's later items wait behind it; other conversations go on. The
  bridge then waits (the same backoff as posting) and polls again, which
  returns the item first.
- A failed poll or acknowledgement is retried the same way. An item the
  chat took but whose acknowledgement failed is not sent again: it is only
  acknowledged.
- The loop also waits before polling again when the mailbox does not
  behave as the protocol says, so it never polls in a tight loop: a poll
  that asked to wait came back empty in less than half its wait, a poll
  returned items of which none reached the chat (all skipped, or done
  before), or an acknowledgement was answered `404` or `409` (the marks of
  those items are still forgotten).
- An item the mailbox accepted an acknowledgement for and returns again
  (same conversation, id and text) is never handed to the chat again while
  agent-bots runs.

## After a restart

Before an item goes to the chat, the bridge writes a *delivery mark* into
the state store (`state.db`, table `mailbox_deliveries`): the conversation,
the item's id, a hash of its text (never the text), and when it was first
handed over. The mark turns *delivered* when the chat accepts the item, and
is removed when the acknowledgement goes through.

When an item comes again (after agent-bots was restarted, or after the chat
failed it):

- **Marked delivered:** the chat has it; only the acknowledgement is
  missing. It is acknowledged and not sent again.
- **Marked delivering:** the chat may or may not have it. The bridge asks the
  chat side whether it already shows this text, sent at or after the mark's
  time. If it does, the item is acknowledged without sending it again.
  Otherwise, and by default (a chat side that cannot tell), it is sent again,
  flagged as tried before: a message twice is better than a reminder never.
- **No mark:** delivered as new.

A mark applies only to an item with the same conversation, id and text hash,
so an assistant that lost its outbox and starts its ids again is not
mistaken for the old items. Marks whose acknowledgement never went through
are dropped after 30 days. When the store cannot be opened, items are
delivered and acknowledged without marks; after a restart one may then be
sent twice.

## One consumer

The mailbox assumes one connector: whoever holds the token can post to any
conversation and read and acknowledge every conversation's outbox. Run one
agent-bots per assistant.
