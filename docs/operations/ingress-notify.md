# Gateway ingress notifications

Opt-in, deterministic Telegram notice for genuine inbound messages from
external (non-Telegram) channels such as MQTT, webhooks, Slack or Discord.

The notice is produced by the gateway, **not** by the agent: it does not depend
on the LLM, on the model replying, or on the model answering `SKIP`/silence.

## Configuration

`config.json`, under `gateway.ingress_notify` (disabled unless `enabled: true`):

| Field | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Master switch. Absent/false = no behavior change. |
| `channel` | `"telegram"` | Name of the configured channel that delivers the notice. |
| `chat_id` | required | Destination chat on `channel` (e.g. `"123456789"`). Enabled without it disables the notifier and logs a warning. |
| `preview_runes` | `200` (max `500`) | Maximum runes of message text in the preview. |
| `dedup_seconds` | `60` | Duplicate-suppression window. `0` = default, negative = disable dedup. |
| `queue_size` | `32` (max `1024`) | Pending notices before new ones are dropped. |
| `exclude_channels` | `[]` | Extra channel names **or types** (case-insensitive) that never notify. |

Example:

```json
"gateway": {
  "ingress_notify": { "enabled": true, "channel": "telegram", "chat_id": "123456789" }
}
```

The setting is applied at startup and on config hot-reload (the notifier is
replaced; the previous one is stopped).

### Standalone file `ingress_notify.json` (alternative)

config.json is parsed strictly (unknown keys are errors) by **every** binary
that reads it, including the web console launcher. A launcher built before this
feature refuses to start the gateway when `gateway.ingress_notify` is present.
For such deployments put the same object in `<PICOCLAW_HOME>/ingress_notify.json`
(`PICOCLAW_HOME` defaults to `~/.picoclaw`), e.g.

```json
{"enabled": true, "channel": "telegram", "chat_id": "123456789", "exclude_channels": ["pico"]}
```

Rules: when the file exists it **fully replaces** the `gateway.ingress_notify`
block; unknown fields or malformed JSON log an error and leave the feature
**disabled** (fail closed; the gateway still starts); it is re-read at gateway
startup and on config reload, not on every message. Because it is not part of
config.json, no config save by any binary can drop it or break the launcher.

## Exact semantics

**When a notice is emitted.** In `BaseChannel.HandleMessageWithContext`, i.e.
for every message a channel hands to the gateway *after* sender authorization
(`allow_from`). Rejected senders never produce a notice. The hook runs before
the Paperless handler (so the preview shows the sender's original text, not the
Paperless status suffix) and before the message is published to the agent.
It is observation only: source routing, the inbound message content, Paperless
archival and GitHub/other webhook flows are unchanged.

**Never notified.**
- Channels whose *type* is `telegram` (even if the channel is renamed), senders
  whose `Platform` is `telegram`, and the configured destination channel itself
  — Alejandro's Telegram replies are never echoed and the notice can never
  re-enter the pipeline.
- Internal/synthetic events: `system`, `subagent`, `cli` channels. Cron,
  heartbeat, async-tool follow-ups, subagent results and ASR voice turns are
  published straight to the bus and never pass through the channel hook.
- Anything listed in `exclude_channels`.

**No loops.** The notice is an *outbound* message; outbound messages are not
fed back to the ingress hook, and the destination channel is excluded as a
source.

**Notice format** (plain text, Spanish, one fixed layout):

```
Mensaje externo recibido
Canal: <channel name>
Chat: <chat id>
Remitente: <display name (canonical id)> | <username/id>
Mensaje: <preview>            (or: "(solo multimedia, N adjunto(s))" / "(vacío)")
Adjuntos: N                   (only when text and media are both present)
```

Safety: every field is flattened to one line (control, newline and invisible/
bidi formatting characters become spaces; whitespace collapsed), `@` is replaced
by the fullwidth `＠` so no mention can be triggered, channel/chat/sender fields
are capped at 64 runes and the message at `preview_runes` (ending in `…`).
The message is sent through the normal outbound bus with
`Context.Raw["message_kind"]="ingress_notice"` and `Raw["plain_text"]="true"`.
Telegram sends it with **no parse mode** (markdown/HTML/entities not
interpreted), link previews disabled, no reply, and bypasses placeholder,
typing, stream and tool-feedback handling so it never edits or consumes an
in-progress reply in the same chat. Other channels receive ordinary text.

**Delivery guarantees (best effort, bounded, non-blocking).**
- `Notify` only enqueues; the channel's inbound path never waits on Telegram
  or on the outbound queue.
- One worker publishes to the outbound bus with a 5 s timeout. Telegram send
  failures use the Manager's normal retry/backoff for the destination channel.
- If the queue (`queue_size`) is full the notice is dropped and counted (first
  drop and every 100th are logged, never message content). A failed publish is
  counted and logged without content. Neither affects delivery to the agent.
- Pending notices are discarded on shutdown/reload; there is no persistence.

**Deduplication.** Within `dedup_seconds`, a message is notified once:
- keyed by `channel + chat + platform message ID` when the platform supplies
  one (webhook/redelivery retries);
- otherwise by `channel + chat + sender + text + media refs` (e.g. MQTT, which
  has no message ID — an identical payload re-sent inside the window produces
  one notice, though the agent still receives both).
The table is bounded to 1024 entries (oldest evicted). `dedup_seconds: -1`
disables it.

## Activation checklist (operator)

1. Ensure the `telegram` channel is enabled and `chat_id` is allowed to receive
   bot messages (the user has started the bot).
2. Add `gateway.ingress_notify` as above to the live config (or create
   `ingress_notify.json` if the console launcher predates this feature) and
   restart (or hot-reload) the gateway. The gateway log line
   `Ingress notifications enabled` confirms activation.
3. Send a test message on an external channel; expect exactly one notice.
   Roll back by setting `enabled: false` (or removing the block).
