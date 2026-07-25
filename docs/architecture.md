# Architecture

Tiered Assist is a two-path Home Assistant conversation integration.

1. Home Assistant sends every utterance to
   `conversation.tiered_assist`.
2. The integration recognizes `ask` or `tell` followed by any of the six HAL
   aliases: `Hal`, `Hale`, `Hail`, `Hall`, `H A L`, or `H-A-L`.
3. A matching request goes to the Mac broker. An unmatched request goes
   unchanged to the downstream Home Assistant conversation agent selected
   during setup.
4. The Mac broker owns one `codex app-server --stdio` child, its SQLite state,
   and delivery of the completed result.
5. Home Assistant speaks the result on the originating Assist satellite and,
   when configured, shows a View Assist card.

The Mac is the only supported broker host in this release. Home Assistant can
run on any normally supported Home Assistant host. The reference network is
private Tailscale HTTPS; the broker remains bound to loopback at
`127.0.0.1:8771`.

## HTTP routes

| Direction | Route | Purpose |
| --- | --- | --- |
| Home Assistant to Mac | `POST /tiered-assist/broker/requests` | Submit `prompt`, `done`, or `reset` |
| Health check to Mac | `GET /tiered-assist/broker/health` | Report `ready` or a detail-free unavailable state |
| Mac to Home Assistant | `POST /api/tiered_assist/hal_result` | Deliver one terminal result |

The Home Assistant config entry stores a broker base URL ending in
`/tiered-assist/broker`; its client appends `/requests`. Tailscale Serve maps
the public tailnet path `/tiered-assist/broker` to the same path on
`http://127.0.0.1:8771`.

Both POST routes require the same 32-byte, URL-safe bearer token. The broker
health route does not require the token. Request bodies are bounded to 16 KiB.

## Wire contracts

### Request

A prompt has exactly four members:

```json
{
  "request_id": "10000000-0000-4000-8000-000000000001",
  "satellite_id": "assist_satellite.office",
  "action": "prompt",
  "text": "Summarize the repository status."
}
```

`request_id` is a nonzero canonical RFC 4122 UUID. `satellite_id` must match
`assist_satellite.<entity-name>`. Prompt text is nonblank and at most 4,000
Unicode code points.

The `done` and `reset` controls omit `text`:

```json
{
  "request_id": "10000000-0000-4000-8000-000000000002",
  "satellite_id": "assist_satellite.office",
  "action": "done"
}
```

### Receipt

The broker returns HTTP 200 and exactly:

```json
{
  "request_id": "10000000-0000-4000-8000-000000000001",
  "disposition": "accepted",
  "reason": "prompt_accepted",
  "acknowledgement": "Hal accepted your request."
}
```

`disposition` is `accepted`, `queued`, or `rejected`. A satellite can have one
active prompt and one waiting prompt. A third prompt is rejected with
`queue_full`. Repeating the same request ID and exact request returns the
original receipt; reusing it for different content returns HTTP 409.

### Codex app-server terminal output

The broker requires one bounded object with no extra members:

```json
{
  "spoken_summary": "The repository is clean and its tests pass.",
  "card_text": "Repository status\n\nClean working tree; all requested tests passed."
}
```

`spoken_summary` is the short speech response. `card_text` is the longer
optional display response. The broker converts malformed or missing terminal
output into a bounded failure result rather than passing raw process output to
Home Assistant.

### Home Assistant callback

The broker adds durable identities and sends exactly:

```json
{
  "request_id": "10000000-0000-4000-8000-000000000001",
  "satellite_id": "assist_satellite.office",
  "attachment_id": "20000000-0000-4000-8000-000000000001",
  "thread_id": "thread-example",
  "turn_id": "turn-example",
  "outcome": "succeeded",
  "spoken_summary": "The repository is clean and its tests pass.",
  "card_text": "Repository status\n\nClean working tree; all requested tests passed."
}
```

Home Assistant returns HTTP 200 with status `accepted`, or `duplicate` for the
same previously accepted callback. Authentication failure returns 401,
validation failure 422, a conflicting repeat 409, and unavailable presentation
503. The broker retries eligible callback failures up to three delivery
attempts.

## Durable lifecycle

The broker creates
`~/Library/Application Support/TieredAssistBroker/state/broker.sqlite3` with
SQLite `user_version=1`. Schema v1 has two tables:

- `attachments` binds an Assist satellite to a durable Codex thread and tracks
  `attached`, `detach_after_turn`, or `detached`.
- `requests` stores ingress, queue, terminal output, and callback delivery
  state.

Partial unique indexes enforce one current attachment per satellite, one
active prompt per attachment, and one waiting prompt per attachment. When an
active prompt settles, its waiting prompt is promoted on the same thread.
`done` marks a busy attachment to detach after the active turn and discards
the waiting prompt. `reset` detaches immediately and suppresses pending
presentation. Identified active turns are reconciled after a broker restart;
ambiguous or inconsistent work is interrupted rather than replayed blindly.

The broker runs one Uvicorn worker and one owned Codex app-server child. This
single-owner design keeps SQLite transitions, task identity, and callback
delivery serialized and recoverable.

## Presentation

The required presentation is generic Home Assistant
`assist_satellite.announce` speech back to the request's `satellite_id`.
Standalone `HAL` is normalized to “Hal” for speech.

View Assist cards are optional. When configured, the presenter uses the one
sensor whose `mic_device` attribute names the originating satellite, navigates
it to `/view-assist/info`, displays title `HAL` and `card_text` at `6vw`, and
requests a return after 20 seconds. A card-service failure is logged without
substituting the card text for the spoken summary.
