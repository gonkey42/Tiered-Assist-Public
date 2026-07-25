# Post-install acceptance

This release is based on a working installation but has **not yet been
independently clean-installed**. Run all five checks after a new installation.
Record pass/fail and the exact step. If a check fails, stop and report it with
sanitized output.

## 1. Broker health

On the Mac:

```sh
curl --fail --silent \
  http://127.0.0.1:8771/tiered-assist/broker/health
```

From the Home Assistant host:

```sh
curl --fail --silent \
  https://broker-mac.your-tailnet.ts.net/tiered-assist/broker/health
```

Both must return `{"status":"ready"}`. This confirms the broker and the private
Tailscale Serve mapping.

## 2. One spoken HAL answer

Stand near one known Assist satellite and say a request with an unmistakable,
short answer:

```text
Ask Hal, what is seven times eight?
```

The satellite should first acknowledge acceptance and later speak the
completed answer. A normal request without the HAL prefix should still go to
the downstream Home Assistant conversation agent.

## 3. Optional View Assist card

If View Assist cards were configured, confirm that the mapped display:

- navigates to `/view-assist/info`;
- shows title `HAL` and useful card text; and
- returns after about 20 seconds.

Mark this check **not configured**, not failed, when you deliberately chose
speech-only installation. View Assist cards are optional.

## 4. Durable request completion

After the spoken result, use this read-only query on the Mac:

```sh
sqlite3 \
  "$HOME/Library/Application Support/TieredAssistBroker/state/broker.sqlite3" \
  "SELECT action, processing_state, terminal_status, delivery_state FROM requests ORDER BY created_at_ms DESC LIMIT 1;"
```

For the accepted prompt, expect:

```text
prompt|terminal|succeeded|delivered
```

This confirms that the request crossed the schema-v1 active lifecycle,
produced terminal output, and completed callback delivery.

## 5. Return to the originating satellite

Confirm that the completed speech came from the same
`assist_satellite.<entity-name>` on which the request began, not a different
room or display. If testing two satellites, make one request from each and
verify each result returns to its own origin.

## Acceptance record

```text
macOS version:
Home Assistant version:
Tiered Assist commit:
1. Broker health: PASS / FAIL
2. Spoken HAL answer: PASS / FAIL
3. Optional View Assist card: PASS / FAIL / NOT CONFIGURED
4. Durable terminal and delivered row: PASS / FAIL
5. Originating satellite delivery: PASS / FAIL
Independent clean install completed: YES / NO
Failed step and sanitized output:
```

Please submit an installation failure issue when any required check fails. Do
not include tokens, credentials, private hostnames, personal paths, entity
names, database content beyond the four generic status values, or request
content.
