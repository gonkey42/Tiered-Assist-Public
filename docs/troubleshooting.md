# Troubleshooting

Stop at the first failed check. Keep output local until it is sanitized. Do not
change unrelated services, weaken token permissions, enable Funnel, add a
second broker, or edit Home Assistant `.storage`.

## LaunchAgent does not start

Validate and inspect the exact user agent:

```sh
plutil -lint \
  "$HOME/Library/LaunchAgents/io.github.gonkey42.tiered-assist-broker.plist"
launchctl print \
  "gui/$(id -u)/io.github.gonkey42.tiered-assist-broker"
```

Check that:

- every `@@...@@` marker was replaced;
- `WorkingDirectory` is the repository root;
- `.venv/bin/python` exists below that root;
- `config/uvicorn-logging.json` exists and contains no `@@HOME@@`;
- `TIERED_ASSIST_HA_CALLBACK_URL` is nonblank;
- `TIERED_ASSIST_CODEX_EXECUTABLE` names the actual executable;
- `TIERED_ASSIST_CODEX_CWD` exists; and
- the token file and parent directory permissions are exactly `0600` and
  `0700`.

The shipped broker log contains bounded Uvicorn startup-failure categories,
not raw request content:

```sh
tail -n 30 "$HOME/Library/Logs/TieredAssistBroker/broker.jsonl"
```

Codex app-server stderr is categorized and bounded inside the broker process;
the reference logging configuration does not write it to a separate file.

After correcting only the documented local value, reload the same LaunchAgent
as described in the manual installation.

## Broker health is not ready

Test loopback first:

```sh
curl --fail --silent \
  http://127.0.0.1:8771/tiered-assist/broker/health
```

If loopback fails, return to the LaunchAgent checks. A detail-free 503 reason
such as `starting`, `recovering`, `database_unavailable`, or
`app_server_unavailable` identifies the subsystem without exposing private
data. Check the configured paths and local logs; do not replace the database
or create a second process.

If loopback is ready but tailnet health fails, inspect:

```sh
tailscale status
tailscale serve status
tailscale serve status --json
```

Confirm the exact private mapping from `/tiered-assist/broker` to
`http://127.0.0.1:8771/tiered-assist/broker`, tailnet HTTPS, MagicDNS, and
tailnet access rules. Do not run `tailscale serve reset` and do not enable
Funnel.

## Home Assistant callback fails

The callback is `POST /api/tiered_assist/hal_result`; it is not the broker
ingress route. Confirm:

- the Mac can reach the configured Home Assistant private HTTPS base URL;
- `TIERED_ASSIST_HA_CALLBACK_URL` ends in the callback route;
- exactly one Tiered Assist config entry exists;
- the integration was loaded after the Home Assistant restart; and
- the config-flow token is the same token as the protected Mac token file.

Use **Settings → Devices & services → Tiered Assist → Reconfigure** to correct
the broker URL, downstream agent, or token. Never direct-edit `.storage`.

HTTP 401 indicates authorization, 422 indicates callback validation, 409
indicates conflicting reuse of a request ID, and 503 indicates that Home
Assistant could not reserve or persist presentation. These responses are
intentionally detail-free.

## The originating satellite does not speak

Confirm the request came from an entity named
`assist_satellite.<entity-name>`, that the entity supports the announce
feature, and that `assist_satellite.announce` works for that same entity in
Home Assistant Developer Tools.

Also confirm the Assist pipeline uses `conversation.tiered_assist` and that a
spoken request begins with `ask` or `tell` plus one of `Hal`, `Hale`, `Hail`,
`Hall`, `H A L`, or `H-A-L`. A request without that prefix intentionally goes
to the downstream conversation agent.

## Optional View Assist card does not appear

Speech is the required result; the card is optional. If cards are enabled,
confirm:

- the `view_assist.navigate` and `view_assist.set_state` services exist;
- exactly one sensor has `mic_device` equal to the originating satellite;
- `/view-assist/info` exists; and
- the mapped display can receive View Assist state updates.

The integration displays title `HAL`, uses `card_text` at `6vw`, and asks the
display to return after 20 seconds. A card call can fail while the integration
still attempts the separate satellite announcement.

## Report an installation failure

Use the repository's installation failure issue form. Include macOS and Home
Assistant versions, the exact failed step, and sanitized output. Remove bearer
tokens, credentials, private hostnames, IP addresses, usernames, filesystem
paths, and personal request content before posting.
