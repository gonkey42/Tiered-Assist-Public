# Privacy and secrets

Tiered Assist deliberately separates ordinary Assist traffic from explicit
HAL traffic.

- An ordinary request stays on the downstream Home Assistant conversation
  path you configured.
- Only a request beginning with `ask` or `tell` plus a recognized HAL alias is
  sent to the Mac broker.
- The HAL prompt is sent from Home Assistant to the Mac over the configured
  private Tailscale HTTPS route.
- The broker passes that prompt to the authenticated Codex CLI. Codex may send
  it to the service associated with your Codex account under that service's
  data controls. Do not use HAL for content you are not permitted to send
  there.
- The result returns to Home Assistant and is presented on the originating
  satellite. Optional View Assist receives the card text.

## Mac file authority

Every HAL Codex thread uses sandbox `danger-full-access`, approval policy
`never`, and `TIERED_ASSIST_CODEX_CWD` (default `$HOME`). Spoken HAL work can
read or change files available to the Mac user without per-request
confirmation. `TIERED_ASSIST_CODEX_CWD` is the starting directory, not a
security boundary; full-access work can reach other files that the Mac user can
reach.

Choose the cwd deliberately and proceed only if you accept that authority.
The installation approval checkpoint authorizes deployment changes; it does
not add confirmation to individual spoken requests. Use a dedicated Mac user
and a narrowly chosen working directory if your risk model requires stronger
separation, while remembering that the cwd itself does not confine Codex.

## What is stored

The Mac broker stores schema-v1 SQLite state under:

```text
~/Library/Application Support/TieredAssistBroker/state/broker.sqlite3
```

That database contains request text, satellite and durable task identifiers,
terminal spoken/card results, and callback delivery state. It exists so each
attached conversation can recover one active and at most one waiting request,
while different satellites may run independently. Protect it with the same
care as Home Assistant history.

The broker token lives at:

```text
~/Library/Application Support/TieredAssistBroker/secrets/ha-broker.token
```

The file must be owned by the broker user with permission `0600`; its broker
state directories must be owned by that user with permission `0700`. The same
token is entered through the Home Assistant integration config flow. Home
Assistant stores it in its private config-entry storage and includes it in Home
Assistant backups.

Never commit the token or a rendered local configuration. Never put it in a
shell command argument, issue, log excerpt, screenshot, or chat. Generate it
directly into the protected file and use the Home Assistant password field.
Never edit Home Assistant `.storage` directly.

## Logs and network exposure

The reference LaunchAgent disables Uvicorn access logs and standard output.
Its rotating broker log records bounded Uvicorn startup-failure categories
without the raw message body. Codex app-server stderr is categorized and
bounded inside the broker process rather than written to a separate log file.
Even so, review every excerpt before sharing it.

The broker listens only on `127.0.0.1:8771`. Tailscale Serve terminates private
HTTPS and exposes only the documented tailnet route. Tailscale access rules
still apply. Do not enable Funnel or expose port 8771 on the LAN or public
internet.

## Sanitizing a report

Before posting an installation issue, remove:

- bearer tokens, API keys, cookies, and credentials;
- private hostnames, tailnet names, IP addresses, and URLs;
- usernames and personal filesystem paths;
- Home Assistant entity names that reveal people or locations;
- request, result, card, and speech content; and
- database rows, config-entry exports, and backups.

Keep the software versions, exact documented step, exit status, and generic
error category. If unsure, summarize the behavior instead of attaching raw
files.

## Removal

Removing the integration from Home Assistant removes its active config entry
through supported Home Assistant controls. Unload the exact LaunchAgent and
remove the exact Tailscale Serve path using the inverse of the documented
command. Review and delete the Mac state, logs, token, and local rendered
configuration only when you no longer need recovery or audit history. Do not
use broad Tailscale reset commands that could affect other services.
