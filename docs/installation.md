# Manual installation

This is the supported reference installation: one modern Mac broker, Home
Assistant on any supported host, and private HTTPS between them over
Tailscale. Read the whole procedure and replace every example value before
running a command.

There is no installer or migration tool. Never edit Home Assistant `.storage`
directly. Home Assistant owns that data through its integration config flow.

## 1. Check prerequisites

On the Mac, confirm:

```sh
sw_vers
python3.14 --version
uv --version
command -v codex
codex --version
tailscale version
tailscale status
```

The repository requires Python 3.14 and `uv` 0.11. The Codex CLI must already
be authenticated and usable by the logged-in Mac user. The supplied
LaunchAgent expects `/opt/homebrew/bin/codex`; if `command -v codex` reports a
different absolute path, record it for the rendered plist.

Every HAL Codex thread uses sandbox `danger-full-access`, approval policy
`never`, and `TIERED_ASSIST_CODEX_CWD` (default `$HOME`). Spoken HAL work can
read or change files available to the Mac user without per-request
confirmation. The cwd is a starting directory, not a security boundary. Choose
it deliberately, and continue only if you accept that authority.

Also confirm:

- Home Assistant and the Mac can reach each other through the same tailnet.
- Home Assistant has a private HTTPS URL reachable from the Mac, such as
  `https://home-assistant.your-tailnet.ts.net`.
- The Mac has a MagicDNS name, such as
  `broker-mac.your-tailnet.ts.net`.
- Your Assist pipeline already has a working downstream conversation agent.
- The target Assist satellite supports `assist_satellite.announce`.

Tailscale Serve needs tailnet HTTPS enabled and honors tailnet access rules.
See the official
[Tailscale Serve documentation](https://tailscale.com/docs/reference/tailscale-cli/serve).
Do not use Funnel: this reference route is tailnet-only.

## 2. Record the configuration

From the repository checkout on the Mac, replace the example values:

```sh
cd /Users/your-account/Tiered-Assist-Public || exit 1
if [ ! -f pyproject.toml ] || \
   [ ! -d src/tiered_assist_broker ] || \
   [ ! -d custom_components/tiered_assist ]; then
  echo "This is not the expected Tiered Assist repository." >&2
  exit 1
fi
export INSTALL_ROOT="$(pwd -P)"
export HA_BASE_URL="https://home-assistant.your-tailnet.ts.net"
export TIERED_ASSIST_HA_CALLBACK_URL="$HA_BASE_URL/api/tiered_assist/hal_result"
export TIERED_ASSIST_SHARED_TOKEN_FILE="$HOME/Library/Application Support/TieredAssistBroker/secrets/ha-broker.token"
export TIERED_ASSIST_CODEX_EXECUTABLE="/opt/homebrew/bin/codex"
export TIERED_ASSIST_CODEX_CWD="$HOME"
export BROKER_BASE_URL="https://broker-mac.your-tailnet.ts.net/tiered-assist/broker"
```

These four runtime variables match `config/broker.env.example` and the
LaunchAgent:

| Variable | Meaning |
| --- | --- |
| `TIERED_ASSIST_HA_CALLBACK_URL` | Full Home Assistant callback URL ending in `/api/tiered_assist/hal_result` |
| `TIERED_ASSIST_SHARED_TOKEN_FILE` | Mac token file under the broker state root |
| `TIERED_ASSIST_CODEX_EXECUTABLE` | Absolute Codex CLI path |
| `TIERED_ASSIST_CODEX_CWD` | Working directory assigned to every Codex thread |

The broker also accepts `TIERED_ASSIST_STATE_ROOT` and
`TIERED_ASSIST_LOG_ROOT`. The LaunchAgent intentionally uses the standard
defaults:

```text
~/Library/Application Support/TieredAssistBroker
~/Library/Logs/TieredAssistBroker
```

The broker listens only on `127.0.0.1:8771`. That address and port are fixed in
the reference LaunchAgent.

## Approval checkpoint

Stop here. Every remaining step changes Mac files or credentials, launchd or
Tailscale state, or Home Assistant. Review the exact paths, URLs, executable,
working directory, existing Serve mappings, and Home Assistant destination
above. Confirm that you accept the HAL thread authority described above.
Continue only after the person responsible for these systems explicitly
approves those live changes.

## 3. Prepare local files without starting services

Create the locked Python environment:

```sh
uv sync --locked --no-dev
```

Create the private state and log directories:

```sh
mkdir -p \
  "$HOME/Library/Application Support/TieredAssistBroker/secrets" \
  "$HOME/Library/Logs/TieredAssistBroker"
chmod 0700 \
  "$HOME/Library/Application Support/TieredAssistBroker" \
  "$HOME/Library/Application Support/TieredAssistBroker/secrets" \
  "$HOME/Library/Logs/TieredAssistBroker"
```

Render the logging configuration and LaunchAgent from the shipped templates.
The substitutions are exactly `@@INSTALL_ROOT@@`, `@@HOME@@`,
`@@HA_CALLBACK_URL@@`, and `@@TOKEN_FILE@@`:

```sh
export LAUNCH_AGENT="$HOME/Library/LaunchAgents/io.github.gonkey42.tiered-assist-broker.plist"
"$INSTALL_ROOT/.venv/bin/python" - <<'PY'
import os
from pathlib import Path

root = Path(os.environ["INSTALL_ROOT"])
home = Path.home()

logging_text = (root / "config/uvicorn-logging.example.json").read_text()
logging_text = logging_text.replace("@@HOME@@", str(home))
(root / "config/uvicorn-logging.json").write_text(logging_text)

plist_text = (
    root / "config/io.github.gonkey42.tiered-assist-broker.plist.in"
).read_text()
substitutions = {
    "@@INSTALL_ROOT@@": str(root),
    "@@HOME@@": str(home),
    "@@HA_CALLBACK_URL@@": os.environ["TIERED_ASSIST_HA_CALLBACK_URL"],
    "@@TOKEN_FILE@@": os.environ["TIERED_ASSIST_SHARED_TOKEN_FILE"],
}
for marker, value in substitutions.items():
    plist_text = plist_text.replace(marker, value)
if "@@" in plist_text:
    raise SystemExit("unresolved LaunchAgent placeholder")
target = Path(os.environ["LAUNCH_AGENT"])
target.parent.mkdir(parents=True, exist_ok=True)
target.write_text(plist_text)
PY
plutil -lint "$LAUNCH_AGENT"
```

The rendered LaunchAgent contains the four `TIERED_ASSIST_*` variables, one
Uvicorn worker, loopback port 8771, bounded server settings, `KeepAlive`, and
the sanitized rotating-log configuration. It also removes any inherited
`CODEX_HOME_ASSISTANT_TOKEN` before starting Codex.

If your Codex executable is not `/opt/homebrew/bin/codex`, edit only the
`TIERED_ASSIST_CODEX_EXECUTABLE` string in the rendered local plist before
loading it. Do not change or commit the tracked template. The rendered
`config/uvicorn-logging.json` and LaunchAgent are installation-local files;
do not commit them.

## 4. Create the shared token

After approval, generate the token directly into its file. This command
refuses to overwrite an existing token and does not display the token:

```sh
export TOKEN_FILE="$TIERED_ASSIST_SHARED_TOKEN_FILE"
umask 077
"$INSTALL_ROOT/.venv/bin/python" - <<'PY'
import os
from pathlib import Path
import secrets

path = Path(os.environ["TOKEN_FILE"])
descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
with os.fdopen(descriptor, "w") as stream:
    stream.write(secrets.token_urlsafe(32) + "\n")
PY
chmod 0600 "$TOKEN_FILE"
```

The broker requires a 43-character URL-safe encoding of 32 random bytes, a
regular file owned by the Mac user, permission `0600`, and parent directories
owned by that user with permission `0700`.

## 5. Install the Home Assistant custom integration

Using the supported file-transfer method for your Home Assistant installation,
copy this directory:

```text
custom_components/tiered_assist
```

to:

```text
<Home Assistant config>/custom_components/tiered_assist
```

The destination must contain `manifest.json`, `__init__.py`, and the other
files directly inside `custom_components/tiered_assist`; avoid an extra nested
directory. Restart Home Assistant from **Settings → System → Restart Home
Assistant**. Do not direct-edit `.storage`, config-entry JSON, or any Home
Assistant database.

## 6. Start the Mac broker

Load the user LaunchAgent:

```sh
launchctl bootstrap "gui/$(id -u)" "$LAUNCH_AGENT"
launchctl kickstart -k "gui/$(id -u)/io.github.gonkey42.tiered-assist-broker"
launchctl print "gui/$(id -u)/io.github.gonkey42.tiered-assist-broker"
```

If this label was already loaded, unload that exact user agent first, then
bootstrap it again:

```sh
launchctl bootout "gui/$(id -u)/io.github.gonkey42.tiered-assist-broker"
```

Confirm loopback health:

```sh
curl --fail --silent \
  http://127.0.0.1:8771/tiered-assist/broker/health
```

The ready response is `{"status":"ready"}`.

## 7. Add the private Tailscale route

First inspect existing mappings and stop if port 443 or the target path would
collide with something you need to preserve:

```sh
tailscale serve status
tailscale serve status --json
```

Create the path-preserving, background Serve mapping:

```sh
tailscale serve --bg --https=443 \
  --set-path=/tiered-assist/broker \
  http://127.0.0.1:8771/tiered-assist/broker
tailscale serve status
```

The resulting reference mapping is:

```text
https://broker-mac.your-tailnet.ts.net/tiered-assist/broker
    -> http://127.0.0.1:8771/tiered-assist/broker
```

Do not run `tailscale serve reset`; it would remove unrelated Serve mappings.
Do not enable Tailscale Funnel. From Home Assistant's host, verify:

```sh
curl --fail --silent \
  https://broker-mac.your-tailnet.ts.net/tiered-assist/broker/health
```

## 8. Create the Home Assistant config entry

In Home Assistant:

1. Open **Settings → Devices & services → Add integration**.
2. Search for **Tiered Assist**.
3. Enter the entity ID of the existing downstream conversation agent. Do not
   choose `conversation.tiered_assist` as its own downstream.
4. Enter
   `https://broker-mac.your-tailnet.ts.net/tiered-assist/broker` as the broker
   base URL.
5. On the Mac, copy the token without printing it:

   ```sh
   pbcopy < "$TIERED_ASSIST_SHARED_TOKEN_FILE"
   ```

   Paste it into **Broker shared token**, then clear the clipboard after the
   entry is saved:

   ```sh
   pbcopy < /dev/null
   ```

6. Finish the config flow.
7. In the Assist pipeline used by your satellites, select
   `conversation.tiered_assist` as the conversation agent.

Home Assistant stores the token through its normal private config-entry
storage and includes it in backups. Never edit Home Assistant `.storage`
directly.

## 9. Optional View Assist cards

Spoken results use the Home Assistant `assist_satellite.announce` service.
View Assist cards are optional. To enable them, configure exactly one View
Assist sensor whose `mic_device` attribute equals each originating
`assist_satellite.*` entity. The integration uses:

- `view_assist.navigate` to `/view-assist/info` with a 20-second revert;
- `view_assist.set_state` with title `HAL`, the callback's `card_text`, and
  font size `6vw`; and
- `assist_satellite.announce` with the callback's `spoken_summary`.

If you do not use View Assist, skip card-specific setup and card acceptance.
The spoken response remains the required experience.

## 10. Accept the installation

Run every check in
[post-install acceptance](post-install-acceptance.md). If any step fails, stop
at that step. Use [troubleshooting](troubleshooting.md) only for the documented
checks; do not add fallback services or direct-edit internal state.

Because this release has not yet been independently clean-installed, please
report any failure using the installation issue form with sanitized output.
