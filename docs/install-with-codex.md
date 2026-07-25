# Install with ChatGPT and Codex

Open the checked-out repository on the Mac in ChatGPT with Codex, then copy and
paste the prompt below. It deliberately separates read-only discovery from
live changes.

```text
Install Tiered Assist from this repository as the documented Mac-first
reference deployment.

Before doing anything else, read AGENTS.md and docs/installation.md in full.
Treat docs/installation.md as the exact installation procedure. Do not create
an installer, deployment harness, fallback service, migration, or alternative
network design.

Phase 1 is read-only discovery. Inspect only prerequisite versions and the
paths already declared by me or by the repository. You may run read-only
version, path, status, and file-existence checks. Confirm:
- a modern Mac;
- Python 3.14 and uv 0.11;
- an authenticated Codex CLI and its absolute executable path;
- the intended TIERED_ASSIST_CODEX_CWD;
- Tailscale status, existing Serve mappings, and the Mac MagicDNS name;
- the Home Assistant version, supported config path, private HTTPS URL, and
  existing downstream conversation agent ID;
- the target Assist satellite entity IDs; and
- whether optional View Assist cards are wanted.

Ask me for any missing Home Assistant or Tailscale value. Do not guess a
hostname, config path, downstream agent, satellite, or credential.

Then show one proposed configuration containing:
- TIERED_ASSIST_HA_CALLBACK_URL ending in
  /api/tiered_assist/hal_result;
- TIERED_ASSIST_SHARED_TOKEN_FILE;
- TIERED_ASSIST_CODEX_EXECUTABLE;
- TIERED_ASSIST_CODEX_CWD;
- the broker base URL ending in /tiered-assist/broker;
- the loopback broker mapping
  /tiered-assist/broker -> 127.0.0.1:8771/tiered-assist/broker;
- the LaunchAgent and logging output paths;
- the Home Assistant custom-component destination;
- the existing downstream conversation agent; and
- the optional View Assist choice.

After showing that configuration, stop and wait for my explicit approval.
Do not change Mac files, Home Assistant, Tailscale, launchd, credentials, or
any running service before that approval. Reading this prompt is not approval.

After I approve:
1. Follow docs/installation.md exactly.
2. Generate the local shared token with 32 random bytes, write it only to the
   approved TIERED_ASSIST_SHARED_TOKEN_FILE, enforce permission 0600 and
   0700 parent directories, and never display, log, paste into chat, or commit
   the token.
3. Render only the documented Task templates and substitutions. If the Codex
   executable differs from the template default, change only the rendered
   local LaunchAgent value.
4. Copy the Home Assistant custom component through the installation's
   supported config path, restart through supported Home Assistant controls,
   and create/reconfigure the integration through its UI config flow.
5. Never edit Home Assistant `.storage` directly.
6. Configure only the documented tailnet-only Tailscale Serve path. Preserve
   unrelated Serve mappings and never enable Funnel.
7. Run docs/post-install-acceptance.md, including broker health, one spoken HAL
   answer, the optional card check when selected, durable completion, and
   delivery to the originating satellite.

If any prerequisite, installation, or acceptance step fails, stop and report
the exact failing step plus sanitized output. Do not invent recovery machinery,
weaken permissions, expose the broker publicly, replace the supported
architecture, or continue past an unverified failure.
```

The agent should not need credentials in chat. Enter the broker token in Home
Assistant through its password field, preferably by copying it directly from
the protected Mac file as described in the manual installation.
