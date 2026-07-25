# Tiered Assist

Tiered Assist adds an explicit HAL path to Home Assistant Assist without
replacing the conversation agent you already use.

> **Early Mac-first release — please report installation failures.** The
> author's installation is working, but this public repository has not yet been
> independently clean-installed. If installation or acceptance does not work,
> please open an installation failure report with the failed step and sanitized
> output. Never post a token, credential, private hostname, or personal request.

Ordinary requests stay with your normal Home Assistant conversation agent.
Requests beginning with “ask Hal” or “tell Hal” go to one broker on your Mac.
The broker supports one active and at most one waiting request for each
attached conversation, while different satellites may run independently. It
returns a spoken answer to the originating satellite and can also show an
optional View Assist card.

> **Mac file authority:** Every HAL Codex thread uses sandbox
> `danger-full-access`, approval policy `never`, and
> `TIERED_ASSIST_CODEX_CWD` (default `$HOME`). Spoken HAL work can read or
> change files available to the Mac user without per-request confirmation.
> Choose that working directory deliberately, and proceed only if you accept
> that authority.

## Prerequisites

- A modern Mac for the broker. Windows, WSL, and Linux broker hosts are not
  supported by this reference release.
- Home Assistant on any normally supported Home Assistant host.
- Private Tailscale connectivity between Home Assistant and the Mac.
- Python 3.14, `uv` 0.11, and an authenticated Codex CLI on the Mac.
- A Home Assistant-compatible Assist satellite that supports announcements.
- Optional: View Assist for response cards. It is not required for the spoken
  HAL experience.

## Install

Choose one path:

- [Install with ChatGPT and Codex](docs/install-with-codex.md) provides one
  copy-and-paste prompt. It inspects prerequisites, shows its proposed
  configuration, and must wait for your approval before changing anything
  live.
- [Install manually](docs/installation.md) gives the complete Mac,
  Home Assistant, launchd, credential, and Tailscale procedure.

After either path, run the
[post-install acceptance checks](docs/post-install-acceptance.md).

## What to say

All six speech-recognition aliases are accepted: `Hal`, `Hale`, `Hail`, `Hall`,
`H A L`, and `H-A-L`.

```text
Ask Hal, summarize the last three errors in my project.
Tell H-A-L to draft a maintenance checklist.
Ask Hall done.
Tell H A L reset.
```

`done` lets a running request finish and makes the next HAL request start a new
task. `reset` detaches the current task immediately. Requests without an
“ask/tell Hal” prefix continue to the normal Home Assistant conversation agent.

## Learn and operate

- [Architecture and wire contracts](docs/architecture.md)
- [Troubleshooting](docs/troubleshooting.md)
- [Privacy and secret handling](docs/privacy.md)
- [Post-install acceptance](docs/post-install-acceptance.md)

If a clean installation fails, use the repository's **Installation failure**
issue form. Include the macOS version, Home Assistant version, exact failed
step, and sanitized output. That feedback is especially important while the
independent clean-install status is still open.

## License

GPL-3.0-only. See [LICENSE](LICENSE).
