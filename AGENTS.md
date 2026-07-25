# Tiered Assist Public Repository Guidance

Tiered Assist is a Mac-first, two-tier product: ordinary Assist requests remain
in Home Assistant, while explicit HAL requests are handled by one Mac broker.

Live installation, configuration, deployment, or other live-system action
requires the user's explicit approval and a current bounded procedure.

Secrets, credentials, tokens, private hostnames, and personal request content
never enter Git. Use documented local configuration and sanitized examples.

Do not restore any retired tier or add generalized deployment machinery.
This repository remains the focused Mac-first reference implementation.
