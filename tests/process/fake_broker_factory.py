"""Test-only production-app factory with one deterministic fake child substitution."""

import asyncio
import os
from pathlib import Path

import tiered_assist_broker.app_server as app_server
from tiered_assist_broker.app import create_app as production_create_app


PRODUCTION_CWD = str(Path.home())
PRODUCTION_COMMAND = (
    os.environ.get("TIERED_ASSIST_CODEX_EXECUTABLE", "/opt/homebrew/bin/codex"),
    "app-server",
    "--stdio",
)


def create_app():
    child_text = os.environ.pop("TIERED_ASSIST_TEST_CHILD")
    child_path = Path(child_text)
    if (
        not child_path.is_absolute()
        or not child_path.is_file()
        or not os.access(child_path, os.X_OK)
    ):
        raise RuntimeError("test child must be one absolute executable file")

    async def spawn(command: tuple[str, ...], cwd: str):
        if command != PRODUCTION_COMMAND or cwd != PRODUCTION_CWD:
            raise RuntimeError("production child contract changed")
        return await asyncio.create_subprocess_exec(
            str(child_path),
            cwd=cwd,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )

    app_server._spawn_owned_child = spawn
    return production_create_app()
