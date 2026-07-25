import asyncio
from collections.abc import AsyncIterator
import json
from pathlib import Path
import sqlite3
import time
from typing import NamedTuple

from fastapi.testclient import TestClient
import httpx
import pytest

from custom_components.tiered_assist.result_view import (
    CallbackPayload,
    parse_callback,
)
from tiered_assist_broker import app as app_module
from tiered_assist_broker.app import create_app
from tiered_assist_broker.app_server import (
    AppServerEvent,
    ThreadIdentity,
    TurnIdentity,
)


TOKEN_TEXT = "A" * 43
ROUTE = "/tiered-assist/broker/requests"


class TerminalRow(NamedTuple):
    processing_state: str
    delivery_state: str


class BytesStream(httpx.AsyncByteStream):
    def __init__(self, body: bytes) -> None:
        self._body = body

    async def __aiter__(self) -> AsyncIterator[bytes]:
        yield self._body


class SyntheticAppServer:
    terminal_result: dict[str, str]

    def __init__(self, *, command: tuple[str, ...], cwd: str) -> None:
        self.command = command
        self.cwd = cwd
        self._events: asyncio.Queue[AppServerEvent] = asyncio.Queue()

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def thread_start(self) -> ThreadIdentity:
        return ThreadIdentity(
            "synthetic-thread", False, self.cwd, "dangerFullAccess", "never"
        )

    async def turn_start(
        self, thread_id: str, request_id: str, text: str
    ) -> TurnIdentity:
        del request_id, text
        turn_id = "synthetic-turn"
        await self._events.put(
            AppServerEvent(
                kind="turn/completed",
                thread_id=thread_id,
                turn_id=turn_id,
                payload={
                    "threadId": thread_id,
                    "turn": {
                        "id": turn_id,
                        "status": "completed",
                        "itemsView": "full",
                        "items": [
                            {
                                "id": "synthetic-message",
                                "type": "agentMessage",
                                "phase": "final_answer",
                                "text": json.dumps(self.terminal_result),
                            }
                        ],
                    },
                },
            )
        )
        return TurnIdentity(thread_id, turn_id)

    async def events(self):
        while True:
            yield await self._events.get()


def _configure_runtime(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    state_root = tmp_path / "state"
    database_root = state_root / "state"
    secrets_root = state_root / "secrets"
    database_root.mkdir(parents=True, mode=0o700)
    secrets_root.mkdir(mode=0o700)
    state_root.chmod(0o700)
    token_file = secrets_root / "ha-broker.token"
    token_file.write_text(TOKEN_TEXT)
    token_file.chmod(0o600)

    monkeypatch.setenv("TIERED_ASSIST_STATE_ROOT", str(state_root))
    monkeypatch.setenv("TIERED_ASSIST_LOG_ROOT", str(tmp_path / "logs"))
    monkeypatch.setenv("TIERED_ASSIST_SHARED_TOKEN_FILE", str(token_file))
    monkeypatch.setenv(
        "TIERED_ASSIST_HA_CALLBACK_URL",
        "https://home-assistant.example.test/api/tiered_assist/hal_result",
    )
    monkeypatch.setenv("TIERED_ASSIST_CODEX_EXECUTABLE", "/example/bin/codex")
    monkeypatch.setenv("TIERED_ASSIST_CODEX_CWD", "/example/workspace")
    return database_root / "broker.sqlite3"


def _wait_for_terminal(database_path: Path, request_id: str) -> TerminalRow:
    deadline = time.monotonic() + 2
    row: tuple[str, str] | None = None
    while time.monotonic() < deadline:
        if database_path.exists():
            with sqlite3.connect(database_path) as connection:
                row = connection.execute(
                    """SELECT processing_state, delivery_state
                         FROM requests WHERE request_id=?""",
                    (request_id,),
                ).fetchone()
        if row is not None and row[0] == "terminal" and row[1] == "delivered":
            return TerminalRow(*row)
        time.sleep(0.01)
    raise AssertionError(f"synthetic request did not reach delivery: {row!r}")


def test_offline_synthetic_request_reaches_delivered_callback(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    example = json.loads(Path("examples/synthetic-success.json").read_text())
    request_document = example["request"]
    SyntheticAppServer.terminal_result = example["terminal_result"]
    database_path = _configure_runtime(monkeypatch, tmp_path)
    callback_payloads: list[CallbackPayload] = []
    real_async_client = httpx.AsyncClient

    async def callback(request: httpx.Request) -> httpx.Response:
        callback_payload = parse_callback(
            request.content, request.headers["content-type"]
        )
        callback_payloads.append(callback_payload)
        body = json.dumps(
            {"request_id": callback_payload.request_id, "status": "accepted"},
            separators=(",", ":"),
        ).encode()
        return httpx.Response(
            200,
            headers={"content-type": "application/json"},
            stream=BytesStream(body),
            request=request,
        )

    def client_factory(**kwargs: object) -> httpx.AsyncClient:
        return real_async_client(transport=httpx.MockTransport(callback), **kwargs)

    monkeypatch.setattr(app_module, "AppServer", SyntheticAppServer)
    monkeypatch.setattr(app_module.httpx, "AsyncClient", client_factory)
    app = create_app()

    with TestClient(app) as client:
        receipt = client.post(
            ROUTE,
            headers={
                "Authorization": f"Bearer {TOKEN_TEXT}",
                "Content-Type": "application/json",
            },
            content=json.dumps(request_document, separators=(",", ":")).encode(),
        )
        terminal_row = _wait_for_terminal(
            database_path, request_document["request_id"]
        )

    assert len(callback_payloads) == 1
    callback_payload = callback_payloads[0]
    assert receipt.status_code == 200
    assert terminal_row.processing_state == "terminal"
    assert terminal_row.delivery_state == "delivered"
    assert callback_payload.spoken_summary == "The synthetic request completed."
    assert callback_payload.card_text == "Synthetic completion"
