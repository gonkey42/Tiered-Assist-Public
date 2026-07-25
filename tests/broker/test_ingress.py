import json
import os
from pathlib import Path
import sqlite3
import threading
import time

import pytest
from fastapi.testclient import TestClient

from tiered_assist_broker import app as app_module
from tiered_assist_broker.app import HealthReason, create_app
from tiered_assist_broker.app_server import ThreadIdentity, TurnIdentity
from tiered_assist_broker.database import BrokerDatabase


TOKEN_TEXT = "A" * 43
AUTHORIZATION = {"Authorization": f"Bearer {TOKEN_TEXT}"}
REQUEST_ID = "11111111-1111-4111-8111-111111111111"
SATELLITE_ID = "assist_satellite.kitchen"
ROUTE = "/tiered-assist/broker/requests"


class FakeAppServer:
    def __init__(self, *, command: tuple[str, ...], cwd: str) -> None:
        self.command = command
        self.cwd = cwd
        self.started = False
        self.stopped = False
        self.turn_started = threading.Event()
        self.turn_calls: list[tuple[str, str, str]] = []

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def thread_start(self) -> ThreadIdentity:
        return ThreadIdentity(
            "fake-thread", False, self.cwd, "dangerFullAccess", "never"
        )

    async def turn_start(
        self, thread_id: str, request_id: str, text: str
    ) -> TurnIdentity:
        self.turn_calls.append((thread_id, request_id, text))
        self.turn_started.set()
        return TurnIdentity(thread_id, "fake-turn")

    async def events(self):
        import asyncio

        await asyncio.Event().wait()
        yield


@pytest.fixture(autouse=True)
def _fake_app_server(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(app_module, "AppServer", FakeAppServer)


def _write_token(state_root: Path, content: bytes = TOKEN_TEXT.encode()) -> Path:
    state_root.mkdir(mode=0o700)
    os.chmod(state_root, 0o700)
    database_state = state_root / "state"
    database_state.mkdir(mode=0o700)
    secrets = state_root / "secrets"
    secrets.mkdir(mode=0o700)
    token_file = secrets / "ha-broker.token"
    token_file.write_bytes(content)
    token_file.chmod(0o600)
    return token_file


def _configure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, content: bytes = TOKEN_TEXT.encode()
) -> tuple[Path, Path]:
    state_root = tmp_path / "state"
    token_file = _write_token(state_root, content)
    monkeypatch.setenv("TIERED_ASSIST_STATE_ROOT", str(state_root))
    monkeypatch.setenv("TIERED_ASSIST_LOG_ROOT", str(tmp_path / "logs"))
    monkeypatch.setenv("TIERED_ASSIST_SHARED_TOKEN_FILE", str(token_file))
    monkeypatch.setenv(
        "TIERED_ASSIST_HA_CALLBACK_URL",
        "https://home-assistant.example.test/api/tiered_assist/hal_result",
    )
    monkeypatch.setenv("TIERED_ASSIST_CODEX_EXECUTABLE", "/example/bin/codex")
    monkeypatch.setenv("TIERED_ASSIST_CODEX_CWD", "/example/workspace")
    return state_root, token_file


def _prompt(**overrides: object) -> bytes:
    document: dict[str, object] = {
        "request_id": REQUEST_ID,
        "satellite_id": SATELLITE_ID,
        "action": "prompt",
        "text": "check the server",
    }
    document.update(overrides)
    return json.dumps(document, separators=(",", ":")).encode()


def _control(action: str, request_id: str) -> bytes:
    return json.dumps(
        {
            "request_id": request_id,
            "satellite_id": SATELLITE_ID,
            "action": action,
        },
        separators=(",", ":"),
    ).encode()


def _post(client: TestClient, body: bytes, **kwargs: object):
    return client.post(
        ROUTE,
        content=body,
        headers={**AUTHORIZATION, "Content-Type": "application/json"},
        **kwargs,
    )


def _wait_for_bound_identity(database_path: Path) -> tuple[str | None, str | None]:
    deadline = time.monotonic() + 1
    while time.monotonic() < deadline:
        with sqlite3.connect(database_path) as connection:
            row = connection.execute(
                """SELECT a.thread_id, r.turn_id FROM requests AS r
                   JOIN attachments AS a ON a.attachment_id=r.attachment_id
                   WHERE r.request_id=?""",
                (REQUEST_ID,),
            ).fetchone()
        if row == ("fake-thread", "fake-turn"):
            return row
        time.sleep(0.01)
    assert row is not None
    return row


def test_token_file_security_is_validated_before_serving(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    state_root, token_file = _configure(monkeypatch, tmp_path)

    invalid_target = tmp_path / "invalid-target"
    invalid_target.write_bytes(TOKEN_TEXT.encode())
    invalid_target.chmod(0o600)
    token_file.unlink()
    token_file.symlink_to(invalid_target)
    with pytest.raises(RuntimeError, match="^shared token configuration is invalid$"):
        create_app()

    token_file.unlink()
    token_file.write_bytes(TOKEN_TEXT.encode())
    token_file.chmod(0o644)
    with pytest.raises(RuntimeError, match="^shared token configuration is invalid$"):
        create_app()

    token_file.chmod(0o600)
    token_file.write_bytes(b"A" * 42)
    with pytest.raises(RuntimeError, match="^shared token configuration is invalid$"):
        create_app()

    token_file.write_bytes(TOKEN_TEXT.encode() + b"\n\n")
    with pytest.raises(RuntimeError, match="^shared token configuration is invalid$"):
        create_app()

    token_file.write_bytes(TOKEN_TEXT.encode())
    monkeypatch.setattr(os, "getuid", lambda: token_file.stat().st_uid + 1)
    with pytest.raises(RuntimeError, match="^shared token configuration is invalid$"):
        create_app()

    monkeypatch.undo()
    monkeypatch.setenv("TIERED_ASSIST_STATE_ROOT", str(state_root))
    monkeypatch.setenv("TIERED_ASSIST_LOG_ROOT", str(tmp_path / "logs"))
    monkeypatch.setenv("TIERED_ASSIST_SHARED_TOKEN_FILE", str(token_file))
    monkeypatch.setenv(
        "TIERED_ASSIST_HA_CALLBACK_URL",
        "https://home-assistant.example.test/api/tiered_assist/hal_result",
    )
    token_file.parent.chmod(0o755)
    with pytest.raises(RuntimeError, match="^shared token configuration is invalid$"):
        create_app()


def test_token_file_stays_within_private_product_owned_chain(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    state_root, token_file = _configure(monkeypatch, tmp_path)

    state_root.chmod(0o755)
    with pytest.raises(RuntimeError, match="^shared token configuration is invalid$"):
        create_app()

    state_root.chmod(0o700)
    outside_parent = tmp_path / "outside-secrets"
    outside_parent.mkdir(mode=0o700)
    outside_token = outside_parent / "ha-broker.token"
    outside_token.write_bytes(token_file.read_bytes())
    outside_token.chmod(0o600)
    monkeypatch.setenv("TIERED_ASSIST_SHARED_TOKEN_FILE", str(outside_token))
    with pytest.raises(RuntimeError, match="^shared token configuration is invalid$"):
        create_app()


def test_token_path_dotdot_cannot_escape_state_root(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    state_root, token_file = _configure(monkeypatch, tmp_path)
    external_parent = tmp_path / "external-secrets"
    external_parent.mkdir(mode=0o700)
    external_token = external_parent / "ha-broker.token"
    external_token.write_bytes(token_file.read_bytes())
    external_token.chmod(0o600)
    escaped_token = state_root / ".." / external_parent.name / external_token.name
    assert escaped_token.is_absolute()
    assert ".." in escaped_token.parts
    monkeypatch.setenv("TIERED_ASSIST_SHARED_TOKEN_FILE", str(escaped_token))

    with pytest.raises(RuntimeError, match="^shared token configuration is invalid$"):
        create_app()


def test_database_is_closed_when_lifespan_initialization_fails_after_open(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure(monkeypatch, tmp_path)
    real_open = BrokerDatabase.open_and_classify

    async def open_then_fail(database: BrokerDatabase):
        await real_open(database)
        raise RuntimeError("simulated startup failure")

    monkeypatch.setattr(BrokerDatabase, "open_and_classify", open_then_fail)
    app = create_app()

    with pytest.raises(RuntimeError, match="^simulated startup failure$"):
        with TestClient(app):
            pass

    assert app.state.database._connection is None


def test_authentication_precedes_detailed_parsing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure(monkeypatch, tmp_path)
    app = create_app()

    with TestClient(app) as client:
        missing = client.post(
            ROUTE,
            content=b'{"submitted_secret":"must-not-leak"',
            headers={"Content-Type": "application/json"},
        )
        wrong = client.post(
            ROUTE,
            content=b"not-json",
            headers={
                "Authorization": "Bearer " + "B" * 43,
                "Content-Type": "application/json",
            },
        )

    assert missing.status_code == 401
    assert wrong.status_code == 401
    assert missing.content == wrong.content == b'{"error":"unauthorized"}'
    assert b"detail" not in missing.content
    assert b"submitted_secret" not in missing.content


def test_prompt_returns_exact_committed_receipt(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    state_root, _ = _configure(monkeypatch, tmp_path, TOKEN_TEXT.encode() + b"\n")
    app = create_app()

    with TestClient(app) as client:
        response = _post(client, _prompt())

    assert response.status_code == 200
    assert response.content == (
        b'{"request_id":"11111111-1111-4111-8111-111111111111",'
        b'"disposition":"accepted","reason":"prompt_accepted",'
        b'"acknowledgement":"Hal accepted your request."}'
    )
    assert response.headers["content-type"] == "application/json"
    with sqlite3.connect(state_root / "state" / "broker.sqlite3") as connection:
        assert connection.execute(
            "SELECT request_id, action, text FROM requests"
        ).fetchall() == [(REQUEST_ID, "prompt", "check the server")]


def test_prompt_wakes_fake_app_server_and_binds_identities(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    state_root, _ = _configure(monkeypatch, tmp_path)
    app = create_app()

    with TestClient(app) as client:
        response = _post(client, _prompt(text="exact decoded input"))
        assert response.status_code == 200
        assert app.state.app_server.turn_started.wait(timeout=1)
        assert _wait_for_bound_identity(state_root / "state" / "broker.sqlite3") == (
            "fake-thread",
            "fake-turn",
        )

    assert app.state.app_server.turn_calls == [
        ("fake-thread", REQUEST_ID, "exact decoded input")
    ]


def test_idempotent_replay_and_conflict(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure(monkeypatch, tmp_path)
    app = create_app()

    with TestClient(app) as client:
        committed = _post(client, _prompt())
        replay = _post(client, _prompt())
        conflict = _post(client, _prompt(text="different immutable content"))

    assert committed.status_code == replay.status_code == 200
    assert replay.content == committed.content
    assert conflict.status_code == 409
    assert conflict.content == b'{"error":"request_id_conflict"}'


def test_committed_receipt_replays_during_degraded_health_after_restart(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure(monkeypatch, tmp_path)
    first_app = create_app()

    with TestClient(first_app) as client:
        committed = _post(client, _prompt())

    restarted_app = create_app()
    with TestClient(restarted_app) as client:
        restarted_app.state.health.reasons = {HealthReason.DATABASE_UNAVAILABLE}
        replay = _post(client, _prompt())
        conflict = _post(client, _prompt(text="different immutable content"))

    assert replay.status_code == 200
    assert replay.content == committed.content
    assert conflict.status_code == 409
    assert conflict.content == b'{"error":"request_id_conflict"}'


@pytest.mark.parametrize(
    ("reason", "action", "expected_status"),
    [
        *(
            (reason, action, 503)
            for reason in (
                HealthReason.STARTING,
                HealthReason.RECOVERING,
                HealthReason.DATABASE_UNAVAILABLE,
                HealthReason.SHUTTING_DOWN,
            )
            for action in ("prompt", "done", "reset")
        ),
        (HealthReason.APP_SERVER_UNAVAILABLE, "prompt", 503),
        (HealthReason.APP_SERVER_UNAVAILABLE, "done", 200),
        (HealthReason.APP_SERVER_UNAVAILABLE, "reset", 200),
    ],
)
def test_precommit_health_policy_by_action(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    reason: HealthReason,
    action: str,
    expected_status: int,
) -> None:
    state_root, _ = _configure(monkeypatch, tmp_path)
    app = create_app()
    request_id = "22222222-2222-4222-8222-222222222222"
    body = _prompt(request_id=request_id) if action == "prompt" else _control(action, request_id)

    with TestClient(app) as client:
        app.state.health.reasons = {reason}
        response = _post(client, body)

    assert response.status_code == expected_status
    if expected_status == 503:
        assert response.content == (
            b'{"status":"degraded","reason":"' + reason.value.encode() + b'"}'
        )
    with sqlite3.connect(state_root / "state" / "broker.sqlite3") as connection:
        count = connection.execute("SELECT count(*) FROM requests").fetchone()[0]
    assert count == (1 if expected_status == 200 else 0)


def test_framework_detail_never_leaks(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure(monkeypatch, tmp_path)
    app = create_app()

    with TestClient(app) as client:
        responses = [
            _post(client, b'{"private_field":"private value"}'),
            client.post(
                ROUTE,
                content=_prompt(),
                headers={**AUTHORIZATION, "Content-Type": "text/plain"},
            ),
        ]

    for response in responses:
        assert response.status_code == 422
        assert response.content == b'{"error":"validation_failed"}'
        assert b"detail" not in response.content
        assert b"private" not in response.content


def test_request_stream_limit_without_content_length(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure(monkeypatch, tmp_path)
    app = create_app()

    def oversized_stream():
        yield b"{" + b"a" * 8_000
        yield b"b" * 8_385

    with TestClient(app) as client:
        response = client.post(
            ROUTE,
            content=oversized_stream(),
            headers={**AUTHORIZATION, "Content-Type": "application/json"},
        )

    assert response.request.headers.get("content-length") is None
    assert response.status_code == 422
    assert response.content == b'{"error":"validation_failed"}'
