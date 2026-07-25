import asyncio
import base64
from collections.abc import AsyncIterator, Callable
from dataclasses import asdict, replace
import gzip
import json
from pathlib import Path
import sqlite3
import ssl
import threading
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from tiered_assist_broker import app as app_module
from tiered_assist_broker.app import create_app
from tiered_assist_broker.app_server import ThreadIdentity, TurnIdentity
from tiered_assist_broker.contracts import (
    Action,
    CallbackPayload,
    IngressRequest,
    TerminalResult,
)
from tiered_assist_broker.database import (
    BrokerDatabase,
    DeliveryOutcome,
    DeliveryRow,
    RecoverySnapshot,
    TerminalWrite,
)
from tiered_assist_broker.delivery import DeliveryWorker


SATELLITE = "assist_satellite.kitchen"
TOKEN = b"\x01" * 32
CALLBACK_URL = (
    "https://home-assistant.example.test/api/tiered_assist/hal_result"
)


def _request(number: int, action: Action = Action.PROMPT) -> IngressRequest:
    return IngressRequest(
        request_id=f"{number:08d}-1111-4111-8111-{number:012d}",
        satellite_id=SATELLITE,
        action=action,
        text="check the server" if action is Action.PROMPT else None,
    )


def _payload(number: int = 1) -> CallbackPayload:
    return CallbackPayload(
        request_id=_request(number).request_id,
        satellite_id=SATELLITE,
        attachment_id="aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        thread_id="thread-1",
        turn_id="turn-1",
        outcome="succeeded",
        spoken_summary="All good.",
        card_text="Detailed result",
    )


def _terminal() -> TerminalWrite:
    return TerminalWrite(
        terminal_status="succeeded",
        result=TerminalResult("succeeded", "All good.", "Detailed result"),
        error_code=None,
        codex_error_info=None,
        delivery_state="pending",
    )


def _row(path: Path, sql: str, parameters: tuple[object, ...] = ()) -> tuple:
    with sqlite3.connect(path) as connection:
        row = connection.execute(sql, parameters).fetchone()
    assert row is not None
    return row


async def _pending(
    tmp_path: Path, database_type: type[BrokerDatabase] = BrokerDatabase
) -> tuple[BrokerDatabase, Path, IngressRequest]:
    path = tmp_path / "state" / "broker.sqlite3"
    database = database_type(path)
    assert await database.open_and_classify() == RecoverySnapshot((), ())
    request = _request(1)
    await database.apply_ingress(request, 100)
    attachment_id = _row(
        path,
        "SELECT attachment_id FROM requests WHERE request_id=?",
        (request.request_id,),
    )[0]
    await database.bind_thread(attachment_id, "thread-1", 110)
    await database.bind_turn(request.request_id, "turn-1", 120)
    await database.settle(request.request_id, _terminal(), 130)
    return database, path, request


class _ControlBarrierDatabase(BrokerDatabase):
    def __init__(self, path: Path) -> None:
        super().__init__(path)
        self.control_at_commit = asyncio.Event()
        self.release_control = asyncio.Event()

    async def apply_ingress(self, request: IngressRequest, now_ms: int):
        if request.action is Action.PROMPT:
            return await super().apply_ingress(request, now_ms)
        async with self._write_lock:
            self.control_at_commit.set()
            await self.release_control.wait()
            return self._apply_ingress_transaction(request, now_ms)


class _PublicationBarrierDatabase(BrokerDatabase):
    def __init__(self, path: Path) -> None:
        super().__init__(path)
        self.publication_at_commit = asyncio.Event()
        self.release_publication = asyncio.Event()

    async def commit_publication_attempt(
        self, request_id: str, now_ms: int
    ) -> CallbackPayload | None:
        async with self._write_lock:
            self.publication_at_commit.set()
            await self.release_publication.wait()
            return self._commit_publication_attempt_transaction(request_id, now_ms)


@pytest.mark.asyncio
async def test_control_before_publication_suppresses_without_post(
    tmp_path: Path,
) -> None:
    database, path, request = await _pending(tmp_path, _ControlBarrierDatabase)
    assert isinstance(database, _ControlBarrierDatabase)
    control = asyncio.create_task(database.apply_ingress(_request(2, Action.DONE), 200))
    await database.control_at_commit.wait()
    publication = asyncio.create_task(
        database.commit_publication_attempt(request.request_id, 200)
    )
    database.release_control.set()

    await control
    assert await publication is None
    assert _row(
        path,
        "SELECT delivery_state, delivery_attempts FROM requests WHERE request_id=?",
        (request.request_id,),
    ) == ("suppressed", 0)
    await database.close()


@pytest.mark.asyncio
async def test_publication_before_control_allows_one_authorized_post(
    tmp_path: Path,
) -> None:
    database, path, request = await _pending(tmp_path, _PublicationBarrierDatabase)
    assert isinstance(database, _PublicationBarrierDatabase)
    publication = asyncio.create_task(
        database.commit_publication_attempt(request.request_id, 200)
    )
    await database.publication_at_commit.wait()
    control = asyncio.create_task(database.apply_ingress(_request(2, Action.RESET), 201))
    database.release_publication.set()

    attachment_id = _row(
        path,
        "SELECT attachment_id FROM requests WHERE request_id=?",
        (request.request_id,),
    )[0]
    assert await publication == replace(_payload(), attachment_id=attachment_id)
    await control
    assert _row(
        path,
        "SELECT delivery_state, delivery_attempts FROM requests WHERE request_id=?",
        (request.request_id,),
    ) == ("suppressed", 1)
    await database.close()


@pytest.mark.asyncio
async def test_late_success_cannot_reverse_suppression(tmp_path: Path) -> None:
    database, path, request = await _pending(tmp_path)
    assert await database.commit_publication_attempt(request.request_id, 200)
    await database.apply_ingress(_request(2, Action.DONE), 201)

    await database.finish_publication(
        request.request_id, DeliveryOutcome("delivered", None), 202
    )

    assert _row(
        path,
        "SELECT delivery_state, delivered_at_ms FROM requests WHERE request_id=?",
        (request.request_id,),
    ) == ("suppressed", None)
    await database.close()


class _OneAttemptDatabase:
    def __init__(self, payload: CallbackPayload) -> None:
        self.payload = payload
        self.finished = asyncio.Event()
        self.outcomes: list[DeliveryOutcome] = []
        self.commits = 0
        self.in_flight = 0
        self.maximum_in_flight = 0

    async def due_delivery(self, now_ms: int) -> DeliveryRow | None:
        del now_ms
        if self.commits == 0:
            return DeliveryRow(self.payload.request_id, 0, 0)
        return None

    async def commit_publication_attempt(
        self, request_id: str, now_ms: int
    ) -> CallbackPayload | None:
        del request_id, now_ms
        self.commits += 1
        self.in_flight += 1
        self.maximum_in_flight = max(self.maximum_in_flight, self.in_flight)
        return self.payload

    async def finish_publication(
        self, request_id: str, outcome: DeliveryOutcome, now_ms: int
    ) -> None:
        del request_id, now_ms
        self.in_flight -= 1
        self.outcomes.append(outcome)
        self.finished.set()


async def _run_one(
    handler: Callable[[httpx.Request], httpx.Response],
    payload: CallbackPayload | None = None,
) -> tuple[_OneAttemptDatabase, DeliveryWorker]:
    database = _OneAttemptDatabase(payload or _payload())
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(handler),
        verify=True,
        trust_env=False,
        follow_redirects=False,
    )
    worker = DeliveryWorker(database, client, TOKEN, CALLBACK_URL)
    task = asyncio.create_task(worker.run())
    await asyncio.wait_for(database.finished.wait(), timeout=1)
    worker.stop_new_commits()
    await task
    await client.aclose()
    return database, worker


@pytest.mark.asyncio
async def test_attempts_never_overlap() -> None:
    entered = asyncio.Event()
    release = asyncio.Event()

    async def handler(request: httpx.Request) -> httpx.Response:
        del request
        entered.set()
        await release.wait()
        return httpx.Response(
            200,
            headers={"content-type": "application/json"},
            json={"request_id": _payload().request_id, "status": "accepted"},
        )

    database = _OneAttemptDatabase(_payload())
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler), trust_env=False)
    worker = DeliveryWorker(database, client, TOKEN, CALLBACK_URL)
    task = asyncio.create_task(worker.run())
    await entered.wait()
    assert database.commits == database.maximum_in_flight == 1
    release.set()
    await database.finished.wait()
    worker.stop_new_commits()
    await task
    await client.aclose()
    assert database.maximum_in_flight == 1


@pytest.mark.asyncio
async def test_request_row_is_only_retry_source(tmp_path: Path) -> None:
    database, path, request = await _pending(tmp_path)
    assert await database.due_delivery(130) == DeliveryRow(request.request_id, 0, 130)
    await database.commit_publication_attempt(request.request_id, 130)
    await database.finish_publication(
        request.request_id, DeliveryOutcome("retryable", "connection"), 131
    )
    await database.close()

    reopened = BrokerDatabase(path)
    await reopened.open_and_classify()
    assert await reopened.due_delivery(4_129) is None
    assert await reopened.due_delivery(4_130) == DeliveryRow(
        request.request_id, 1, 4_130
    )
    await reopened.close()


@pytest.mark.asyncio
async def test_attempt_schedule_is_four_then_twelve_then_none(
    tmp_path: Path,
) -> None:
    database, path, request = await _pending(tmp_path)
    expected = [(1, 4_200), (2, 16_200), (3, None)]
    for now_ms, expectation in zip((200, 4_200, 16_200), expected, strict=True):
        assert await database.commit_publication_attempt(request.request_id, now_ms)
        assert _row(
            path,
            "SELECT delivery_attempts, next_delivery_attempt_at_ms FROM requests WHERE request_id=?",
            (request.request_id,),
        ) == expectation
        await database.finish_publication(
            request.request_id,
            DeliveryOutcome("retryable", "timeout"),
            now_ms + 1,
        )
    assert _row(
        path,
        "SELECT delivery_state, delivery_attempts, next_delivery_attempt_at_ms FROM requests WHERE request_id=?",
        (request.request_id,),
    ) == ("exhausted", 3, None)
    await database.close()


@pytest.mark.asyncio
async def test_restart_runs_one_overdue_attempt_without_burst(tmp_path: Path) -> None:
    database, path, request = await _pending(tmp_path)
    await database.commit_publication_attempt(request.request_id, 200)
    await database.finish_publication(
        request.request_id, DeliveryOutcome("retryable", "connection"), 201
    )
    await database.close()

    reopened = BrokerDatabase(path)
    await reopened.open_and_classify()
    due = await reopened.due_delivery(20_000)
    assert due == DeliveryRow(request.request_id, 1, 4_200)
    await reopened.commit_publication_attempt(request.request_id, 20_000)
    assert _row(
        path,
        "SELECT delivery_attempts, next_delivery_attempt_at_ms FROM requests WHERE request_id=?",
        (request.request_id,),
    ) == (2, 32_000)
    assert await reopened.due_delivery(20_000) is None
    await reopened.close()


@pytest.mark.asyncio
async def test_startup_exhausts_three_attempt_row_with_no_due_time(
    tmp_path: Path,
) -> None:
    database, path, request = await _pending(tmp_path)
    for now_ms in (200, 4_200, 16_200):
        await database.commit_publication_attempt(request.request_id, now_ms)
        if now_ms != 16_200:
            await database.finish_publication(
                request.request_id,
                DeliveryOutcome("retryable", "timeout"),
                now_ms + 1,
            )
    await database.close()

    reopened = BrokerDatabase(path)
    await reopened.open_and_classify()
    assert _row(
        path,
        "SELECT delivery_state, delivery_attempts, next_delivery_attempt_at_ms FROM requests WHERE request_id=?",
        (request.request_id,),
    ) == ("exhausted", 3, None)
    assert await reopened.due_delivery(20_000) is None
    await reopened.close()


class _BytesStream(httpx.AsyncByteStream):
    def __init__(self, body: bytes) -> None:
        self._body = body

    async def __aiter__(self) -> AsyncIterator[bytes]:
        yield self._body


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["accepted", "duplicate"])
async def test_valid_accepted_or_duplicate_delivers(status: str) -> None:
    payload = _payload()

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.dumps(
            {"request_id": payload.request_id, "status": status},
            separators=(",", ":"),
        ).encode()
        return httpx.Response(
            200,
            headers={"content-type": "application/json; charset=utf-8"},
            stream=_BytesStream(body),
            request=request,
        )

    database, _ = await _run_one(handler, payload)
    assert database.outcomes == [DeliveryOutcome("delivered", None)]


@pytest.mark.asyncio
async def test_callback_request_negotiates_identity_encoding() -> None:
    payload = _payload()
    accept_encodings: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        accept_encoding = request.headers.get("accept-encoding")
        accept_encodings.append(accept_encoding)
        body = json.dumps(
            {"request_id": payload.request_id, "status": "accepted"},
            separators=(",", ":"),
        ).encode()
        headers = {"content-type": "application/json; charset=utf-8"}
        if accept_encoding != "identity":
            headers["content-encoding"] = "gzip"
        return httpx.Response(
            200,
            headers=headers,
            stream=_BytesStream(body),
            request=request,
        )

    database, _ = await _run_one(handler, payload)
    assert accept_encodings == ["identity"]
    assert database.outcomes == [DeliveryOutcome("delivered", None)]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [204, 500, 502, 503, 504])
async def test_204_and_selected_5xx_retry(status: int) -> None:
    database, _ = await _run_one(lambda request: httpx.Response(status, request=request))
    assert database.outcomes == [DeliveryOutcome("retryable", "http_status")]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [301, 302, 307, 308, 401, 409, 422, 400, 404, 429, 418, 505])
async def test_redirect_auth_conflict_validation_and_other_status_exhaust(
    status: int,
) -> None:
    database, _ = await _run_one(lambda request: httpx.Response(status, request=request))
    assert database.outcomes == [DeliveryOutcome("exhausting", "http_status")]


class _CappedStream(httpx.AsyncByteStream):
    def __init__(self) -> None:
        self.chunks_read = 0

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in (b"x" * 4_096, b"x", b"must-not-be-read"):
            self.chunks_read += 1
            if self.chunks_read == 3:
                raise AssertionError("response reader exceeded the 4 KiB cap")
            yield chunk


class _SingleHugeStream(httpx.AsyncByteStream):
    def __init__(self) -> None:
        self.chunks_read = 0

    async def __aiter__(self) -> AsyncIterator[bytes]:
        self.chunks_read += 1
        yield b"x" * 1_000_000
        self.chunks_read += 1
        raise AssertionError("reader continued after one oversized raw chunk")


class _CompressedStream(httpx.AsyncByteStream):
    def __init__(self) -> None:
        self.chunks_read = 0
        self.body = gzip.compress(b"x" * 1_000_000)

    async def __aiter__(self) -> AsyncIterator[bytes]:
        self.chunks_read += 1
        yield self.body


class _ReadErrorStream(httpx.AsyncByteStream):
    async def __aiter__(self) -> AsyncIterator[bytes]:
        raise httpx.ReadError("body read failed")
        yield b"unreachable"


@pytest.mark.asyncio
async def test_response_stream_cap_and_exact_body() -> None:
    payload = _payload()
    stream = _CappedStream()
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(
            200,
            headers={"content-type": "application/json"},
            stream=stream,
            request=request,
        )

    database, _ = await _run_one(handler, payload)
    assert database.outcomes == [DeliveryOutcome("retryable", "response_invalid")]
    assert stream.chunks_read == 2
    assert len(seen) == 1
    request = seen[0]
    assert str(request.url) == CALLBACK_URL
    assert request.headers["authorization"] == (
        "Bearer " + base64.urlsafe_b64encode(TOKEN).rstrip(b"=").decode()
    )
    assert request.headers["content-type"] == "application/json"
    assert request.content == json.dumps(
        asdict(payload), ensure_ascii=False, separators=(",", ":")
    ).encode("utf-8")


@pytest.mark.asyncio
async def test_single_oversized_raw_chunk_is_rejected_without_buffering() -> None:
    stream = _SingleHugeStream()

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={
                "content-type": "application/json",
                "content-length": "1000000",
            },
            stream=stream,
            request=request,
        )

    database, _ = await _run_one(handler)
    assert database.outcomes == [DeliveryOutcome("retryable", "response_invalid")]
    assert stream.chunks_read == 0


@pytest.mark.asyncio
async def test_compressed_response_is_rejected_before_decode() -> None:
    stream = _CompressedStream()

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={
                "content-type": "application/json",
                "content-encoding": "gzip",
            },
            stream=stream,
            request=request,
        )

    database, _ = await _run_one(handler)
    assert database.outcomes == [DeliveryOutcome("retryable", "response_invalid")]
    assert stream.chunks_read == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [201, 202])
async def test_201_and_202_retry(status: int) -> None:
    database, _ = await _run_one(lambda request: httpx.Response(status, request=request))
    assert database.outcomes == [DeliveryOutcome("retryable", "http_status")]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("category", "expected_error"),
    [
        ("connection", "connection"),
        ("tls", "tls"),
        ("timeout", "timeout"),
        ("body_read", "body_read"),
    ],
)
async def test_connection_tls_timeout_and_body_read_retry_categories(
    category: str, expected_error: str
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if category == "connection":
            raise httpx.ConnectError("connection failed", request=request)
        if category == "tls":
            try:
                raise ssl.SSLError("TLS failed")
            except ssl.SSLError as error:
                raise httpx.ConnectError("TLS failed", request=request) from error
        if category == "timeout":
            raise httpx.ReadTimeout("deadline expired", request=request)
        return httpx.Response(
            200,
            headers={"content-type": "application/json"},
            stream=_ReadErrorStream(),
            request=request,
        )

    database, _ = await _run_one(handler)
    assert database.outcomes == [DeliveryOutcome("retryable", expected_error)]


class _FakeAppServer:
    def __init__(self, *, command: tuple[str, ...], cwd: str) -> None:
        self.command = command
        self.cwd = cwd

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def thread_start(self) -> ThreadIdentity:
        return ThreadIdentity(
            "thread", False, self.cwd, "dangerFullAccess", "never"
        )

    async def turn_start(
        self, thread_id: str, request_id: str, text: str
    ) -> TurnIdentity:
        del request_id, text
        return TurnIdentity(thread_id, "turn")

    async def events(self):
        await asyncio.Event().wait()
        yield


class _BlockedAppServer(_FakeAppServer):
    def __init__(self, *, command: tuple[str, ...], cwd: str) -> None:
        super().__init__(command=command, cwd=cwd)
        self.start_entered = threading.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._release: asyncio.Event | None = None

    async def start(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._release = asyncio.Event()
        self.start_entered.set()
        await self._release.wait()

    def release_start(self) -> None:
        assert self._loop is not None
        assert self._release is not None
        self._loop.call_soon_threadsafe(self._release.set)


class _RecordingClient:
    calls: list[dict[str, Any]] = []

    def __init__(self, **kwargs: Any) -> None:
        self.calls.append(kwargs)
        self.closed = False

    async def aclose(self) -> None:
        self.closed = True


def _configure_runtime(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    state_root = tmp_path / "state"
    database_state = state_root / "state"
    database_state.mkdir(parents=True, mode=0o700)
    secrets = state_root / "secrets"
    secrets.mkdir(parents=True, mode=0o700)
    state_root.chmod(0o700)
    token_file = secrets / "ha-broker.token"
    token_file.write_text("A" * 43)
    token_file.chmod(0o600)
    monkeypatch.setenv("TIERED_ASSIST_STATE_ROOT", str(state_root))
    monkeypatch.setenv("TIERED_ASSIST_LOG_ROOT", str(tmp_path / "logs"))
    monkeypatch.setenv("TIERED_ASSIST_SHARED_TOKEN_FILE", str(token_file))
    monkeypatch.setenv("TIERED_ASSIST_HA_CALLBACK_URL", CALLBACK_URL)
    monkeypatch.setenv("TIERED_ASSIST_CODEX_EXECUTABLE", "/example/bin/codex")
    monkeypatch.setenv("TIERED_ASSIST_CODEX_CWD", "/example/workspace")
    return database_state / "broker.sqlite3"


async def _seed_due_delivery(path: Path) -> None:
    database = BrokerDatabase(path)
    await database.open_and_classify()
    request = _request(1)
    await database.apply_ingress(request, 100)
    attachment_id = _row(
        path,
        "SELECT attachment_id FROM requests WHERE request_id=?",
        (request.request_id,),
    )[0]
    await database.bind_thread(attachment_id, "thread-1", 110)
    await database.bind_turn(request.request_id, "turn-1", 120)
    await database.settle(request.request_id, _terminal(), 130)
    await database.close()


def test_delivery_processes_due_work_while_app_server_startup_is_blocked(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    database_path = _configure_runtime(monkeypatch, tmp_path)
    asyncio.run(_seed_due_delivery(database_path))
    callback_started = threading.Event()
    delivery_committed = threading.Event()
    thread_finished = threading.Event()
    thread_errors: list[BaseException] = []
    real_async_client = httpx.AsyncClient
    real_finish = BrokerDatabase.finish_publication

    def handler(request: httpx.Request) -> httpx.Response:
        callback_started.set()
        body = json.dumps(
            {"request_id": _request(1).request_id, "status": "accepted"},
            separators=(",", ":"),
        ).encode()
        return httpx.Response(
            200,
            headers={"content-type": "application/json"},
            stream=_BytesStream(body),
            request=request,
        )

    def client_factory(**kwargs: Any) -> httpx.AsyncClient:
        return real_async_client(transport=httpx.MockTransport(handler), **kwargs)

    async def recording_finish(
        database: BrokerDatabase,
        request_id: str,
        outcome: DeliveryOutcome,
        now_ms: int,
    ) -> None:
        await real_finish(database, request_id, outcome, now_ms)
        delivery_committed.set()

    monkeypatch.setattr(app_module, "AppServer", _BlockedAppServer)
    monkeypatch.setattr(app_module.httpx, "AsyncClient", client_factory)
    monkeypatch.setattr(BrokerDatabase, "finish_publication", recording_finish)
    app = create_app()

    def run_app() -> None:
        try:
            with TestClient(app):
                pass
        except BaseException as error:
            thread_errors.append(error)
        finally:
            thread_finished.set()

    thread = threading.Thread(target=run_app)
    thread.start()
    server = app.state.app_server
    assert isinstance(server, _BlockedAppServer)
    try:
        assert server.start_entered.wait(timeout=1)
        assert callback_started.wait(timeout=1)
        assert delivery_committed.wait(timeout=1)
        assert _row(
            database_path,
            "SELECT delivery_state FROM requests WHERE request_id=?",
            (_request(1).request_id,),
        ) == ("delivered",)
    finally:
        server.release_start()
        assert thread_finished.wait(timeout=2)
        thread.join()
    assert thread_errors == []


class _ResponseBarrier:
    def __init__(self) -> None:
        self.started = threading.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._release: asyncio.Event | None = None

    async def handler(self, request: httpx.Request) -> httpx.Response:
        self._loop = asyncio.get_running_loop()
        self._release = asyncio.Event()
        self.started.set()
        await self._release.wait()
        body = json.dumps(
            {"request_id": _request(1).request_id, "status": "accepted"},
            separators=(",", ":"),
        ).encode()
        return httpx.Response(
            200,
            headers={"content-type": "application/json"},
            stream=_BytesStream(body),
            request=request,
        )

    def release(self) -> None:
        assert self._loop is not None
        assert self._release is not None
        self._loop.call_soon_threadsafe(self._release.set)


class _ClientProbe:
    def __init__(
        self,
        inner: httpx.AsyncClient,
        order: list[str],
        client_closed: threading.Event,
    ) -> None:
        self._inner = inner
        self._order = order
        self._client_closed = client_closed

    def stream(self, *args: Any, **kwargs: Any):
        return self._inner.stream(*args, **kwargs)

    async def aclose(self) -> None:
        await self._inner.aclose()
        self._order.append("client_closed")
        self._client_closed.set()


def test_authorized_attempt_commits_during_shutdown_before_resources_close(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    database_path = _configure_runtime(monkeypatch, tmp_path)
    asyncio.run(_seed_due_delivery(database_path))
    barrier = _ResponseBarrier()
    order: list[str] = []
    app_entered = threading.Event()
    close_context = threading.Event()
    shutdown_started = threading.Event()
    finish_committed = threading.Event()
    client_closed = threading.Event()
    database_closed = threading.Event()
    thread_finished = threading.Event()
    thread_errors: list[BaseException] = []
    real_async_client = httpx.AsyncClient
    real_stop = DeliveryWorker.stop_new_commits
    real_finish = BrokerDatabase.finish_publication
    real_close = BrokerDatabase.close

    def client_factory(**kwargs: Any) -> _ClientProbe:
        inner = real_async_client(
            transport=httpx.MockTransport(barrier.handler), **kwargs
        )
        return _ClientProbe(inner, order, client_closed)

    def recording_stop(worker: DeliveryWorker) -> None:
        order.append("shutdown_started")
        shutdown_started.set()
        real_stop(worker)

    async def recording_finish(
        database: BrokerDatabase,
        request_id: str,
        outcome: DeliveryOutcome,
        now_ms: int,
    ) -> None:
        await real_finish(database, request_id, outcome, now_ms)
        order.append("finish_committed")
        finish_committed.set()

    async def recording_close(database: BrokerDatabase) -> None:
        await real_close(database)
        order.append("database_closed")
        database_closed.set()

    monkeypatch.setattr(app_module, "AppServer", _FakeAppServer)
    monkeypatch.setattr(app_module.httpx, "AsyncClient", client_factory)
    monkeypatch.setattr(DeliveryWorker, "stop_new_commits", recording_stop)
    monkeypatch.setattr(BrokerDatabase, "finish_publication", recording_finish)
    monkeypatch.setattr(BrokerDatabase, "close", recording_close)
    app = create_app()

    def run_app() -> None:
        try:
            with TestClient(app):
                app_entered.set()
                close_context.wait()
        except BaseException as error:
            thread_errors.append(error)
        finally:
            thread_finished.set()

    thread = threading.Thread(target=run_app)
    thread.start()
    try:
        assert app_entered.wait(timeout=1)
        assert barrier.started.wait(timeout=1)
        close_context.set()
        assert shutdown_started.wait(timeout=1)
        assert not finish_committed.is_set()
        assert not client_closed.is_set()
        assert not database_closed.is_set()
        barrier.release()
        assert thread_finished.wait(timeout=2)
        thread.join()
    finally:
        close_context.set()
        if barrier.started.is_set() and not finish_committed.is_set():
            barrier.release()
        thread.join(timeout=2)

    assert thread_errors == []
    assert finish_committed.is_set()
    assert client_closed.is_set()
    assert database_closed.is_set()
    assert order == [
        "shutdown_started",
        "finish_committed",
        "client_closed",
        "database_closed",
    ]
    assert _row(
        database_path,
        "SELECT delivery_state FROM requests WHERE request_id=?",
        (_request(1).request_id,),
    ) == ("delivered",)


@pytest.mark.filterwarnings("ignore:Using `httpx` with `starlette.testclient` is deprecated.*")
def test_poisoned_proxy_environment_is_ignored(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    state_root = tmp_path / "state"
    database_state = state_root / "state"
    database_state.mkdir(parents=True, mode=0o700)
    secrets = state_root / "secrets"
    secrets.mkdir(parents=True, mode=0o700)
    state_root.chmod(0o700)
    token_file = secrets / "ha-broker.token"
    token_file.write_text("A" * 43)
    token_file.chmod(0o600)
    monkeypatch.setenv("TIERED_ASSIST_STATE_ROOT", str(state_root))
    monkeypatch.setenv("TIERED_ASSIST_LOG_ROOT", str(tmp_path / "logs"))
    monkeypatch.setenv("TIERED_ASSIST_SHARED_TOKEN_FILE", str(token_file))
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("SSL_CERT_FILE", str(tmp_path / "poisoned-ca.pem"))
    monkeypatch.setenv("TIERED_ASSIST_HA_CALLBACK_URL", "https://attacker.invalid")
    monkeypatch.setenv("TIERED_ASSIST_CODEX_EXECUTABLE", "/example/bin/codex")
    monkeypatch.setenv("TIERED_ASSIST_CODEX_CWD", "/example/workspace")
    monkeypatch.setattr(app_module, "AppServer", _FakeAppServer)
    _RecordingClient.calls.clear()
    monkeypatch.setattr(app_module.httpx, "AsyncClient", _RecordingClient)

    app = create_app()
    with TestClient(app):
        pass

    assert _RecordingClient.calls == [
        {"verify": True, "trust_env": False, "follow_redirects": False}
    ]
