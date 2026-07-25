import asyncio
from contextlib import suppress
import json
from pathlib import Path
import sqlite3
from typing import Any

import httpx
import pytest

from tiered_assist_broker import app as app_module
from tiered_assist_broker import app_server as app_server_module
from tiered_assist_broker.app import HealthState, create_app
from tiered_assist_broker.app_server import (
    AppServer,
    AppServerEvent,
    ProtocolFailure,
    ThreadIdentity,
    ThreadSnapshot,
    TransportFailure,
    TurnSnapshot,
)
from tiered_assist_broker.contracts import Action, IngressRequest, TerminalResult
from tiered_assist_broker.coordinator import Coordinator
from tiered_assist_broker.database import (
    ActiveRecovery,
    AttachmentRecovery,
    BrokerDatabase,
    RecoverySnapshot,
    TerminalWrite,
)


TOKEN_TEXT = "A" * 43
SATELLITE = "assist_satellite.kitchen"
ROUTE = "/tiered-assist/broker/requests"
EXAMPLE_COMMAND = ("/example/bin/codex", "app-server", "--stdio")
EXPECTED_CWD = "/example/workspace"
CALLBACK_URL = (
    "https://home-assistant.example.test/api/tiered_assist/hal_result"
)
MissingThread = getattr(
    app_server_module,
    "ThreadUnavailable",
    type("ThreadUnavailable", (ProtocolFailure,), {}),
)


def _request(
    number: int,
    *,
    satellite: str = SATELLITE,
    action: Action = Action.PROMPT,
) -> IngressRequest:
    return IngressRequest(
        request_id=f"{number:08d}-1111-4111-8111-{number:012d}",
        satellite_id=satellite,
        action=action,
        text=f"request {number}" if action is Action.PROMPT else None,
    )


def _row(path: Path, sql: str, parameters: tuple[object, ...] = ()) -> tuple:
    with sqlite3.connect(path) as connection:
        rows = connection.execute(sql, parameters).fetchall()
    assert len(rows) == 1
    return rows[0]


async def _wait_until(predicate, timeout: float = 1.0) -> None:
    async def wait() -> None:
        while not predicate():
            await asyncio.sleep(0)

    await asyncio.wait_for(wait(), timeout=timeout)


def _configure(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    state_root = tmp_path / "state"
    state_root.mkdir(mode=0o700, exist_ok=True)
    database_state = state_root / "state"
    database_state.mkdir(mode=0o700, exist_ok=True)
    secrets = state_root / "secrets"
    secrets.mkdir(mode=0o700, exist_ok=True)
    token_file = secrets / "ha-broker.token"
    token_file.write_text(TOKEN_TEXT)
    token_file.chmod(0o600)
    monkeypatch.setenv("TIERED_ASSIST_STATE_ROOT", str(state_root))
    monkeypatch.setenv("TIERED_ASSIST_LOG_ROOT", str(tmp_path / "logs"))
    monkeypatch.setenv("TIERED_ASSIST_SHARED_TOKEN_FILE", str(token_file))
    monkeypatch.setenv("TIERED_ASSIST_HA_CALLBACK_URL", CALLBACK_URL)
    monkeypatch.setenv("TIERED_ASSIST_CODEX_EXECUTABLE", EXAMPLE_COMMAND[0])
    monkeypatch.setenv("TIERED_ASSIST_CODEX_CWD", EXPECTED_CWD)
    return database_state / "broker.sqlite3"


async def _opened(path: Path) -> BrokerDatabase:
    database = BrokerDatabase(path)
    await database.open_and_classify()
    return database


async def _seed_active(
    path: Path,
    *,
    number: int = 1,
    satellite: str = SATELLITE,
    thread_id: str | None = "thread-1",
    turn_id: str | None = "turn-1",
    detach_after_turn: bool = False,
) -> str:
    database = await _opened(path)
    request = _request(number, satellite=satellite)
    receipt = await database.apply_ingress(request, 100)
    assert receipt.reason == "prompt_accepted"
    attachment_id = _row(
        path,
        "SELECT attachment_id FROM requests WHERE request_id=?",
        (request.request_id,),
    )[0]
    if thread_id is not None:
        await database.bind_thread(attachment_id, thread_id, 110)
    if turn_id is not None:
        await database.bind_turn(request.request_id, turn_id, 120)
    if detach_after_turn:
        await database.apply_ingress(
            _request(number + 100, satellite=satellite, action=Action.DONE), 130
        )
    await database.close()
    return request.request_id


def _terminal_snapshot(
    thread_id: str,
    turn_id: str,
    *,
    status: str = "completed",
    summary: str = "Recovered.",
) -> ThreadSnapshot:
    return ThreadSnapshot(
        thread_id,
        (
            TurnSnapshot(
                turn_id,
                status,
                "full",
                (
                    {
                        "id": "message-1",
                        "type": "agentMessage",
                        "phase": "final_answer",
                        "text": json.dumps(
                            {
                                "spoken_summary": summary,
                                "card_text": "Recovered detail",
                            }
                        ),
                    },
                ),
            ),
        ),
    )


class RecoveryAppServer:
    def __init__(self, *, command: tuple[str, ...], cwd: str) -> None:
        assert command == EXAMPLE_COMMAND
        assert cwd == EXPECTED_CWD
        self.cwd = cwd
        self.start_gate = asyncio.Event()
        self.start_gate.set()
        self.start_errors: list[BaseException] = []
        self.started = 0
        self.stopped = 0
        self.resume_calls: list[str] = []
        self.resume_results: dict[str, ThreadIdentity | BaseException] = {}
        self.read_calls: list[tuple[str, str | None]] = []
        self.read_results: dict[
            tuple[str, str | None], ThreadSnapshot | BaseException
        ] = {}
        self.observations: list[tuple[str, str]] = []
        self._events: asyncio.Queue[AppServerEvent] = asyncio.Queue()
        self._lifecycle: asyncio.Queue[str] = asyncio.Queue()

    async def start(self) -> None:
        self.started += 1
        await self.start_gate.wait()
        if self.start_errors:
            raise self.start_errors.pop(0)

    async def stop(self) -> None:
        self.stopped += 1

    async def thread_resume(self, thread_id: str) -> ThreadIdentity:
        self.resume_calls.append(thread_id)
        result = self.resume_results.get(
            thread_id,
            ThreadIdentity(
                thread_id, False, self.cwd, "dangerFullAccess", "never"
            ),
        )
        if isinstance(result, BaseException):
            raise result
        return result

    async def thread_read(
        self, thread_id: str, turn_id: str | None = None
    ) -> ThreadSnapshot:
        self.read_calls.append((thread_id, turn_id))
        result = self.read_results[(thread_id, turn_id)]
        if isinstance(result, BaseException):
            raise result
        return result

    def register_resumed_observation(self, thread_id: str, turn_id: str) -> None:
        self.observations.append((thread_id, turn_id))

    async def events(self):
        while True:
            yield await self._events.get()

    async def lifecycle_events(self):
        while True:
            yield await self._lifecycle.get()

    async def emit(self, event: AppServerEvent) -> None:
        await self._events.put(event)


class ManagedChildWriter:
    def __init__(self, child: "ManagedChild") -> None:
        self.child = child

    def is_closing(self) -> bool:
        return False

    def write(self, raw: bytes) -> None:
        document = json.loads(raw)
        self.child.requests.append(document)
        if document["method"] in self.child.error_methods:
            response = {
                "id": document["id"],
                "error": {"code": -32000, "message": "generic native error"},
            }
        else:
            response = {"id": document["id"], "result": {}}
        self.child.stdout.feed_data(json.dumps(response).encode() + b"\n")

    async def drain(self) -> None:
        return None


class ManagedChild:
    def __init__(
        self,
        ordinal: int,
        *,
        error_methods: set[str] | None = None,
        final_event: dict[str, Any] | None = None,
    ) -> None:
        self.ordinal = ordinal
        self.error_methods = error_methods or set()
        self.final_event = final_event
        self.stdin = ManagedChildWriter(self)
        self.stdout = asyncio.StreamReader()
        self.stderr = asyncio.StreamReader()
        self.returncode: int | None = None
        self.requests: list[dict[str, Any]] = []
        self.exited = asyncio.Event()
        self.reaped = asyncio.Event()

    def terminate(self) -> None:
        if self.final_event is not None:
            self.stdout.feed_data(
                json.dumps(self.final_event, separators=(",", ":")).encode()
                + b"\n"
            )
        self.returncode = -15
        self.stdout.feed_eof()
        self.stderr.feed_eof()
        self.exited.set()

    def kill(self) -> None:
        self.returncode = -9
        self.stdout.feed_eof()
        self.stderr.feed_eof()
        self.exited.set()

    async def wait(self) -> int:
        await self.exited.wait()
        self.reaped.set()
        assert self.returncode is not None
        return self.returncode


class RecordingDeliveryWorker:
    instances: list["RecordingDeliveryWorker"] = []

    def __init__(self, database, client, token, callback_url) -> None:
        del database, client, token
        assert callback_url == CALLBACK_URL
        self.started = asyncio.Event()
        self.stopped = False
        self.instances.append(self)

    async def run(self) -> None:
        self.started.set()
        while not self.stopped:
            await asyncio.sleep(0)

    def stop_new_commits(self) -> None:
        self.stopped = True


async def _enter_lifespan(app):
    context = app.router.lifespan_context(app)
    await asyncio.wait_for(context.__aenter__(), timeout=0.5)
    return context


async def _request_app(app, method: str, path: str, **kwargs: Any):
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.request(method, path, **kwargs)


@pytest.mark.asyncio
async def test_http_starts_as_starting_and_mutations_503(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure(monkeypatch, tmp_path)
    server = RecoveryAppServer(command=EXAMPLE_COMMAND, cwd=EXPECTED_CWD)
    server.start_gate.clear()
    monkeypatch.setattr(app_module, "AppServer", lambda **kwargs: server)
    app = create_app()
    context = await _enter_lifespan(app)
    try:
        health = await _request_app(app, "GET", "/tiered-assist/broker/health")
        mutation = await _request_app(
            app,
            "POST",
            ROUTE,
            headers={"Authorization": f"Bearer {TOKEN_TEXT}"},
            json={
                "request_id": _request(1).request_id,
                "satellite_id": SATELLITE,
                "action": "prompt",
                "text": "blocked while starting",
            },
        )
        assert (health.status_code, health.json()) == (
            503,
            {"status": "degraded", "reason": "starting"},
        )
        assert mutation.status_code == 503
        assert (
            _row(
                tmp_path / "state" / "state" / "broker.sqlite3",
                "SELECT COUNT(*) FROM requests",
            )
            == (0,)
        )
    finally:
        server.start_gate.set()
        await context.__aexit__(None, None, None)


@pytest.mark.asyncio
async def test_due_delivery_starts_before_app_server_ready(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _configure(monkeypatch, tmp_path)
    server = RecoveryAppServer(command=EXAMPLE_COMMAND, cwd=EXPECTED_CWD)
    server.start_gate.clear()
    RecordingDeliveryWorker.instances.clear()
    monkeypatch.setattr(app_module, "AppServer", lambda **kwargs: server)
    monkeypatch.setattr(app_module, "DeliveryWorker", RecordingDeliveryWorker)
    app = create_app()
    context = await _enter_lifespan(app)
    try:
        worker = RecordingDeliveryWorker.instances[0]
        await asyncio.wait_for(worker.started.wait(), timeout=0.5)
        assert server.started == 1
        assert not server.start_gate.is_set()
    finally:
        server.start_gate.set()
        await context.__aexit__(None, None, None)


@pytest.mark.asyncio
async def test_recovering_until_idle_threads_valid_and_active_observed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    path = _configure(monkeypatch, tmp_path)
    await _seed_active(path)
    server = RecoveryAppServer(command=EXAMPLE_COMMAND, cwd=EXPECTED_CWD)
    resume_gate = asyncio.Event()
    original_resume = server.thread_resume

    async def gated_resume(thread_id: str) -> ThreadIdentity:
        await resume_gate.wait()
        return await original_resume(thread_id)

    server.thread_resume = gated_resume  # type: ignore[method-assign]
    server.read_results[("thread-1", "turn-1")] = _terminal_snapshot(
        "thread-1", "turn-1", status="inProgress"
    )
    monkeypatch.setattr(app_module, "AppServer", lambda **kwargs: server)
    app = create_app()
    context = await _enter_lifespan(app)
    try:
        await _wait_until(lambda: "recovering" in app.state.health.reasons)
        assert (
            await _request_app(app, "GET", "/tiered-assist/broker/health")
        ).json()["reason"] == "recovering"
        resume_gate.set()
        await _wait_until(lambda: not app.state.health.reasons)
        assert server.observations == [("thread-1", "turn-1")]
    finally:
        resume_gate.set()
        await context.__aexit__(None, None, None)


@pytest.mark.asyncio
async def test_long_observed_turn_does_not_block_ready(tmp_path: Path) -> None:
    path = tmp_path / "broker.sqlite3"
    await _seed_active(path)
    database = await _opened(path)
    snapshot = await database.open_and_classify()
    server = RecoveryAppServer(command=EXAMPLE_COMMAND, cwd=EXPECTED_CWD)
    server.read_results[("thread-1", "turn-1")] = _terminal_snapshot(
        "thread-1", "turn-1", status="inProgress"
    )
    coordinator = Coordinator(database, server, HealthState(), expected_cwd=EXPECTED_CWD)
    await coordinator.recover(snapshot)
    assert server.observations == [("thread-1", "turn-1")]
    assert _row(path, "SELECT processing_state FROM requests") == ("active",)
    await database.close()


@pytest.mark.asyncio
async def test_app_server_unavailable_preserves_identity_complete_work(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    path = _configure(monkeypatch, tmp_path)
    request_id = await _seed_active(path)
    server = RecoveryAppServer(command=EXAMPLE_COMMAND, cwd=EXPECTED_CWD)
    server.start_errors = [TransportFailure("offline")] * 5
    monkeypatch.setattr(app_module, "AppServer", lambda **kwargs: server)
    app = create_app()
    context = await _enter_lifespan(app)
    try:
        await _wait_until(
            lambda: "app_server_unavailable" in app.state.health.reasons
        )
        assert _row(
            path,
            "SELECT processing_state, turn_id FROM requests WHERE request_id=?",
            (request_id,),
        ) == ("active", "turn-1")
    finally:
        await context.__aexit__(None, None, None)


@pytest.mark.asyncio
async def test_database_mismatch_remains_database_unavailable(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    path = _configure(monkeypatch, tmp_path)
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE wrong(value TEXT)")
    monkeypatch.setattr(app_module, "AppServer", RecoveryAppServer)
    app = create_app()
    context = await _enter_lifespan(app)
    try:
        response = await _request_app(app, "GET", "/tiered-assist/broker/health")
        assert (response.status_code, response.json()) == (
            503,
            {"status": "degraded", "reason": "database_unavailable"},
        )
        with sqlite3.connect(path) as connection:
            assert connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall() == [("wrong",)]
    finally:
        await context.__aexit__(None, None, None)


@pytest.mark.asyncio
async def test_idle_missing_thread_detaches_silently(tmp_path: Path) -> None:
    path = tmp_path / "broker.sqlite3"
    request_id = await _seed_active(path)
    database = await _opened(path)
    await database.settle(
        request_id,
        TerminalWrite(
            "succeeded",
            TerminalResult("succeeded", "Done.", "Done detail"),
            None,
            None,
            "pending",
        ),
        200,
    )
    snapshot = await database.open_and_classify()
    server = RecoveryAppServer(command=EXAMPLE_COMMAND, cwd=EXPECTED_CWD)
    server.resume_results["thread-1"] = MissingThread("missing")
    coordinator = Coordinator(database, server, HealthState(), expected_cwd=EXPECTED_CWD)
    await coordinator.recover(snapshot)
    assert _row(path, "SELECT state FROM attachments") == ("detached",)
    assert _row(
        path,
        "SELECT terminal_status, delivery_state FROM requests WHERE request_id=?",
        (request_id,),
    ) == ("succeeded", "suppressed")
    await database.close()


@pytest.mark.asyncio
async def test_active_missing_thread_interrupts_detaches(tmp_path: Path) -> None:
    path = tmp_path / "broker.sqlite3"
    request_id = await _seed_active(path)
    database = await _opened(path)
    server = RecoveryAppServer(command=EXAMPLE_COMMAND, cwd=EXPECTED_CWD)
    server.resume_results["thread-1"] = MissingThread("missing")
    coordinator = Coordinator(database, server, HealthState(), expected_cwd=EXPECTED_CWD)
    await coordinator.recover(await database.open_and_classify())
    assert _row(
        path,
        "SELECT processing_state, terminal_status, error_code FROM requests WHERE request_id=?",
        (request_id,),
    ) == ("terminal", "interrupted", "thread_unavailable")
    assert _row(path, "SELECT state FROM attachments") == ("detached",)
    await database.close()


@pytest.mark.parametrize("method", ["thread/resume", "thread/read"])
@pytest.mark.asyncio
async def test_generic_native_thread_error_is_not_missing_thread(
    monkeypatch: pytest.MonkeyPatch, method: str
) -> None:
    child = ManagedChild(1, error_methods={method})

    async def spawn(command, cwd):
        assert command == EXAMPLE_COMMAND
        assert cwd == EXPECTED_CWD
        return child

    monkeypatch.setattr(app_server_module, "_spawn_owned_child", spawn)
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXPECTED_CWD)
    await server.start()
    try:
        with pytest.raises(ProtocolFailure) as caught:
            if method == "thread/resume":
                await server.thread_resume("thread-1")
            else:
                await server.thread_read("thread-1", "turn-1")
        assert type(caught.value) is ProtocolFailure
    finally:
        await server.stop()


@pytest.mark.parametrize("method", ["thread/resume", "thread/read"])
@pytest.mark.asyncio
async def test_generic_thread_error_preserves_identity_complete_work(
    tmp_path: Path, method: str
) -> None:
    path = tmp_path / "broker.sqlite3"
    request_id = await _seed_active(path)
    database = await _opened(path)
    server = RecoveryAppServer(command=EXAMPLE_COMMAND, cwd=EXPECTED_CWD)
    if method == "thread/resume":
        server.resume_results["thread-1"] = ProtocolFailure(
            "generic native error"
        )
    else:
        server.read_results[("thread-1", "turn-1")] = ProtocolFailure(
            "generic native error"
        )
    coordinator = Coordinator(database, server, HealthState(), expected_cwd=EXPECTED_CWD)

    with pytest.raises(ProtocolFailure):
        await coordinator.recover(await database.open_and_classify())

    assert _row(
        path,
        "SELECT processing_state, terminal_status, error_code FROM requests WHERE request_id=?",
        (request_id,),
    ) == ("active", None, None)
    assert _row(path, "SELECT state FROM attachments") == ("attached",)
    await database.close()


@pytest.mark.asyncio
async def test_weaker_security_blocks_all_prompt_work(tmp_path: Path) -> None:
    path = tmp_path / "broker.sqlite3"
    await _seed_active(path)
    database = await _opened(path)
    server = RecoveryAppServer(command=EXAMPLE_COMMAND, cwd=EXPECTED_CWD)
    server.resume_results["thread-1"] = ThreadIdentity(
        "thread-1", False, "/tmp", "dangerFullAccess", "never"
    )
    coordinator = Coordinator(database, server, HealthState(), expected_cwd=EXPECTED_CWD)
    with pytest.raises(ProtocolFailure):
        await coordinator.recover(await database.open_and_classify())
    assert _row(path, "SELECT processing_state FROM requests") == ("active",)
    await database.close()


@pytest.mark.asyncio
async def test_terminal_thread_read_settles_exact_turn(tmp_path: Path) -> None:
    path = tmp_path / "broker.sqlite3"
    request_id = await _seed_active(path)
    database = await _opened(path)
    server = RecoveryAppServer(command=EXAMPLE_COMMAND, cwd=EXPECTED_CWD)
    server.read_results[("thread-1", "turn-1")] = _terminal_snapshot(
        "thread-1", "turn-1"
    )
    coordinator = Coordinator(database, server, HealthState(), expected_cwd=EXPECTED_CWD, now_ms=lambda: 500)
    await coordinator.recover(await database.open_and_classify())
    assert server.read_calls == [("thread-1", "turn-1")]
    assert _row(
        path,
        "SELECT processing_state, terminal_status, spoken_summary FROM requests WHERE request_id=?",
        (request_id,),
    ) == ("terminal", "succeeded", "Recovered.")
    await database.close()


@pytest.mark.asyncio
async def test_detached_active_turn_resumes_only_to_settle_silently(
    tmp_path: Path,
) -> None:
    path = tmp_path / "broker.sqlite3"
    request_id = await _seed_active(path, detach_after_turn=True)
    database = await _opened(path)
    server = RecoveryAppServer(command=EXAMPLE_COMMAND, cwd=EXPECTED_CWD)
    server.read_results[("thread-1", "turn-1")] = _terminal_snapshot(
        "thread-1", "turn-1"
    )
    coordinator = Coordinator(database, server, HealthState(), expected_cwd=EXPECTED_CWD)
    await coordinator.recover(await database.open_and_classify())
    assert _row(
        path,
        "SELECT terminal_status, delivery_state FROM requests WHERE request_id=?",
        (request_id,),
    ) == ("succeeded", "suppressed")
    assert _row(path, "SELECT state FROM attachments") == ("detached",)
    await database.close()


@pytest.mark.asyncio
async def test_resume_each_unique_thread_once(tmp_path: Path) -> None:
    database = await _opened(tmp_path / "broker.sqlite3")
    snapshot = RecoverySnapshot(
        (
            AttachmentRecovery("attachment-1", SATELLITE, "attached", "thread-1"),
            AttachmentRecovery("attachment-2", "assist_satellite.office", "attached", "thread-1"),
        ),
        (),
    )
    server = RecoveryAppServer(command=EXAMPLE_COMMAND, cwd=EXPECTED_CWD)
    coordinator = Coordinator(database, server, HealthState(), expected_cwd=EXPECTED_CWD)
    await coordinator.recover(snapshot)
    assert server.resume_calls == ["thread-1"]
    await database.close()


def test_relaunch_cadence_one_five_thirty_and_health_reset() -> None:
    cadence_type = getattr(app_module, "_LaunchCadence", None)
    assert cadence_type is not None
    cadence = cadence_type()
    assert [cadence.next_delay() for _ in range(5)] == [1.0, 5.0, 30.0, 30.0, 30.0]
    cadence.note_healthy(59.999)
    assert cadence.next_delay() == 30.0
    cadence.note_healthy(60.0)
    assert cadence.next_delay() == 1.0


@pytest.mark.asyncio
async def test_successful_replacements_observe_cadence_and_reap_before_launch(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    children = [ManagedChild(ordinal) for ordinal in range(1, 5)]
    spawned = [asyncio.Event() for _ in children]
    delays: list[float] = []
    spawn_count = 0

    async def spawn(command, cwd):
        nonlocal spawn_count
        assert command == EXAMPLE_COMMAND
        assert cwd == EXPECTED_CWD
        if spawn_count:
            assert children[spawn_count - 1].reaped.is_set()
        child = children[spawn_count]
        spawned[spawn_count].set()
        spawn_count += 1
        return child

    async def controlled_retry(shutdown: asyncio.Event, delay: float) -> bool:
        assert not shutdown.is_set()
        delays.append(delay)
        return True

    monkeypatch.setattr(app_server_module, "_spawn_owned_child", spawn)
    monkeypatch.setattr(app_module, "_wait_retry_or_shutdown", controlled_retry)
    database = await _opened(tmp_path / "broker.sqlite3")
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXPECTED_CWD)
    enable_supervision = getattr(server, "enable_lifespan_supervision", None)
    assert enable_supervision is not None
    enable_supervision()
    coordinator = Coordinator(database, server, HealthState(), expected_cwd=EXPECTED_CWD)
    shutdown = asyncio.Event()
    supervisor = asyncio.create_task(
        app_module._supervise_app_server(
            server, coordinator, database, HealthState(), shutdown
        )
    )
    try:
        await asyncio.wait_for(spawned[0].wait(), timeout=0.5)
        for index in range(3):
            children[index].stdout.feed_eof()
            await asyncio.wait_for(spawned[index + 1].wait(), timeout=0.5)
            assert children[index].reaped.is_set()
        assert delays == [1.0, 5.0, 30.0]
    finally:
        shutdown.set()
        supervisor.cancel()
        await asyncio.gather(supervisor, return_exceptions=True)
        await server.stop()
        await database.close()


@pytest.mark.asyncio
async def test_previous_child_reaped_before_relaunch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, int]] = []

    class Writer:
        def __init__(self, child: "Child") -> None:
            self.child = child

        def is_closing(self) -> bool:
            return False

        def write(self, raw: bytes) -> None:
            document = json.loads(raw)
            self.child.stdout.feed_data(
                json.dumps({"id": document["id"], "result": {}}).encode()
                + b"\n"
            )

        async def drain(self) -> None:
            await asyncio.sleep(0)

    class Child:
        def __init__(self, ordinal: int) -> None:
            self.ordinal = ordinal
            self.stdin = Writer(self)
            self.stdout = asyncio.StreamReader()
            self.stderr = asyncio.StreamReader()
            self.returncode: int | None = None
            self.exited = asyncio.Event()

        def terminate(self) -> None:
            calls.append(("terminate", self.ordinal))
            self.returncode = -15
            self.stdout.feed_eof()
            self.stderr.feed_eof()
            self.exited.set()

        def kill(self) -> None:
            raise AssertionError("terminate should be enough")

        async def wait(self) -> int:
            await self.exited.wait()
            calls.append(("reap", self.ordinal))
            assert self.returncode is not None
            return self.returncode

    children = [Child(1), Child(2)]

    async def spawn(command, cwd):
        del command, cwd
        ordinal = len([entry for entry in calls if entry[0] == "spawn"]) + 1
        if ordinal == 2:
            assert ("reap", 1) in calls
        calls.append(("spawn", ordinal))
        return children[ordinal - 1]

    monkeypatch.setattr(app_server_module, "_spawn_owned_child", spawn)
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXPECTED_CWD)
    await server.start()
    children[0].stdout.feed_eof()
    await _wait_until(lambda: ("spawn", 2) in calls)
    try:
        assert calls.index(("reap", 1)) < calls.index(("spawn", 2))
    finally:
        await server.stop()


@pytest.mark.asyncio
async def test_shutdown_gate_blocks_ingress_publication_and_relaunch(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    path = _configure(monkeypatch, tmp_path)
    server = RecoveryAppServer(command=EXAMPLE_COMMAND, cwd=EXPECTED_CWD)
    monkeypatch.setattr(app_module, "AppServer", lambda **kwargs: server)
    app = create_app()
    context = await _enter_lifespan(app)
    await _wait_until(lambda: not app.state.health.reasons)
    exit_task = asyncio.create_task(context.__aexit__(None, None, None))
    await _wait_until(lambda: "shutting_down" in app.state.health.reasons)
    response = await _request_app(
        app,
        "POST",
        ROUTE,
        headers={"Authorization": f"Bearer {TOKEN_TEXT}"},
        json={
            "request_id": _request(50).request_id,
            "satellite_id": SATELLITE,
            "action": "prompt",
            "text": "too late",
        },
    )
    await exit_task
    assert response.status_code == 503
    assert _row(path, "SELECT COUNT(*) FROM requests") == (0,)
    assert server.started == 1


@pytest.mark.asyncio
async def test_shutdown_finishes_already_authorized_publication_before_http_client_close(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    path = _configure(monkeypatch, tmp_path)
    first = _request(60, satellite="assist_satellite.kitchen")
    second = _request(61, satellite="assist_satellite.office")
    database = await _opened(path)
    for created_at, request in ((100, first), (200, second)):
        receipt = await database.apply_ingress(request, created_at)
        assert receipt.reason == "prompt_accepted"
        attachment_id = _row(
            path,
            "SELECT attachment_id FROM requests WHERE request_id=?",
            (request.request_id,),
        )[0]
        await database.bind_thread(
            attachment_id, f"thread-{request.request_id}", created_at + 1
        )
        await database.bind_turn(
            request.request_id, f"turn-{request.request_id}", created_at + 2
        )
        await database.settle(
            request.request_id,
            TerminalWrite(
                "succeeded",
                TerminalResult("succeeded", "Done.", "Done detail"),
                None,
                None,
                "pending",
            ),
            created_at + 10,
        )
    await database.close()

    release = asyncio.Event()
    exchange_started = asyncio.Event()
    client_closed = asyncio.Event()
    close_observation: tuple[str, int] | None = None

    class Response:
        status_code = 200
        headers = {"content-type": "application/json"}

        def __init__(self, request_id: str) -> None:
            self.request_id = request_id

        async def __aenter__(self) -> "Response":
            return self

        async def __aexit__(self, exc_type, exc, traceback) -> None:
            del exc_type, exc, traceback

        async def aiter_raw(self):
            exchange_started.set()
            await release.wait()
            yield json.dumps(
                {"request_id": self.request_id, "status": "accepted"},
                separators=(",", ":"),
            ).encode()

    class Client:
        def __init__(self, **kwargs: Any) -> None:
            del kwargs

        def stream(self, method: str, url: str, **kwargs: Any) -> Response:
            del url
            assert method == "POST"
            request_id = json.loads(kwargs["content"])["request_id"]
            return Response(request_id)

        async def aclose(self) -> None:
            nonlocal close_observation
            live_database = app.state.database
            assert live_database._connection is not None
            close_observation = tuple(
                live_database._connection.execute(
                    "SELECT delivery_state, delivery_attempts FROM requests WHERE request_id=?",
                    (first.request_id,),
                ).fetchone()
            )
            client_closed.set()

    class ShutdownBarrierServer(RecoveryAppServer):
        def __init__(self, *, command: tuple[str, ...], cwd: str) -> None:
            super().__init__(command=command, cwd=cwd)
            self.stop_started = asyncio.Event()

        async def stop(self) -> None:
            self.stop_started.set()
            await super().stop()

    server = ShutdownBarrierServer(
        command=EXAMPLE_COMMAND, cwd=EXPECTED_CWD
    )
    monkeypatch.setattr(app_module.httpx, "AsyncClient", Client)
    monkeypatch.setattr(app_module, "AppServer", lambda **kwargs: server)
    app = create_app()
    context = await _enter_lifespan(app)
    await asyncio.wait_for(exchange_started.wait(), timeout=0.5)
    assert _row(
        path,
        "SELECT delivery_state, delivery_attempts FROM requests WHERE request_id=?",
        (first.request_id,),
    ) == ("pending", 1)
    assert _row(
        path,
        "SELECT delivery_state, delivery_attempts FROM requests WHERE request_id=?",
        (second.request_id,),
    ) == ("pending", 0)

    exit_task = asyncio.create_task(context.__aexit__(None, None, None))
    await asyncio.wait_for(server.stop_started.wait(), timeout=0.5)
    assert not exit_task.done()
    assert not client_closed.is_set()
    assert _row(
        path,
        "SELECT delivery_state, delivery_attempts FROM requests WHERE request_id=?",
        (second.request_id,),
    ) == ("pending", 0)

    release.set()
    await asyncio.wait_for(exit_task, timeout=2.0)
    assert close_observation == ("delivered", 1)
    assert app.state.database._connection is None
    assert _row(
        path,
        "SELECT delivery_state, delivery_attempts FROM requests WHERE request_id=?",
        (first.request_id,),
    ) == ("delivered", 1)
    assert _row(
        path,
        "SELECT delivery_state, delivery_attempts FROM requests WHERE request_id=?",
        (second.request_id,),
    ) == ("pending", 0)


@pytest.mark.asyncio
async def test_shutdown_persists_matching_event_before_eof(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    path = tmp_path / "broker.sqlite3"
    request_id = await _seed_active(path)
    database = await _opened(path)
    attachment_id = _row(
        path,
        "SELECT attachment_id FROM requests WHERE request_id=?",
        (request_id,),
    )[0]
    child = ManagedChild(
        1,
        final_event={
            "method": "turn/completed",
            "params": {
                "threadId": "thread-1",
                "turn": {
                    "id": "turn-1",
                    "status": "completed",
                    "itemsView": "full",
                    "items": [
                        {
                            "id": "message-final",
                            "type": "agentMessage",
                            "phase": "final_answer",
                            "text": json.dumps(
                                {
                                    "spoken_summary": "Final.",
                                    "card_text": "Final detail",
                                }
                            ),
                        }
                    ],
                },
            },
        },
    )

    async def spawn(command, cwd):
        assert command == EXAMPLE_COMMAND
        assert cwd == EXPECTED_CWD
        return child

    monkeypatch.setattr(app_server_module, "_spawn_owned_child", spawn)
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXPECTED_CWD)
    await server.start()
    server.register_resumed_observation("thread-1", "turn-1")
    coordinator = Coordinator(database, server, HealthState(), expected_cwd=EXPECTED_CWD)
    coordinator.register_recovery_observation(
        ActiveRecovery(
            request_id,
            attachment_id,
            SATELLITE,
            "attached",
            "thread-1",
            "turn-1",
        )
    )
    task = asyncio.create_task(coordinator.run())
    try:
        await server.stop()
        await server.flush_events()
        assert child.reaped.is_set()
        assert database._connection is not None
        assert _row(
            path,
            "SELECT processing_state, terminal_status, spoken_summary FROM requests WHERE request_id=?",
            (request_id,),
        ) == ("terminal", "succeeded", "Final.")
    finally:
        coordinator.stop_starting_turns()
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        await database.close()


@pytest.mark.asyncio
async def test_unidentified_active_interrupts_before_close(tmp_path: Path) -> None:
    path = tmp_path / "broker.sqlite3"
    request_id = await _seed_active(path, thread_id=None, turn_id=None)
    database = await _opened(path)
    await database.interrupt_unidentified_active(500)
    await database.close()
    assert _row(
        path,
        "SELECT processing_state, terminal_status, error_code FROM requests WHERE request_id=?",
        (request_id,),
    ) == ("terminal", "interrupted", "submission_ambiguous")


@pytest.mark.asyncio
async def test_identity_complete_active_survives_restart(tmp_path: Path) -> None:
    path = tmp_path / "broker.sqlite3"
    request_id = await _seed_active(path)
    database = await _opened(path)
    await database.interrupt_unidentified_active(500)
    await database.close()
    reopened = await _opened(path)
    snapshot = await reopened.open_and_classify()
    assert [active.request_id for active in snapshot.active_prompts] == [request_id]
    assert _row(path, "SELECT processing_state FROM requests") == ("active",)
    await reopened.close()


def test_restart_database_quick_check_ok(tmp_path: Path) -> None:
    path = tmp_path / "broker.sqlite3"
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE durable(value TEXT)")
    with sqlite3.connect(path) as connection:
        assert connection.execute("PRAGMA quick_check").fetchall() == [("ok",)]
