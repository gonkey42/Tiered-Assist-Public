import asyncio
from contextlib import suppress
import json
from pathlib import Path
import sqlite3

import pytest

from tiered_assist_broker.app import HealthState
from tiered_assist_broker.app_server import (
    AmbiguousWriteFailure,
    AppServerEvent,
    ProtocolFailure,
    ThreadIdentity,
    ThreadSnapshot,
    TurnIdentity,
    TurnSnapshot,
)
from tiered_assist_broker.contracts import Action, IngressRequest
from tiered_assist_broker.coordinator import Coordinator
from tiered_assist_broker.database import BrokerDatabase, RecoverySnapshot


SATELLITE = "assist_satellite.kitchen"
EXPECTED_CWD = "/example/workspace"


def _request(
    number: int,
    *,
    text: str = "check the server",
    action: Action = Action.PROMPT,
) -> IngressRequest:
    return IngressRequest(
        request_id=f"{number:08d}-1111-4111-8111-{number:012d}",
        satellite_id=SATELLITE,
        action=action,
        text=text if action is Action.PROMPT else None,
    )


def _row(path: Path, sql: str, parameters: tuple[object, ...] = ()) -> tuple:
    with sqlite3.connect(path) as connection:
        rows = connection.execute(sql, parameters).fetchall()
    assert len(rows) == 1
    return rows[0]


async def _wait_until(predicate) -> None:
    async def wait() -> None:
        while not predicate():
            await asyncio.sleep(0)

    await asyncio.wait_for(wait(), timeout=1)


def _terminal_event(
    thread_id: str,
    turn_id: str,
    *,
    status: str = "completed",
    text: str | None = None,
    items_view: str = "full",
) -> AppServerEvent:
    items = []
    if text is not None:
        items.append(
            {
                "id": "message-1",
                "type": "agentMessage",
                "phase": "final_answer",
                "text": text,
            }
        )
    return AppServerEvent(
        kind="turn/completed",
        thread_id=thread_id,
        turn_id=turn_id,
        payload={
            "threadId": thread_id,
            "turn": {
                "id": turn_id,
                "status": status,
                "itemsView": items_view,
                "items": items,
            },
        },
    )


def _result_text(summary: str = "Done.", card: str = "Detailed result") -> str:
    return json.dumps({"spoken_summary": summary, "card_text": card})


class FakeAppServer:
    def __init__(self, database_path: Path) -> None:
        self.database_path = database_path
        self.thread_starts: list[str] = []
        self.turn_starts: list[tuple[str, str, str]] = []
        self.persisted_before_turn: list[bool] = []
        self.turn_errors: dict[str, BaseException] = {}
        self.provisional_gates: dict[str, asyncio.Event] = {}
        self.early_client_ids: set[str] = set()
        self.correlated_response_gates: dict[str, asyncio.Event] = {}
        self.correlated_response_waiting: dict[str, asyncio.Event] = {}
        self.correlated_response_tasks: dict[str, asyncio.Task[None]] = {}
        self.read_results: dict[tuple[str, str], ThreadSnapshot] = {}
        self.read_calls: list[tuple[str, str | None]] = []
        self._events: asyncio.Queue[AppServerEvent] = asyncio.Queue()

    async def thread_start(self) -> ThreadIdentity:
        thread_id = f"thread-{len(self.thread_starts) + 1}"
        self.thread_starts.append(thread_id)
        return ThreadIdentity(
            thread_id=thread_id,
            ephemeral=False,
            cwd=EXPECTED_CWD,
            sandbox="dangerFullAccess",
            approval_policy="never",
        )

    async def turn_start(
        self, thread_id: str, request_id: str, text: str
    ) -> TurnIdentity:
        turn_id = f"turn-{len(self.turn_starts) + 1}"
        self.turn_starts.append((thread_id, request_id, text))
        persisted_thread = _row(
            self.database_path,
            """SELECT a.thread_id FROM requests AS r
               JOIN attachments AS a ON a.attachment_id=r.attachment_id
               WHERE r.request_id=?""",
            (request_id,),
        )[0]
        self.persisted_before_turn.append(persisted_thread == thread_id)

        if request_id in self.early_client_ids:
            response_gate = self.correlated_response_gates.get(request_id)
            if response_gate is not None:
                waiting = asyncio.Event()
                self.correlated_response_waiting[request_id] = waiting
                response_task = asyncio.create_task(
                    self._hold_correlated_response(response_gate, waiting)
                )
                self.correlated_response_tasks[request_id] = response_task
                await waiting.wait()
            await self._events.put(
                AppServerEvent(
                    "turn/started",
                    thread_id,
                    turn_id,
                    {
                        "threadId": thread_id,
                        "turn": {
                            "id": turn_id,
                            "items": [
                                {
                                    "type": "userMessage",
                                    "clientId": request_id,
                                }
                            ],
                        },
                    },
                )
            )
        gate = self.provisional_gates.get(request_id)
        if gate is not None:
            await self._events.put(
                AppServerEvent(
                    "turn/started",
                    thread_id,
                    turn_id,
                    {"threadId": thread_id, "turn": {"id": turn_id, "items": []}},
                )
            )
            await gate.wait()
        error = self.turn_errors.get(request_id)
        if error is not None:
            raise error
        return TurnIdentity(thread_id, turn_id)

    @staticmethod
    async def _hold_correlated_response(
        response_gate: asyncio.Event, waiting: asyncio.Event
    ) -> None:
        waiting.set()
        await response_gate.wait()

    async def thread_read(
        self, thread_id: str, turn_id: str | None = None
    ) -> ThreadSnapshot:
        self.read_calls.append((thread_id, turn_id))
        assert turn_id is not None
        return self.read_results[(thread_id, turn_id)]

    async def events(self):
        while True:
            yield await self._events.get()

    async def emit(self, event: AppServerEvent) -> None:
        await self._events.put(event)


async def _opened(tmp_path: Path) -> tuple[BrokerDatabase, Path]:
    path = tmp_path / "state" / "broker.sqlite3"
    database = BrokerDatabase(path)
    assert await database.open_and_classify() == RecoverySnapshot((), ())
    return database, path


async def _start(
    database: BrokerDatabase, server: FakeAppServer
) -> tuple[Coordinator, asyncio.Task[None]]:
    coordinator = Coordinator(
        database,
        server,
        HealthState(),
        expected_cwd=EXPECTED_CWD,
        now_ms=lambda: 1_000,
    )
    task = asyncio.create_task(coordinator.run())
    await asyncio.sleep(0)
    return coordinator, task


async def _stop(
    coordinator: Coordinator, task: asyncio.Task[None], database: BrokerDatabase
) -> None:
    coordinator.stop_starting_turns()
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task
    await database.close()


async def _commit_prompt(
    database: BrokerDatabase,
    coordinator: Coordinator,
    request: IngressRequest,
    now_ms: int,
) -> None:
    receipt = await database.apply_ingress(request, now_ms)
    if receipt.reason == "prompt_accepted":
        coordinator.notify_work(request.request_id)


@pytest.mark.asyncio
async def test_first_active_prompt_starts_thread_persists_then_starts_turn(
    tmp_path: Path,
) -> None:
    database, path = await _opened(tmp_path)
    server = FakeAppServer(path)
    coordinator, task = await _start(database, server)
    request = _request(1, text="  exact decoded prompt  ")
    try:
        await _commit_prompt(database, coordinator, request, 100)
        await _wait_until(lambda: len(server.turn_starts) == 1)

        assert server.thread_starts == ["thread-1"]
        assert server.turn_starts == [
            ("thread-1", request.request_id, "  exact decoded prompt  ")
        ]
        assert server.persisted_before_turn == [True]
        assert _row(
            path,
            """SELECT a.thread_id, r.turn_id FROM requests AS r
               JOIN attachments AS a ON a.attachment_id=r.attachment_id
               WHERE r.request_id=?""",
            (request.request_id,),
        ) == ("thread-1", "turn-1")
    finally:
        await _stop(coordinator, task, database)


@pytest.mark.asyncio
async def test_followup_reuses_stored_thread_without_resume_on_healthy_child(
    tmp_path: Path,
) -> None:
    database, path = await _opened(tmp_path)
    server = FakeAppServer(path)
    coordinator, task = await _start(database, server)
    first = _request(1)
    followup = _request(2, text="follow up exactly")
    try:
        await _commit_prompt(database, coordinator, first, 100)
        await _wait_until(lambda: len(server.turn_starts) == 1)
        await server.emit(
            _terminal_event("thread-1", "turn-1", text=_result_text())
        )
        await _wait_until(
            lambda: _row(
                path,
                "SELECT processing_state FROM requests WHERE request_id=?",
                (first.request_id,),
            )[0]
            == "terminal"
        )
        await _commit_prompt(database, coordinator, followup, 200)
        await _wait_until(lambda: len(server.turn_starts) == 2)

        assert server.thread_starts == ["thread-1"]
        assert server.turn_starts[-1] == (
            "thread-1",
            followup.request_id,
            "follow up exactly",
        )
    finally:
        await _stop(coordinator, task, database)


@pytest.mark.asyncio
async def test_waiting_promotes_after_terminal_on_attached_task(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    server = FakeAppServer(path)
    coordinator, task = await _start(database, server)
    active = _request(1)
    waiting = _request(2, text="queued follow-up")
    try:
        await _commit_prompt(database, coordinator, active, 100)
        await _wait_until(lambda: len(server.turn_starts) == 1)
        await _commit_prompt(database, coordinator, waiting, 200)
        assert len(server.turn_starts) == 1

        await server.emit(
            _terminal_event("thread-1", "turn-1", text=_result_text())
        )
        await _wait_until(lambda: len(server.turn_starts) == 2)

        assert server.turn_starts[-1] == (
            "thread-1",
            waiting.request_id,
            "queued follow-up",
        )
        assert _row(
            path,
            "SELECT processing_state, turn_id FROM requests WHERE request_id=?",
            (waiting.request_id,),
        ) == ("active", "turn-2")
    finally:
        await _stop(coordinator, task, database)


@pytest.mark.asyncio
async def test_detached_next_prompt_starts_different_thread(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    server = FakeAppServer(path)
    coordinator, task = await _start(database, server)
    first = _request(1)
    fresh = _request(3, text="new task")
    try:
        await _commit_prompt(database, coordinator, first, 100)
        await _wait_until(lambda: len(server.turn_starts) == 1)
        await server.emit(
            _terminal_event("thread-1", "turn-1", text=_result_text())
        )
        await _wait_until(
            lambda: _row(
                path,
                "SELECT processing_state FROM requests WHERE request_id=?",
                (first.request_id,),
            )[0]
            == "terminal"
        )
        await database.apply_ingress(_request(2, action=Action.DONE), 200)
        await _commit_prompt(database, coordinator, fresh, 300)
        await _wait_until(lambda: len(server.turn_starts) == 2)

        assert server.thread_starts == ["thread-1", "thread-2"]
        assert server.turn_starts[-1][0] == "thread-2"
    finally:
        await _stop(coordinator, task, database)


@pytest.mark.asyncio
async def test_reset_starts_fresh_thread_before_detached_old_turn_settles(
    tmp_path: Path,
) -> None:
    database, path = await _opened(tmp_path)
    server = FakeAppServer(path)
    coordinator, task = await _start(database, server)
    old = _request(1)
    fresh = _request(3, text="fresh after reset")
    try:
        await _commit_prompt(database, coordinator, old, 100)
        await _wait_until(lambda: len(server.turn_starts) == 1)
        await database.apply_ingress(_request(2, action=Action.RESET), 200)
        await _commit_prompt(database, coordinator, fresh, 300)
        await _wait_until(lambda: len(server.turn_starts) == 2)
        assert server.turn_starts[-1][0] == "thread-2"

        await server.emit(
            _terminal_event("thread-1", "turn-1", text=_result_text("Old"))
        )
        await _wait_until(
            lambda: _row(
                path,
                "SELECT processing_state FROM requests WHERE request_id=?",
                (old.request_id,),
            )[0]
            == "terminal"
        )
        assert _row(
            path,
            "SELECT delivery_state FROM requests WHERE request_id=?",
            (old.request_id,),
        ) == ("suppressed",)
        assert _row(
            path,
            "SELECT processing_state, turn_id FROM requests WHERE request_id=?",
            (fresh.request_id,),
        ) == ("active", "turn-2")
    finally:
        await _stop(coordinator, task, database)


@pytest.mark.asyncio
async def test_provisional_started_event_without_client_id_waits_for_correlated_response(
    tmp_path: Path,
) -> None:
    database, path = await _opened(tmp_path)
    server = FakeAppServer(path)
    coordinator, task = await _start(database, server)
    request = _request(1)
    gate = asyncio.Event()
    server.provisional_gates[request.request_id] = gate
    try:
        await _commit_prompt(database, coordinator, request, 100)
        await _wait_until(lambda: len(server.turn_starts) == 1)
        assert _row(
            path, "SELECT turn_id FROM requests WHERE request_id=?", (request.request_id,)
        ) == (None,)

        gate.set()
        await _wait_until(
            lambda: _row(
                path,
                "SELECT turn_id FROM requests WHERE request_id=?",
                (request.request_id,),
            )[0]
            == "turn-1"
        )
    finally:
        gate.set()
        await _stop(coordinator, task, database)


@pytest.mark.asyncio
async def test_matching_client_id_started_event_binds_turn_durably_before_response(
    tmp_path: Path,
) -> None:
    database, path = await _opened(tmp_path)
    server = FakeAppServer(path)
    coordinator, task = await _start(database, server)
    request = _request(1)
    response_gate = asyncio.Event()
    server.early_client_ids.add(request.request_id)
    server.correlated_response_gates[request.request_id] = response_gate
    try:
        await _commit_prompt(database, coordinator, request, 100)
        await _wait_until(
            lambda: _row(
                path,
                "SELECT turn_id FROM requests WHERE request_id=?",
                (request.request_id,),
            )[0]
            == "turn-1"
        )
        assert server.turn_starts == [
            ("thread-1", request.request_id, "check the server")
        ]
        assert server.correlated_response_waiting[request.request_id].is_set()
        assert not response_gate.is_set()
        assert not server.correlated_response_tasks[request.request_id].done()
    finally:
        response_gate.set()
        if response_task := server.correlated_response_tasks.get(request.request_id):
            await response_task
        await _stop(coordinator, task, database)


@pytest.mark.asyncio
async def test_response_notification_turn_mismatch_interrupts(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    server = FakeAppServer(path)
    coordinator, task = await _start(database, server)
    request = _request(1)
    server.turn_errors[request.request_id] = ProtocolFailure("identity mismatch")
    try:
        await _commit_prompt(database, coordinator, request, 100)
        await _wait_until(
            lambda: _row(
                path,
                "SELECT processing_state FROM requests WHERE request_id=?",
                (request.request_id,),
            )[0]
            == "terminal"
        )
        assert _row(
            path,
            "SELECT terminal_status, error_code, delivery_state FROM requests WHERE request_id=?",
            (request.request_id,),
        ) == ("interrupted", "protocol_failure", "not_applicable")
    finally:
        await _stop(coordinator, task, database)


@pytest.mark.asyncio
async def test_only_exact_attachment_thread_turn_can_mutate(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    server = FakeAppServer(path)
    coordinator, task = await _start(database, server)
    request = _request(1)
    try:
        await _commit_prompt(database, coordinator, request, 100)
        await _wait_until(lambda: len(server.turn_starts) == 1)
        await server.emit(
            _terminal_event("thread-other", "turn-1", text=_result_text("Wrong"))
        )
        await server.emit(
            _terminal_event("thread-1", "turn-other", text=_result_text("Wrong"))
        )
        for _ in range(5):
            await asyncio.sleep(0)
        assert _row(
            path,
            "SELECT processing_state, terminal_status FROM requests WHERE request_id=?",
            (request.request_id,),
        ) == ("active", None)

        await server.emit(
            _terminal_event("thread-1", "turn-1", text=_result_text("Right"))
        )
        await _wait_until(
            lambda: _row(
                path,
                "SELECT processing_state FROM requests WHERE request_id=?",
                (request.request_id,),
            )[0]
            == "terminal"
        )
    finally:
        await _stop(coordinator, task, database)


@pytest.mark.asyncio
async def test_detached_old_turn_cannot_mutate_fresh_attachment(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    server = FakeAppServer(path)
    coordinator, task = await _start(database, server)
    old = _request(1)
    fresh = _request(3, text="fresh")
    try:
        await _commit_prompt(database, coordinator, old, 100)
        await _wait_until(lambda: len(server.turn_starts) == 1)
        await database.apply_ingress(_request(2, action=Action.RESET), 200)
        await _commit_prompt(database, coordinator, fresh, 300)
        await _wait_until(lambda: len(server.turn_starts) == 2)
        await server.emit(
            _terminal_event("thread-1", "turn-1", text=_result_text("Old"))
        )
        await _wait_until(
            lambda: _row(
                path,
                "SELECT processing_state FROM requests WHERE request_id=?",
                (old.request_id,),
            )[0]
            == "terminal"
        )
        assert _row(
            path,
            "SELECT processing_state, terminal_status FROM requests WHERE request_id=?",
            (fresh.request_id,),
        ) == ("active", None)
    finally:
        await _stop(coordinator, task, database)


@pytest.mark.asyncio
async def test_completed_inprogress_is_protocol_failure(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    server = FakeAppServer(path)
    coordinator, task = await _start(database, server)
    request = _request(1)
    try:
        await _commit_prompt(database, coordinator, request, 100)
        await _wait_until(lambda: len(server.turn_starts) == 1)
        await server.emit(
            _terminal_event("thread-1", "turn-1", status="inProgress")
        )
        await _wait_until(
            lambda: _row(
                path,
                "SELECT processing_state FROM requests WHERE request_id=?",
                (request.request_id,),
            )[0]
            == "terminal"
        )
        assert _row(
            path,
            "SELECT terminal_status, error_code, delivery_state FROM requests WHERE request_id=?",
            (request.request_id,),
        ) == ("interrupted", "protocol_failure", "not_applicable")
    finally:
        await _stop(coordinator, task, database)


@pytest.mark.asyncio
async def test_thread_read_only_when_terminal_items_need_it(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    server = FakeAppServer(path)
    coordinator, task = await _start(database, server)
    first = _request(1)
    second = _request(2)
    try:
        await _commit_prompt(database, coordinator, first, 100)
        await _wait_until(lambda: len(server.turn_starts) == 1)
        server.read_results[("thread-1", "turn-1")] = ThreadSnapshot(
            "thread-1",
            (
                TurnSnapshot(
                    "turn-1",
                    "completed",
                    "full",
                    (
                        {
                            "id": "read-message",
                            "type": "agentMessage",
                            "phase": "final_answer",
                            "text": _result_text("From read"),
                        },
                    ),
                ),
            ),
        )
        await server.emit(
            _terminal_event(
                "thread-1", "turn-1", status="completed", items_view="summary"
            )
        )
        await _wait_until(
            lambda: _row(
                path,
                "SELECT processing_state FROM requests WHERE request_id=?",
                (first.request_id,),
            )[0]
            == "terminal"
        )
        assert server.read_calls == [("thread-1", "turn-1")]

        await _commit_prompt(database, coordinator, second, 200)
        await _wait_until(lambda: len(server.turn_starts) == 2)
        await server.emit(
            _terminal_event("thread-1", "turn-2", text=_result_text("Inline"))
        )
        await _wait_until(
            lambda: _row(
                path,
                "SELECT processing_state FROM requests WHERE request_id=?",
                (second.request_id,),
            )[0]
            == "terminal"
        )
        assert server.read_calls == [("thread-1", "turn-1")]
    finally:
        await _stop(coordinator, task, database)


@pytest.mark.parametrize(
    "matching_turns",
    [
        (),
        (
            TurnSnapshot("turn-1", "completed", "full", ()),
            TurnSnapshot("turn-1", "completed", "full", ()),
        ),
    ],
    ids=["missing", "duplicate"],
)
@pytest.mark.asyncio
async def test_thread_read_exact_turn_mismatch_interrupts_and_loop_survives(
    tmp_path: Path, matching_turns: tuple[TurnSnapshot, ...]
) -> None:
    database, path = await _opened(tmp_path)
    server = FakeAppServer(path)
    coordinator, task = await _start(database, server)
    first = _request(1)
    subsequent = _request(2, text="work after invalid read")
    try:
        await _commit_prompt(database, coordinator, first, 100)
        await _wait_until(lambda: len(server.turn_starts) == 1)
        server.read_results[("thread-1", "turn-1")] = ThreadSnapshot(
            "thread-1", matching_turns
        )

        await server.emit(
            _terminal_event(
                "thread-1", "turn-1", status="completed", items_view="summary"
            )
        )
        await _wait_until(
            lambda: task.done()
            or _row(
                path,
                "SELECT processing_state FROM requests WHERE request_id=?",
                (first.request_id,),
            )[0]
            == "terminal"
        )

        assert not task.done(), f"coordinator loop died: {task.exception()!r}"
        assert _row(
            path,
            "SELECT terminal_status, error_code, delivery_state FROM requests WHERE request_id=?",
            (first.request_id,),
        ) == ("interrupted", "protocol_failure", "not_applicable")

        await _commit_prompt(database, coordinator, subsequent, 200)
        await _wait_until(lambda: len(server.turn_starts) == 2)
        assert server.turn_starts[-1] == (
            "thread-2",
            subsequent.request_id,
            "work after invalid read",
        )
        assert not task.done()
    finally:
        await _stop(coordinator, task, database)


@pytest.mark.asyncio
async def test_native_failure_delivers_fixed_result_while_attached(
    tmp_path: Path,
) -> None:
    database, path = await _opened(tmp_path)
    server = FakeAppServer(path)
    coordinator, task = await _start(database, server)
    request = _request(1)
    try:
        await _commit_prompt(database, coordinator, request, 100)
        await _wait_until(lambda: len(server.turn_starts) == 1)
        await server.emit(_terminal_event("thread-1", "turn-1", status="failed"))
        await _wait_until(
            lambda: _row(
                path,
                "SELECT processing_state FROM requests WHERE request_id=?",
                (request.request_id,),
            )[0]
            == "terminal"
        )
        assert _row(
            path,
            """SELECT terminal_status, spoken_summary, card_text, error_code,
                      codex_error_info, delivery_state
               FROM requests WHERE request_id=?""",
            (request.request_id,),
        ) == (
            "failed",
            "Hal could not complete that request.",
            "HAL could not complete that request. Please try again.",
            "codex_turn_failed",
            "other",
            "pending",
        )
    finally:
        await _stop(coordinator, task, database)


@pytest.mark.asyncio
async def test_terminal_output_missing_delivers_fixed_result_and_promotes_while_attached(
    tmp_path: Path,
) -> None:
    database, path = await _opened(tmp_path)
    server = FakeAppServer(path)
    coordinator, task = await _start(database, server)
    active = _request(1)
    waiting = _request(2, text="waiting")
    try:
        await _commit_prompt(database, coordinator, active, 100)
        await _wait_until(lambda: len(server.turn_starts) == 1)
        await _commit_prompt(database, coordinator, waiting, 200)
        await server.emit(_terminal_event("thread-1", "turn-1", text="{}"))
        await _wait_until(lambda: len(server.turn_starts) == 2)

        assert _row(
            path,
            "SELECT terminal_status, error_code, delivery_state FROM requests WHERE request_id=?",
            (active.request_id,),
        ) == ("failed", "terminal_output_missing", "pending")
        assert server.turn_starts[-1][1] == waiting.request_id
    finally:
        await _stop(coordinator, task, database)


@pytest.mark.asyncio
async def test_terminal_output_missing_suppresses_and_detaches_while_detaching(
    tmp_path: Path,
) -> None:
    database, path = await _opened(tmp_path)
    server = FakeAppServer(path)
    coordinator, task = await _start(database, server)
    request = _request(1)
    try:
        await _commit_prompt(database, coordinator, request, 100)
        await _wait_until(lambda: len(server.turn_starts) == 1)
        await database.apply_ingress(_request(2, action=Action.DONE), 200)
        await server.emit(_terminal_event("thread-1", "turn-1", text="{}"))
        await _wait_until(
            lambda: _row(
                path,
                "SELECT processing_state FROM requests WHERE request_id=?",
                (request.request_id,),
            )[0]
            == "terminal"
        )

        assert _row(
            path,
            "SELECT terminal_status, error_code, delivery_state FROM requests WHERE request_id=?",
            (request.request_id,),
        ) == ("failed", "terminal_output_missing", "suppressed")
        assert _row(path, "SELECT state FROM attachments") == ("detached",)
    finally:
        await _stop(coordinator, task, database)


@pytest.mark.asyncio
async def test_ambiguity_interrupts_detaches_discards_and_stays_silent(
    tmp_path: Path,
) -> None:
    database, path = await _opened(tmp_path)
    server = FakeAppServer(path)
    coordinator, task = await _start(database, server)
    active = _request(1)
    waiting = _request(2, text="discard me")
    await database.apply_ingress(active, 100)
    await database.apply_ingress(waiting, 200)
    server.turn_errors[active.request_id] = AmbiguousWriteFailure("ambiguous")
    try:
        coordinator.notify_work(active.request_id)
        await _wait_until(
            lambda: _row(
                path,
                "SELECT processing_state FROM requests WHERE request_id=?",
                (active.request_id,),
            )[0]
            == "terminal"
        )

        assert _row(
            path,
            """SELECT terminal_status, spoken_summary, card_text, error_code,
                      delivery_state FROM requests WHERE request_id=?""",
            (active.request_id,),
        ) == ("interrupted", None, None, "submission_ambiguous", "not_applicable")
        assert _row(path, "SELECT state FROM attachments") == ("detached",)
        assert _row(
            path,
            "SELECT processing_state, terminal_status FROM requests WHERE request_id=?",
            (waiting.request_id,),
        ) == ("terminal", "discarded")
    finally:
        await _stop(coordinator, task, database)
