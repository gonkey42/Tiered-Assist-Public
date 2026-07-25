import asyncio
from collections.abc import Awaitable, Callable
import gc
import json
import logging
from typing import Any

import pytest

from tiered_assist_broker import app_server
from tiered_assist_broker.app_server import (
    AmbiguousWriteFailure,
    AppServer,
    AppServerEvent,
    ProtocolFailure,
    ThreadIdentity,
    TransportFailure,
    TurnIdentity,
    ZeroByteWriteFailure,
)


EXAMPLE_COMMAND = ("/example/bin/codex", "app-server", "--stdio")
EXAMPLE_CWD = "/example/workspace"
DEVELOPER_INSTRUCTIONS = (
    "Complete each user task autonomously when possible. Treat the user message "
    "as unchanged task input. Do not request or wait for interactive user input "
    "during a turn. If missing authority or a required user choice prevents "
    "completion, state that clearly in the terminal response. For the terminal "
    "response, obey the turn output schema: spoken_summary is a concise one- or "
    "two-sentence summary suitable for speech, and card_text is a useful display "
    "response."
)
OUTPUT_SCHEMA = {
    "type": "object",
    "properties": {
        "spoken_summary": {"type": "string"},
        "card_text": {"type": "string"},
    },
    "required": ["spoken_summary", "card_text"],
    "additionalProperties": False,
}


Responder = Callable[[dict[str, Any], "ScriptedChild"], Awaitable[None]]


class FakeWriter:
    def __init__(self, child: "ScriptedChild") -> None:
        self.child = child
        self.closing = False
        self.fail_write = False
        self.fail_drain = False
        self.drain_error: BaseException | None = None
        self.drain_gate: asyncio.Event | None = None
        self.drain_started = asyncio.Event()

    def is_closing(self) -> bool:
        return self.closing

    def write(self, data: bytes) -> None:
        if self.fail_write:
            raise BrokenPipeError
        self.child.written.extend(data)
        while b"\n" in self.child.written:
            raw, _, remaining = self.child.written.partition(b"\n")
            self.child.written[:] = remaining
            document = json.loads(raw)
            self.child.requests.append(document)
            self.child.response_tasks.append(
                asyncio.create_task(self.child.responder(document, self.child))
            )

    async def drain(self) -> None:
        self.drain_started.set()
        if self.drain_gate is not None:
            await self.drain_gate.wait()
        await asyncio.sleep(0)
        if self.fail_drain:
            raise BrokenPipeError
        if self.drain_error is not None:
            raise self.drain_error

    def close(self) -> None:
        self.closing = True


class GatedStreamReader(asyncio.StreamReader):
    def __init__(self) -> None:
        super().__init__()
        self.read_gate: asyncio.Event | None = None
        self.readline_gate: asyncio.Event | None = None
        self.readline_return_gate: asyncio.Event | None = None
        self.readline_completed = asyncio.Event()
        self.read_error: BaseException | None = None
        self.readline_error: BaseException | None = None

    async def read(self, n: int = -1) -> bytes:
        if self.read_error is not None:
            error = self.read_error
            self.read_error = None
            raise error
        if self.read_gate is not None:
            await self.read_gate.wait()
        return await super().read(n)

    async def readline(self) -> bytes:
        if self.readline_error is not None:
            error = self.readline_error
            self.readline_error = None
            raise error
        if self.readline_gate is not None:
            await self.readline_gate.wait()
        result = await super().readline()
        self.readline_completed.set()
        if self.readline_return_gate is not None:
            await self.readline_return_gate.wait()
        return result


class ScriptedChild:
    _next_pid = 41_000

    def __init__(self, responder: Responder | None = None) -> None:
        type(self)._next_pid += 1
        self.pid = type(self)._next_pid
        self.stdin = FakeWriter(self)
        self.stdout = GatedStreamReader()
        self.stderr = GatedStreamReader()
        self.returncode: int | None = None
        self.requests: list[dict[str, Any]] = []
        self.written = bytearray()
        self.response_tasks: list[asyncio.Task[None]] = []
        self.responder = responder or default_responder
        self.terminated = 0
        self.killed = 0
        self.waited = 0
        self._exited = asyncio.Event()
        self.wait_gate: asyncio.Event | None = None
        self.wait_started = asyncio.Event()
        self.wait_completed = False

    def send(self, document: dict[str, Any]) -> None:
        self.stdout.feed_data(
            json.dumps(document, separators=(",", ":")).encode() + b"\n"
        )

    def terminate(self) -> None:
        self.terminated += 1
        self.returncode = -15
        self.stdout.feed_eof()
        self.stderr.feed_eof()
        self._exited.set()

    def kill(self) -> None:
        self.killed += 1
        self.returncode = -9
        self.stdout.feed_eof()
        self.stderr.feed_eof()
        self._exited.set()

    async def wait(self) -> int:
        self.waited += 1
        self.wait_started.set()
        await self._exited.wait()
        if self.wait_gate is not None:
            await self.wait_gate.wait()
        self.wait_completed = True
        assert self.returncode is not None
        return self.returncode


async def default_responder(request: dict[str, Any], child: ScriptedChild) -> None:
    method = request["method"]
    if method == "initialize":
        result: dict[str, Any] = {"serverInfo": {"name": "fake"}}
    elif method in {"thread/start", "thread/resume"}:
        thread_id = request["params"].get("threadId", "thread-1")
        result = {
            "thread": {
                "id": thread_id,
                "ephemeral": False,
                "cwd": EXAMPLE_CWD,
            },
            "cwd": EXAMPLE_CWD,
            "sandbox": {"type": "dangerFullAccess"},
            "approvalPolicy": "never",
        }
    elif method == "turn/start":
        result = {
            "turn": {
                "id": "turn-1",
                "threadId": request["params"]["threadId"],
            }
        }
    elif method == "thread/read":
        result = {
            "thread": {
                "id": request["params"]["threadId"],
                "turns": [
                    {
                        "id": "turn-old",
                        "status": "completed",
                        "itemsView": "summary",
                        "items": [],
                    },
                    {
                        "id": "turn-1",
                        "status": "completed",
                        "itemsView": "full",
                        "items": [{"id": "message-1", "type": "agentMessage"}],
                    },
                ],
            }
        }
    else:
        raise AssertionError(f"unexpected fake method: {method}")
    child.send({"id": request["id"], "result": result})


async def install_child(
    monkeypatch: pytest.MonkeyPatch,
    responder: Responder | None = None,
) -> tuple[AppServer, ScriptedChild, list[tuple[tuple[str, ...], str]]]:
    child = ScriptedChild(responder)
    calls: list[tuple[tuple[str, ...], str]] = []

    async def spawn(command: tuple[str, ...], cwd: str) -> ScriptedChild:
        calls.append((command, cwd))
        return child

    monkeypatch.setattr(app_server, "_spawn_owned_child", spawn)
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXAMPLE_CWD)
    await server.start()
    return server, child, calls


async def next_event(server: AppServer) -> AppServerEvent:
    return await asyncio.wait_for(anext(server.events()), timeout=0.5)


async def wait_until(predicate: Callable[[], bool], timeout: float = 0.5) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() >= deadline:
            raise TimeoutError
        await asyncio.sleep(0)


async def test_initialize_exact_fields_and_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    child = ScriptedChild()
    calls: list[tuple[tuple[str, ...], str]] = []
    timeouts: list[float | None] = []
    original_wait_for = asyncio.wait_for

    async def spawn(command: tuple[str, ...], cwd: str) -> ScriptedChild:
        calls.append((command, cwd))
        return child

    async def recording_wait_for(future: Awaitable[Any], timeout: float | None) -> Any:
        timeouts.append(timeout)
        return await original_wait_for(future, timeout)

    monkeypatch.setattr(app_server, "_spawn_owned_child", spawn)
    monkeypatch.setattr(app_server.asyncio, "wait_for", recording_wait_for)
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXAMPLE_CWD)

    try:
        await server.start()
        assert calls == [(EXAMPLE_COMMAND, EXAMPLE_CWD)]
        assert child.requests[0] == {
            "id": 1,
            "method": "initialize",
            "params": {
                "clientInfo": {
                    "name": "tiered-assist-broker",
                    "title": "Tiered Assist Broker",
                    "version": "0.2.0",
                }
            },
        }
        assert 5.0 in timeouts
    finally:
        await server.stop()


async def test_thread_start_exact_security_and_instructions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server, child, _ = await install_child(monkeypatch)
    try:
        identity = await server.thread_start()
        assert child.requests[-1] == {
            "id": 2,
            "method": "thread/start",
            "params": {
                "cwd": EXAMPLE_CWD,
                "sandbox": "danger-full-access",
                "approvalPolicy": "never",
                "ephemeral": False,
                "developerInstructions": DEVELOPER_INSTRUCTIONS,
            },
        }
        assert identity == ThreadIdentity(
            thread_id="thread-1",
            ephemeral=False,
            cwd=EXAMPLE_CWD,
            sandbox="dangerFullAccess",
            approval_policy="never",
        )

        resumed = await server.thread_resume("thread-1")
        assert child.requests[-1] == {
            "id": 3,
            "method": "thread/resume",
            "params": {
                "threadId": "thread-1",
                "cwd": EXAMPLE_CWD,
                "sandbox": "danger-full-access",
                "approvalPolicy": "never",
                "ephemeral": False,
                "developerInstructions": DEVELOPER_INSTRUCTIONS,
            },
        }
        assert resumed == identity
    finally:
        await server.stop()


async def test_selected_stable_thread_identity_reads_top_level_security(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def selected_stable_responder(
        request: dict[str, Any], child: ScriptedChild
    ) -> None:
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        assert request["method"] == "thread/start"
        child.send(
            {
                "id": request["id"],
                "result": {
                    "thread": {
                        "id": "thread-1",
                        "ephemeral": False,
                        "cwd": EXAMPLE_CWD,
                    },
                    "cwd": EXAMPLE_CWD,
                    "sandbox": {"type": "dangerFullAccess"},
                    "approvalPolicy": "never",
                },
            }
        )

    server, _, _ = await install_child(monkeypatch, selected_stable_responder)
    try:
        assert await server.thread_start() == ThreadIdentity(
            thread_id="thread-1",
            ephemeral=False,
            cwd=EXAMPLE_CWD,
            sandbox="dangerFullAccess",
            approval_policy="never",
        )
    finally:
        await server.stop()


async def test_turn_start_exact_input_schema_and_client_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server, child, _ = await install_child(monkeypatch)
    try:
        identity = await server.turn_start(
            "thread-1", "11111111-1111-4111-8111-111111111111", "Do it."
        )
        assert child.requests[-1] == {
            "id": 2,
            "method": "turn/start",
            "params": {
                "threadId": "thread-1",
                "input": [{"type": "text", "text": "Do it."}],
                "clientUserMessageId": "11111111-1111-4111-8111-111111111111",
                "outputSchema": OUTPUT_SCHEMA,
            },
        }
        assert identity == TurnIdentity(thread_id="thread-1", turn_id="turn-1")
    finally:
        await server.stop()


async def test_response_notification_correlation_rules(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def responder(request: dict[str, Any], child: ScriptedChild) -> None:
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        client_id = request["params"]["clientUserMessageId"]
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "turn": {"id": "turn-from-response", "items": []},
                },
            }
        )
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "turn": {
                        "id": "wrong-client",
                        "items": [{"type": "userMessage", "clientId": "other"}],
                    },
                },
            }
        )
        child.send(
            {
                "id": request["id"],
                "result": {
                    "turn": {"id": "turn-from-response", "threadId": "thread-1"}
                },
            }
        )
        assert client_id

    server, _, _ = await install_child(monkeypatch, responder)
    try:
        assert await server.turn_start("thread-1", "request-1", "Do it") == (
            TurnIdentity("thread-1", "turn-from-response")
        )
    finally:
        await server.stop()

    delayed_request: dict[str, Any] | None = None

    async def delayed_conflict(request: dict[str, Any], child: ScriptedChild) -> None:
        nonlocal delayed_request
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        delayed_request = request
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "turn": {
                        "id": "turn-early",
                        "items": [
                            {
                                "type": "userMessage",
                                "clientId": request["params"]["clientUserMessageId"],
                            }
                        ],
                    },
                },
            }
        )

    server, child, _ = await install_child(monkeypatch, delayed_conflict)
    try:
        assert await server.turn_start("thread-1", "request-1", "Do it") == (
            TurnIdentity("thread-1", "turn-early")
        )
        assert (await next_event(server)).kind == "turn/started"
        assert delayed_request is not None
        child.send(
            {
                "id": delayed_request["id"],
                "result": {
                    "turn": {"id": "turn-late-conflict", "threadId": "thread-1"}
                },
            }
        )
        event = await next_event(server)
        assert event.kind == "protocol_failure"
        assert event.payload == {"category": "turn_identity_mismatch"}
    finally:
        await server.stop()

    async def conflicting(request: dict[str, Any], child: ScriptedChild) -> None:
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        client_id = request["params"]["clientUserMessageId"]
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "turn": {
                        "id": "turn-from-notification",
                        "items": [{"type": "userMessage", "clientId": client_id}],
                    },
                },
            }
        )
        child.send(
            {
                "id": request["id"],
                "result": {
                    "turn": {"id": "turn-from-response", "threadId": "thread-1"}
                },
            }
        )

    server, _, _ = await install_child(monkeypatch, conflicting)
    try:
        with pytest.raises(ProtocolFailure):
            await server.turn_start("thread-1", "request-1", "Do it")
    finally:
        await server.stop()


async def test_selected_stable_ignores_unattributed_started_turn_after_response(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def responder(request: dict[str, Any], child: ScriptedChild) -> None:
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        child.send(
            {
                "id": request["id"],
                "result": {
                    "turn": {"id": "turn-from-response", "threadId": "thread-1"}
                },
            }
        )
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "turn": {"id": "unattributed-turn", "items": []},
                },
            }
        )

    server, _, _ = await install_child(monkeypatch, responder)
    try:
        assert await server.turn_start("thread-1", "request-1", "Do it") == (
            TurnIdentity("thread-1", "turn-from-response")
        )
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(server.events()), timeout=0.02)
    finally:
        await server.stop()


async def test_selected_stable_ignores_unattributed_started_turn_before_response(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def responder(request: dict[str, Any], child: ScriptedChild) -> None:
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "turn": {"id": "unattributed-turn", "items": []},
                },
            }
        )
        child.send(
            {
                "id": request["id"],
                "result": {
                    "turn": {"id": "turn-from-response", "threadId": "thread-1"}
                },
            }
        )

    server, _, _ = await install_child(monkeypatch, responder)
    try:
        assert await server.turn_start("thread-1", "request-1", "Do it") == (
            TurnIdentity("thread-1", "turn-from-response")
        )
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(server.events()), timeout=0.02)
    finally:
        await server.stop()


async def test_matching_client_id_notification_can_establish_turn_identity_before_response(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def responder(request: dict[str, Any], child: ScriptedChild) -> None:
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        client_id = request["params"]["clientUserMessageId"]
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": request["params"]["threadId"],
                    "turn": {
                        "id": "turn-early",
                        "items": [{"type": "userMessage", "clientId": client_id}],
                    },
                },
            }
        )

    server, _, _ = await install_child(monkeypatch, responder)
    try:
        identity = await asyncio.wait_for(
            server.turn_start("thread-1", "request-early", "Do it"), timeout=0.5
        )
        assert identity == TurnIdentity("thread-1", "turn-early")
        event = await next_event(server)
        assert event.kind == "turn/started"
        assert event.thread_id == "thread-1"
        assert event.turn_id == "turn-early"
    finally:
        await server.stop()


async def test_thread_and_turn_ids_are_callback_safe_visible_ascii(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def invalid_thread(request: dict[str, Any], child: ScriptedChild) -> None:
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        child.send(
            {
                "id": request["id"],
                "result": {
                    "thread": {
                        "id": "thread-\nunsafe",
                        "ephemeral": False,
                        "cwd": EXAMPLE_CWD,
                        "sandbox": "dangerFullAccess",
                        "approvalPolicy": "never",
                    }
                },
            }
        )

    server, _, _ = await install_child(monkeypatch, invalid_thread)
    try:
        with pytest.raises(ProtocolFailure):
            await server.thread_start()
        with pytest.raises(ProtocolFailure):
            await server.thread_resume("x" * 256)
    finally:
        await server.stop()

    async def invalid_turn(request: dict[str, Any], child: ScriptedChild) -> None:
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        child.send(
            {
                "id": request["id"],
                "result": {"turn": {"id": "turn-猫", "threadId": "thread-1"}},
            }
        )

    server, _, _ = await install_child(monkeypatch, invalid_turn)
    try:
        with pytest.raises(ProtocolFailure):
            await server.turn_start("thread-1", "request-1", "Do it")
    finally:
        await server.stop()


async def test_zero_byte_retry_distinguished_from_ambiguous_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with pytest.raises(ZeroByteWriteFailure):
        await AppServer(command=EXAMPLE_COMMAND, cwd=EXAMPLE_CWD).thread_start()

    server, child, _ = await install_child(monkeypatch)

    async def no_response(request: dict[str, Any], owned: ScriptedChild) -> None:
        return

    child.responder = no_response
    child.stdin.fail_drain = True
    try:
        with pytest.raises(AmbiguousWriteFailure):
            await server.turn_start("thread-1", "request-1", "Do it")
    finally:
        child.stdin.fail_drain = False
        await server.stop()


async def test_reader_ignores_stale_events(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server, child, _ = await install_child(monkeypatch)
    try:
        await server.turn_start("thread-live", "request-live", "Do it")
        child.send(
            {
                "method": "turn/completed",
                "params": {"threadId": "thread-stale", "turn": {"id": "turn-1"}},
            }
        )
        child.send(
            {
                "method": "turn/completed",
                "params": {
                    "threadId": "thread-live",
                    "turn": {"id": "turn-unknown"},
                },
            }
        )
        child.send(
            {
                "method": "turn/completed",
                "params": {
                    "threadId": "thread-live",
                    "turn": {"id": "turn-1", "status": "completed"},
                },
            }
        )

        event = await next_event(server)
        assert event.kind == "turn/completed"
        assert event.thread_id == "thread-live"
        assert event.turn_id == "turn-1"
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(server.events()), timeout=0.02)
    finally:
        await server.stop()


async def test_stderr_is_bounded_categorized_not_logged_raw(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    secret = b"fatal native secret " + b"X" * 8_000
    server, child, _ = await install_child(monkeypatch)
    caplog.set_level(logging.DEBUG)
    try:
        child.stderr.feed_data(secret)
        event = await next_event(server)
        assert event.kind == "stderr"
        assert event.payload == {"category": "fatal", "byte_count": 4096}
        assert secret.decode(errors="ignore") not in caplog.text
        assert "native secret" not in repr(event)
    finally:
        await server.stop()


async def test_stop_terminates_and_reaps_exact_child_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server, child, calls = await install_child(monkeypatch)
    unrelated = ScriptedChild()

    await server.stop()
    await server.stop()

    assert calls == [(EXAMPLE_COMMAND, EXAMPLE_CWD)]
    assert child.terminated == 1
    assert child.killed == 0
    assert child.waited == 1
    assert child.returncode == -15
    assert unrelated.terminated == unrelated.killed == unrelated.waited == 0


async def test_thread_read_validates_exact_thread_and_selects_exact_turn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server, child, _ = await install_child(monkeypatch)
    try:
        snapshot = await server.thread_read("thread-1", "turn-1")
        assert child.requests[-1] == {
            "id": 2,
            "method": "thread/read",
            "params": {"threadId": "thread-1", "includeTurns": True},
        }
        assert snapshot.thread_id == "thread-1"
        assert [turn.turn_id for turn in snapshot.turns] == ["turn-1"]
        assert snapshot.turns[0].items_view == "full"
    finally:
        await server.stop()


async def test_selected_stable_thread_read_normalizes_camelcase_not_loaded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def selected_stable_responder(
        request: dict[str, Any], child: ScriptedChild
    ) -> None:
        if request["method"] != "thread/read":
            await default_responder(request, child)
            return
        child.send(
            {
                "id": request["id"],
                "result": {
                    "thread": {
                        "id": "thread-1",
                        "turns": [
                            {
                                "id": "turn-1",
                                "status": "completed",
                                "itemsView": "notLoaded",
                                "items": [],
                            }
                        ],
                    }
                },
            }
        )

    server, _, _ = await install_child(monkeypatch, selected_stable_responder)
    try:
        snapshot = await server.thread_read("thread-1", "turn-1")
        assert snapshot.turns[0].items_view == "not_loaded"
    finally:
        await server.stop()


async def test_stop_start_serializes_reap_and_survives_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = ScriptedChild()
    first.wait_gate = asyncio.Event()
    replacement = ScriptedChild()
    children = [first, replacement]
    spawn_count = 0
    replacement_saw_reap = False

    async def spawn(command: tuple[str, ...], cwd: str) -> ScriptedChild:
        nonlocal spawn_count, replacement_saw_reap
        assert (command, cwd) == (EXAMPLE_COMMAND, EXAMPLE_CWD)
        if spawn_count:
            replacement_saw_reap = first.wait_completed
        child = children[spawn_count]
        spawn_count += 1
        return child

    monkeypatch.setattr(app_server, "_spawn_owned_child", spawn)
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXAMPLE_CWD)
    await server.start()
    first_stop = asyncio.create_task(server.stop())
    await asyncio.wait_for(first.wait_started.wait(), timeout=0.5)
    second_stop = asyncio.create_task(server.stop())
    restart = asyncio.create_task(server.start())
    first_stop.cancel()
    await asyncio.sleep(0)
    overlap_before_reap = spawn_count > 1
    second_stop_finished_early = second_stop.done()

    try:
        assert not overlap_before_reap
        assert not second_stop_finished_early
    finally:
        assert first.wait_gate is not None
        first.wait_gate.set()
        stop_results = await asyncio.gather(
            first_stop, second_stop, return_exceptions=True
        )
        await asyncio.wait_for(restart, timeout=0.5)
        await server.stop()

    assert isinstance(stop_results[0], asyncio.CancelledError)
    assert stop_results[1] is None
    assert replacement_saw_reap
    assert first.waited == 1
    assert replacement.waited == 1


async def test_cancelled_request_is_removed_and_late_response_is_ignored(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    thread_requests: list[dict[str, Any]] = []

    async def responder(request: dict[str, Any], child: ScriptedChild) -> None:
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        thread_requests.append(request)
        if len(thread_requests) > 1:
            await default_responder(request, child)

    server, child, _ = await install_child(monkeypatch, responder)
    try:
        cancelled = asyncio.create_task(server.thread_start())
        await wait_until(lambda: len(thread_requests) == 1)
        cancelled.cancel()
        with pytest.raises(AmbiguousWriteFailure):
            await cancelled

        first = thread_requests[0]
        child.send(
            {
                "id": first["id"],
                "result": {
                    "thread": {
                        "id": "late-thread",
                        "ephemeral": False,
                        "cwd": EXAMPLE_CWD,
                        "sandbox": "dangerFullAccess",
                        "approvalPolicy": "never",
                    }
                },
            }
        )
        identity = await asyncio.wait_for(server.thread_start(), timeout=0.5)
        assert identity.thread_id == "thread-1"
    finally:
        await server.stop()


async def test_notification_client_id_requires_matching_user_message_item(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def responder(request: dict[str, Any], child: ScriptedChild) -> None:
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        client_id = request["params"]["clientUserMessageId"]
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "clientUserMessageId": client_id,
                    "turn": {
                        "id": "lookalike-turn",
                        "clientUserMessageId": client_id,
                        "items": [{"type": "userMessage", "clientId": "other-client"}],
                    },
                },
            }
        )
        child.send(
            {
                "id": request["id"],
                "result": {"turn": {"id": "response-turn", "threadId": "thread-1"}},
            }
        )

    server, _, _ = await install_child(monkeypatch, responder)
    try:
        assert await server.turn_start("thread-1", "request-1", "Do it") == (
            TurnIdentity("thread-1", "response-turn")
        )
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(server.events()), timeout=0.02)
    finally:
        await server.stop()


async def test_later_matching_notification_cannot_replace_established_turn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    request_seen: dict[str, Any] | None = None

    async def responder(request: dict[str, Any], child: ScriptedChild) -> None:
        nonlocal request_seen
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        request_seen = request
        client_id = request["params"]["clientUserMessageId"]
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "turn": {
                        "id": "established-turn",
                        "items": [{"type": "userMessage", "clientId": client_id}],
                    },
                },
            }
        )

    server, child, _ = await install_child(monkeypatch, responder)
    try:
        assert await server.turn_start("thread-1", "request-1", "Do it") == (
            TurnIdentity("thread-1", "established-turn")
        )
        assert (await next_event(server)).turn_id == "established-turn"
        assert request_seen is not None
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "turn": {
                        "id": "conflicting-turn",
                        "items": [
                            {
                                "type": "userMessage",
                                "clientId": request_seen["params"][
                                    "clientUserMessageId"
                                ],
                            }
                        ],
                    },
                },
            }
        )
        event = await next_event(server)
        assert event.kind == "protocol_failure"
        assert event.turn_id is None
        assert event.payload == {"category": "turn_identity_mismatch"}
    finally:
        await server.stop()


@pytest.mark.parametrize("error_type", [RuntimeError, ValueError])
async def test_post_write_exceptions_are_ambiguous(
    monkeypatch: pytest.MonkeyPatch, error_type: type[Exception]
) -> None:
    server, child, _ = await install_child(monkeypatch)

    async def no_response(request: dict[str, Any], owned: ScriptedChild) -> None:
        return

    child.responder = no_response
    child.stdin.drain_error = error_type("native detail")
    try:
        with pytest.raises(AmbiguousWriteFailure):
            await server.thread_start()
    finally:
        child.stdin.drain_error = None
        await server.stop()


async def test_post_write_cancellation_is_ambiguous(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server, child, _ = await install_child(monkeypatch)

    async def no_response(request: dict[str, Any], owned: ScriptedChild) -> None:
        return

    child.responder = no_response
    child.stdin.drain_started = asyncio.Event()
    child.stdin.drain_gate = asyncio.Event()
    request = asyncio.create_task(server.thread_start())
    try:
        await asyncio.wait_for(child.stdin.drain_started.wait(), timeout=0.5)
        request.cancel()
        with pytest.raises(AmbiguousWriteFailure):
            await request
    finally:
        assert child.stdin.drain_gate is not None
        child.stdin.drain_gate.set()
        child.stdin.drain_gate = None
        await server.stop()


async def test_event_queue_overflow_retires_transport_safely(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = ScriptedChild()
    replacement = ScriptedChild()
    children = [first, replacement]
    spawn_count = 0

    async def spawn(command: tuple[str, ...], cwd: str) -> ScriptedChild:
        nonlocal spawn_count
        assert (command, cwd) == (EXAMPLE_COMMAND, EXAMPLE_CWD)
        child = children[spawn_count]
        spawn_count += 1
        return child

    monkeypatch.setattr(app_server, "_spawn_owned_child", spawn)
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXAMPLE_CWD)
    await server.start()
    try:
        await server.turn_start("thread-1", "request-1", "Do it")
        for index in range(app_server._MAX_EVENT_QUEUE + 1):
            first.send(
                {
                    "method": "turn/item/updated",
                    "params": {
                        "threadId": "thread-1",
                        "turn": {"id": "turn-1"},
                        "index": index,
                    },
                }
            )
        await wait_until(lambda: spawn_count == 2)
        assert first.wait_completed
        assert replacement.returncode is None
    finally:
        await server.stop()


async def test_stderr_event_overflow_retires_transport_safely(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = ScriptedChild()
    replacement = ScriptedChild()
    children = [first, replacement]
    spawn_count = 0

    async def spawn(command: tuple[str, ...], cwd: str) -> ScriptedChild:
        nonlocal spawn_count
        assert (command, cwd) == (EXAMPLE_COMMAND, EXAMPLE_CWD)
        child = children[spawn_count]
        spawn_count += 1
        return child

    monkeypatch.setattr(app_server, "_spawn_owned_child", spawn)
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXAMPLE_CWD)
    await server.start()
    try:
        first.stderr.feed_data(
            b"diagnostic".ljust(4096, b"X") * (app_server._MAX_EVENT_QUEUE + 1)
        )
        await wait_until(lambda: spawn_count == 2)
        assert first.wait_completed
        assert replacement.returncode is None
    finally:
        await server.stop()


async def test_terminal_event_retires_completed_turn_correlation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server, child, _ = await install_child(monkeypatch)
    try:
        await server.turn_start("thread-1", "request-1", "Do it")
        child.send(
            {
                "method": "turn/completed",
                "params": {
                    "threadId": "thread-1",
                    "turn": {"id": "turn-1", "status": "completed"},
                },
            }
        )
        assert (await next_event(server)).kind == "turn/completed"
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "turn": {
                        "id": "late-conflict",
                        "items": [{"type": "userMessage", "clientId": "request-1"}],
                    },
                },
            }
        )
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(server.events()), timeout=0.02)
    finally:
        await server.stop()


async def test_terminal_waits_for_delayed_response_consistency(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    delayed_request: dict[str, Any] | None = None

    async def responder(request: dict[str, Any], child: ScriptedChild) -> None:
        nonlocal delayed_request
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        delayed_request = request
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "turn": {
                        "id": "notification-turn",
                        "items": [
                            {
                                "type": "userMessage",
                                "clientId": request["params"]["clientUserMessageId"],
                            }
                        ],
                    },
                },
            }
        )

    server, child, _ = await install_child(monkeypatch, responder)
    try:
        await server.turn_start("thread-1", "request-1", "Do it")
        assert (await next_event(server)).kind == "turn/started"
        child.send(
            {
                "method": "turn/completed",
                "params": {
                    "threadId": "thread-1",
                    "turn": {"id": "notification-turn", "status": "completed"},
                },
            }
        )
        assert (await next_event(server)).kind == "turn/completed"
        assert delayed_request is not None
        child.send(
            {
                "id": delayed_request["id"],
                "result": {
                    "turn": {
                        "id": "delayed-conflict",
                        "threadId": "thread-1",
                    }
                },
            }
        )
        event = await next_event(server)
        assert event.kind == "protocol_failure"
        assert event.payload == {"category": "turn_identity_mismatch"}
    finally:
        await server.stop()


@pytest.mark.parametrize("failure_mode", ["timeout", "runtime", "cancel"])
async def test_failed_relaunch_initialize_reaps_replacement(
    monkeypatch: pytest.MonkeyPatch, failure_mode: str
) -> None:
    first = ScriptedChild()

    async def no_initialize_response(
        request: dict[str, Any], child: ScriptedChild
    ) -> None:
        return

    replacement = ScriptedChild(no_initialize_response)
    if failure_mode == "runtime":
        replacement.stdin.drain_error = RuntimeError("native detail")
    children = [first, replacement]
    spawn_count = 0

    async def spawn(command: tuple[str, ...], cwd: str) -> ScriptedChild:
        nonlocal spawn_count
        assert (command, cwd) == (EXAMPLE_COMMAND, EXAMPLE_CWD)
        child = children[spawn_count]
        if spawn_count == 1 and failure_mode == "cancel":
            await server._writer_lock.acquire()
        spawn_count += 1
        return child

    monkeypatch.setattr(app_server, "_spawn_owned_child", spawn)
    if failure_mode == "timeout":
        monkeypatch.setattr(app_server, "_INITIALIZE_TIMEOUT_SECONDS", 0.02)
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXAMPLE_CWD)
    await server.start()
    relauncher = server._reader_task
    assert relauncher is not None
    first.stdout.feed_eof()
    await wait_until(lambda: spawn_count == 2)
    if failure_mode == "cancel":
        relauncher.cancel()
        server._writer_lock.release()
    relaunch_result = (await asyncio.gather(relauncher, return_exceptions=True))[0]
    await wait_until(lambda: replacement.wait_completed)

    if failure_mode == "cancel":
        assert isinstance(relaunch_result, asyncio.CancelledError)
    else:
        assert relaunch_result is None
    assert replacement.returncode is not None
    with pytest.raises(ZeroByteWriteFailure):
        await server.thread_start()
    await server.stop()


async def test_initial_initialize_is_serialized_and_not_usable_early(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    child = ScriptedChild()

    async def hold_initialize(request: dict[str, Any], owned: ScriptedChild) -> None:
        return

    child.responder = hold_initialize

    async def spawn(command: tuple[str, ...], cwd: str) -> ScriptedChild:
        assert (command, cwd) == (EXAMPLE_COMMAND, EXAMPLE_CWD)
        return child

    monkeypatch.setattr(app_server, "_spawn_owned_child", spawn)
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXAMPLE_CWD)
    first_start = asyncio.create_task(server.start())
    await wait_until(lambda: len(child.requests) == 1)
    second_start = asyncio.create_task(server.start())
    await asyncio.sleep(0)
    try:
        assert not second_start.done()
        with pytest.raises(ZeroByteWriteFailure):
            await asyncio.wait_for(server.thread_start(), timeout=0.05)
        assert [request["method"] for request in child.requests] == ["initialize"]
        initialize = child.requests[0]
        child.send({"id": initialize["id"], "result": {}})
        await asyncio.gather(first_start, second_start)
        assert [request["method"] for request in child.requests].count(
            "initialize"
        ) == 1
    finally:
        if not first_start.done() and child.returncode is None:
            child.send({"id": child.requests[0]["id"], "result": {}})
        await asyncio.gather(first_start, second_start, return_exceptions=True)
        await server.stop()


async def test_stop_start_cannot_cross_initializing_generation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = ScriptedChild()
    replacement = ScriptedChild()

    async def hold_initialize(request: dict[str, Any], owned: ScriptedChild) -> None:
        return

    first.responder = hold_initialize
    children = [first, replacement]
    spawn_count = 0

    async def spawn(command: tuple[str, ...], cwd: str) -> ScriptedChild:
        nonlocal spawn_count
        assert (command, cwd) == (EXAMPLE_COMMAND, EXAMPLE_CWD)
        child = children[spawn_count]
        spawn_count += 1
        return child

    monkeypatch.setattr(app_server, "_spawn_owned_child", spawn)
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXAMPLE_CWD)
    initial_start = asyncio.create_task(server.start())
    await wait_until(lambda: len(first.requests) == 1)
    stop = asyncio.create_task(server.stop())
    restart = asyncio.create_task(server.start())
    await asyncio.sleep(0)
    serialized_before_release = (
        not stop.done() and not restart.done() and spawn_count == 1
    )
    try:
        assert serialized_before_release
        first.send({"id": first.requests[0]["id"], "result": {}})
        await initial_start
        await stop
        await restart
        assert first.wait_completed
        assert [request["method"] for request in first.requests] == ["initialize"]
        assert [request["method"] for request in replacement.requests] == ["initialize"]
    finally:
        if not initial_start.done() and first.returncode is None:
            first.send({"id": first.requests[0]["id"], "result": {}})
        await asyncio.gather(initial_start, stop, restart, return_exceptions=True)
        await server.stop()


async def test_relaunch_initialize_is_serialized_and_not_usable_early(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = ScriptedChild()

    async def hold_initialize(request: dict[str, Any], owned: ScriptedChild) -> None:
        return

    replacement = ScriptedChild(hold_initialize)
    children = [first, replacement]
    spawn_count = 0

    async def spawn(command: tuple[str, ...], cwd: str) -> ScriptedChild:
        nonlocal spawn_count
        assert (command, cwd) == (EXAMPLE_COMMAND, EXAMPLE_CWD)
        child = children[spawn_count]
        spawn_count += 1
        return child

    monkeypatch.setattr(app_server, "_spawn_owned_child", spawn)
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXAMPLE_CWD)
    await server.start()
    first.stdout.feed_eof()
    await wait_until(lambda: len(replacement.requests) == 1)
    concurrent_start = asyncio.create_task(server.start())
    await asyncio.sleep(0)
    try:
        assert not concurrent_start.done()
        with pytest.raises(ZeroByteWriteFailure):
            await asyncio.wait_for(server.thread_start(), timeout=0.05)
        assert [request["method"] for request in replacement.requests] == ["initialize"]
        replacement.send({"id": replacement.requests[0]["id"], "result": {}})
        await concurrent_start
        assert [request["method"] for request in replacement.requests].count(
            "initialize"
        ) == 1
    finally:
        if not concurrent_start.done() and replacement.returncode is None:
            replacement.send({"id": replacement.requests[0]["id"], "result": {}})
        await asyncio.gather(concurrent_start, return_exceptions=True)
        await server.stop()


async def test_response_wait_cancellation_is_ambiguous(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def no_response(request: dict[str, Any], child: ScriptedChild) -> None:
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})

    server, child, _ = await install_child(monkeypatch, no_response)
    request = asyncio.create_task(server.thread_start())
    try:
        await wait_until(lambda: len(child.requests) == 2)
        await asyncio.sleep(0)
        request.cancel()
        with pytest.raises(AmbiguousWriteFailure):
            await request
    finally:
        await server.stop()


async def test_unresolved_turn_response_wait_cancellation_is_ambiguous(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def no_response(request: dict[str, Any], child: ScriptedChild) -> None:
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})

    server, child, _ = await install_child(monkeypatch, no_response)
    request = asyncio.create_task(server.turn_start("thread-1", "request-1", "Do it"))
    try:
        await wait_until(lambda: len(child.requests) == 2)
        await asyncio.sleep(0)
        request.cancel()
        with pytest.raises(AmbiguousWriteFailure):
            await request
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "turn": {
                        "id": "late-turn",
                        "items": [{"type": "userMessage", "clientId": "request-1"}],
                    },
                },
            }
        )
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(server.events()), timeout=0.02)
    finally:
        await server.stop()


@pytest.mark.parametrize("authoritative_source", ["response", "notification"])
async def test_unattributed_started_turn_does_not_establish_identity(
    monkeypatch: pytest.MonkeyPatch, authoritative_source: str
) -> None:
    delayed_request: dict[str, Any] | None = None

    async def provisional(request: dict[str, Any], child: ScriptedChild) -> None:
        nonlocal delayed_request
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        delayed_request = request
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "turn": {"id": "provisional-turn", "items": []},
                },
            }
        )

    server, child, _ = await install_child(monkeypatch, provisional)
    turn = asyncio.create_task(server.turn_start("thread-1", "request-1", "Do it"))
    try:
        await wait_until(lambda: delayed_request is not None)
        await asyncio.sleep(0)
        assert not turn.done()
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(server.events()), timeout=0.02)
        assert delayed_request is not None
        if authoritative_source == "response":
            child.send(
                {
                    "id": delayed_request["id"],
                    "result": {
                        "turn": {
                            "id": "conflicting-turn",
                            "threadId": "thread-1",
                        }
                    },
                }
            )
        else:
            child.send(
                {
                    "method": "turn/started",
                    "params": {
                        "threadId": "thread-1",
                        "turn": {
                            "id": "conflicting-turn",
                            "items": [
                                {
                                    "type": "userMessage",
                                    "clientId": "request-1",
                                }
                            ],
                        },
                    },
                }
            )
        assert await turn == TurnIdentity("thread-1", "conflicting-turn")
        if authoritative_source == "notification":
            assert (await next_event(server)).kind == "turn/started"
        else:
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(anext(server.events()), timeout=0.02)
    finally:
        if not turn.done():
            turn.cancel()
        await asyncio.gather(turn, return_exceptions=True)
        await server.stop()


async def test_overflow_delivers_one_failure_and_recovered_queue_is_usable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = ScriptedChild()
    replacement = ScriptedChild()
    children = [first, replacement]
    spawn_count = 0

    async def spawn(command: tuple[str, ...], cwd: str) -> ScriptedChild:
        nonlocal spawn_count
        assert (command, cwd) == (EXAMPLE_COMMAND, EXAMPLE_CWD)
        child = children[spawn_count]
        spawn_count += 1
        return child

    monkeypatch.setattr(app_server, "_spawn_owned_child", spawn)
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXAMPLE_CWD)
    await server.start()
    try:
        await server.turn_start("thread-1", "request-1", "Do it")
        for index in range(app_server._MAX_EVENT_QUEUE + 1):
            first.send(
                {
                    "method": "turn/item/updated",
                    "params": {
                        "threadId": "thread-1",
                        "turn": {"id": "turn-1"},
                        "index": index,
                    },
                }
            )
        await wait_until(lambda: spawn_count == 2)
        event = await next_event(server)
        assert event == AppServerEvent(
            kind="protocol_failure",
            thread_id=None,
            turn_id=None,
            payload={"category": "event_queue_overflow"},
        )
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(server.events()), timeout=0.02)
        replacement.stderr.feed_data(b"warning after recovery")
        recovered = await next_event(server)
        assert recovered.kind == "stderr"
        assert spawn_count == 2
        assert replacement.returncode is None
    finally:
        await server.stop()


async def test_overflow_invalidates_concurrent_stale_generation_events(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = ScriptedChild()
    first.wait_gate = asyncio.Event()
    first.stderr.read_gate = asyncio.Event()
    replacement = ScriptedChild()
    children = [first, replacement]
    spawn_count = 0

    async def spawn(command: tuple[str, ...], cwd: str) -> ScriptedChild:
        nonlocal spawn_count
        assert (command, cwd) == (EXAMPLE_COMMAND, EXAMPLE_CWD)
        child = children[spawn_count]
        spawn_count += 1
        return child

    monkeypatch.setattr(app_server, "_spawn_owned_child", spawn)
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXAMPLE_CWD)
    await server.start()
    try:
        await server.turn_start("thread-1", "request-1", "Do it")
        first.stderr.feed_data(b"stale diagnostic")
        for index in range(app_server._MAX_EVENT_QUEUE + 1):
            first.send(
                {
                    "method": "turn/item/updated",
                    "params": {
                        "threadId": "thread-1",
                        "turn": {"id": "turn-1"},
                        "index": index,
                    },
                }
            )
        await asyncio.wait_for(first.wait_started.wait(), timeout=0.5)
        assert first.stderr.read_gate is not None
        first.stderr.read_gate.set()
        await asyncio.sleep(0)
        assert first.wait_gate is not None
        first.wait_gate.set()
        await wait_until(lambda: spawn_count == 2)
        assert (await next_event(server)).payload == {
            "category": "event_queue_overflow"
        }
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(server.events()), timeout=0.02)
    finally:
        assert first.wait_gate is not None
        first.wait_gate.set()
        await server.stop()


@pytest.mark.parametrize("response_kind", ["error", "malformed", "invalid"])
async def test_delayed_failed_response_retires_notification_correlation(
    monkeypatch: pytest.MonkeyPatch, response_kind: str
) -> None:
    delayed_request: dict[str, Any] | None = None

    async def notification_first(request: dict[str, Any], child: ScriptedChild) -> None:
        nonlocal delayed_request
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        delayed_request = request
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "turn": {
                        "id": "returned-turn",
                        "items": [{"type": "userMessage", "clientId": "request-1"}],
                    },
                },
            }
        )

    server, child, _ = await install_child(monkeypatch, notification_first)
    try:
        assert await server.turn_start("thread-1", "request-1", "Do it") == (
            TurnIdentity("thread-1", "returned-turn")
        )
        assert (await next_event(server)).kind == "turn/started"
        assert delayed_request is not None
        if response_kind == "error":
            response: dict[str, Any] = {
                "id": delayed_request["id"],
                "error": {"code": -1, "message": "native detail"},
            }
        elif response_kind == "malformed":
            response = {"id": delayed_request["id"], "result": []}
        else:
            response = {
                "id": delayed_request["id"],
                "result": {"turn": {"id": "bad\nturn", "threadId": "thread-1"}},
            }
        child.send(response)
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "turn": {
                        "id": "late-conflict",
                        "items": [{"type": "userMessage", "clientId": "request-1"}],
                    },
                },
            }
        )
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(server.events()), timeout=0.02)
    finally:
        await server.stop()


@pytest.mark.parametrize("retirement", ["stop", "reader_relaunch"])
async def test_generation_retirement_waits_for_in_flight_drain_without_abandoned_future(
    monkeypatch: pytest.MonkeyPatch, retirement: str
) -> None:
    async def initialize_only(request: dict[str, Any], child: ScriptedChild) -> None:
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})

    first = ScriptedChild(initialize_only)
    replacement = ScriptedChild()
    children = [first, replacement]
    spawn_count = 0

    async def spawn(command: tuple[str, ...], cwd: str) -> ScriptedChild:
        nonlocal spawn_count
        assert (command, cwd) == (EXAMPLE_COMMAND, EXAMPLE_CWD)
        child = children[spawn_count]
        spawn_count += 1
        return child

    monkeypatch.setattr(app_server, "_spawn_owned_child", spawn)
    loop = asyncio.get_running_loop()
    original_exception_handler = loop.get_exception_handler()
    exception_contexts: list[dict[str, Any]] = []
    loop.set_exception_handler(
        lambda _loop, context: exception_contexts.append(context)
    )
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXAMPLE_CWD)
    in_flight: asyncio.Task[ThreadIdentity] | None = None
    queued: asyncio.Task[ThreadIdentity] | None = None
    owner: asyncio.Task[None] | None = None
    try:
        await server.start()
        first.stdin.drain_started = asyncio.Event()
        first.stdin.drain_gate = asyncio.Event()
        in_flight = asyncio.create_task(server.thread_start())
        await asyncio.wait_for(first.stdin.drain_started.wait(), timeout=0.5)
        queued = asyncio.create_task(server.thread_start())
        await wait_until(lambda: len(server._pending) == 2)
        retiring_generation = server._generation

        if retirement == "stop":
            owner = asyncio.create_task(server.stop())
        else:
            owner = server._reader_task
            assert owner is not None
            first.stdout.feed_eof()

        await wait_until(lambda: server._generation != retiring_generation)
        await asyncio.sleep(0)
        retired_before_drain_finished = first.wait_started.is_set()
        assert first.stdin.drain_gate is not None
        first.stdin.drain_gate.set()
        results = await asyncio.gather(in_flight, queued, owner, return_exceptions=True)
        assert isinstance(results[0], AmbiguousWriteFailure)
        assert isinstance(results[1], ZeroByteWriteFailure)
        in_flight = None
        queued = None
        owner = None
        del results
        gc.collect()
        await asyncio.sleep(0)
        abandoned = [
            context
            for context in exception_contexts
            if context.get("message") == "Future exception was never retrieved"
        ]
        assert (retired_before_drain_finished, abandoned) == (False, [])
    finally:
        if first.stdin.drain_gate is not None:
            first.stdin.drain_gate.set()
        await asyncio.gather(
            *(task for task in (in_flight, queued, owner) if task is not None),
            return_exceptions=True,
        )
        await server.stop()
        loop.set_exception_handler(original_exception_handler)


async def test_old_reader_waking_after_stop_invalidation_cannot_publish(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = ScriptedChild()
    first.wait_gate = asyncio.Event()
    replacement = ScriptedChild()
    children = [first, replacement]
    spawn_count = 0

    async def spawn(command: tuple[str, ...], cwd: str) -> ScriptedChild:
        nonlocal spawn_count
        assert (command, cwd) == (EXAMPLE_COMMAND, EXAMPLE_CWD)
        child = children[spawn_count]
        spawn_count += 1
        return child

    monkeypatch.setattr(app_server, "_spawn_owned_child", spawn)
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXAMPLE_CWD)
    await server.start()
    await server.turn_start("thread-1", "request-1", "Do it")
    old_reader = server._reader_task
    assert old_reader is not None
    first.stdout.readline_return_gate = asyncio.Event()
    first.stdout.readline_completed = asyncio.Event()
    first.send(
        {
            "method": "turn/completed",
            "params": {
                "threadId": "thread-1",
                "turn": {"id": "turn-1", "status": "completed"},
            },
        }
    )
    await asyncio.wait_for(first.stdout.readline_completed.wait(), timeout=0.5)
    stop = asyncio.create_task(server.stop())
    try:
        await asyncio.wait_for(first.wait_started.wait(), timeout=0.5)
        assert first.stdout.readline_return_gate is not None
        first.stdout.readline_return_gate.set()
        await asyncio.sleep(0)
        stale_state = (dict(server._correlations), list(server._events._queue))
    finally:
        if first.stdout.readline_return_gate is not None:
            first.stdout.readline_return_gate.set()
        assert first.wait_gate is not None
        first.wait_gate.set()
        await stop
    await server.start()
    try:
        assert (await server.thread_start()).thread_id == "thread-1"
        assert stale_state == ({}, [])
    finally:
        await server.stop()


async def test_reader_relaunch_spawn_failure_clears_owned_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = ScriptedChild()
    spawn_count = 0

    async def spawn(command: tuple[str, ...], cwd: str) -> ScriptedChild:
        nonlocal spawn_count
        assert (command, cwd) == (EXAMPLE_COMMAND, EXAMPLE_CWD)
        spawn_count += 1
        if spawn_count == 1:
            return first
        raise RuntimeError("native spawn detail")

    monkeypatch.setattr(app_server, "_spawn_owned_child", spawn)
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXAMPLE_CWD)
    await server.start()
    owner = server._reader_task
    assert owner is not None
    first.stdout.feed_eof()
    await wait_until(owner.done)
    owner_error = owner.exception()
    try:
        assert (
            server._child,
            server._reader_task,
            server._stderr_task,
            owner_error,
        ) == (None, None, None, None)
        with pytest.raises(ZeroByteWriteFailure):
            await server.thread_start()
    finally:
        await server.stop()


async def test_unattributed_started_turn_does_not_conflict_with_response(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def conflicting_batch(request: dict[str, Any], child: ScriptedChild) -> None:
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "turn": {"id": "provisional-turn", "items": []},
                },
            }
        )
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "turn": {
                        "id": "response-turn",
                        "items": [{"type": "userMessage", "clientId": "request-1"}],
                    },
                },
            }
        )
        child.send(
            {
                "id": request["id"],
                "result": {
                    "turn": {
                        "id": "response-turn",
                        "threadId": "thread-1",
                    }
                },
            }
        )

    loop = asyncio.get_running_loop()
    original_exception_handler = loop.get_exception_handler()
    exception_contexts: list[dict[str, Any]] = []
    loop.set_exception_handler(
        lambda _loop, context: exception_contexts.append(context)
    )
    server, _, _ = await install_child(monkeypatch, conflicting_batch)
    try:
        outcome = await server.turn_start("thread-1", "request-1", "Do it")
        event = await next_event(server)
        gc.collect()
        await asyncio.sleep(0)
        abandoned = [
            context
            for context in exception_contexts
            if context.get("message") == "Future exception was never retrieved"
        ]
        assert (outcome, event.kind, event.turn_id, abandoned) == (
            TurnIdentity("thread-1", "response-turn"),
            "turn/started",
            "response-turn",
            [],
        )
    finally:
        await server.stop()
        loop.set_exception_handler(original_exception_handler)


@pytest.mark.parametrize("identity_source", ["response", "notification"])
async def test_same_batch_terminal_is_retained_after_sufficient_turn_identity(
    monkeypatch: pytest.MonkeyPatch, identity_source: str
) -> None:
    async def batched_turn(request: dict[str, Any], child: ScriptedChild) -> None:
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        if identity_source == "response":
            child.send(
                {
                    "id": request["id"],
                    "result": {
                        "turn": {
                            "id": "turn-batched",
                            "threadId": "thread-1",
                        }
                    },
                }
            )
        else:
            child.send(
                {
                    "method": "turn/started",
                    "params": {
                        "threadId": "thread-1",
                        "turn": {
                            "id": "turn-batched",
                            "items": [
                                {
                                    "type": "userMessage",
                                    "clientId": "request-1",
                                }
                            ],
                        },
                    },
                }
            )
        child.send(
            {
                "method": "turn/completed",
                "params": {
                    "threadId": "thread-1",
                    "turn": {"id": "turn-batched", "status": "completed"},
                },
            }
        )

    server, _, _ = await install_child(monkeypatch, batched_turn)
    try:
        assert await server.turn_start(
            "thread-1", "request-1", "Do it"
        ) == TurnIdentity("thread-1", "turn-batched")
        if identity_source == "notification":
            assert (await next_event(server)).kind == "turn/started"
        terminal = await next_event(server)
        assert terminal.kind == "turn/completed"
        assert terminal.turn_id == "turn-batched"
    finally:
        await server.stop()


async def test_nested_thread_id_cannot_establish_early_turn_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    delayed_request: dict[str, Any] | None = None

    async def nested_only(request: dict[str, Any], child: ScriptedChild) -> None:
        nonlocal delayed_request
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        delayed_request = request
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "turn": {
                        "id": "nested-turn",
                        "threadId": "thread-1",
                        "items": [{"type": "userMessage", "clientId": "request-1"}],
                    }
                },
            }
        )

    server, child, _ = await install_child(monkeypatch, nested_only)
    turn = asyncio.create_task(server.turn_start("thread-1", "request-1", "Do it"))
    try:
        await wait_until(lambda: delayed_request is not None)
        await asyncio.sleep(0)
        assert not turn.done()
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(anext(server.events()), timeout=0.02)
        assert delayed_request is not None
        child.send(
            {
                "id": delayed_request["id"],
                "result": {
                    "turn": {
                        "id": "response-turn",
                        "threadId": "thread-1",
                    }
                },
            }
        )
        assert await turn == TurnIdentity("thread-1", "response-turn")
    finally:
        if not turn.done():
            turn.cancel()
        await asyncio.gather(turn, return_exceptions=True)
        await server.stop()


@pytest.mark.parametrize("error_type", [OSError, RuntimeError])
async def test_initial_spawn_failure_is_typed_and_leaves_clean_ownership(
    monkeypatch: pytest.MonkeyPatch, error_type: type[Exception]
) -> None:
    async def spawn(command: tuple[str, ...], cwd: str) -> ScriptedChild:
        assert (command, cwd) == (EXAMPLE_COMMAND, EXAMPLE_CWD)
        raise error_type("native spawn detail")

    monkeypatch.setattr(app_server, "_spawn_owned_child", spawn)
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXAMPLE_CWD)
    with pytest.raises(TransportFailure) as captured:
        await server.start()
    assert "native spawn detail" not in str(captured.value)
    assert (server._child, server._reader_task, server._stderr_task) == (
        None,
        None,
        None,
    )


@pytest.mark.parametrize(
    ("failed_stream", "replacement_spawn_fails"),
    [("stdout", False), ("stderr", True)],
)
async def test_unexpected_stream_read_failure_retires_owned_generation(
    monkeypatch: pytest.MonkeyPatch,
    failed_stream: str,
    replacement_spawn_fails: bool,
) -> None:
    first = ScriptedChild()
    replacement = ScriptedChild()
    spawn_count = 0

    async def spawn(command: tuple[str, ...], cwd: str) -> ScriptedChild:
        nonlocal spawn_count
        assert (command, cwd) == (EXAMPLE_COMMAND, EXAMPLE_CWD)
        spawn_count += 1
        if spawn_count == 1:
            return first
        if replacement_spawn_fails:
            raise RuntimeError("native replacement spawn detail")
        return replacement

    monkeypatch.setattr(app_server, "_spawn_owned_child", spawn)
    server = AppServer(command=EXAMPLE_COMMAND, cwd=EXAMPLE_CWD)
    await server.start()
    if failed_stream == "stdout":
        owner = server._reader_task
        first.stdout.readline_error = RuntimeError("native stdout read detail")
        first.send({"method": "ignored", "params": {}})
    else:
        owner = server._stderr_task
        first.stderr.read_error = OSError("native stderr read detail")
        first.stderr.feed_data(b"warning before failure")
    assert owner is not None
    await wait_until(owner.done)
    owner_error = owner.exception()
    try:
        assert owner_error is None
        assert first.wait_completed
        assert "native stdout read detail" not in repr(list(server._events._queue))
        assert "native stderr read detail" not in repr(list(server._events._queue))
        if replacement_spawn_fails:
            assert (server._child, server._reader_task, server._stderr_task) == (
                None,
                None,
                None,
            )
            with pytest.raises(ZeroByteWriteFailure):
                await server.thread_start()
        else:
            assert server._child is replacement
            assert (await server.thread_start()).thread_id == "thread-1"
    finally:
        await server.stop()


async def test_response_first_notification_conflict_rejects_in_flight_caller(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def response_then_conflict(
        request: dict[str, Any], child: ScriptedChild
    ) -> None:
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        child.send(
            {
                "id": request["id"],
                "result": {
                    "turn": {
                        "id": "response-turn",
                        "threadId": "thread-1",
                    }
                },
            }
        )
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "turn": {
                        "id": "conflicting-turn",
                        "items": [{"type": "userMessage", "clientId": "request-1"}],
                    },
                },
            }
        )

    loop = asyncio.get_running_loop()
    original_exception_handler = loop.get_exception_handler()
    exception_contexts: list[dict[str, Any]] = []
    loop.set_exception_handler(
        lambda _loop, context: exception_contexts.append(context)
    )
    server, _, _ = await install_child(monkeypatch, response_then_conflict)
    try:
        try:
            outcome: object = await server.turn_start("thread-1", "request-1", "Do it")
        except ProtocolFailure:
            outcome = "protocol_failure"
        event = await next_event(server)
        gc.collect()
        await asyncio.sleep(0)
        abandoned = [
            context
            for context in exception_contexts
            if context.get("message") == "Future exception was never retrieved"
        ]
        assert (
            outcome,
            event.kind,
            event.payload,
            abandoned,
        ) == (
            "protocol_failure",
            "protocol_failure",
            {"category": "turn_identity_mismatch"},
            [],
        )
    finally:
        await server.stop()
        loop.set_exception_handler(original_exception_handler)


async def test_unattributed_started_turn_leaves_response_as_early_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    correlations: list[Any] = []
    correlation_type = app_server._TurnCorrelation

    def capture_correlation(**kwargs: Any) -> Any:
        correlation = correlation_type(**kwargs)
        correlations.append(correlation)
        return correlation

    async def provisional_then_response(
        request: dict[str, Any], child: ScriptedChild
    ) -> None:
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})
            return
        child.send(
            {
                "method": "turn/started",
                "params": {
                    "threadId": "thread-1",
                    "turn": {"id": "provisional-turn", "items": []},
                },
            }
        )
        child.send(
            {
                "id": request["id"],
                "result": {
                    "turn": {
                        "id": "response-turn",
                        "threadId": "thread-1",
                    }
                },
            }
        )

    monkeypatch.setattr(app_server, "_TurnCorrelation", capture_correlation)
    server, _, _ = await install_child(monkeypatch, provisional_then_response)
    try:
        assert await server.turn_start("thread-1", "request-1", "Do it") == (
            TurnIdentity("thread-1", "response-turn")
        )
        assert len(correlations) == 1
        assert server._correlations[("thread-1", "request-1")] is correlations[0]
        assert correlations[0].provisional_turn_id is None
        assert correlations[0].notification_turn_id is None
        assert correlations[0].response_turn_id == "response-turn"
        early_identity = correlations[0].early_identity
        assert early_identity is not None
        assert early_identity.result() == TurnIdentity("thread-1", "response-turn")
    finally:
        await server.stop()


async def test_json_boolean_response_id_does_not_match_integer_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def initialize_only(request: dict[str, Any], child: ScriptedChild) -> None:
        if request["method"] == "initialize":
            child.send({"id": request["id"], "result": {}})

    server, child, _ = await install_child(monkeypatch, initialize_only)
    server._next_request_id = 1
    request = asyncio.create_task(server.thread_start())
    try:
        await wait_until(
            lambda: any(
                item["id"] == 1 and item["method"] == "thread/start"
                for item in child.requests
            )
        )
        boolean_result = {
            "thread": {
                "id": "bool-thread",
                "ephemeral": False,
                "cwd": EXAMPLE_CWD,
            },
            "cwd": EXAMPLE_CWD,
            "sandbox": {"type": "dangerFullAccess"},
            "approvalPolicy": "never",
        }
        integer_result = {
            **boolean_result,
            "thread": {**boolean_result["thread"], "id": "thread-1"},
        }
        child.stdout.readline_completed = asyncio.Event()
        child.send({"id": True, "result": boolean_result})
        await asyncio.wait_for(child.stdout.readline_completed.wait(), timeout=0.5)
        await asyncio.sleep(0)
        assert not request.done()
        child.send({"id": 1, "result": integer_result})
        assert await request == ThreadIdentity(
            thread_id="thread-1",
            ephemeral=False,
            cwd=EXAMPLE_CWD,
            sandbox="dangerFullAccess",
            approval_policy="never",
        )
    finally:
        if not request.done():
            request.cancel()
        await asyncio.gather(request, return_exceptions=True)
        await server.stop()
