"""Own and speak bounded JSONL with one Codex app-server child."""

import asyncio
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass
import json
from typing import Any, Literal, NoReturn

from tiered_assist_broker import __version__


_INITIALIZE_TIMEOUT_SECONDS = 5.0
_STOP_TIMEOUT_SECONDS = 5.0
_MAX_JSONL_BYTES = 65_536
_STDERR_CHUNK_BYTES = 4_096
_MAX_EVENT_QUEUE = 256
_DEVELOPER_INSTRUCTIONS = (
    "Complete each user task autonomously when possible. Treat the user message "
    "as unchanged task input. Do not request or wait for interactive user input "
    "during a turn. If missing authority or a required user choice prevents "
    "completion, state that clearly in the terminal response. For the terminal "
    "response, obey the turn output schema: spoken_summary is a concise one- or "
    "two-sentence summary suitable for speech, and card_text is a useful display "
    "response."
)
_OUTPUT_SCHEMA = {
    "type": "object",
    "properties": {
        "spoken_summary": {"type": "string"},
        "card_text": {"type": "string"},
    },
    "required": ["spoken_summary", "card_text"],
    "additionalProperties": False,
}


@dataclass(frozen=True, slots=True)
class ThreadIdentity:
    thread_id: str
    ephemeral: Literal[False]
    cwd: str
    sandbox: Literal["dangerFullAccess"]
    approval_policy: Literal["never"]


@dataclass(frozen=True, slots=True)
class TurnIdentity:
    thread_id: str
    turn_id: str


@dataclass(frozen=True, slots=True)
class TurnSnapshot:
    turn_id: str
    status: str
    items_view: Literal["full", "summary", "not_loaded"]
    items: tuple[Mapping[str, Any], ...]


@dataclass(frozen=True, slots=True)
class ThreadSnapshot:
    thread_id: str
    turns: tuple[TurnSnapshot, ...]


@dataclass(frozen=True, slots=True)
class AppServerEvent:
    kind: str
    thread_id: str | None
    turn_id: str | None
    payload: Mapping[str, Any]


class AppServerFailure(RuntimeError):
    """Base class for deliberately detail-free app-server failures."""


class TransportFailure(AppServerFailure):
    """The owned child transport is unavailable."""


class ZeroByteWriteFailure(TransportFailure):
    """No request bytes could have been written, so retry is safe."""


class AmbiguousWriteFailure(TransportFailure):
    """A request may have begun writing, so retry is unsafe."""


class ProtocolFailure(AppServerFailure):
    """The child violated the bounded protocol contract."""


class ThreadUnavailable(ProtocolFailure):
    """A requested durable thread is absent from the child."""


class _EventQueueOverflow(TransportFailure):
    """The bounded event queue cannot safely accept more child input."""


@dataclass(slots=True)
class _Pending:
    request_id: int
    method: str
    future: asyncio.Future[Mapping[str, Any]]
    generation: int
    write_started: bool = False
    correlation_key: tuple[str, str] | None = None


@dataclass(slots=True)
class _TurnCorrelation:
    thread_id: str
    client_id: str
    provisional_turn_id: str | None = None
    notification_turn_id: str | None = None
    response_turn_id: str | None = None
    terminal_seen: bool = False
    early_identity: asyncio.Future[TurnIdentity] | None = None


async def _spawn_owned_child(
    command: tuple[str, ...], cwd: str
) -> asyncio.subprocess.Process:
    """Spawn the fixed child; this function alone is replaced by process tests."""

    return await asyncio.create_subprocess_exec(
        *command,
        cwd=cwd,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )


class AppServer:
    """Own exactly one app-server process and its correlated JSONL transport."""

    def __init__(self, *, command: tuple[str, ...], cwd: str) -> None:
        self._command = command
        self._cwd = cwd
        self._child: Any | None = None
        self._generation = 0
        self._shutdown_generation: int | None = None
        self._ready_generation: int | None = None
        self._overflow_generation: int | None = None
        self._next_request_id = 1
        self._stopping = False
        self._lifespan_supervised = False
        self._lifecycle_lock = asyncio.Lock()
        self._writer_lock = asyncio.Lock()
        self._pending: dict[int, _Pending] = {}
        self._correlations: dict[tuple[str, str], _TurnCorrelation] = {}
        self._known_threads: set[str] = set()
        self._known_turns: set[tuple[str, str]] = set()
        self._events: asyncio.Queue[AppServerEvent] = asyncio.Queue(
            maxsize=_MAX_EVENT_QUEUE
        )
        self._shutdown_events: asyncio.Queue[AppServerEvent] = asyncio.Queue(
            maxsize=_MAX_EVENT_QUEUE
        )
        self._lifecycle_events: asyncio.Queue[str] = asyncio.Queue()
        self._reader_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None

    def enable_lifespan_supervision(self) -> None:
        """Leave replacement launches to the owning application lifespan."""

        if self._child is not None:
            raise RuntimeError("lifespan supervision must be enabled before start")
        self._lifespan_supervised = True

    async def start(self) -> None:
        async with self._lifecycle_lock:
            if self._child is not None:
                if self._ready_generation != self._generation:
                    raise TransportFailure("child initialization incomplete")
                return
            while True:
                try:
                    self._shutdown_events.get_nowait()
                except asyncio.QueueEmpty:
                    break
            self._stopping = False
            child, generation = await self._install_new_child()
            try:
                await self._initialize_generation(child, generation)
            except BaseException:
                await self._discard_generation_locked(child, generation)
                raise
            if child is not self._child or generation != self._generation:
                raise TransportFailure("child generation changed")
            self._ready_generation = generation

    async def stop(self) -> None:
        cancellation: asyncio.CancelledError | None = None
        async with self._lifecycle_lock:
            child = self._child
            if child is None:
                return
            retiring_generation = self._generation
            self._stopping = True
            self._shutdown_generation = retiring_generation
            self._generation += 1
            self._ready_generation = None
            reader_task = self._reader_task
            stderr_task = self._stderr_task
            cleanup = asyncio.create_task(
                self._retire_owned_generation_locked(
                    child,
                    retiring_generation,
                    (reader_task, stderr_task),
                    excluded_task=None,
                )
            )
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError as error:
                cancellation = error
                await _await_task_after_cancellation(cleanup)
            self._shutdown_generation = None
        if cancellation is not None:
            raise cancellation

    async def thread_start(self) -> ThreadIdentity:
        response = await self._request(
            "thread/start",
            {
                "cwd": self._cwd,
                "sandbox": "danger-full-access",
                "approvalPolicy": "never",
                "ephemeral": False,
                "developerInstructions": _DEVELOPER_INSTRUCTIONS,
            },
        )
        identity = self._thread_identity(response, expected_thread_id=None)
        self._known_threads.add(identity.thread_id)
        return identity

    async def thread_resume(self, thread_id: str) -> ThreadIdentity:
        _validate_identity(thread_id)
        response = await self._request(
            "thread/resume",
            {
                "threadId": thread_id,
                "cwd": self._cwd,
                "sandbox": "danger-full-access",
                "approvalPolicy": "never",
                "ephemeral": False,
                "developerInstructions": _DEVELOPER_INSTRUCTIONS,
            },
        )
        identity = self._thread_identity(response, expected_thread_id=thread_id)
        self._known_threads.add(identity.thread_id)
        return identity

    async def turn_start(
        self, thread_id: str, request_id: str, text: str
    ) -> TurnIdentity:
        _validate_identity(thread_id)
        if not isinstance(request_id, str) or not request_id:
            _protocol_failure()
        if not isinstance(text, str) or not text:
            _protocol_failure()

        loop = asyncio.get_running_loop()
        correlation = _TurnCorrelation(
            thread_id=thread_id,
            client_id=request_id,
            early_identity=loop.create_future(),
        )
        key = (thread_id, request_id)
        self._correlations[key] = correlation
        pending: _Pending | None = None
        response_future: asyncio.Future[Mapping[str, Any]] | None = None
        try:
            pending = await self._begin_request(
                "turn/start",
                {
                    "threadId": thread_id,
                    "input": [{"type": "text", "text": text}],
                    "clientUserMessageId": request_id,
                    "outputSchema": _OUTPUT_SCHEMA,
                },
                correlation_key=key,
            )
            response_future = pending.future
            assert correlation.early_identity is not None
            done, _ = await asyncio.wait(
                (response_future, correlation.early_identity),
                return_when=asyncio.FIRST_COMPLETED,
            )
            await asyncio.sleep(0)

            early_error: BaseException | None = None
            if (
                correlation.early_identity.done()
                and not correlation.early_identity.cancelled()
            ):
                early_error = correlation.early_identity.exception()
            if early_error is not None:
                raise early_error

            if response_future in done or response_future.done():
                response = response_future.result()
                response_identity = self._turn_identity(response, thread_id)
                correlation.response_turn_id = response_identity.turn_id
                if (
                    correlation.provisional_turn_id is not None
                    and correlation.provisional_turn_id != response_identity.turn_id
                ) or (
                    correlation.notification_turn_id is not None
                    and correlation.notification_turn_id != response_identity.turn_id
                ):
                    _protocol_failure()
                identity = response_identity
                if not correlation.early_identity.done():
                    correlation.early_identity.set_result(response_identity)
            else:
                identity = correlation.early_identity.result()
                response_future.add_done_callback(_consume_background_future)

            self._known_threads.add(thread_id)
            self._known_turns.add((thread_id, identity.turn_id))
            return identity
        except BaseException as error:
            self._correlations.pop(key, None)
            if (
                correlation.early_identity is not None
                and correlation.early_identity.done()
                and not correlation.early_identity.cancelled()
            ):
                correlation.early_identity.exception()
            elif (
                correlation.early_identity is not None
                and not correlation.early_identity.done()
            ):
                correlation.early_identity.cancel()
            if pending is not None:
                self._abandon_pending(pending)
            if (
                isinstance(error, asyncio.CancelledError)
                and pending is not None
                and pending.write_started
            ):
                raise AmbiguousWriteFailure("request interrupted after write") from None
            raise

    async def thread_read(
        self, thread_id: str, turn_id: str | None = None
    ) -> ThreadSnapshot:
        _validate_identity(thread_id)
        if turn_id is not None:
            _validate_identity(turn_id)
        response = await self._request(
            "thread/read", {"threadId": thread_id, "includeTurns": True}
        )
        thread = _mapping_member(response, "thread")
        if thread.get("id") != thread_id:
            _protocol_failure()
        raw_turns = thread.get("turns")
        if not isinstance(raw_turns, list):
            _protocol_failure()
        snapshots = tuple(self._turn_snapshot(raw) for raw in raw_turns)
        if turn_id is not None:
            snapshots = tuple(
                snapshot for snapshot in snapshots if snapshot.turn_id == turn_id
            )
            if len(snapshots) != 1:
                _protocol_failure()
        return ThreadSnapshot(thread_id=thread_id, turns=snapshots)

    def register_resumed_observation(self, thread_id: str, turn_id: str) -> None:
        """Accept exact events for one identity recovered after process restart."""

        _validate_identity(thread_id)
        _validate_identity(turn_id)
        self._known_threads.add(thread_id)
        self._known_turns.add((thread_id, turn_id))

    async def events(self) -> AsyncIterator[AppServerEvent]:
        while True:
            yield await self._events.get()

    async def lifecycle_events(self) -> AsyncIterator[str]:
        """Yield child connection transitions for the owning lifespan."""

        while True:
            yield await self._lifecycle_events.get()

    async def flush_events(self) -> None:
        """Wait until the coordinator handles all events queued before this call."""

        while True:
            try:
                event = self._shutdown_events.get_nowait()
            except asyncio.QueueEmpty:
                break
            await self._events.put(event)
        loop = asyncio.get_running_loop()
        completed: asyncio.Future[None] = loop.create_future()
        await self._events.put(
            AppServerEvent(
                kind="broker/event_barrier",
                thread_id=None,
                turn_id=None,
                payload={"completed": completed},
            )
        )
        await completed

    async def _install_new_child(self) -> tuple[Any, int]:
        try:
            child = await _spawn_owned_child(self._command, self._cwd)
        except OSError, RuntimeError:
            raise TransportFailure("child spawn failed") from None
        if child.stdin is None or child.stdout is None or child.stderr is None:
            await self._terminate_and_reap(child)
            raise TransportFailure("child pipes unavailable")
        self._generation += 1
        generation = self._generation
        self._child = child
        self._ready_generation = None
        self._reader_task = asyncio.create_task(self._reader_loop(child, generation))
        self._stderr_task = asyncio.create_task(self._stderr_loop(child, generation))
        return child, generation

    async def _initialize_generation(self, child: Any, generation: int) -> None:
        if child is not self._child or generation != self._generation:
            raise TransportFailure("child generation changed")
        try:
            await asyncio.wait_for(
                self._request(
                    "initialize",
                    {
                        "clientInfo": {
                            "name": "tiered-assist-broker",
                            "title": "Tiered Assist Broker",
                            "version": __version__,
                        }
                    },
                    initializing_generation=generation,
                ),
                _INITIALIZE_TIMEOUT_SECONDS,
            )
        except TimeoutError:
            raise TransportFailure("initialize deadline exceeded") from None

    async def _request(
        self,
        method: str,
        params: Mapping[str, Any],
        *,
        initializing_generation: int | None = None,
    ) -> Mapping[str, Any]:
        pending = await self._begin_request(
            method,
            params,
            initializing_generation=initializing_generation,
        )
        try:
            return await asyncio.shield(pending.future)
        except asyncio.CancelledError:
            self._abandon_pending(pending)
            if pending.write_started:
                raise AmbiguousWriteFailure("request interrupted after write") from None
            raise

    async def _begin_request(
        self,
        method: str,
        params: Mapping[str, Any],
        *,
        correlation_key: tuple[str, str] | None = None,
        initializing_generation: int | None = None,
    ) -> _Pending:
        loop = asyncio.get_running_loop()
        request_id = self._next_request_id
        self._next_request_id += 1
        future: asyncio.Future[Mapping[str, Any]] = loop.create_future()
        pending = _Pending(
            request_id=request_id,
            method=method,
            future=future,
            generation=(
                self._generation
                if initializing_generation is None
                else initializing_generation
            ),
            correlation_key=correlation_key,
        )
        self._pending[request_id] = pending
        future.add_done_callback(
            lambda completed: self._discard_cancelled_pending(
                request_id, pending, completed
            )
        )
        document = {"id": request_id, "method": method, "params": dict(params)}
        try:
            await self._write_document(
                document,
                pending,
                initializing_generation=initializing_generation,
            )
        except BaseException:
            self._pending.pop(request_id, None)
            if future.done() and not future.cancelled():
                future.exception()
            elif not future.done():
                future.cancel()
            raise
        return pending

    async def _write_document(
        self,
        document: Mapping[str, Any],
        pending: _Pending,
        *,
        initializing_generation: int | None,
    ) -> None:
        encoded = (
            json.dumps(document, ensure_ascii=False, separators=(",", ":")).encode(
                "utf-8"
            )
            + b"\n"
        )
        if len(encoded) > _MAX_JSONL_BYTES:
            raise ProtocolFailure("outbound line exceeds bound")

        async with self._writer_lock:
            child = self._child
            writer = None if child is None else child.stdin
            if (
                child is None
                or pending.generation != self._generation
                or child.returncode is not None
                or writer is None
                or writer.is_closing()
                or (
                    self._ready_generation != pending.generation
                    and initializing_generation != pending.generation
                )
            ):
                raise ZeroByteWriteFailure("zero request bytes written")
            pending.write_started = True
            try:
                writer.write(encoded)
                await writer.drain()
            except BaseException:
                raise AmbiguousWriteFailure("request write is ambiguous") from None

    def _abandon_pending(self, pending: _Pending) -> None:
        if self._pending.get(pending.request_id) is pending:
            self._pending.pop(pending.request_id, None)
        if not pending.future.done():
            pending.future.cancel()

    def _discard_cancelled_pending(
        self,
        request_id: int,
        pending: _Pending,
        completed: asyncio.Future[Mapping[str, Any]],
    ) -> None:
        if completed.cancelled() and self._pending.get(request_id) is pending:
            self._pending.pop(request_id, None)

    async def _reader_loop(self, child: Any, generation: int) -> None:
        protocol_failed = False
        transport_failed = False
        try:
            while generation == self._generation or (
                self._stopping and generation == self._shutdown_generation
            ):
                try:
                    raw = await child.stdout.readline()
                except ValueError, asyncio.LimitOverrunError:
                    protocol_failed = True
                    break
                except Exception:
                    transport_failed = True
                    break
                if generation != self._generation and not (
                    self._stopping and generation == self._shutdown_generation
                ):
                    return
                if not raw:
                    break
                if len(raw) > _MAX_JSONL_BYTES or not raw.endswith(b"\n"):
                    protocol_failed = True
                    break
                try:
                    document = json.loads(raw)
                except UnicodeDecodeError, json.JSONDecodeError:
                    protocol_failed = True
                    break
                if not isinstance(document, dict):
                    protocol_failed = True
                    break
                try:
                    self._consume_document(document, generation)
                except _EventQueueOverflow:
                    transport_failed = True
                    self._signal_event_overflow(generation)
                    break
        except asyncio.CancelledError:
            return

        if (
            protocol_failed
            and not transport_failed
            and (
                generation == self._generation
                or (self._stopping and generation == self._shutdown_generation)
            )
        ):
            try:
                self._publish_event(
                    AppServerEvent(
                        kind="protocol_failure",
                        thread_id=None,
                        turn_id=None,
                        payload={"category": "invalid_jsonl"},
                    ),
                    generation=generation,
                )
            except _EventQueueOverflow:
                self._signal_event_overflow(generation)
        await self._handle_reader_end(child, generation)

    def _consume_document(self, document: Mapping[str, Any], generation: int) -> None:
        if (
            generation != self._generation
            and not (self._stopping and generation == self._shutdown_generation)
        ) or self._overflow_generation == generation:
            return
        response_id = document.get("id")
        if type(response_id) is int:
            pending = self._pending.pop(response_id, None)
            if pending is None or pending.generation != generation:
                return
            if pending.future.done():
                return
            if "error" in document:
                self._retire_pending_correlation(pending)
                pending.future.set_exception(ProtocolFailure("child request failed"))
                return
            result = document.get("result")
            if not isinstance(result, dict):
                self._retire_pending_correlation(pending)
                pending.future.set_exception(ProtocolFailure("invalid response"))
                return
            if pending.correlation_key is not None:
                try:
                    identity = self._turn_identity(result, pending.correlation_key[0])
                except ProtocolFailure as error:
                    self._retire_pending_correlation(pending)
                    pending.future.set_exception(error)
                    return
                correlation = self._correlations.get(pending.correlation_key)
                if correlation is not None:
                    correlation.response_turn_id = identity.turn_id
                    if (
                        correlation.provisional_turn_id is not None
                        and correlation.provisional_turn_id != identity.turn_id
                    ) or (
                        correlation.notification_turn_id is not None
                        and correlation.notification_turn_id != identity.turn_id
                    ):
                        pending.future.set_exception(
                            ProtocolFailure("turn identity mismatch")
                        )
                        self._publish_event(
                            AppServerEvent(
                                kind="protocol_failure",
                                thread_id=correlation.thread_id,
                                turn_id=None,
                                payload={"category": "turn_identity_mismatch"},
                            ),
                            generation=generation,
                        )
                        self._correlations.pop(pending.correlation_key, None)
                        return
                    self._known_threads.add(correlation.thread_id)
                    self._known_turns.add((correlation.thread_id, identity.turn_id))
                    if correlation.terminal_seen:
                        self._correlations.pop(pending.correlation_key, None)
            pending.future.set_result(result)
            return

        method = document.get("method")
        params = document.get("params")
        if not isinstance(method, str) or not isinstance(params, dict):
            return
        self._consume_notification(method, params, generation)

    def _consume_notification(
        self, method: str, params: Mapping[str, Any], generation: int
    ) -> None:
        if method == "turn/started":
            raw_thread_id = params.get("threadId")
            thread_id = raw_thread_id if isinstance(raw_thread_id, str) else None
        else:
            thread_id = _notification_thread_id(params)
        turn_id = _notification_turn_id(params)
        if thread_id is None:
            return
        try:
            _validate_identity(thread_id)
            if turn_id is not None:
                _validate_identity(turn_id)
        except ProtocolFailure:
            return

        if method == "turn/started":
            if turn_id is None:
                return
            client_id = _notification_client_id(params)
            if client_id is None:
                return
            key = (thread_id, client_id)
            correlation = self._correlations.get(key)
            if correlation is None:
                return
            if (
                (
                    correlation.provisional_turn_id is not None
                    and correlation.provisional_turn_id != turn_id
                )
                or (
                    correlation.notification_turn_id is not None
                    and correlation.notification_turn_id != turn_id
                )
                or (
                    correlation.response_turn_id is not None
                    and correlation.response_turn_id != turn_id
                )
            ):
                self._reject_turn_correlation(key, correlation, generation)
                return
            correlation.notification_turn_id = turn_id
            self._known_threads.add(thread_id)
            self._known_turns.add((thread_id, turn_id))
            if (
                correlation.early_identity is not None
                and not correlation.early_identity.done()
            ):
                correlation.early_identity.set_result(
                    TurnIdentity(thread_id=thread_id, turn_id=turn_id)
                )
            self._publish_event(
                AppServerEvent(
                    kind=method,
                    thread_id=thread_id,
                    turn_id=turn_id,
                    payload=dict(params),
                ),
                generation=generation,
            )
            return

        if method.startswith("turn/"):
            if turn_id is None or (thread_id, turn_id) not in self._known_turns:
                return
        elif thread_id not in self._known_threads:
            return
        self._publish_event(
            AppServerEvent(
                kind=method,
                thread_id=thread_id,
                turn_id=turn_id,
                payload=dict(params),
            ),
            generation=generation,
        )
        if method == "turn/completed" and turn_id is not None:
            self._retire_turn_correlations(thread_id, turn_id)

    async def _stderr_loop(self, child: Any, generation: int) -> None:
        try:
            while generation == self._generation and not self._stopping:
                try:
                    chunk = await child.stderr.read(_STDERR_CHUNK_BYTES)
                except Exception:
                    await self._handle_reader_end(child, generation)
                    return
                if generation != self._generation or self._stopping:
                    return
                if not chunk:
                    return
                if self._overflow_generation == generation:
                    return
                try:
                    self._publish_event(
                        AppServerEvent(
                            kind="stderr",
                            thread_id=None,
                            turn_id=None,
                            payload={
                                "category": _stderr_category(chunk),
                                "byte_count": len(chunk),
                            },
                        ),
                        generation=generation,
                    )
                except _EventQueueOverflow:
                    self._signal_event_overflow(generation)
                    await self._handle_reader_end(child, generation)
                    return
        except asyncio.CancelledError:
            return

    async def _handle_reader_end(self, child: Any, generation: int) -> None:
        async with self._lifecycle_lock:
            if (
                self._stopping
                or generation != self._generation
                or child is not self._child
            ):
                return
            self._ready_generation = None
            self._generation += 1
            reader_task = self._reader_task
            stderr_task = self._stderr_task
            current = asyncio.current_task()
            cleanup = asyncio.create_task(
                self._retire_owned_generation_locked(
                    child,
                    generation,
                    (reader_task, stderr_task),
                    excluded_task=current,
                )
            )
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                await _await_task_after_cancellation(cleanup)
                raise

            if self._lifespan_supervised:
                self._lifecycle_events.put_nowait("unavailable")
                return

            self._lifecycle_events.put_nowait("unavailable")

            try:
                replacement, replacement_generation = await self._install_new_child()
                await self._initialize_generation(replacement, replacement_generation)
            except BaseException as error:
                if "replacement" in locals():
                    await self._discard_generation_locked(
                        replacement, replacement_generation
                    )
                if isinstance(error, asyncio.CancelledError):
                    raise
                self._lifecycle_events.put_nowait("relaunch_failed")
                return
            if (
                replacement is not self._child
                or replacement_generation != self._generation
            ):
                await self._discard_generation_locked(
                    replacement, replacement_generation
                )
                return
            self._ready_generation = replacement_generation
            self._lifecycle_events.put_nowait("ready")

    async def _discard_generation_locked(self, child: Any, generation: int) -> None:
        if child is None or generation != self._generation:
            return
        if child is not self._child:
            return
        self._generation += 1
        self._ready_generation = None
        reader_task = self._reader_task
        stderr_task = self._stderr_task
        cleanup = asyncio.create_task(
            self._retire_owned_generation_locked(
                child,
                generation,
                (reader_task, stderr_task),
                excluded_task=None,
            )
        )
        await _await_task_after_cancellation(cleanup)

    async def _retire_owned_generation_locked(
        self,
        child: Any,
        generation: int,
        tasks: tuple[asyncio.Task[None] | None, ...],
        *,
        excluded_task: asyncio.Task[Any] | None,
    ) -> None:
        async with self._writer_lock:
            self._fail_pending(generation)
            self._correlations.clear()
            await self._terminate_and_reap(child)
        current = asyncio.current_task()
        for task in tasks:
            if (
                task is not None
                and task is not current
                and task is not excluded_task
                and not task.done()
            ):
                task.cancel()
        await asyncio.gather(
            *(
                task
                for task in tasks
                if task is not None
                and task is not current
                and task is not excluded_task
            ),
            return_exceptions=True,
        )
        if self._child is child:
            self._child = None
        if self._reader_task is tasks[0]:
            self._reader_task = None
        if self._stderr_task is tasks[1]:
            self._stderr_task = None

    def _publish_event(
        self, event: AppServerEvent, *, generation: int | None = None
    ) -> None:
        if generation is not None:
            if (
                generation != self._generation
                and not (self._stopping and generation == self._shutdown_generation)
            ) or self._overflow_generation == generation:
                return
        target = self._shutdown_events if self._stopping else self._events
        try:
            target.put_nowait(event)
        except asyncio.QueueFull:
            raise _EventQueueOverflow("event queue capacity exceeded") from None

    def _signal_event_overflow(self, generation: int) -> None:
        if self._overflow_generation == generation:
            return
        self._overflow_generation = generation
        target = self._shutdown_events if self._stopping else self._events
        while True:
            try:
                target.get_nowait()
            except asyncio.QueueEmpty:
                break
            else:
                target.task_done()
        target.put_nowait(
            AppServerEvent(
                kind="protocol_failure",
                thread_id=None,
                turn_id=None,
                payload={"category": "event_queue_overflow"},
            )
        )

    def _retire_turn_correlations(self, thread_id: str, turn_id: str) -> None:
        for key, correlation in tuple(self._correlations.items()):
            if correlation.thread_id != thread_id:
                continue
            if turn_id in {
                correlation.notification_turn_id,
                correlation.response_turn_id,
            }:
                correlation.terminal_seen = True
                if correlation.response_turn_id is not None:
                    self._correlations.pop(key, None)

    def _retire_pending_correlation(self, pending: _Pending) -> None:
        if pending.correlation_key is not None:
            self._correlations.pop(pending.correlation_key, None)

    def _reject_turn_correlation(
        self,
        key: tuple[str, str],
        correlation: _TurnCorrelation,
        generation: int,
    ) -> None:
        self._correlations.pop(key, None)
        if (
            correlation.early_identity is not None
            and not correlation.early_identity.done()
        ):
            correlation.early_identity.set_exception(
                ProtocolFailure("turn identity mismatch")
            )
        self._publish_event(
            AppServerEvent(
                kind="protocol_failure",
                thread_id=correlation.thread_id,
                turn_id=None,
                payload={"category": "turn_identity_mismatch"},
            ),
            generation=generation,
        )

    def _fail_pending(self, generation: int | None = None) -> None:
        for request_id, pending in tuple(self._pending.items()):
            if generation is not None and pending.generation != generation:
                continue
            self._pending.pop(request_id, None)
            if pending.future.done():
                continue
            failure: TransportFailure
            if pending.write_started:
                failure = AmbiguousWriteFailure("request interrupted after write")
            else:
                failure = ZeroByteWriteFailure("zero request bytes written")
            pending.future.set_exception(failure)

    async def _terminate_and_reap(self, child: Any) -> None:
        reap = asyncio.create_task(self._terminate_and_reap_once(child))
        try:
            await asyncio.shield(reap)
        except asyncio.CancelledError:
            await _await_task_after_cancellation(reap)
            raise

    async def _terminate_and_reap_once(self, child: Any) -> None:
        if child.returncode is None:
            child.terminate()
        try:
            await asyncio.wait_for(child.wait(), _STOP_TIMEOUT_SECONDS)
        except TimeoutError:
            child.kill()
            await child.wait()

    def _thread_identity(
        self, response: Mapping[str, Any], expected_thread_id: str | None
    ) -> ThreadIdentity:
        thread = _mapping_member(response, "thread")
        thread_id = thread.get("id")
        _validate_identity(thread_id)
        if expected_thread_id is not None and thread_id != expected_thread_id:
            _protocol_failure()
        sandbox = response.get("sandbox")
        if (
            thread.get("ephemeral") is not False
            or thread.get("cwd") != self._cwd
            or response.get("cwd") != self._cwd
            or not isinstance(sandbox, Mapping)
            or sandbox.get("type") != "dangerFullAccess"
            or response.get("approvalPolicy") != "never"
        ):
            _protocol_failure()
        return ThreadIdentity(
            thread_id=thread_id,
            ephemeral=False,
            cwd=self._cwd,
            sandbox="dangerFullAccess",
            approval_policy="never",
        )

    def _turn_identity(
        self, response: Mapping[str, Any], expected_thread_id: str
    ) -> TurnIdentity:
        turn = _mapping_member(response, "turn")
        turn_id = turn.get("id")
        _validate_identity(turn_id)
        response_thread_id = turn.get("threadId")
        if response_thread_id is not None and response_thread_id != expected_thread_id:
            _protocol_failure()
        return TurnIdentity(thread_id=expected_thread_id, turn_id=turn_id)

    def _turn_snapshot(self, value: object) -> TurnSnapshot:
        if not isinstance(value, dict):
            _protocol_failure()
        turn_id = value.get("id")
        _validate_identity(turn_id)
        status = value.get("status")
        items_view = value.get("itemsView", "not_loaded")
        if items_view == "notLoaded":
            items_view = "not_loaded"
        items = value.get("items", [])
        if (
            not isinstance(status, str)
            or items_view not in {"full", "summary", "not_loaded"}
            or not isinstance(items, list)
            or not all(isinstance(item, dict) for item in items)
        ):
            _protocol_failure()
        return TurnSnapshot(
            turn_id=turn_id,
            status=status,
            items_view=items_view,
            items=tuple(items),
        )


def _mapping_member(document: Mapping[str, Any], name: str) -> Mapping[str, Any]:
    value = document.get(name)
    if not isinstance(value, dict):
        _protocol_failure()
    return value


def _validate_identity(value: object) -> None:
    if (
        not isinstance(value, str)
        or not 1 <= len(value) <= 255
        or any(ord(character) < 0x21 or ord(character) > 0x7E for character in value)
    ):
        _protocol_failure()


def _protocol_failure() -> NoReturn:
    raise ProtocolFailure("invalid child protocol")


def _notification_thread_id(params: Mapping[str, Any]) -> str | None:
    value = params.get("threadId")
    if isinstance(value, str):
        return value
    turn = params.get("turn")
    if isinstance(turn, dict) and isinstance(turn.get("threadId"), str):
        return turn["threadId"]
    return None


def _notification_turn_id(params: Mapping[str, Any]) -> str | None:
    value = params.get("turnId")
    if isinstance(value, str):
        return value
    turn = params.get("turn")
    if isinstance(turn, dict) and isinstance(turn.get("id"), str):
        return turn["id"]
    return None


def _notification_client_id(params: Mapping[str, Any]) -> str | None:
    turn = params.get("turn")
    if not isinstance(turn, dict):
        return None
    items = turn.get("items")
    if not isinstance(items, list):
        return None
    matches = {
        item.get("clientId")
        for item in items
        if isinstance(item, dict)
        and item.get("type") == "userMessage"
        and isinstance(item.get("clientId"), str)
    }
    if len(matches) == 1:
        return matches.pop()
    return None


def _stderr_category(chunk: bytes) -> str:
    lowered = chunk.lower()
    if b"fatal" in lowered or b"panic" in lowered:
        return "fatal"
    if b"error" in lowered:
        return "error"
    if b"warn" in lowered:
        return "warning"
    return "diagnostic"


def _consume_background_future(
    future: asyncio.Future[Mapping[str, Any]],
) -> None:
    if future.cancelled():
        return
    future.exception()


async def _await_task_after_cancellation(task: asyncio.Task[Any]) -> Any:
    while True:
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            if task.done():
                return task.result()
