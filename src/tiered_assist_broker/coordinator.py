"""Serialize durable prompt starts and identity-matched terminal settlement."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass
import time
from typing import Any, Literal, Protocol
import uuid

from tiered_assist_broker.app_server import (
    AmbiguousWriteFailure,
    AppServer,
    AppServerEvent,
    ProtocolFailure,
    ThreadUnavailable,
    ThreadSnapshot,
    TransportFailure,
    ZeroByteWriteFailure,
)
from tiered_assist_broker.contracts import HealthReason
from tiered_assist_broker.database import (
    ActiveRecovery,
    AttachmentRecovery,
    BrokerDatabase,
    RecoverySnapshot,
    TerminalWrite,
)
from tiered_assist_broker.output import (
    TerminalOutputMissing,
    fixed_failure_result,
    select_terminal_result,
)


@dataclass(frozen=True, slots=True)
class _ActiveBinding:
    request_id: str
    attachment_id: str
    thread_id: str
    turn_id: str


class _HealthState(Protocol):
    reasons: set[HealthReason]


type _InterruptionCode = Literal[
    "submission_ambiguous",
    "protocol_failure",
    "turn_interrupted",
    "thread_unavailable",
    "settings_mismatch",
    "recovery_exhausted",
]


class Coordinator:
    """Own the single app-server write lane and settle exact live events."""

    def __init__(
        self,
        database: BrokerDatabase,
        app_server: AppServer,
        health: _HealthState,
        *,
        expected_cwd: str,
        now_ms: Callable[[], int] | None = None,
    ) -> None:
        self._database = database
        self._app_server = app_server
        self._health = health
        self._expected_cwd = expected_cwd
        self._now_ms = now_ms or (lambda: time.time_ns() // 1_000_000)
        self._work: asyncio.Queue[str | None] = asyncio.Queue()
        self._bindings: dict[tuple[str, str], _ActiveBinding] = {}
        self._starting = True
        self._app_server_available = True
        self._deferred_work: set[str] = set()
        self._zero_byte_retried: set[str] = set()

    def notify_work(self, request_id: str) -> None:
        """Queue a canonical request-ID wake hint; SQLite remains authoritative."""

        try:
            canonical = str(uuid.UUID(request_id))
        except (ValueError, AttributeError, TypeError):
            raise ValueError("work hint must be a canonical request UUID") from None
        if canonical != request_id:
            raise ValueError("work hint must be a canonical request UUID")
        if not self._starting:
            return
        if not self._app_server_available:
            self._deferred_work.add(request_id)
            return
        self._work.put_nowait(request_id)

    async def recover(self, snapshot: RecoverySnapshot) -> None:
        """Resume each durable thread once and settle or observe exact turns."""

        idle_by_thread: dict[str, list[AttachmentRecovery]] = {}
        active_by_thread: dict[str, list[ActiveRecovery]] = {}
        for idle in snapshot.idle_attachments:
            idle_by_thread.setdefault(idle.thread_id, []).append(idle)
        for active in snapshot.active_prompts:
            active_by_thread.setdefault(active.thread_id, []).append(active)

        thread_ids = tuple(dict.fromkeys((*idle_by_thread, *active_by_thread)))
        for thread_id in thread_ids:
            try:
                identity = await self._app_server.thread_resume(thread_id)
            except ThreadUnavailable:
                for idle in idle_by_thread.get(thread_id, ()):
                    await self._detach_idle_attachment(idle.attachment_id)
                for active in active_by_thread.get(thread_id, ()):
                    await self._interrupt_request(
                        active.request_id, "thread_unavailable"
                    )
                continue

            if (
                identity.thread_id != thread_id
                or identity.ephemeral is not False
                or identity.cwd != self._expected_cwd
                or identity.sandbox != "dangerFullAccess"
                or identity.approval_policy != "never"
            ):
                raise ProtocolFailure("resumed thread settings mismatch")

            for active in active_by_thread.get(thread_id, ()):
                self.register_recovery_observation(active)
                self._app_server.register_resumed_observation(
                    thread_id, active.turn_id
                )
                try:
                    snapshot_read = await self._app_server.thread_read(
                        thread_id, active.turn_id
                    )
                except ThreadUnavailable:
                    await self._interrupt_binding(
                        self._bindings[(thread_id, active.turn_id)],
                        "thread_unavailable",
                    )
                    continue
                except ProtocolFailure:
                    raise

                turn = snapshot_read.turns[0]
                if turn.status in {
                    "completed",
                    "failed",
                    "interrupted",
                    "cancelled",
                }:
                    await self._route_event(
                        AppServerEvent(
                            kind="turn/completed",
                            thread_id=thread_id,
                            turn_id=active.turn_id,
                            payload={
                                "threadId": thread_id,
                                "turn": {
                                    "id": turn.turn_id,
                                    "status": turn.status,
                                    "itemsView": turn.items_view,
                                    "items": list(turn.items),
                                },
                            },
                        )
                    )
                else:
                    continue

    def register_recovery_observation(self, active: ActiveRecovery) -> None:
        """Bind one exact durable identity before shutdown/recovery events flow."""

        self._register_recovery(active)

    def set_app_server_available(self, available: bool) -> None:
        """Gate starts without discarding durable wake hints."""

        self._app_server_available = available
        if available and self._starting:
            deferred = tuple(self._deferred_work)
            self._deferred_work.clear()
            for request_id in deferred:
                self._work.put_nowait(request_id)

    def stop_starting_turns(self) -> None:
        self._starting = False
        self._app_server_available = False
        self._deferred_work.clear()
        self._work.put_nowait(None)

    async def run(self) -> None:
        events = self._app_server.events().__aiter__()
        work_task = asyncio.create_task(self._work.get())
        event_task = asyncio.create_task(anext(events))
        try:
            while True:
                done, _ = await asyncio.wait(
                    (work_task, event_task), return_when=asyncio.FIRST_COMPLETED
                )
                if work_task in done:
                    request_id = work_task.result()
                    work_task = asyncio.create_task(self._work.get())
                    if (
                        request_id is not None
                        and self._starting
                        and self._app_server_available
                    ):
                        await self._start_work(request_id)
                    elif request_id is not None and self._starting:
                        self._deferred_work.add(request_id)
                if event_task in done:
                    event = event_task.result()
                    event_task = asyncio.create_task(anext(events))
                    await self._route_event(event)
        finally:
            work_task.cancel()
            event_task.cancel()
            await asyncio.gather(work_task, event_task, return_exceptions=True)

    def _register_recovery(self, active: ActiveRecovery) -> None:
        binding = _ActiveBinding(
            active.request_id,
            active.attachment_id,
            active.thread_id,
            active.turn_id,
        )
        self._bindings[(active.thread_id, active.turn_id)] = binding

    async def _detach_idle_attachment(self, attachment_id: str) -> None:
        async with self._database._write_lock:
            connection = self._database._begin()
            try:
                connection.execute(
                    """UPDATE attachments SET state='detached', state_changed_at_ms=?
                       WHERE attachment_id=? AND state!='detached'""",
                    (self._now_ms(), attachment_id),
                )
                connection.execute(
                    """UPDATE requests SET delivery_state='suppressed',
                           next_delivery_attempt_at_ms=NULL, delivery_error=NULL
                       WHERE attachment_id=? AND delivery_state='pending'""",
                    (attachment_id,),
                )
                connection.commit()
            except BaseException:
                connection.rollback()
                raise

    async def _start_work(self, request_id: str) -> None:
        work = await self._database.lookup_active_prompt(request_id)
        if work is None:
            return
        try:
            thread_id = work.thread_id
            if thread_id is None:
                identity = await self._app_server.thread_start()
                thread_id = identity.thread_id
                await self._database.bind_thread(
                    work.attachment_id, thread_id, self._now_ms()
                )
            turn = await self._app_server.turn_start(
                thread_id, work.request_id, work.text
            )
            if turn.thread_id != thread_id:
                raise ProtocolFailure("turn thread identity mismatch")
            await self._database.bind_turn(
                work.request_id, turn.turn_id, self._now_ms()
            )
            binding = _ActiveBinding(
                work.request_id, work.attachment_id, thread_id, turn.turn_id
            )
            self._bindings[(thread_id, turn.turn_id)] = binding
            self._zero_byte_retried.discard(work.request_id)
        except ZeroByteWriteFailure:
            if work.request_id not in self._zero_byte_retried and self._starting:
                self._zero_byte_retried.add(work.request_id)
                self.notify_work(work.request_id)
            else:
                self._health.reasons.add(HealthReason.APP_SERVER_UNAVAILABLE)
        except AmbiguousWriteFailure:
            await self._interrupt_request(work.request_id, "submission_ambiguous")
        except ProtocolFailure:
            await self._interrupt_request(work.request_id, "protocol_failure")
        except TransportFailure:
            self._health.reasons.add(HealthReason.APP_SERVER_UNAVAILABLE)
            self._app_server_available = False
            self._deferred_work.add(work.request_id)

    async def _route_event(self, event: AppServerEvent) -> None:
        if event.kind == "broker/event_barrier":
            completed = event.payload.get("completed")
            if isinstance(completed, asyncio.Future) and not completed.done():
                completed.set_result(None)
            return
        if event.kind == "protocol_failure":
            candidates = [
                binding
                for binding in self._bindings.values()
                if event.thread_id is None or binding.thread_id == event.thread_id
            ]
            for binding in candidates:
                await self._interrupt_binding(binding, "protocol_failure")
            return
        if event.kind != "turn/completed":
            return
        if event.thread_id is None or event.turn_id is None:
            return
        binding = self._bindings.get((event.thread_id, event.turn_id))
        if binding is None:
            return

        status = _completed_status(event.payload)
        if status == "completed":
            terminal = await self._successful_terminal(binding, event.payload)
        elif status == "failed":
            terminal = TerminalWrite(
                terminal_status="failed",
                result=fixed_failure_result(),
                error_code="codex_turn_failed",
                codex_error_info="other",
                delivery_state="pending",
            )
        elif status in {"interrupted", "cancelled"}:
            await self._interrupt_binding(binding, "turn_interrupted")
            return
        else:
            await self._interrupt_binding(binding, "protocol_failure")
            return

        promotion = await self._database.settle(
            binding.request_id, terminal, self._now_ms()
        )
        self._bindings.pop((binding.thread_id, binding.turn_id), None)
        if promotion is not None:
            self.notify_work(promotion.request_id)

    async def _successful_terminal(
        self, binding: _ActiveBinding, payload: Mapping[str, Any]
    ) -> TerminalWrite:
        thread_read: object | None = None
        if _terminal_items_need_read(payload):
            try:
                snapshot = await self._app_server.thread_read(
                    binding.thread_id, binding.turn_id
                )
                thread_read = _snapshot_payload(snapshot, binding.turn_id)
            except ProtocolFailure:
                return _interrupted("protocol_failure")
            except TransportFailure:
                return _interrupted("thread_unavailable")
        try:
            result = select_terminal_result(payload, thread_read)
        except TerminalOutputMissing:
            return TerminalWrite(
                terminal_status="failed",
                result=fixed_failure_result(),
                error_code="terminal_output_missing",
                codex_error_info=None,
                delivery_state="pending",
            )
        return TerminalWrite(
            terminal_status="succeeded",
            result=result,
            error_code=None,
            codex_error_info=None,
            delivery_state="pending",
        )

    async def _interrupt_request(
        self, request_id: str, code: _InterruptionCode
    ) -> None:
        await self._database.settle(request_id, _interrupted(code), self._now_ms())

    async def _interrupt_binding(
        self, binding: _ActiveBinding, code: _InterruptionCode
    ) -> None:
        await self._database.settle(
            binding.request_id, _interrupted(code), self._now_ms()
        )
        self._bindings.pop((binding.thread_id, binding.turn_id), None)


def _completed_status(payload: Mapping[str, Any]) -> object:
    turn = payload.get("turn")
    return turn.get("status") if isinstance(turn, Mapping) else None


def _terminal_items_need_read(payload: Mapping[str, Any]) -> bool:
    turn = payload.get("turn")
    if not isinstance(turn, Mapping) or turn.get("itemsView") != "full":
        return True
    items = turn.get("items")
    if not isinstance(items, list):
        return True
    return not any(
        isinstance(item, Mapping)
        and item.get("type") == "agentMessage"
        and item.get("phase") in {"final_answer", None}
        and isinstance(item.get("text"), str)
        for item in items
    )


def _snapshot_payload(snapshot: ThreadSnapshot, turn_id: str) -> Mapping[str, Any]:
    turns = [turn for turn in snapshot.turns if turn.turn_id == turn_id]
    if len(turns) != 1:
        raise ProtocolFailure("exact turn missing from thread read")
    turn = turns[0]
    return {
        "turn": {
            "id": turn.turn_id,
            "status": turn.status,
            "itemsView": turn.items_view,
            "items": list(turn.items),
        }
    }


def _interrupted(code: _InterruptionCode) -> TerminalWrite:
    return TerminalWrite(
        terminal_status="interrupted",
        result=None,
        error_code=code,
        codex_error_info=None,
        delivery_state="not_applicable",
    )
