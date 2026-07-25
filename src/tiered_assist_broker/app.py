"""FastAPI application factory for the Tiered Assist broker."""

import asyncio
import base64
import binascii
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
import hmac
import httpx
import re
import time

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

from tiered_assist_broker.app_server import AppServer, AppServerFailure
from tiered_assist_broker.config import BrokerConfig
from tiered_assist_broker.coordinator import Coordinator
from tiered_assist_broker.contracts import (
    Action,
    HealthReason,
    ValidationFailure,
    encode_error,
    encode_receipt,
    parse_ingress,
    read_bounded_body,
)
from tiered_assist_broker.database import (
    BrokerDatabase,
    DatabaseIntegrityError,
    RecoverySnapshot,
    RequestIdConflict,
    SchemaMismatch,
)
from tiered_assist_broker.delivery import DeliveryWorker


_REASON_PRIORITY = (
    HealthReason.SHUTTING_DOWN,
    HealthReason.DATABASE_UNAVAILABLE,
    HealthReason.RECOVERING,
    HealthReason.STARTING,
    HealthReason.APP_SERVER_UNAVAILABLE,
)
_ALWAYS_BLOCKING_REASONS = frozenset(
    {
        HealthReason.STARTING,
        HealthReason.RECOVERING,
        HealthReason.DATABASE_UNAVAILABLE,
        HealthReason.SHUTTING_DOWN,
    }
)
_TOKEN_TEXT_PATTERN = re.compile(rb"[A-Za-z0-9_-]{43}")
_UNAUTHORIZED = b'{"error":"unauthorized"}'
_CONFLICT = b'{"error":"request_id_conflict"}'


@dataclass(slots=True)
class HealthState:
    reasons: set[HealthReason] = field(
        default_factory=lambda: {HealthReason.STARTING}
    )

    def response(self) -> JSONResponse:
        for reason in _REASON_PRIORITY:
            if reason in self.reasons:
                return JSONResponse(
                    status_code=503,
                    content={"status": "degraded", "reason": reason.value},
                )
        return JSONResponse(status_code=200, content={"status": "ready"})

    def blocks_new(self, action: Action) -> bool:
        if self.reasons & _ALWAYS_BLOCKING_REASONS:
            return True
        return (
            action is Action.PROMPT
            and HealthReason.APP_SERVER_UNAVAILABLE in self.reasons
        )


@dataclass(slots=True)
class _LaunchCadence:
    failures: int = 0

    def next_delay(self) -> float:
        delays = (1.0, 5.0, 30.0)
        delay = delays[min(self.failures, len(delays) - 1)]
        self.failures += 1
        return delay

    def note_healthy(self, elapsed_seconds: float) -> None:
        if elapsed_seconds >= 60.0:
            self.failures = 0


async def _startup_classification(
    database: BrokerDatabase, now_ms: int
) -> RecoverySnapshot:
    """Finish section-8.1 classifications in the existing write transaction lane."""

    async with database._write_lock:
        connection = database._begin()
        try:
            incomplete = tuple(
                row[0]
                for row in connection.execute(
                    """SELECT DISTINCT r.attachment_id
                       FROM requests AS r
                       JOIN attachments AS a ON a.attachment_id=r.attachment_id
                       WHERE r.processing_state='active'
                         AND (a.thread_id IS NULL OR r.turn_id IS NULL)"""
                )
            )
            if incomplete:
                placeholders = ",".join("?" for _ in incomplete)
                connection.execute(
                    f"""UPDATE requests
                        SET processing_state='terminal', terminal_status='interrupted',
                            error_code='submission_ambiguous',
                            delivery_state='not_applicable'
                        WHERE processing_state='active'
                          AND attachment_id IN ({placeholders})""",
                    incomplete,
                )
                connection.execute(
                    f"""UPDATE requests
                        SET processing_state='terminal', terminal_status='discarded',
                            delivery_state='not_applicable'
                        WHERE processing_state='waiting'
                          AND attachment_id IN ({placeholders})""",
                    incomplete,
                )
                connection.execute(
                    f"""UPDATE attachments
                        SET state='detached', state_changed_at_ms=?
                        WHERE attachment_id IN ({placeholders})""",
                    (now_ms, *incomplete),
                )

            orphaned_waiting = tuple(
                row[0]
                for row in connection.execute(
                    """SELECT DISTINCT waiting.attachment_id
                       FROM requests AS waiting
                       WHERE waiting.processing_state='waiting'
                         AND NOT EXISTS (
                           SELECT 1 FROM requests AS active
                           WHERE active.attachment_id=waiting.attachment_id
                             AND active.processing_state='active'
                         )"""
                )
            )
            if orphaned_waiting:
                placeholders = ",".join("?" for _ in orphaned_waiting)
                connection.execute(
                    f"""UPDATE requests
                        SET processing_state='terminal', terminal_status='interrupted',
                            error_code='recovery_exhausted',
                            delivery_state='not_applicable'
                        WHERE processing_state='waiting'
                          AND attachment_id IN ({placeholders})""",
                    orphaned_waiting,
                )
                connection.execute(
                    f"""UPDATE attachments
                        SET state='detached', state_changed_at_ms=?
                        WHERE attachment_id IN ({placeholders})""",
                    (now_ms, *orphaned_waiting),
                )

            connection.execute(
                """UPDATE attachments
                   SET state='detached', state_changed_at_ms=?
                   WHERE state!='detached'
                     AND (
                       (thread_id IS NULL AND NOT EXISTS (
                         SELECT 1 FROM requests AS active
                         WHERE active.attachment_id=attachments.attachment_id
                           AND active.processing_state='active'
                       ))
                       OR
                       (state='detach_after_turn' AND NOT EXISTS (
                         SELECT 1 FROM requests AS active
                         WHERE active.attachment_id=attachments.attachment_id
                           AND active.processing_state='active'
                       ))
                     )""",
                (now_ms,),
            )
            snapshot = database._classify()
            connection.commit()
            return snapshot
        except BaseException:
            connection.rollback()
            raise


def _mark_app_server_unavailable(
    health: HealthState, coordinator: Coordinator
) -> None:
    coordinator.set_app_server_available(False)
    health.reasons.discard(HealthReason.STARTING)
    health.reasons.discard(HealthReason.RECOVERING)
    health.reasons.add(HealthReason.APP_SERVER_UNAVAILABLE)


async def _recover_ready_connection(
    app_server: AppServer,
    coordinator: Coordinator,
    database: BrokerDatabase,
    health: HealthState,
) -> bool:
    coordinator.set_app_server_available(False)
    health.reasons.discard(HealthReason.APP_SERVER_UNAVAILABLE)
    health.reasons.add(HealthReason.RECOVERING)
    try:
        snapshot = await database.open_and_classify()
        await coordinator.recover(snapshot)
    except AppServerFailure:
        _mark_app_server_unavailable(health, coordinator)
        await app_server.stop()
        flush_events = getattr(app_server, "flush_events", None)
        if flush_events is not None:
            await flush_events()
        return False
    coordinator.set_app_server_available(True)
    health.reasons.discard(HealthReason.STARTING)
    health.reasons.discard(HealthReason.RECOVERING)
    health.reasons.discard(HealthReason.APP_SERVER_UNAVAILABLE)
    return True


async def _wait_retry_or_shutdown(
    shutdown: asyncio.Event, delay: float
) -> bool:
    try:
        await asyncio.wait_for(shutdown.wait(), timeout=delay)
    except TimeoutError:
        return True
    return False


async def _supervise_app_server(
    app_server: AppServer,
    coordinator: Coordinator,
    database: BrokerDatabase,
    health: HealthState,
    shutdown: asyncio.Event,
) -> None:
    cadence = _LaunchCadence()
    lifecycle_factory = getattr(app_server, "lifecycle_events", None)
    lifecycle = None if lifecycle_factory is None else lifecycle_factory().__aiter__()
    needs_launch = True
    healthy_since: float | None = None
    cadence_reset = False
    lifecycle_read: asyncio.Task[str] | None = None

    while not shutdown.is_set():
        if needs_launch:
            try:
                await app_server.start()
            except AppServerFailure:
                _mark_app_server_unavailable(health, coordinator)
                if not await _wait_retry_or_shutdown(
                    shutdown, cadence.next_delay()
                ):
                    return
                continue
            if not await _recover_ready_connection(
                app_server, coordinator, database, health
            ):
                if not await _wait_retry_or_shutdown(
                    shutdown, cadence.next_delay()
                ):
                    return
                continue
            healthy_since = time.monotonic()
            cadence_reset = False
            needs_launch = False

        if lifecycle is None:
            await shutdown.wait()
            return

        timeout: float | None = None
        if healthy_since is not None and not cadence_reset:
            timeout = max(0.0, 60.0 - (time.monotonic() - healthy_since))
        try:
            if lifecycle_read is None:
                lifecycle_read = asyncio.create_task(anext(lifecycle))
            if timeout is None:
                event = await lifecycle_read
            else:
                event = await asyncio.wait_for(
                    asyncio.shield(lifecycle_read), timeout=timeout
                )
        except TimeoutError:
            if healthy_since is not None:
                cadence.note_healthy(time.monotonic() - healthy_since)
            cadence_reset = True
            continue
        except asyncio.CancelledError:
            if lifecycle_read is not None:
                lifecycle_read.cancel()
                await asyncio.gather(lifecycle_read, return_exceptions=True)
            raise
        lifecycle_read = None

        if event == "unavailable":
            if healthy_since is not None:
                cadence.note_healthy(time.monotonic() - healthy_since)
            healthy_since = None
            cadence_reset = False
            _mark_app_server_unavailable(health, coordinator)
            if not await _wait_retry_or_shutdown(shutdown, cadence.next_delay()):
                return
            needs_launch = True
            continue
        if event == "ready":
            if await _recover_ready_connection(
                app_server, coordinator, database, health
            ):
                healthy_since = time.monotonic()
                cadence_reset = False
                continue
            if not await _wait_retry_or_shutdown(shutdown, cadence.next_delay()):
                return
            needs_launch = True
            continue
        if event == "relaunch_failed":
            if not await _wait_retry_or_shutdown(shutdown, cadence.next_delay()):
                return
            needs_launch = True


def _json_response(body: bytes, status_code: int) -> Response:
    return Response(content=body, status_code=status_code, media_type="application/json")


def _is_authenticated(request: Request, expected_token: bytes) -> bool:
    authorization = [
        value
        for name, value in request.scope["headers"]
        if name.lower() == b"authorization"
    ]
    candidate = b"\x00" * 32
    structurally_valid = False
    if len(authorization) == 1 and authorization[0].startswith(b"Bearer "):
        encoded = authorization[0][7:]
        if _TOKEN_TEXT_PATTERN.fullmatch(encoded) is not None:
            try:
                candidate = base64.b64decode(
                    encoded + b"=", altchars=b"-_", validate=True
                )
                structurally_valid = len(candidate) == 32
            except binascii.Error:
                pass
    matches = hmac.compare_digest(candidate, expected_token)
    return structurally_valid and matches


def create_app() -> FastAPI:
    config = BrokerConfig.from_environment()
    shared_token = config.load_shared_token()
    health = HealthState()
    database = BrokerDatabase(config.state_root / "state" / "broker.sqlite3")
    app_server = AppServer(
        command=(str(config.codex_executable), "app-server", "--stdio"),
        cwd=str(config.codex_cwd),
    )
    enable_supervision = getattr(app_server, "enable_lifespan_supervision", None)
    if enable_supervision is not None:
        enable_supervision()
    coordinator = Coordinator(
        database, app_server, health, expected_cwd=str(config.codex_cwd)
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        coordinator_task: asyncio.Task[None] | None = None
        supervisor_task: asyncio.Task[None] | None = None
        delivery_task: asyncio.Task[None] | None = None
        delivery_worker: DeliveryWorker | None = None
        delivery_client: httpx.AsyncClient | None = None
        database_classified = False
        supervisor_shutdown = asyncio.Event()
        try:
            try:
                await database.open_and_classify()
                await _startup_classification(
                    database, time.time_ns() // 1_000_000
                )
                database_classified = True
            except (DatabaseIntegrityError, SchemaMismatch, OSError):
                health.reasons.add(HealthReason.DATABASE_UNAVAILABLE)
                health.reasons.discard(HealthReason.STARTING)

            if not database_classified:
                yield
                return

            delivery_client = httpx.AsyncClient(
                verify=True, trust_env=False, follow_redirects=False
            )
            delivery_worker = DeliveryWorker(
                database, delivery_client, shared_token, config.callback_url
            )
            app.state.delivery_client = delivery_client
            app.state.delivery_worker = delivery_worker
            delivery_task = asyncio.create_task(delivery_worker.run())
            coordinator.set_app_server_available(False)
            coordinator_task = asyncio.create_task(coordinator.run())
            supervisor_task = asyncio.create_task(
                _supervise_app_server(
                    app_server,
                    coordinator,
                    database,
                    health,
                    supervisor_shutdown,
                )
            )
            for _ in range(3):
                await asyncio.sleep(0)
            yield
        finally:
            if database_classified:
                async with database._write_lock:
                    health.reasons.add(HealthReason.SHUTTING_DOWN)
                    coordinator.stop_starting_turns()
                    supervisor_shutdown.set()
                    if delivery_worker is not None:
                        delivery_worker.stop_new_commits()
            else:
                health.reasons.add(HealthReason.SHUTTING_DOWN)

            if supervisor_task is not None:
                supervisor_task.cancel()
                await asyncio.gather(supervisor_task, return_exceptions=True)

            await app_server.stop()
            flush_events = getattr(app_server, "flush_events", None)
            if flush_events is not None and coordinator_task is not None:
                await flush_events()

            if database_classified:
                await database.interrupt_unidentified_active(
                    time.time_ns() // 1_000_000
                )
            if coordinator_task is not None:
                coordinator_task.cancel()
                await asyncio.gather(coordinator_task, return_exceptions=True)
            if delivery_task is not None:
                await asyncio.gather(delivery_task, return_exceptions=True)
            if delivery_client is not None:
                await delivery_client.aclose()
            await database.close()

    app = FastAPI(
        openapi_url=None,
        docs_url=None,
        redoc_url=None,
        lifespan=lifespan,
    )
    app.state.config = config
    app.state.health = health
    app.state.database = database
    app.state.app_server = app_server
    app.state.coordinator = coordinator

    @app.get("/tiered-assist/broker/health", include_in_schema=False)
    async def health_response() -> JSONResponse:
        return health.response()

    @app.post("/tiered-assist/broker/requests", include_in_schema=False)
    async def ingress(request: Request) -> Response:
        if not _is_authenticated(request, shared_token):
            return _json_response(_UNAUTHORIZED, 401)

        try:
            body = await read_bounded_body(request.stream())
            ingress_request = parse_ingress(
                body, request.headers.get("content-type")
            )
        except ValidationFailure:
            return _json_response(encode_error(), 422)

        async with database._write_lock:
            if health.blocks_new(ingress_request.action):
                try:
                    committed = database._lookup_ingress(ingress_request)
                except RequestIdConflict:
                    return _json_response(_CONFLICT, 409)
                except RuntimeError:
                    if HealthReason.DATABASE_UNAVAILABLE in health.reasons:
                        return health.response()
                    raise
                if committed is None:
                    return health.response()
                return _json_response(encode_receipt(committed), 200)

            try:
                receipt = database._apply_ingress_transaction(
                    ingress_request, time.time_ns() // 1_000_000
                )
            except RequestIdConflict:
                return _json_response(_CONFLICT, 409)

        if receipt.reason == "prompt_accepted":
            coordinator.notify_work(receipt.request_id)

        return _json_response(encode_receipt(receipt), 200)

    return app
