"""Schema-v1 SQLite ownership and durable broker state transitions."""

from __future__ import annotations

import asyncio
import os
import sqlite3
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from tiered_assist_broker.contracts import (
    CallbackPayload,
    IngressRequest,
    ReceiptResponse,
    TerminalResult,
)


@dataclass(frozen=True, slots=True)
class AttachmentRecovery:
    attachment_id: str
    satellite_id: str
    state: Literal["attached", "detach_after_turn", "detached"]
    thread_id: str


@dataclass(frozen=True, slots=True)
class ActiveRecovery:
    request_id: str
    attachment_id: str
    satellite_id: str
    attachment_state: Literal["attached", "detach_after_turn", "detached"]
    thread_id: str
    turn_id: str


@dataclass(frozen=True, slots=True)
class RecoverySnapshot:
    idle_attachments: tuple[AttachmentRecovery, ...]
    active_prompts: tuple[ActiveRecovery, ...]


@dataclass(frozen=True, slots=True)
class TerminalWrite:
    terminal_status: Literal["succeeded", "failed", "interrupted"]
    result: TerminalResult | None
    error_code: Literal[
        "terminal_output_missing",
        "codex_turn_failed",
        "submission_ambiguous",
        "protocol_failure",
        "turn_interrupted",
        "thread_unavailable",
        "settings_mismatch",
        "recovery_exhausted",
    ] | None
    codex_error_info: Literal[
        "authentication", "rate_limit", "context_limit", "service", "other"
    ] | None
    delivery_state: Literal["pending", "suppressed", "not_applicable"]


@dataclass(frozen=True, slots=True)
class ActivePromptWork:
    request_id: str
    attachment_id: str
    thread_id: str | None
    text: str


@dataclass(frozen=True, slots=True)
class Promotion:
    request_id: str
    attachment_id: str
    thread_id: str
    text: str


@dataclass(frozen=True, slots=True)
class DeliveryRow:
    request_id: str
    attempts: int
    next_attempt_at_ms: int


@dataclass(frozen=True, slots=True)
class DeliveryOutcome:
    kind: Literal["delivered", "retryable", "exhausting"]
    error: Literal[
        "connection",
        "tls",
        "timeout",
        "body_read",
        "response_invalid",
        "http_status",
        "other",
    ] | None


class RequestIdConflict(RuntimeError):
    """The request ID already names different immutable ingress content."""


class SchemaMismatch(RuntimeError):
    """A nonempty database does not have the exact schema-v1 structure."""


class DatabaseIntegrityError(RuntimeError):
    """SQLite did not report an exact successful quick check."""


_SCHEMA = """
CREATE TABLE attachments (
  attachment_id TEXT PRIMARY KEY NOT NULL,
  satellite_id TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('attached','detach_after_turn','detached')),
  thread_id TEXT UNIQUE,
  created_at_ms INTEGER NOT NULL CHECK (created_at_ms >= 0),
  state_changed_at_ms INTEGER NOT NULL CHECK (state_changed_at_ms >= created_at_ms),
  UNIQUE (attachment_id, satellite_id)
);
CREATE TABLE requests (
  request_id TEXT PRIMARY KEY NOT NULL,
  action TEXT NOT NULL CHECK (action IN ('prompt','done','reset')),
  satellite_id TEXT NOT NULL,
  text TEXT,
  attachment_id TEXT,
  disposition TEXT NOT NULL CHECK (disposition IN ('accepted','queued','rejected')),
  reason TEXT NOT NULL,
  acknowledgement TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL CHECK (created_at_ms >= 0),
  processing_state TEXT NOT NULL CHECK (processing_state IN ('waiting','active','terminal')),
  active_at_ms INTEGER CHECK (active_at_ms IS NULL OR active_at_ms >= created_at_ms),
  turn_id TEXT,
  terminal_status TEXT CHECK (terminal_status IN ('succeeded','failed','interrupted','discarded','rejected','control_applied')),
  spoken_summary TEXT,
  card_text TEXT,
  error_code TEXT CHECK (error_code IS NULL OR error_code IN ('terminal_output_missing','codex_turn_failed','submission_ambiguous','protocol_failure','turn_interrupted','thread_unavailable','settings_mismatch','recovery_exhausted')),
  codex_error_info TEXT CHECK (codex_error_info IS NULL OR codex_error_info IN ('authentication','rate_limit','context_limit','service','other')),
  delivery_state TEXT NOT NULL CHECK (delivery_state IN ('not_ready','pending','delivered','exhausted','suppressed','not_applicable')),
  delivery_attempts INTEGER NOT NULL DEFAULT 0 CHECK (delivery_attempts BETWEEN 0 AND 3),
  last_delivery_attempt_at_ms INTEGER CHECK (last_delivery_attempt_at_ms IS NULL OR last_delivery_attempt_at_ms >= created_at_ms),
  next_delivery_attempt_at_ms INTEGER CHECK (next_delivery_attempt_at_ms IS NULL OR next_delivery_attempt_at_ms >= created_at_ms),
  delivery_error TEXT CHECK (delivery_error IS NULL OR delivery_error IN ('connection','tls','timeout','body_read','response_invalid','http_status','other')),
  delivered_at_ms INTEGER CHECK (delivered_at_ms IS NULL OR delivered_at_ms >= created_at_ms),
  CHECK ((action='prompt' AND typeof(text)='text' AND length(text)>0 AND attachment_id IS NOT NULL) OR (action IN ('done','reset') AND text IS NULL)),
  CHECK ((processing_state='terminal') = (terminal_status IS NOT NULL)),
  CHECK ((action IN ('done','reset') AND processing_state='terminal' AND terminal_status='control_applied') OR (action='prompt' AND (terminal_status IS NULL OR terminal_status!='control_applied'))),
  CHECK ((disposition='rejected' AND processing_state='terminal' AND terminal_status='rejected') OR (disposition IN ('accepted','queued') AND (terminal_status IS NULL OR terminal_status!='rejected'))),
  CHECK (processing_state!='waiting' OR (action='prompt' AND active_at_ms IS NULL AND turn_id IS NULL)),
  CHECK (processing_state!='active' OR (action='prompt' AND active_at_ms IS NOT NULL)),
  CHECK (turn_id IS NULL OR (action='prompt' AND processing_state IN ('active','terminal') AND active_at_ms IS NOT NULL)),
  CHECK (
    (processing_state!='terminal' AND spoken_summary IS NULL AND card_text IS NULL AND error_code IS NULL AND codex_error_info IS NULL AND delivery_state='not_ready' AND delivery_attempts=0 AND last_delivery_attempt_at_ms IS NULL AND next_delivery_attempt_at_ms IS NULL AND delivery_error IS NULL AND delivered_at_ms IS NULL)
    OR processing_state='terminal'
  ),
  CHECK (
    terminal_status NOT IN ('succeeded','failed')
    OR (spoken_summary IS NOT NULL AND card_text IS NOT NULL AND length(spoken_summary)>0 AND length(card_text)>0 AND delivery_state IN ('pending','delivered','exhausted','suppressed'))
  ),
  CHECK (terminal_status!='succeeded' OR (error_code IS NULL AND codex_error_info IS NULL)),
  CHECK (terminal_status!='failed' OR (error_code IS NOT NULL AND error_code IN ('terminal_output_missing','codex_turn_failed'))),
  CHECK (terminal_status!='interrupted' OR (spoken_summary IS NULL AND card_text IS NULL AND error_code IS NOT NULL AND error_code IN ('submission_ambiguous','protocol_failure','turn_interrupted','thread_unavailable','settings_mismatch','recovery_exhausted') AND delivery_state='not_applicable')),
  CHECK (terminal_status NOT IN ('discarded','rejected','control_applied') OR (spoken_summary IS NULL AND card_text IS NULL AND error_code IS NULL AND codex_error_info IS NULL AND delivery_state='not_applicable')),
  CHECK (delivery_state NOT IN ('not_ready','not_applicable') OR (delivery_attempts=0 AND last_delivery_attempt_at_ms IS NULL AND next_delivery_attempt_at_ms IS NULL AND delivery_error IS NULL AND delivered_at_ms IS NULL)),
  CHECK ((delivery_attempts=0) = (last_delivery_attempt_at_ms IS NULL)),
  CHECK (delivery_state!='delivered' OR (delivery_attempts BETWEEN 1 AND 3 AND delivered_at_ms IS NOT NULL AND next_delivery_attempt_at_ms IS NULL)),
  CHECK (delivery_state!='exhausted' OR (delivery_attempts BETWEEN 1 AND 3 AND delivered_at_ms IS NULL AND next_delivery_attempt_at_ms IS NULL)),
  CHECK (delivery_state!='pending' OR delivered_at_ms IS NULL),
  CHECK (delivery_state!='suppressed' OR (delivered_at_ms IS NULL AND next_delivery_attempt_at_ms IS NULL)),
  CHECK (delivered_at_ms IS NULL OR (last_delivery_attempt_at_ms IS NOT NULL AND delivered_at_ms >= last_delivery_attempt_at_ms)),
  CHECK (next_delivery_attempt_at_ms IS NULL OR delivery_attempts=0 OR next_delivery_attempt_at_ms >= last_delivery_attempt_at_ms),
  FOREIGN KEY (attachment_id, satellite_id) REFERENCES attachments(attachment_id, satellite_id) ON DELETE RESTRICT,
  UNIQUE (attachment_id, turn_id)
);
CREATE UNIQUE INDEX one_current_attachment_per_satellite
  ON attachments(satellite_id) WHERE state IN ('attached','detach_after_turn');
CREATE UNIQUE INDEX one_active_prompt_per_attachment
  ON requests(attachment_id) WHERE action='prompt' AND processing_state='active';
CREATE UNIQUE INDEX one_waiting_prompt_per_attachment
  ON requests(attachment_id) WHERE action='prompt' AND processing_state='waiting';
CREATE INDEX due_delivery
  ON requests(delivery_state, next_delivery_attempt_at_ms);
PRAGMA user_version=1;
"""

_RESPONSES: dict[str, tuple[str, str]] = {
    "prompt_accepted": ("accepted", "Hal accepted your request."),
    "prompt_queued": ("queued", "Your request is queued for Hal."),
    "queue_full": ("rejected", "Hal already has a request waiting."),
    "attachment_detaching": ("rejected", "Hal is finishing the current request."),
    "done_detached": (
        "accepted",
        "Done. Your next Hal request will start a new task.",
    ),
    "done_after_turn": ("accepted", "Done. Hal is finishing up."),
    "done_noop": (
        "accepted",
        "Done. Your next Hal request will start a new task.",
    ),
    "reset_detached": (
        "accepted",
        "Reset. Your next Hal request will start a new task.",
    ),
    "reset_noop": (
        "accepted",
        "Reset. Your next Hal request will start a new task.",
    ),
}


class BrokerDatabase:
    """Own the sole broker SQLite connection and serialize all writes."""

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self._path = Path(path)
        self._connection: sqlite3.Connection | None = None
        self._write_lock = asyncio.Lock()

    async def open_and_classify(self) -> RecoverySnapshot:
        if self._connection is not None:
            return self._classify()

        create = not self._path.exists() or self._path.stat().st_size == 0
        previous_umask = os.umask(0o077)
        connection: sqlite3.Connection | None = None
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            os.chmod(self._path.parent, 0o700)
            connection = sqlite3.connect(self._path, isolation_level=None)
            self._connection = connection
            connection.row_factory = sqlite3.Row
            try:
                connection.execute("PRAGMA busy_timeout=2000")
                connection.execute("PRAGMA foreign_keys=ON")
                connection.execute("PRAGMA synchronous=FULL")
                mode = connection.execute("PRAGMA journal_mode=WAL").fetchone()[0]
            except sqlite3.DatabaseError as error:
                raise DatabaseIntegrityError("database setup failed") from error
            if str(mode).lower() != "wal":
                raise DatabaseIntegrityError("journal_mode is not WAL")
            os.chmod(self._path, 0o600)
            for suffix in ("-wal", "-shm"):
                sidecar = Path(f"{self._path}{suffix}")
                if sidecar.exists():
                    os.chmod(sidecar, 0o600)
            if create:
                connection.executescript(f"BEGIN IMMEDIATE;\n{_SCHEMA}\nCOMMIT;")
            else:
                self._verify_existing_schema()
            return self._classify()
        except BaseException:
            if connection is not None:
                connection.close()
            self._connection = None
            raise
        finally:
            os.umask(previous_umask)

    async def health_check(self) -> bool:
        connection = self._require_connection()
        try:
            rows = connection.execute("PRAGMA quick_check").fetchall()
        except sqlite3.DatabaseError:
            return False
        return [tuple(row) for row in rows] == [("ok",)]

    async def apply_ingress(
        self, request: IngressRequest, now_ms: int
    ) -> ReceiptResponse:
        async with self._write_lock:
            return self._apply_ingress_transaction(request, now_ms)

    async def lookup_ingress(
        self, request: IngressRequest
    ) -> ReceiptResponse | None:
        """Return an identical committed receipt without changing database state."""

        async with self._write_lock:
            return self._lookup_ingress(request)

    async def lookup_active_prompt(
        self, request_id: str
    ) -> ActivePromptWork | None:
        """Return committed startable prompt work without changing durable state."""

        async with self._write_lock:
            row = self._require_connection().execute(
                """SELECT r.request_id, r.attachment_id, a.thread_id, r.text
                   FROM requests AS r
                   JOIN attachments AS a ON a.attachment_id=r.attachment_id
                   WHERE r.request_id=? AND r.action='prompt'
                     AND r.processing_state='active' AND r.turn_id IS NULL
                     AND a.state IN ('attached','detach_after_turn')""",
                (request_id,),
            ).fetchone()
            return None if row is None else ActivePromptWork(*tuple(row))

    async def bind_thread(
        self, attachment_id: str, thread_id: str, now_ms: int
    ) -> None:
        del now_ms
        async with self._write_lock:
            connection = self._begin()
            try:
                row = connection.execute(
                    "SELECT thread_id FROM attachments WHERE attachment_id=?",
                    (attachment_id,),
                ).fetchone()
                if row is None:
                    raise LookupError(attachment_id)
                if row["thread_id"] not in (None, thread_id):
                    raise RuntimeError("attachment thread identity is immutable")
                connection.execute(
                    "UPDATE attachments SET thread_id=? WHERE attachment_id=? AND thread_id IS NULL",
                    (thread_id, attachment_id),
                )
                connection.commit()
            except BaseException:
                connection.rollback()
                raise

    async def bind_turn(self, request_id: str, turn_id: str, now_ms: int) -> None:
        del now_ms
        async with self._write_lock:
            connection = self._begin()
            try:
                row = connection.execute(
                    "SELECT processing_state, turn_id FROM requests WHERE request_id=?",
                    (request_id,),
                ).fetchone()
                if row is None or row["processing_state"] != "active":
                    raise LookupError(request_id)
                if row["turn_id"] not in (None, turn_id):
                    raise RuntimeError("request turn identity is immutable")
                connection.execute(
                    "UPDATE requests SET turn_id=? WHERE request_id=? AND turn_id IS NULL",
                    (turn_id, request_id),
                )
                connection.commit()
            except BaseException:
                connection.rollback()
                raise

    async def settle(
        self, request_id: str, terminal: TerminalWrite, now_ms: int
    ) -> Promotion | None:
        async with self._write_lock:
            return self._settle_transaction(request_id, terminal, now_ms)

    async def due_delivery(self, now_ms: int) -> DeliveryRow | None:
        async with self._write_lock:
            connection = self._begin()
            try:
                connection.execute(
                    """UPDATE requests
                       SET delivery_state='exhausted'
                       WHERE delivery_state='pending' AND delivery_attempts=3
                         AND next_delivery_attempt_at_ms IS NULL"""
                )
                row = connection.execute(
                    """SELECT request_id, delivery_attempts,
                              next_delivery_attempt_at_ms
                       FROM requests
                       WHERE delivery_state='pending' AND delivery_attempts<3
                         AND next_delivery_attempt_at_ms IS NOT NULL
                         AND next_delivery_attempt_at_ms<=?
                       ORDER BY next_delivery_attempt_at_ms, created_at_ms, request_id
                       LIMIT 1""",
                    (now_ms,),
                ).fetchone()
                connection.commit()
                return None if row is None else DeliveryRow(*tuple(row))
            except BaseException:
                connection.rollback()
                raise

    async def commit_publication_attempt(
        self, request_id: str, now_ms: int
    ) -> CallbackPayload | None:
        async with self._write_lock:
            return self._commit_publication_attempt_transaction(request_id, now_ms)

    async def finish_publication(
        self, request_id: str, outcome: DeliveryOutcome, now_ms: int
    ) -> None:
        async with self._write_lock:
            connection = self._begin()
            try:
                row = connection.execute(
                    """SELECT delivery_state, delivery_attempts
                       FROM requests WHERE request_id=?""",
                    (request_id,),
                ).fetchone()
                if row is None:
                    raise LookupError(request_id)
                if row["delivery_state"] != "pending":
                    connection.commit()
                    return

                if outcome.kind == "delivered":
                    connection.execute(
                        """UPDATE requests
                           SET delivery_state='delivered', delivered_at_ms=?,
                               next_delivery_attempt_at_ms=NULL, delivery_error=NULL
                           WHERE request_id=? AND delivery_state='pending'""",
                        (now_ms, request_id),
                    )
                elif outcome.kind == "exhausting" or row["delivery_attempts"] >= 3:
                    connection.execute(
                        """UPDATE requests
                           SET delivery_state='exhausted',
                               next_delivery_attempt_at_ms=NULL, delivery_error=?
                           WHERE request_id=? AND delivery_state='pending'""",
                        (outcome.error, request_id),
                    )
                else:
                    connection.execute(
                        """UPDATE requests SET delivery_error=?
                           WHERE request_id=? AND delivery_state='pending'""",
                        (outcome.error, request_id),
                    )
                connection.commit()
            except BaseException:
                connection.rollback()
                raise

    async def interrupt_unidentified_active(self, now_ms: int) -> None:
        del now_ms
        async with self._write_lock:
            connection = self._begin()
            try:
                connection.execute(
                    """UPDATE requests
                       SET processing_state='terminal', terminal_status='interrupted',
                           error_code='submission_ambiguous', delivery_state='not_applicable'
                       WHERE processing_state='active' AND turn_id IS NULL"""
                )
                connection.commit()
            except BaseException:
                connection.rollback()
                raise

    async def close(self) -> None:
        async with self._write_lock:
            if self._connection is not None:
                self._connection.close()
                self._connection = None

    def _apply_ingress_transaction(
        self, request: IngressRequest, now_ms: int
    ) -> ReceiptResponse:
        connection = self._begin()
        try:
            receipt = self._lookup_ingress(request)
            if receipt is not None:
                connection.commit()
                return receipt

            attachment = connection.execute(
                """SELECT attachment_id, state FROM attachments
                   WHERE satellite_id=? AND state IN ('attached','detach_after_turn')""",
                (request.satellite_id,),
            ).fetchone()
            if request.action.value == "prompt":
                receipt = self._apply_prompt(connection, request, attachment, now_ms)
            else:
                receipt = self._apply_control(connection, request, attachment, now_ms)
            connection.commit()
            return receipt
        except BaseException:
            connection.rollback()
            raise

    def _lookup_ingress(self, request: IngressRequest) -> ReceiptResponse | None:
        existing = self._require_connection().execute(
            """SELECT action, satellite_id, text, disposition, reason, acknowledgement
               FROM requests WHERE request_id=?""",
            (request.request_id,),
        ).fetchone()
        if existing is None:
            return None
        if (
            existing["action"],
            existing["satellite_id"],
            existing["text"],
        ) != (request.action.value, request.satellite_id, request.text):
            raise RequestIdConflict(request.request_id)
        return ReceiptResponse(
            request.request_id,
            existing["disposition"],
            existing["reason"],
            existing["acknowledgement"],
        )

    def _apply_prompt(
        self,
        connection: sqlite3.Connection,
        request: IngressRequest,
        attachment: sqlite3.Row | None,
        now_ms: int,
    ) -> ReceiptResponse:
        if attachment is None:
            attachment_id = str(uuid.uuid4())
            connection.execute(
                """INSERT INTO attachments(
                       attachment_id, satellite_id, state, created_at_ms, state_changed_at_ms
                   ) VALUES(?, ?, 'attached', ?, ?)""",
                (attachment_id, request.satellite_id, now_ms, now_ms),
            )
            reason = "prompt_accepted"
            processing_state = "active"
            active_at_ms = now_ms
        else:
            attachment_id = attachment["attachment_id"]
            if attachment["state"] == "detach_after_turn":
                reason = "attachment_detaching"
                processing_state = "terminal"
                active_at_ms = None
            else:
                active = connection.execute(
                    """SELECT 1 FROM requests
                       WHERE attachment_id=? AND processing_state='active'""",
                    (attachment_id,),
                ).fetchone()
                waiting = connection.execute(
                    """SELECT 1 FROM requests
                       WHERE attachment_id=? AND processing_state='waiting'""",
                    (attachment_id,),
                ).fetchone()
                if active is None:
                    reason = "prompt_accepted"
                    processing_state = "active"
                    active_at_ms = now_ms
                elif waiting is None:
                    reason = "prompt_queued"
                    processing_state = "waiting"
                    active_at_ms = None
                else:
                    reason = "queue_full"
                    processing_state = "terminal"
                    active_at_ms = None
        disposition, acknowledgement = _RESPONSES[reason]
        rejected = disposition == "rejected"
        connection.execute(
            """INSERT INTO requests(
                   request_id, action, satellite_id, text, attachment_id,
                   disposition, reason, acknowledgement, created_at_ms,
                   processing_state, active_at_ms, terminal_status, delivery_state
               ) VALUES(?, 'prompt', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                request.request_id,
                request.satellite_id,
                request.text,
                attachment_id,
                disposition,
                reason,
                acknowledgement,
                now_ms,
                processing_state,
                active_at_ms,
                "rejected" if rejected else None,
                "not_applicable" if rejected else "not_ready",
            ),
        )
        return ReceiptResponse(request.request_id, disposition, reason, acknowledgement)

    def _apply_control(
        self,
        connection: sqlite3.Connection,
        request: IngressRequest,
        attachment: sqlite3.Row | None,
        now_ms: int,
    ) -> ReceiptResponse:
        action = request.action.value
        if attachment is None:
            reason = f"{action}_noop"
            attachment_id = None
        else:
            attachment_id = attachment["attachment_id"]
            active = connection.execute(
                """SELECT 1 FROM requests
                   WHERE attachment_id=? AND processing_state='active'""",
                (attachment_id,),
            ).fetchone()
            if action == "done" and active is not None:
                reason = "done_after_turn"
                if attachment["state"] == "attached":
                    connection.execute(
                        """UPDATE attachments
                           SET state='detach_after_turn', state_changed_at_ms=?
                           WHERE attachment_id=?""",
                        (now_ms, attachment_id),
                    )
            else:
                reason = f"{action}_detached"
                connection.execute(
                    """UPDATE attachments SET state='detached', state_changed_at_ms=?
                       WHERE attachment_id=?""",
                    (now_ms, attachment_id),
                )
            connection.execute(
                """UPDATE requests
                   SET processing_state='terminal', terminal_status='discarded',
                       delivery_state='not_applicable'
                   WHERE attachment_id=? AND processing_state='waiting'""",
                (attachment_id,),
            )
            connection.execute(
                """UPDATE requests
                   SET delivery_state='suppressed',
                       next_delivery_attempt_at_ms=NULL, delivery_error=NULL
                   WHERE attachment_id=? AND delivery_state='pending'""",
                (attachment_id,),
            )
        disposition, acknowledgement = _RESPONSES[reason]
        connection.execute(
            """INSERT INTO requests(
                   request_id, action, satellite_id, text, attachment_id,
                   disposition, reason, acknowledgement, created_at_ms,
                   processing_state, terminal_status, delivery_state
               ) VALUES(?, ?, ?, NULL, ?, ?, ?, ?, ?, 'terminal',
                        'control_applied', 'not_applicable')""",
            (
                request.request_id,
                action,
                request.satellite_id,
                attachment_id,
                disposition,
                reason,
                acknowledgement,
                now_ms,
            ),
        )
        return ReceiptResponse(request.request_id, disposition, reason, acknowledgement)

    def _settle_transaction(
        self, request_id: str, terminal: TerminalWrite, now_ms: int
    ) -> Promotion | None:
        connection = self._begin()
        try:
            row = connection.execute(
                """SELECT r.processing_state, r.attachment_id, a.state, a.thread_id
                   FROM requests AS r
                   JOIN attachments AS a ON a.attachment_id=r.attachment_id
                   WHERE r.request_id=?""",
                (request_id,),
            ).fetchone()
            if row is None:
                raise LookupError(request_id)
            if row["processing_state"] == "terminal":
                connection.commit()
                return None
            if row["processing_state"] != "active":
                raise RuntimeError("only an active prompt can settle")

            result = terminal.result
            spoken_summary = result.spoken_summary if result is not None else None
            card_text = result.card_text if result is not None else None
            delivery_state = terminal.delivery_state
            detached = row["state"] in ("detach_after_turn", "detached")
            if detached and terminal.terminal_status in ("succeeded", "failed"):
                delivery_state = "suppressed"
            next_attempt = now_ms if delivery_state == "pending" else None
            connection.execute(
                """UPDATE requests SET processing_state='terminal', terminal_status=?,
                       spoken_summary=?, card_text=?, error_code=?, codex_error_info=?,
                       delivery_state=?, next_delivery_attempt_at_ms=?
                   WHERE request_id=? AND processing_state='active'""",
                (
                    terminal.terminal_status,
                    spoken_summary,
                    card_text,
                    terminal.error_code,
                    terminal.codex_error_info,
                    delivery_state,
                    next_attempt,
                    request_id,
                ),
            )

            if terminal.terminal_status == "interrupted":
                connection.execute(
                    """UPDATE attachments SET state='detached', state_changed_at_ms=?
                       WHERE attachment_id=? AND state!='detached'""",
                    (now_ms, row["attachment_id"]),
                )
                connection.execute(
                    """UPDATE requests SET processing_state='terminal',
                           terminal_status='discarded', delivery_state='not_applicable'
                       WHERE attachment_id=? AND processing_state='waiting'""",
                    (row["attachment_id"],),
                )
                connection.commit()
                return None

            if detached:
                if row["state"] == "detach_after_turn":
                    connection.execute(
                        """UPDATE attachments SET state='detached', state_changed_at_ms=?
                           WHERE attachment_id=?""",
                        (now_ms, row["attachment_id"]),
                    )
                connection.execute(
                    """UPDATE requests SET processing_state='terminal',
                           terminal_status='discarded', delivery_state='not_applicable'
                       WHERE attachment_id=? AND processing_state='waiting'""",
                    (row["attachment_id"],),
                )
                connection.commit()
                return None

            waiting = connection.execute(
                """SELECT request_id, text FROM requests
                   WHERE attachment_id=? AND processing_state='waiting'""",
                (row["attachment_id"],),
            ).fetchone()
            if waiting is None:
                connection.commit()
                return None
            if row["thread_id"] is None:
                raise RuntimeError("cannot promote without a bound thread")
            connection.execute(
                """UPDATE requests SET processing_state='active', active_at_ms=?
                   WHERE request_id=? AND processing_state='waiting'""",
                (now_ms, waiting["request_id"]),
            )
            connection.commit()
            return Promotion(
                waiting["request_id"],
                row["attachment_id"],
                row["thread_id"],
                waiting["text"],
            )
        except BaseException:
            connection.rollback()
            raise

    def _commit_publication_attempt_transaction(
        self, request_id: str, now_ms: int
    ) -> CallbackPayload | None:
        connection = self._begin()
        try:
            row = connection.execute(
                """SELECT r.request_id, r.satellite_id, r.attachment_id,
                          a.state, a.thread_id, r.turn_id, r.terminal_status,
                          r.spoken_summary, r.card_text, r.delivery_state,
                          r.delivery_attempts, r.next_delivery_attempt_at_ms
                   FROM requests AS r
                   JOIN attachments AS a ON a.attachment_id=r.attachment_id
                   WHERE r.request_id=?""",
                (request_id,),
            ).fetchone()
            if row is None:
                raise LookupError(request_id)
            if row["delivery_state"] != "pending":
                connection.commit()
                return None
            if row["state"] != "attached":
                connection.execute(
                    """UPDATE requests
                       SET delivery_state='suppressed',
                           next_delivery_attempt_at_ms=NULL, delivery_error=NULL
                       WHERE request_id=? AND delivery_state='pending'""",
                    (request_id,),
                )
                connection.commit()
                return None
            due_at = row["next_delivery_attempt_at_ms"]
            if (
                row["delivery_attempts"] >= 3
                or due_at is None
                or due_at > now_ms
            ):
                connection.commit()
                return None

            attempts = row["delivery_attempts"] + 1
            next_attempt = (
                now_ms + 4_000
                if attempts == 1
                else now_ms + 12_000
                if attempts == 2
                else None
            )
            connection.execute(
                """UPDATE requests
                   SET delivery_attempts=?, last_delivery_attempt_at_ms=?,
                       next_delivery_attempt_at_ms=?, delivery_error=NULL
                   WHERE request_id=? AND delivery_state='pending'""",
                (attempts, now_ms, next_attempt, request_id),
            )
            identity_and_result = (
                row["thread_id"],
                row["turn_id"],
                row["terminal_status"],
                row["spoken_summary"],
                row["card_text"],
            )
            if any(value is None for value in identity_and_result):
                raise RuntimeError("pending delivery lacks terminal identity or result")
            connection.commit()
            return CallbackPayload(
                request_id=row["request_id"],
                satellite_id=row["satellite_id"],
                attachment_id=row["attachment_id"],
                thread_id=row["thread_id"],
                turn_id=row["turn_id"],
                outcome=row["terminal_status"],
                spoken_summary=row["spoken_summary"],
                card_text=row["card_text"],
            )
        except BaseException:
            connection.rollback()
            raise

    def _classify(self) -> RecoverySnapshot:
        connection = self._require_connection()
        connection.execute(
            """UPDATE requests
               SET delivery_state='exhausted'
               WHERE delivery_state='pending' AND delivery_attempts=3
                 AND next_delivery_attempt_at_ms IS NULL"""
        )
        idle_rows = connection.execute(
            """SELECT a.attachment_id, a.satellite_id, a.state, a.thread_id
               FROM attachments AS a
               WHERE a.state='attached' AND a.thread_id IS NOT NULL
                 AND NOT EXISTS (
                   SELECT 1 FROM requests AS r
                   WHERE r.attachment_id=a.attachment_id
                     AND r.processing_state='active'
                 )
               ORDER BY a.created_at_ms, a.attachment_id"""
        ).fetchall()
        active_rows = connection.execute(
            """SELECT r.request_id, a.attachment_id, a.satellite_id, a.state,
                      a.thread_id, r.turn_id
               FROM requests AS r
               JOIN attachments AS a ON a.attachment_id=r.attachment_id
               WHERE r.processing_state='active'
                 AND a.thread_id IS NOT NULL AND r.turn_id IS NOT NULL
               ORDER BY r.created_at_ms, r.request_id"""
        ).fetchall()
        return RecoverySnapshot(
            tuple(AttachmentRecovery(*tuple(row)) for row in idle_rows),
            tuple(ActiveRecovery(*tuple(row)) for row in active_rows),
        )

    def _verify_existing_schema(self) -> None:
        connection = self._require_connection()
        try:
            quick_check = [
                tuple(row) for row in connection.execute("PRAGMA quick_check").fetchall()
            ]
        except sqlite3.DatabaseError as error:
            raise DatabaseIntegrityError("quick_check failed") from error
        if quick_check != [("ok",)]:
            raise DatabaseIntegrityError("quick_check did not equal ok")

        expected = sqlite3.connect(":memory:", isolation_level=None)
        expected.row_factory = sqlite3.Row
        expected.execute("PRAGMA foreign_keys=ON")
        expected.executescript(_SCHEMA)
        try:
            if self._structure(connection) != self._structure(expected):
                raise SchemaMismatch("database structure is not schema v1")
        finally:
            expected.close()

    @staticmethod
    def _structure(connection: sqlite3.Connection) -> tuple[object, ...]:
        table_names = tuple(
            sorted(
                row[0]
                for row in connection.execute(
                    "SELECT name FROM pragma_table_list WHERE schema='main'"
                )
                if not row[0].startswith("sqlite_")
            )
        )
        tables: list[object] = []
        for table in table_names:
            columns = tuple(
                tuple(row) for row in connection.execute(f"PRAGMA table_xinfo({table})")
            )
            foreign_keys = tuple(
                tuple(row) for row in connection.execute(f"PRAGMA foreign_key_list({table})")
            )
            indexes = []
            for index_row in connection.execute(f"PRAGMA index_list({table})"):
                index_name = index_row[1]
                indexes.append(
                    (
                        tuple(index_row),
                        tuple(
                            tuple(row)
                            for row in connection.execute(
                                f"PRAGMA index_xinfo('{index_name}')"
                            )
                        ),
                    )
                )
            tables.append((table, columns, foreign_keys, tuple(indexes)))
        version = connection.execute("PRAGMA user_version").fetchone()[0]
        return version, table_names, tuple(tables)

    def _begin(self) -> sqlite3.Connection:
        connection = self._require_connection()
        connection.execute("BEGIN IMMEDIATE")
        return connection

    def _require_connection(self) -> sqlite3.Connection:
        if self._connection is None:
            raise RuntimeError("database is not open")
        return self._connection
