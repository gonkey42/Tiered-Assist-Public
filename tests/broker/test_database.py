import asyncio
import sqlite3
from dataclasses import fields
from pathlib import Path

import pytest

from tiered_assist_broker.contracts import Action, IngressRequest, TerminalResult
from tiered_assist_broker.database import (
    ActivePromptWork,
    ActiveRecovery,
    AttachmentRecovery,
    BrokerDatabase,
    DatabaseIntegrityError,
    DeliveryOutcome,
    DeliveryRow,
    Promotion,
    RecoverySnapshot,
    RequestIdConflict,
    SchemaMismatch,
    TerminalWrite,
)


SATELLITE = "assist_satellite.kitchen"
OTHER_SATELLITE = "assist_satellite.office"


def _request(
    number: int,
    *,
    action: Action = Action.PROMPT,
    satellite: str = SATELLITE,
    text: str | None = "check the server",
) -> IngressRequest:
    if action is not Action.PROMPT:
        text = None
    return IngressRequest(
        request_id=f"{number:08d}-1111-4111-8111-{number:012d}",
        satellite_id=satellite,
        action=action,
        text=text,
    )


def _rows(path: Path, sql: str, parameters: tuple[object, ...] = ()) -> list[tuple]:
    with sqlite3.connect(path) as connection:
        return connection.execute(sql, parameters).fetchall()


def _row(path: Path, sql: str, parameters: tuple[object, ...] = ()) -> tuple:
    rows = _rows(path, sql, parameters)
    assert len(rows) == 1
    return rows[0]


async def _opened(tmp_path: Path) -> tuple[BrokerDatabase, Path]:
    path = tmp_path / "state" / "broker.sqlite3"
    database = BrokerDatabase(path)
    assert await database.open_and_classify() == RecoverySnapshot((), ())
    return database, path


async def _active(
    database: BrokerDatabase,
    path: Path,
    number: int = 1,
    *,
    now_ms: int = 100,
) -> tuple[IngressRequest, str]:
    request = _request(number)
    await database.apply_ingress(request, now_ms)
    attachment_id = _row(
        path, "SELECT attachment_id FROM requests WHERE request_id=?", (request.request_id,)
    )[0]
    return request, attachment_id


def _success(summary: str = "All good.") -> TerminalWrite:
    return TerminalWrite(
        terminal_status="succeeded",
        result=TerminalResult("succeeded", summary, "Detailed result"),
        error_code=None,
        codex_error_info=None,
        delivery_state="pending",
    )


@pytest.mark.asyncio
async def test_empty_database_creates_exact_schema_v1(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)

    assert _row(path, "PRAGMA user_version") == (1,)
    assert [row[1] for row in _rows(path, "PRAGMA table_list") if not row[1].startswith("sqlite_")] == [
        "requests",
        "attachments",
    ]
    assert [row[1] for row in _rows(path, "PRAGMA table_info(attachments)")] == [
        "attachment_id",
        "satellite_id",
        "state",
        "thread_id",
        "created_at_ms",
        "state_changed_at_ms",
    ]
    assert [row[1] for row in _rows(path, "PRAGMA table_info(requests)")] == [
        "request_id",
        "action",
        "satellite_id",
        "text",
        "attachment_id",
        "disposition",
        "reason",
        "acknowledgement",
        "created_at_ms",
        "processing_state",
        "active_at_ms",
        "turn_id",
        "terminal_status",
        "spoken_summary",
        "card_text",
        "error_code",
        "codex_error_info",
        "delivery_state",
        "delivery_attempts",
        "last_delivery_attempt_at_ms",
        "next_delivery_attempt_at_ms",
        "delivery_error",
        "delivered_at_ms",
    ]
    assert {row[1] for row in _rows(path, "PRAGMA index_list(requests)")} >= {
        "one_active_prompt_per_attachment",
        "one_waiting_prompt_per_attachment",
        "due_delivery",
    }
    assert _rows(path, "PRAGMA foreign_key_list(requests)")
    await database.close()


@pytest.mark.asyncio
async def test_existing_schema_is_structurally_verified(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    await database.close()

    reopened = BrokerDatabase(path)
    assert await reopened.open_and_classify() == RecoverySnapshot((), ())
    await reopened.close()


@pytest.mark.asyncio
async def test_nonempty_mismatch_never_repairs(tmp_path: Path) -> None:
    path = tmp_path / "state.sqlite3"
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE unexpected(value TEXT)")

    database = BrokerDatabase(path)
    with pytest.raises(SchemaMismatch):
        await database.open_and_classify()

    assert _row(path, "SELECT COUNT(*) FROM unexpected") == (0,)
    assert _rows(path, "SELECT name FROM sqlite_master WHERE name='attachments'") == []


@pytest.mark.asyncio
async def test_wal_full_foreign_keys_busy_timeout_and_private_modes(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    connection = database._connection
    assert connection is not None

    assert connection.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
    assert connection.execute("PRAGMA synchronous").fetchone()[0] == 2
    assert connection.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    assert connection.execute("PRAGMA busy_timeout").fetchone()[0] == 2000
    assert path.parent.stat().st_mode & 0o777 == 0o700
    assert path.stat().st_mode & 0o777 == 0o600
    for suffix in ("-wal", "-shm"):
        sidecar = Path(f"{path}{suffix}")
        if sidecar.exists():
            assert sidecar.stat().st_mode & 0o777 == 0o600
    await database.close()


@pytest.mark.asyncio
async def test_quick_check_must_equal_ok(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    await database.close()
    with sqlite3.connect(path) as connection:
        connection.execute("PRAGMA writable_schema=ON")
        connection.execute(
            "UPDATE sqlite_master SET rootpage=2147483647 WHERE name='due_delivery'"
        )
        connection.execute("PRAGMA schema_version=2")

    with pytest.raises(DatabaseIntegrityError):
        await BrokerDatabase(path).open_and_classify()


@pytest.mark.asyncio
async def test_first_prompt_active_second_waiting_third_rejected(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)

    receipts = [await database.apply_ingress(_request(n), n * 100) for n in range(1, 4)]

    assert [(r.disposition, r.reason, r.acknowledgement) for r in receipts] == [
        ("accepted", "prompt_accepted", "Hal accepted your request."),
        ("queued", "prompt_queued", "Your request is queued for Hal."),
        ("rejected", "queue_full", "Hal already has a request waiting."),
    ]
    assert _rows(
        path, "SELECT processing_state, terminal_status FROM requests ORDER BY created_at_ms"
    ) == [("active", None), ("waiting", None), ("terminal", "rejected")]
    await database.close()


@pytest.mark.asyncio
async def test_identical_request_replays_original_response(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    request = _request(1)
    first = await database.apply_ingress(request, 100)
    replay = await database.apply_ingress(request, 999)

    assert replay == first
    assert _row(path, "SELECT COUNT(*), created_at_ms FROM requests") == (1, 100)
    await database.close()


@pytest.mark.asyncio
async def test_conflicting_request_id_is_409_signal(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    original = _request(1)
    await database.apply_ingress(original, 100)

    with pytest.raises(RequestIdConflict):
        await database.apply_ingress(_request(1, text="different"), 200)

    assert _row(path, "SELECT text, created_at_ms FROM requests") == (
        "check the server",
        100,
    )
    await database.close()


@pytest.mark.asyncio
async def test_committed_ingress_lookup_is_read_only_authority(
    tmp_path: Path,
) -> None:
    database, path = await _opened(tmp_path)
    request = _request(1)

    assert await database.lookup_ingress(request) is None
    committed = await database.apply_ingress(request, 100)
    assert await database.lookup_ingress(request) == committed
    with pytest.raises(RequestIdConflict):
        await database.lookup_ingress(_request(1, text="different"))

    assert _row(path, "SELECT COUNT(*), created_at_ms FROM requests") == (1, 100)
    await database.close()


@pytest.mark.asyncio
async def test_lookup_active_prompt_returns_fresh_prompt(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    request, attachment_id = await _active(database, path)

    before = _row(
        path,
        "SELECT processing_state, active_at_ms, turn_id FROM requests WHERE request_id=?",
        (request.request_id,),
    )
    assert await database.lookup_active_prompt(request.request_id) == ActivePromptWork(
        request.request_id, attachment_id, None, request.text
    )
    assert _row(
        path,
        "SELECT processing_state, active_at_ms, turn_id FROM requests WHERE request_id=?",
        (request.request_id,),
    ) == before
    await database.close()


@pytest.mark.asyncio
async def test_lookup_active_prompt_returns_same_thread_followup(
    tmp_path: Path,
) -> None:
    database, path = await _opened(tmp_path)
    first, attachment_id = await _active(database, path)
    await database.bind_thread(attachment_id, "thread-1", 110)
    await database.bind_turn(first.request_id, "turn-1", 120)
    await database.settle(first.request_id, _success(), 130)
    followup = _request(2, text="exact follow-up text")
    await database.apply_ingress(followup, 140)

    assert await database.lookup_active_prompt(followup.request_id) == ActivePromptWork(
        followup.request_id, attachment_id, "thread-1", "exact follow-up text"
    )
    await database.close()


@pytest.mark.asyncio
async def test_lookup_active_prompt_duplicate_wakeup_after_turn_bind_returns_none(
    tmp_path: Path,
) -> None:
    database, path = await _opened(tmp_path)
    request, attachment_id = await _active(database, path)
    await database.bind_thread(attachment_id, "thread-1", 110)
    assert await database.lookup_active_prompt(request.request_id) is not None

    await database.bind_turn(request.request_id, "turn-1", 120)

    assert await database.lookup_active_prompt(request.request_id) is None
    assert _row(
        path,
        "SELECT processing_state, turn_id FROM requests WHERE request_id=?",
        (request.request_id,),
    ) == ("active", "turn-1")
    await database.close()


@pytest.mark.asyncio
async def test_lookup_active_prompt_excludes_detached_reset_work(
    tmp_path: Path,
) -> None:
    database, path = await _opened(tmp_path)
    old, old_attachment = await _active(database, path)
    await database.bind_thread(old_attachment, "thread-old", 110)
    await database.apply_ingress(_request(2), 120)
    await database.apply_ingress(_request(3, action=Action.RESET), 130)
    fresh = _request(4, text="fresh task")
    await database.apply_ingress(fresh, 140)

    assert await database.lookup_active_prompt(old.request_id) is None
    assert await database.lookup_active_prompt(_request(2).request_id) is None
    assert await database.lookup_active_prompt(_request(3).request_id) is None
    fresh_work = await database.lookup_active_prompt(fresh.request_id)
    assert fresh_work is not None
    assert fresh_work.thread_id is None
    assert fresh_work.attachment_id != old_attachment
    await database.close()


@pytest.mark.asyncio
async def test_capacity_rejection_survives_restart(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    for number in range(1, 4):
        receipt = await database.apply_ingress(_request(number), number * 100)
    await database.close()

    reopened = BrokerDatabase(path)
    await reopened.open_and_classify()
    assert await reopened.apply_ingress(_request(3), 999) == receipt
    assert (await reopened.apply_ingress(_request(4), 1_000)).reason == "queue_full"
    await reopened.close()


@pytest.mark.asyncio
async def test_done_and_reset_noop_receipts_survive_restart(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    done = _request(10, action=Action.DONE)
    reset = _request(11, action=Action.RESET)
    done_receipt = await database.apply_ingress(done, 100)
    reset_receipt = await database.apply_ingress(reset, 200)
    assert (done_receipt.reason, reset_receipt.reason) == ("done_noop", "reset_noop")
    await database.close()

    reopened = BrokerDatabase(path)
    await reopened.open_and_classify()
    assert await reopened.apply_ingress(done, 999) == done_receipt
    assert await reopened.apply_ingress(reset, 999) == reset_receipt
    await reopened.close()


@pytest.mark.asyncio
async def test_done_idle_detaches(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    active, attachment_id = await _active(database, path)
    await database.bind_thread(attachment_id, "thread-1", 110)
    await database.bind_turn(active.request_id, "turn-1", 120)
    await database.settle(active.request_id, _success(), 130)

    receipt = await database.apply_ingress(_request(2, action=Action.DONE), 140)

    assert (receipt.disposition, receipt.reason, receipt.acknowledgement) == (
        "accepted",
        "done_detached",
        "Done. Your next Hal request will start a new task.",
    )
    assert _row(path, "SELECT state, thread_id FROM attachments") == (
        "detached",
        "thread-1",
    )
    await database.close()


@pytest.mark.asyncio
async def test_done_active_marks_detach_and_discards_waiting(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    await _active(database, path)
    await database.apply_ingress(_request(2), 200)

    receipt = await database.apply_ingress(_request(3, action=Action.DONE), 300)

    assert (receipt.reason, receipt.acknowledgement) == (
        "done_after_turn",
        "Done. Hal is finishing up.",
    )
    assert _row(path, "SELECT state FROM attachments") == ("detach_after_turn",)
    assert _row(
        path, "SELECT processing_state, terminal_status FROM requests WHERE request_id=?", (_request(2).request_id,)
    ) == ("terminal", "discarded")
    await database.close()


@pytest.mark.asyncio
async def test_prompt_during_detach_after_turn_is_durably_rejected(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    await _active(database, path)
    await database.apply_ingress(_request(2, action=Action.DONE), 200)
    prompt = _request(3)
    receipt = await database.apply_ingress(prompt, 300)

    assert (receipt.disposition, receipt.reason, receipt.acknowledgement) == (
        "rejected",
        "attachment_detaching",
        "Hal is finishing the current request.",
    )
    await database.close()
    reopened = BrokerDatabase(path)
    await reopened.open_and_classify()
    assert await reopened.apply_ingress(prompt, 999) == receipt
    await reopened.close()


@pytest.mark.asyncio
async def test_repeated_done_while_detaching_keeps_done_after_turn_semantics(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    await _active(database, path)
    first = await database.apply_ingress(_request(2, action=Action.DONE), 200)
    second = await database.apply_ingress(_request(3, action=Action.DONE), 300)
    assert first.reason == second.reason == "done_after_turn"
    assert _row(path, "SELECT state_changed_at_ms FROM attachments") == (200,)
    await database.close()


@pytest.mark.asyncio
async def test_reset_while_detaching_detaches_immediately(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    await _active(database, path)
    await database.apply_ingress(_request(2, action=Action.DONE), 200)
    receipt = await database.apply_ingress(_request(3, action=Action.RESET), 300)
    assert receipt.reason == "reset_detached"
    assert _row(path, "SELECT state, state_changed_at_ms FROM attachments") == (
        "detached",
        300,
    )
    await database.close()


@pytest.mark.asyncio
async def test_reset_detaches_and_allows_immediate_fresh_attachment(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    first, first_attachment = await _active(database, path)
    await database.bind_thread(first_attachment, "thread-old", 110)
    reset = await database.apply_ingress(_request(2, action=Action.RESET), 200)
    fresh = await database.apply_ingress(_request(3), 300)

    assert reset.reason == "reset_detached"
    assert fresh.reason == "prompt_accepted"
    assert _rows(path, "SELECT state, thread_id FROM attachments ORDER BY created_at_ms") == [
        ("detached", "thread-old"),
        ("attached", None),
    ]
    assert _row(
        path, "SELECT processing_state FROM requests WHERE request_id=?", (first.request_id,)
    ) == ("active",)
    await database.close()


@pytest.mark.asyncio
async def test_controls_never_cancel_or_delete_thread(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    active, attachment_id = await _active(database, path)
    await database.bind_thread(attachment_id, "thread-preserved", 110)
    await database.bind_turn(active.request_id, "turn-preserved", 120)
    await database.apply_ingress(_request(2, action=Action.RESET), 130)

    assert _row(path, "SELECT state, thread_id FROM attachments") == (
        "detached",
        "thread-preserved",
    )
    assert _row(
        path,
        "SELECT processing_state, turn_id, terminal_status FROM requests WHERE request_id=?",
        (active.request_id,),
    ) == ("active", "turn-preserved", None)
    await database.close()


@pytest.mark.asyncio
async def test_terminal_settlement_promotes_only_while_attached(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    active, attachment_id = await _active(database, path)
    waiting = _request(2)
    await database.apply_ingress(waiting, 200)
    await database.bind_thread(attachment_id, "thread-1", 210)
    await database.bind_turn(active.request_id, "turn-1", 220)

    promotion = await database.settle(active.request_id, _success(), 300)
    assert promotion == Promotion(waiting.request_id, attachment_id, "thread-1", waiting.text)
    assert _row(
        path, "SELECT processing_state, active_at_ms FROM requests WHERE request_id=?", (waiting.request_id,)
    ) == ("active", 300)

    await database.bind_turn(waiting.request_id, "turn-2", 310)
    await database.apply_ingress(_request(3), 320)
    await database.apply_ingress(_request(4, action=Action.DONE), 330)
    assert await database.settle(waiting.request_id, _success("Finished."), 400) is None
    assert _row(path, "SELECT state FROM attachments") == ("detached",)
    assert _row(
        path, "SELECT processing_state, terminal_status FROM requests WHERE request_id=?", (_request(3).request_id,)
    ) == ("terminal", "discarded")
    assert _row(
        path, "SELECT delivery_state FROM requests WHERE request_id=?", (waiting.request_id,)
    ) == ("suppressed",)
    await database.close()


@pytest.mark.parametrize(
    "terminal_update",
    [
        "terminal_status='failed', error_code=NULL",
        (
            "terminal_status='interrupted', spoken_summary=NULL, card_text=NULL, "
            "error_code=NULL, delivery_state='not_applicable', "
            "next_delivery_attempt_at_ms=NULL"
        ),
    ],
)
@pytest.mark.asyncio
async def test_terminal_error_code_is_required(
    tmp_path: Path, terminal_update: str
) -> None:
    database, path = await _opened(tmp_path)
    terminal, attachment_id = await _active(database, path)
    await database.bind_thread(attachment_id, "thread-error-code", 110)
    await database.bind_turn(terminal.request_id, "turn-error-code", 120)
    await database.settle(terminal.request_id, _success(), 130)

    with sqlite3.connect(path) as connection, pytest.raises(sqlite3.IntegrityError):
        connection.execute(
            f"UPDATE requests SET {terminal_update} WHERE request_id=?",
            (terminal.request_id,),
        )

    await database.close()


@pytest.mark.asyncio
async def test_constraints_reject_invalid_cross_field_rows(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    terminal, attachment_id = await _active(database, path)
    await database.bind_thread(attachment_id, "thread-constraints", 110)
    await database.bind_turn(terminal.request_id, "turn-constraints", 120)
    await database.settle(terminal.request_id, _success(), 130)
    active = _request(2, satellite=OTHER_SATELLITE)
    await database.apply_ingress(active, 200)
    statements = [
        ("UPDATE attachments SET state_changed_at_ms=created_at_ms-1", ()),
        ("UPDATE requests SET text=NULL WHERE request_id=?", (active.request_id,)),
        ("UPDATE requests SET processing_state='terminal' WHERE request_id=?", (active.request_id,)),
        ("UPDATE requests SET action='done' WHERE request_id=?", (active.request_id,)),
        ("UPDATE requests SET disposition='rejected' WHERE request_id=?", (active.request_id,)),
        ("UPDATE requests SET processing_state='waiting' WHERE request_id=?", (active.request_id,)),
        ("UPDATE requests SET active_at_ms=NULL WHERE request_id=?", (active.request_id,)),
        ("UPDATE requests SET turn_id='turn-x', processing_state='waiting', active_at_ms=NULL WHERE request_id=?", (active.request_id,)),
        ("UPDATE requests SET spoken_summary='x' WHERE request_id=?", (active.request_id,)),
        ("UPDATE requests SET spoken_summary=NULL WHERE request_id=?", (terminal.request_id,)),
        ("UPDATE requests SET error_code='protocol_failure' WHERE request_id=?", (terminal.request_id,)),
        ("UPDATE requests SET terminal_status='failed', error_code='protocol_failure' WHERE request_id=?", (terminal.request_id,)),
        ("UPDATE requests SET terminal_status='interrupted' WHERE request_id=?", (terminal.request_id,)),
        ("UPDATE requests SET terminal_status='discarded' WHERE request_id=?", (terminal.request_id,)),
        (
            "UPDATE requests SET delivery_attempts=1, last_delivery_attempt_at_ms=created_at_ms WHERE request_id=?",
            (active.request_id,),
        ),
        (
            "UPDATE requests SET last_delivery_attempt_at_ms=created_at_ms WHERE request_id=?",
            (terminal.request_id,),
        ),
        (
            "UPDATE requests SET delivery_state='delivered', delivered_at_ms=created_at_ms, next_delivery_attempt_at_ms=NULL WHERE request_id=?",
            (terminal.request_id,),
        ),
        (
            "UPDATE requests SET delivery_state='exhausted', next_delivery_attempt_at_ms=NULL WHERE request_id=?",
            (terminal.request_id,),
        ),
        (
            "UPDATE requests SET delivered_at_ms=created_at_ms WHERE request_id=?",
            (terminal.request_id,),
        ),
        (
            "UPDATE requests SET delivery_state='suppressed' WHERE request_id=?",
            (terminal.request_id,),
        ),
        (
            "UPDATE requests SET delivery_state='delivered', delivery_attempts=1, last_delivery_attempt_at_ms=150, delivered_at_ms=140, next_delivery_attempt_at_ms=NULL WHERE request_id=?",
            (terminal.request_id,),
        ),
        (
            "UPDATE requests SET delivery_attempts=1, last_delivery_attempt_at_ms=150, next_delivery_attempt_at_ms=140 WHERE request_id=?",
            (terminal.request_id,),
        ),
    ]
    for statement, parameters in statements:
        with sqlite3.connect(path) as connection:
            connection.execute("PRAGMA foreign_keys=ON")
            try:
                connection.execute(statement, parameters)
            except sqlite3.IntegrityError:
                pass
            else:
                pytest.fail(f"constraint accepted invalid row: {statement}")

    await database.close()
    reopened = BrokerDatabase(path)
    snapshot = await reopened.open_and_classify()
    assert len(snapshot.idle_attachments) == 1
    assert snapshot.idle_attachments[0].thread_id == "thread-constraints"
    assert snapshot.active_prompts == ()
    await reopened.close()


@pytest.mark.asyncio
async def test_cross_satellite_attachment_foreign_key_rejects(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    _, attachment_id = await _active(database, path)
    with sqlite3.connect(path) as connection, pytest.raises(sqlite3.IntegrityError):
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute(
            """INSERT INTO requests(
                request_id, action, satellite_id, text, attachment_id, disposition,
                reason, acknowledgement, created_at_ms, processing_state,
                active_at_ms, terminal_status, delivery_state
            ) VALUES(?, 'prompt', ?, 'wrong satellite', ?, 'rejected',
                     'queue_full', 'Hal already has a request waiting.', 200,
                     'terminal', 200, 'rejected', 'not_applicable')""",
            (_request(9).request_id, OTHER_SATELLITE, attachment_id),
        )
    await database.close()


@pytest.mark.asyncio
async def test_concurrent_ingress_preserves_one_active_one_waiting(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    ready = asyncio.Event()

    async def submit(number: int):
        await ready.wait()
        return await database.apply_ingress(_request(number), number)

    tasks = [asyncio.create_task(submit(number)) for number in range(1, 21)]
    ready.set()
    receipts = await asyncio.gather(*tasks)

    assert sum(receipt.disposition == "accepted" for receipt in receipts) == 1
    assert sum(receipt.disposition == "queued" for receipt in receipts) == 1
    assert sum(receipt.disposition == "rejected" for receipt in receipts) == 18
    assert _row(path, "SELECT COUNT(*) FROM requests WHERE processing_state='active'") == (1,)
    assert _row(path, "SELECT COUNT(*) FROM requests WHERE processing_state='waiting'") == (1,)
    await database.close()


@pytest.mark.asyncio
async def test_terminal_content_is_immutable(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    active, attachment_id = await _active(database, path)
    await database.bind_thread(attachment_id, "thread-1", 110)
    await database.bind_turn(active.request_id, "turn-1", 120)
    await database.settle(active.request_id, _success("Original"), 130)

    assert await database.settle(active.request_id, _success("Replacement"), 140) is None
    assert _row(
        path,
        "SELECT terminal_status, spoken_summary, card_text, delivery_state FROM requests",
    ) == ("succeeded", "Original", "Detailed result", "pending")
    await database.close()


@pytest.mark.asyncio
async def test_no_external_await_occurs_inside_transaction(tmp_path: Path) -> None:
    database, path = await _opened(tmp_path)
    connection = database._connection
    assert connection is not None
    mutation_task: asyncio.Task | None = None
    cancellation_scheduled = False

    def cancel_at_first_transaction_statement() -> int:
        nonlocal cancellation_scheduled
        if connection.in_transaction and not cancellation_scheduled:
            cancellation_scheduled = True
            assert mutation_task is not None
            asyncio.get_running_loop().call_soon(mutation_task.cancel)
        return 0

    connection.set_progress_handler(cancel_at_first_transaction_statement, 1)
    mutation_task = asyncio.create_task(database.apply_ingress(_request(1), 100))
    receipt = await mutation_task
    connection.set_progress_handler(None, 0)

    assert cancellation_scheduled is True
    assert receipt.reason == "prompt_accepted"
    assert _row(path, "SELECT processing_state FROM requests") == ("active",)
    await database.close()


def test_database_record_types_are_exact() -> None:
    assert [field.name for field in fields(AttachmentRecovery)] == [
        "attachment_id", "satellite_id", "state", "thread_id"
    ]
    assert [field.name for field in fields(ActiveRecovery)] == [
        "request_id", "attachment_id", "satellite_id", "attachment_state", "thread_id", "turn_id"
    ]
    assert [field.name for field in fields(RecoverySnapshot)] == ["idle_attachments", "active_prompts"]
    assert [field.name for field in fields(TerminalWrite)] == [
        "terminal_status", "result", "error_code", "codex_error_info", "delivery_state"
    ]
    assert [field.name for field in fields(ActivePromptWork)] == [
        "request_id", "attachment_id", "thread_id", "text"
    ]
    assert [field.name for field in fields(Promotion)] == ["request_id", "attachment_id", "thread_id", "text"]
    assert [field.name for field in fields(DeliveryRow)] == ["request_id", "attempts", "next_attempt_at_ms"]
    assert [field.name for field in fields(DeliveryOutcome)] == ["kind", "error"]
