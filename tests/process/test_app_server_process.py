import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import sys
import time
import uuid

import httpx
import pytest

from tiered_assist_broker.app_server import AppServer


PROJECT_ROOT = Path(__file__).resolve().parents[2]
PROJECT_SRC = PROJECT_ROOT / "src"
PRODUCTION_PYTHON = Path(sys.executable)
PRODUCTION_CWD = str(Path.home())
PRODUCTION_COMMAND = (
    os.environ.get("TIERED_ASSIST_CODEX_EXECUTABLE", "/opt/homebrew/bin/codex"),
    "app-server",
    "--stdio",
)
ROUTE = "/tiered-assist/broker/requests"
TOKEN_TEXT = "A" * 43
_EVENT_TIMEOUT_SECONDS = 150
_PROCESS_TIMEOUT_SECONDS = 30


def _allocate_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


def _derived_logging_config(tmp_path: Path) -> Path:
    log_root = tmp_path / "logs"
    log_root.mkdir(mode=0o700)
    derived = {
        "version": 1,
        "disable_existing_loggers": False,
        "formatters": {"default": {"format": "%(levelname)s %(message)s"}},
        "handlers": {
            "broker": {
                "class": "logging.handlers.RotatingFileHandler",
                "filename": str(log_root / "broker.log"),
                "maxBytes": 1_048_576,
                "backupCount": 1,
                "formatter": "default",
            }
        },
        "root": {"handlers": ["broker"], "level": "INFO"},
        "loggers": {
            "uvicorn": {
                "handlers": ["broker"],
                "level": "INFO",
                "propagate": False,
            }
        },
    }
    path = tmp_path / "uvicorn-logging.json"
    path.write_text(json.dumps(derived))
    return path


def _production_environment(tmp_path: Path) -> tuple[dict[str, str], Path, Path]:
    state_root = tmp_path / "state"
    state_root.mkdir(mode=0o700)
    database_state = state_root / "state"
    database_state.mkdir(mode=0o700)
    secrets = state_root / "secrets"
    secrets.mkdir(mode=0o700)
    token_file = secrets / "ha-broker.token"
    token_file.write_text(TOKEN_TEXT)
    token_file.chmod(0o600)
    environment = os.environ.copy()
    environment.pop("TIERED_ASSIST_TEST_CHILD", None)
    environment.update(
        {
            "TIERED_ASSIST_STATE_ROOT": str(state_root),
            "TIERED_ASSIST_LOG_ROOT": str(tmp_path / "logs"),
            "TIERED_ASSIST_SHARED_TOKEN_FILE": str(token_file),
            "TIERED_ASSIST_HA_CALLBACK_URL": (
                "https://home-assistant.example.test/"
                "api/tiered_assist/hal_result"
            ),
            "TIERED_ASSIST_CODEX_EXECUTABLE": PRODUCTION_COMMAND[0],
            "TIERED_ASSIST_CODEX_CWD": PRODUCTION_CWD,
        }
    )
    return (
        environment,
        database_state / "broker.sqlite3",
        _derived_logging_config(tmp_path),
    )


def _start_broker(
    environment: dict[str, str], port: int, logging_config: Path
) -> subprocess.Popen[bytes]:
    return subprocess.Popen(
        [
            str(PRODUCTION_PYTHON),
            "-m",
            "uvicorn",
            "tiered_assist_broker.app:create_app",
            "--factory",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--workers",
            "1",
            "--no-access-log",
            "--no-proxy-headers",
            "--limit-concurrency",
            "32",
            "--backlog",
            "64",
            "--timeout-keep-alive",
            "5",
            "--timeout-graceful-shutdown",
            "10",
            "--log-config",
            str(logging_config),
        ],
        cwd=PROJECT_ROOT,
        env=environment,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def _wait_ready(process: subprocess.Popen[bytes], port: int) -> None:
    deadline = time.monotonic() + _PROCESS_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise AssertionError("production broker exited before readiness")
        try:
            response = httpx.get(
                f"http://127.0.0.1:{port}/tiered-assist/broker/health", timeout=0.5
            )
        except httpx.TransportError:
            time.sleep(0.05)
            continue
        if response.status_code == 200 and response.json() == {"status": "ready"}:
            return
        time.sleep(0.05)
    raise AssertionError("production broker did not become ready")


def _terminate(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is None:
        process.send_signal(signal.SIGTERM)
    try:
        process.wait(timeout=15)
    except subprocess.TimeoutExpired as error:
        process.kill()
        process.wait(timeout=5)
        raise AssertionError("production broker did not stop in time") from error


def _wait_for(predicate: object, *, timeout: float = _PROCESS_TIMEOUT_SECONDS) -> None:
    assert callable(predicate)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.05)
    raise AssertionError("expected bounded production condition was not reached")


def _request_row(database_path: Path, request_id: str) -> tuple[object, ...] | None:
    if not database_path.exists():
        return None
    with sqlite3.connect(database_path) as connection:
        return connection.execute(
            "SELECT processing_state, terminal_status, turn_id FROM requests WHERE request_id=?",
            (request_id,),
        ).fetchone()


def _wait_for_identity(database_path: Path, request_id: str) -> None:
    def identity_is_durable() -> bool:
        row = _request_row(database_path, request_id)
        return row is not None and row[0] == "active" and row[2] is not None

    _wait_for(identity_is_durable, timeout=_EVENT_TIMEOUT_SECONDS)


def _wait_for_terminal(database_path: Path, request_id: str) -> tuple[object, ...]:
    row: tuple[object, ...] | None = None

    def terminal() -> bool:
        nonlocal row
        row = _request_row(database_path, request_id)
        return row is not None and row[0] == "terminal"

    _wait_for(terminal, timeout=_EVENT_TIMEOUT_SECONDS)
    assert row is not None
    return row


def _request_details(database_path: Path, request_id: str) -> tuple[object, ...]:
    with sqlite3.connect(database_path) as connection:
        row = connection.execute(
            """SELECT processing_state, terminal_status, error_code, delivery_state,
                      spoken_summary, card_text, turn_id, attachment_id
                 FROM requests WHERE request_id=?""",
            (request_id,),
        ).fetchone()
    assert row is not None
    return row


def _wait_for_pid_exit(pid: int) -> None:
    def exited() -> bool:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        return False

    _wait_for(exited, timeout=_PROCESS_TIMEOUT_SECONDS)


def _post(port: int, request_id: str, text: str) -> httpx.Response:
    return httpx.post(
        f"http://127.0.0.1:{port}{ROUTE}",
        headers={"Authorization": f"Bearer {TOKEN_TEXT}"},
        json={
            "request_id": request_id,
            "satellite_id": "assist_satellite.process_gate",
            "action": "prompt",
            "text": text,
        },
        timeout=5,
    )


def _receipt_bytes(
    request_id: str, disposition: str, reason: str, acknowledgement: str
) -> bytes:
    return (
        f'{{"request_id":"{request_id}","disposition":"{disposition}",'
        f'"reason":"{reason}","acknowledgement":"{acknowledgement}"}}'
    ).encode()


def _child_pids(parent_pid: int) -> set[int]:
    process_listing = subprocess.run(
        ["ps", "-axo", "pid=,ppid=,command="],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.splitlines()
    result: set[int] = set()
    for line in process_listing:
        fields = line.strip().split(maxsplit=2)
        if len(fields) != 3:
            continue
        pid_text, ppid_text, command = fields
        if int(ppid_text) == parent_pid and command == " ".join(PRODUCTION_COMMAND):
            result.add(int(pid_text))
    return result


def _wait_for_child(
    process: subprocess.Popen[bytes], previous: int | None = None
) -> int:
    child_pid: int | None = None

    def found() -> bool:
        nonlocal child_pid
        candidates = _child_pids(process.pid)
        if previous is not None:
            candidates.discard(previous)
        if len(candidates) != 1:
            return False
        child_pid = candidates.pop()
        return True

    _wait_for(found, timeout=_PROCESS_TIMEOUT_SECONDS)
    assert child_pid is not None
    return child_pid


@pytest.mark.asyncio
async def test_selected_stable_initialize_and_thread_contract() -> None:
    server = AppServer(command=PRODUCTION_COMMAND, cwd=PRODUCTION_CWD)
    try:
        await server.start()
        identity = await server.thread_start()
        assert identity.ephemeral is False
        assert identity.cwd == PRODUCTION_CWD
        assert identity.sandbox == "dangerFullAccess"
        assert identity.approval_policy == "never"
    finally:
        await server.stop()


def test_selected_stable_thread_and_same_thread_followup(
    tmp_path: Path, socket_enabled: None
) -> None:
    environment, database_path, logging_config = _production_environment(tmp_path)
    port = _allocate_port()
    process = _start_broker(environment, port, logging_config)
    first_id = "11111111-1111-4111-8111-111111111111"
    followup_id = "22222222-2222-4222-8222-222222222222"
    marker = uuid.uuid4()
    try:
        _wait_ready(process, port)
        first = _post(
            port,
            first_id,
            f"Tiered Assist Gate 2 {marker}: establish the saved thread for a follow-up.",
        )
        assert first.content == _receipt_bytes(
            first_id, "accepted", "prompt_accepted", "Hal accepted your request."
        )
        _wait_for_identity(database_path, first_id)
        assert _wait_for_terminal(database_path, first_id)[1] == "succeeded"
        first_details = _request_details(database_path, first_id)
        first_attachment = first_details[7]
        with sqlite3.connect(database_path) as connection:
            stored_thread = connection.execute(
                "SELECT thread_id FROM attachments WHERE attachment_id=?",
                (first_attachment,),
            ).fetchone()
        assert stored_thread is not None and stored_thread[0]
        followup = _post(
            port,
            followup_id,
            "Using the preceding saved-thread context, complete this same-thread follow-up.",
        )
        assert followup.content == _receipt_bytes(
            followup_id, "accepted", "prompt_accepted", "Hal accepted your request."
        )
        _wait_for_identity(database_path, followup_id)
        assert _wait_for_terminal(database_path, followup_id)[1] == "succeeded"
        followup_details = _request_details(database_path, followup_id)
        with sqlite3.connect(database_path) as connection:
            attachment = connection.execute(
                "SELECT state, thread_id FROM attachments WHERE attachment_id=?",
                (first_attachment,),
            ).fetchone()
            counts = connection.execute(
                "SELECT COUNT(*), COUNT(DISTINCT attachment_id) FROM requests WHERE request_id IN (?, ?)",
                (first_id, followup_id),
            ).fetchone()
        assert attachment == ("attached", stored_thread[0])
        assert followup_details[7] == first_attachment
        assert counts == (2, 1)
    finally:
        _terminate(process)


def test_selected_stable_output_schema_and_items_view(
    tmp_path: Path, socket_enabled: None
) -> None:
    environment, database_path, logging_config = _production_environment(tmp_path)
    port = _allocate_port()
    process = _start_broker(environment, port, logging_config)
    request_id = "33333333-3333-4333-8333-333333333333"
    try:
        _wait_ready(process, port)
        accepted = _post(
            port,
            request_id,
            "Provide a concise completion summary suitable for the required response schema.",
        )
        assert accepted.content == _receipt_bytes(
            request_id, "accepted", "prompt_accepted", "Hal accepted your request."
        )
        _wait_for_identity(database_path, request_id)
        assert _wait_for_terminal(database_path, request_id)[1] == "succeeded"
        details = _request_details(database_path, request_id)
        assert details[:3] == ("terminal", "succeeded", None)
        assert isinstance(details[4], str) and details[4]
        assert isinstance(details[5], str) and details[5]
    finally:
        _terminate(process)


def test_selected_stable_real_entrypoint_queue_capacity(
    tmp_path: Path, socket_enabled: None
) -> None:
    environment, database_path, logging_config = _production_environment(tmp_path)
    first_port = _allocate_port()
    first_process = _start_broker(environment, first_port, logging_config)
    first_id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    second_id = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
    third_id = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
    first_text = (
        "Run sleep 5 in the shell, then report that the first request finished."
    )
    second_text = "Report that the second request finished."
    third_text = "Report that the third request finished."
    third_receipt: bytes
    try:
        _wait_ready(first_process, first_port)
        accepted = _post(first_port, first_id, first_text)
        assert accepted.content == _receipt_bytes(
            first_id, "accepted", "prompt_accepted", "Hal accepted your request."
        )
        _wait_for_identity(database_path, first_id)
        queued = _post(first_port, second_id, second_text)
        assert queued.content == _receipt_bytes(
            second_id, "queued", "prompt_queued", "Your request is queued for Hal."
        )
        rejected = _post(first_port, third_id, third_text)
        third_receipt = rejected.content
        assert third_receipt == _receipt_bytes(
            third_id,
            "rejected",
            "queue_full",
            "Hal already has a request waiting.",
        )
    finally:
        _terminate(first_process)

    second_port = _allocate_port()
    second_process = _start_broker(environment, second_port, logging_config)
    try:
        _wait_ready(second_process, second_port)
        replay = _post(second_port, third_id, third_text)
        assert replay.content == third_receipt
    finally:
        _terminate(second_process)


def test_selected_stable_active_child_loss_settles_safe_interruption(
    tmp_path: Path, socket_enabled: None
) -> None:
    environment, database_path, logging_config = _production_environment(tmp_path)
    port = _allocate_port()
    process = _start_broker(environment, port, logging_config)
    active_id = "44444444-4444-4444-8444-444444444444"
    waiting_id = "55555555-5555-4555-8555-555555555555"
    try:
        _wait_ready(process, port)
        active = _post(
            port,
            active_id,
            "Run sleep 5 in the shell, then report that the active request finished.",
        )
        assert active.content == _receipt_bytes(
            active_id, "accepted", "prompt_accepted", "Hal accepted your request."
        )
        _wait_for_identity(database_path, active_id)
        waiting = _post(
            port,
            waiting_id,
            "Report that the queued request was not replayed.",
        )
        assert waiting.content == _receipt_bytes(
            waiting_id, "queued", "prompt_queued", "Your request is queued for Hal."
        )
        previous_child = _wait_for_child(process)
        os.kill(previous_child, signal.SIGTERM)
        replacement_child = _wait_for_child(process, previous=previous_child)
        assert replacement_child != previous_child
        _wait_for_pid_exit(previous_child)
        _wait_ready(process, port)
        _wait_for_terminal(database_path, active_id)
        _wait_for_terminal(database_path, waiting_id)
        assert _request_details(database_path, active_id) == (
            "terminal",
            "interrupted",
            "turn_interrupted",
            "not_applicable",
            None,
            None,
            _request_details(database_path, active_id)[6],
            _request_details(database_path, active_id)[7],
        )
        assert _request_details(database_path, waiting_id)[:7] == (
            "terminal",
            "discarded",
            None,
            "not_applicable",
            None,
            None,
            None,
        )
        with sqlite3.connect(database_path) as connection:
            attachment_state = connection.execute(
                "SELECT state FROM attachments WHERE attachment_id=?",
                (_request_details(database_path, active_id)[7],),
            ).fetchone()
            request_count = connection.execute(
                "SELECT COUNT(*) FROM requests WHERE request_id IN (?, ?)",
                (active_id, waiting_id),
            ).fetchone()
        assert attachment_state == ("detached",)
        assert request_count == (2,)
    finally:
        _terminate(process)


def test_selected_stable_idle_child_relaunch_preserves_same_thread(
    tmp_path: Path, socket_enabled: None
) -> None:
    environment, database_path, logging_config = _production_environment(tmp_path)
    port = _allocate_port()
    process = _start_broker(environment, port, logging_config)
    first_id = "66666666-6666-4666-8666-666666666666"
    followup_id = "77777777-7777-4777-8777-777777777777"
    try:
        _wait_ready(process, port)
        first = _post(
            port,
            first_id,
            "State that this establishes the saved thread for a later follow-up.",
        )
        assert first.content == _receipt_bytes(
            first_id, "accepted", "prompt_accepted", "Hal accepted your request."
        )
        _wait_for_identity(database_path, first_id)
        assert _wait_for_terminal(database_path, first_id)[1] == "succeeded"
        first_details = _request_details(database_path, first_id)
        first_attachment = first_details[7]
        with sqlite3.connect(database_path) as connection:
            stored_thread = connection.execute(
                "SELECT thread_id FROM attachments WHERE attachment_id=?",
                (first_attachment,),
            ).fetchone()
        assert stored_thread is not None and stored_thread[0]
        previous_child = _wait_for_child(process)
        os.kill(previous_child, signal.SIGTERM)
        replacement_child = _wait_for_child(process, previous=previous_child)
        assert replacement_child != previous_child
        _wait_for_pid_exit(previous_child)
        _wait_ready(process, port)
        followup = _post(
            port,
            followup_id,
            "Using the preceding saved-thread context, confirm this is the follow-up turn.",
        )
        assert followup.content == _receipt_bytes(
            followup_id, "accepted", "prompt_accepted", "Hal accepted your request."
        )
        _wait_for_identity(database_path, followup_id)
        assert _wait_for_terminal(database_path, followup_id)[1] == "succeeded"
        followup_details = _request_details(database_path, followup_id)
        with sqlite3.connect(database_path) as connection:
            attachment = connection.execute(
                "SELECT state, thread_id FROM attachments WHERE attachment_id=?",
                (first_attachment,),
            ).fetchone()
            counts = connection.execute(
                "SELECT COUNT(*), COUNT(DISTINCT attachment_id) FROM requests WHERE request_id IN (?, ?)",
                (first_id, followup_id),
            ).fetchone()
        assert attachment == ("attached", stored_thread[0])
        assert followup_details[7] == first_attachment
        assert counts == (2, 1)
    finally:
        _terminate(process)
