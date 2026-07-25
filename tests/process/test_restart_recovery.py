import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import sys
import textwrap
import time

import httpx


PROJECT_ROOT = Path(__file__).resolve().parents[2]
PROJECT_SRC = PROJECT_ROOT / "src"
PRODUCTION_PYTHON = Path(sys.executable)
PRODUCTION_CWD = str(Path.home())
PRODUCTION_COMMAND = (
    os.environ.get("TIERED_ASSIST_CODEX_EXECUTABLE", "/opt/homebrew/bin/codex"),
    "app-server",
    "--stdio",
)
TOKEN_TEXT = "A" * 43
ROUTE = "/tiered-assist/broker/requests"


def _allocate_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def _write_child(tmp_path: Path, *, fail_startup: bool = False) -> Path:
    child = tmp_path / ("failing-child" if fail_startup else "recovery-child")
    if fail_startup:
        body = "#!/usr/bin/env python3\nraise SystemExit(17)\n"
    else:
        body = textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import json
            import os
            from pathlib import Path
            import sys

            log = Path(os.environ["FAKE_CHILD_LOG"])
            launches = Path(os.environ["FAKE_CHILD_LAUNCHES"])
            ordinal = int(launches.read_text()) + 1 if launches.exists() else 1
            launches.write_text(str(ordinal))
            with log.open("a") as stream:
                stream.write(json.dumps({"event": "spawn", "ordinal": ordinal, "pid": os.getpid()}) + "\\n")

            for raw in sys.stdin:
                request = json.loads(raw)
                method = request["method"]
                params = request.get("params", {})
                with log.open("a") as stream:
                    stream.write(json.dumps({"event": method, "ordinal": ordinal}) + "\\n")
                if method == "initialize":
                    result = {"serverInfo": {"name": "fake"}}
                elif method in {"thread/start", "thread/resume"}:
                    result = {
                        "thread": {
                            "id": params.get("threadId", "thread-restart"),
                            "ephemeral": False,
                            "cwd": params["cwd"],
                        },
                        "cwd": params["cwd"],
                        "sandbox": {"type": "dangerFullAccess"},
                        "approvalPolicy": "never",
                    }
                elif method == "turn/start":
                    result = {"turn": {"id": "turn-restart", "threadId": params["threadId"]}}
                elif method == "thread/read":
                    result = {"thread": {"id": params["threadId"], "turns": [{"id": "turn-restart", "status": "completed", "itemsView": "full", "items": [{"id": "message-restart", "type": "agentMessage", "phase": "final_answer", "text": json.dumps({"spoken_summary": "Recovered.", "card_text": "Recovered after restart."})}]}]}}
                else:
                    raise SystemExit(18)
                sys.stdout.write(json.dumps({"id": request["id"], "result": result}, separators=(",", ":")) + "\\n")
                sys.stdout.flush()
            """
        )
    child.write_text(body)
    child.chmod(0o700)
    return child


def _environment(tmp_path: Path, child: Path) -> tuple[dict[str, str], Path, Path]:
    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    database_state = state / "state"
    database_state.mkdir(mode=0o700)
    secrets = state / "secrets"
    secrets.mkdir(mode=0o700)
    token = secrets / "ha-broker.token"
    token.write_text(TOKEN_TEXT)
    token.chmod(0o600)
    log = tmp_path / "child.jsonl"
    environment = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "PYTHONPATH": os.pathsep.join(
            (str(PROJECT_SRC), str(PROJECT_ROOT))
        ),
        "PYTHONUNBUFFERED": "1",
        "TIERED_ASSIST_STATE_ROOT": str(state),
        "TIERED_ASSIST_LOG_ROOT": str(tmp_path / "logs"),
        "TIERED_ASSIST_SHARED_TOKEN_FILE": str(token),
        "TIERED_ASSIST_HA_CALLBACK_URL": (
            "https://home-assistant.example.test/"
            "api/tiered_assist/hal_result"
        ),
        "TIERED_ASSIST_CODEX_EXECUTABLE": PRODUCTION_COMMAND[0],
        "TIERED_ASSIST_CODEX_CWD": PRODUCTION_CWD,
        "TIERED_ASSIST_TEST_CHILD": str(child),
        "FAKE_CHILD_LOG": str(log),
        "FAKE_CHILD_LAUNCHES": str(tmp_path / "launches"),
    }
    return environment, database_state / "broker.sqlite3", log


def _start(environment: dict[str, str], port: int) -> subprocess.Popen[str]:
    return subprocess.Popen(
        [
            str(PRODUCTION_PYTHON),
            "-m",
            "uvicorn",
            "fake_broker_factory:create_app",
            "--factory",
            "--app-dir",
            str(Path(__file__).resolve().parent),
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--workers",
            "1",
            "--no-access-log",
            "--no-proxy-headers",
            "--timeout-graceful-shutdown",
            "10",
        ],
        env=environment,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def _wait_http(process: subprocess.Popen[str], port: int) -> httpx.Response:
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        if process.poll() is not None:
            stdout, stderr = process.communicate()
            raise AssertionError(
                f"Uvicorn exited early ({process.returncode})\nstdout:\n{stdout}\nstderr:\n{stderr}"
            )
        try:
            return httpx.get(
                f"http://127.0.0.1:{port}/tiered-assist/broker/health", timeout=0.2
            )
        except httpx.TransportError:
            time.sleep(0.02)
    raise AssertionError("Uvicorn did not expose HTTP within eight seconds")


def _wait_health_reason(
    process: subprocess.Popen[str], port: int, reason: str
) -> httpx.Response:
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        response = _wait_http(process, port)
        if response.status_code == 503 and response.json().get("reason") == reason:
            return response
        time.sleep(0.02)
    raise AssertionError(f"health did not become {reason!r}")


def _wait_ready(process: subprocess.Popen[str], port: int) -> httpx.Response:
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        response = _wait_http(process, port)
        if response.status_code == 200 and response.json() == {"status": "ready"}:
            return response
        time.sleep(0.02)
    raise AssertionError("health did not become ready")


def _wait_row(path: Path, expected: tuple) -> None:
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if path.exists():
            with sqlite3.connect(path) as connection:
                row = connection.execute(
                    "SELECT processing_state, terminal_status, turn_id FROM requests"
                ).fetchone()
            if row == expected:
                return
        time.sleep(0.02)
    raise AssertionError(f"durable row did not become {expected!r}")


def _terminate(process: subprocess.Popen[str]) -> None:
    if process.poll() is None:
        process.send_signal(signal.SIGTERM)
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired as error:
        process.kill()
        process.wait(timeout=5)
        raise AssertionError("Uvicorn exceeded graceful shutdown bound") from error


def _events(log: Path) -> list[dict]:
    return [json.loads(line) for line in log.read_text().splitlines()]


def _pid_exists(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def test_fake_process_restart_recovers_terminal_without_duplicate_submission(
    tmp_path: Path, socket_enabled: None
) -> None:
    child = _write_child(tmp_path)
    environment, database_path, log = _environment(tmp_path, child)
    first_port = _allocate_port()
    first = _start(environment, first_port)
    try:
        health = _wait_ready(first, first_port)
        assert health.status_code == 200
        response = httpx.post(
            f"http://127.0.0.1:{first_port}{ROUTE}",
            headers={"Authorization": f"Bearer {TOKEN_TEXT}"},
            json={
                "request_id": "11111111-1111-4111-8111-111111111111",
                "satellite_id": "assist_satellite.kitchen",
                "action": "prompt",
                "text": "survive restart",
            },
            timeout=2,
        )
        assert response.status_code == 200
        _wait_row(database_path, ("active", None, "turn-restart"))
        first_pid = next(
            event["pid"] for event in _events(log) if event["event"] == "spawn"
        )
    finally:
        _terminate(first)
    assert not _pid_exists(first_pid)

    second_port = _allocate_port()
    second = _start(environment, second_port)
    try:
        health = _wait_ready(second, second_port)
        assert health.status_code == 200
        _wait_row(database_path, ("terminal", "succeeded", "turn-restart"))
    finally:
        _terminate(second)

    events = _events(log)
    pids = [event["pid"] for event in events if event["event"] == "spawn"]
    assert len(pids) == 2 and pids[0] != pids[1]
    assert not _pid_exists(pids[1])
    assert [event["event"] for event in events].count("turn/start") == 1
    assert [event["event"] for event in events].count("thread/resume") == 1
    assert [event["event"] for event in events].count("thread/read") == 1


def test_bounded_startup_failure_still_exposes_degraded_http(
    tmp_path: Path, socket_enabled: None
) -> None:
    child = _write_child(tmp_path, fail_startup=True)
    environment, _, _ = _environment(tmp_path, child)
    process = _start(environment, _allocate_port())
    port = int(process.args[process.args.index("--port") + 1])
    started = time.monotonic()
    try:
        response = _wait_health_reason(process, port, "app_server_unavailable")
        assert (response.status_code, response.json()) == (
            503,
            {"status": "degraded", "reason": "app_server_unavailable"},
        )
    finally:
        _terminate(process)
    assert time.monotonic() - started < 10


def test_restart_database_quick_check_ok(tmp_path: Path, socket_enabled: None) -> None:
    child = _write_child(tmp_path)
    environment, database_path, _ = _environment(tmp_path, child)
    port = _allocate_port()
    process = _start(environment, port)
    try:
        _wait_http(process, port)
    finally:
        _terminate(process)
    with sqlite3.connect(database_path) as connection:
        assert connection.execute("PRAGMA quick_check").fetchall() == [("ok",)]
