import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import sys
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


def _wait_for_process_ready(process: subprocess.Popen[str], port: int) -> None:
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if process.poll() is not None:
            stdout, stderr = process.communicate()
            raise AssertionError(
                f"Uvicorn exited before readiness ({process.returncode})\n"
                f"stdout:\n{stdout}\nstderr:\n{stderr}"
            )
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                return
        except OSError:
            time.sleep(0.05)
    raise AssertionError("Uvicorn did not become ready within ten seconds")


def _production_environment(
    tmp_path: Path,
) -> tuple[dict[str, str], Path, Path]:
    state_root = tmp_path / "state"
    state_root.mkdir(mode=0o700)
    database_state = state_root / "state"
    database_state.mkdir(mode=0o700)
    secrets = state_root / "secrets"
    secrets.mkdir(mode=0o700)
    token_file = secrets / "ha-broker.token"
    token_file.write_text(TOKEN_TEXT)
    token_file.chmod(0o600)
    fake_state = tmp_path / "fake-app-server-state"
    shim = tmp_path / "task7_uvicorn_shim.py"
    shim.write_text(
        "import asyncio\n"
        "from tiered_assist_broker import app as production_app\n"
        "from tiered_assist_broker.app_server import ThreadIdentity, TurnIdentity\n"
        "\n"
        "class FakeAppServer:\n"
        "    def __init__(self, *, command, cwd):\n"
        "        self.command = command\n"
        "        self.cwd = cwd\n"
        "    async def start(self):\n"
        f"        with open({str(fake_state)!r}, 'a') as stream: stream.write('start\\n')\n"
        "    async def stop(self):\n"
        f"        with open({str(fake_state)!r}, 'a') as stream: stream.write('stop\\n')\n"
        "    async def thread_start(self):\n"
        f"        with open({str(fake_state)!r}, 'a') as stream: stream.write('thread_start\\n')\n"
        "        return ThreadIdentity('fake-thread', False, self.cwd, 'dangerFullAccess', 'never')\n"
        "    async def turn_start(self, thread_id, request_id, text):\n"
        f"        with open({str(fake_state)!r}, 'a') as stream: stream.write(f'turn_start:{{request_id}}:{{text}}\\n')\n"
        "        return TurnIdentity(thread_id, 'fake-turn')\n"
        "    async def events(self):\n"
        "        await asyncio.Event().wait()\n"
        "        yield\n"
        "\n"
        "production_app.AppServer = FakeAppServer\n"
        "\n"
        "def create_app():\n"
        "    return production_app.create_app()\n"
    )
    return (
        {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "PYTHONPATH": os.pathsep.join(
                filter(
                    None,
                    (
                        str(tmp_path),
                        str(PROJECT_ROOT),
                        str(PROJECT_SRC),
                        os.environ.get("PYTHONPATH", ""),
                    ),
                )
            ),
            "PYTHONUNBUFFERED": "1",
            "TIERED_ASSIST_STATE_ROOT": str(state_root),
            "TIERED_ASSIST_LOG_ROOT": str(tmp_path / "logs"),
            "TIERED_ASSIST_SHARED_TOKEN_FILE": str(token_file),
            "TIERED_ASSIST_HA_CALLBACK_URL": (
                "https://home-assistant.example.test/"
                "api/tiered_assist/hal_result"
            ),
            "TIERED_ASSIST_CODEX_EXECUTABLE": PRODUCTION_COMMAND[0],
            "TIERED_ASSIST_CODEX_CWD": PRODUCTION_CWD,
        },
        database_state / "broker.sqlite3",
        fake_state,
    )


def _write_fake_app_server(tmp_path: Path) -> Path:
    child = tmp_path / "fake-app-server"
    child.write_text(
        f"#!{PRODUCTION_PYTHON}\n"
        "import json\n"
        "import sys\n"
        "\n"
        "for line in sys.stdin:\n"
        "    request = json.loads(line)\n"
        "    print(json.dumps({'id': request['id'], 'result': {}}), flush=True)\n"
    )
    child.chmod(0o700)
    return child


def _derived_logging_config(tmp_path: Path) -> tuple[Path, dict[str, Path]]:
    log_root = tmp_path / "logs"
    log_root.mkdir()
    destination = log_root / "broker.log"
    destinations = {"broker": destination}
    derived = {
        "version": 1,
        "disable_existing_loggers": False,
        "formatters": {"default": {"format": "%(levelname)s %(message)s"}},
        "handlers": {
            "broker": {
                "class": "logging.handlers.RotatingFileHandler",
                "filename": str(destination),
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
    derived_path = tmp_path / "uvicorn-logging.json"
    derived_path.write_text(json.dumps(derived))
    return derived_path, destinations


def _exact_production_uvicorn_command(
    application: str, port: int, logging_config: Path
) -> list[str]:
    return [
        str(PRODUCTION_PYTHON),
        "-m",
        "uvicorn",
        application,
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
    ]


def _start_exact_production_uvicorn(
    environment: dict[str, str],
    application: str,
    port: int,
    logging_config: Path,
) -> subprocess.Popen[str]:
    return subprocess.Popen(
        _exact_production_uvicorn_command(application, port, logging_config),
        env=environment,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def _start_uvicorn(environment: dict[str, str], port: int) -> subprocess.Popen[str]:
    return subprocess.Popen(
        [
            str(PRODUCTION_PYTHON),
            "-m",
            "uvicorn",
            "task7_uvicorn_shim:create_app",
            "--factory",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--workers",
            "1",
            "--no-access-log",
            "--no-proxy-headers",
        ],
        env=environment,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def _terminate_and_reap(process: subprocess.Popen[str]) -> None:
    if process.poll() is None:
        process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired as error:
        process.kill()
        process.wait(timeout=10)
        raise AssertionError(
            "Uvicorn did not exit within ten seconds after termination"
        ) from error

    assert process.poll() is not None


def _interrupt_and_reap(process: subprocess.Popen[str]) -> None:
    if process.poll() is None:
        process.send_signal(signal.SIGINT)
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired as error:
        process.kill()
        process.wait(timeout=10)
        raise AssertionError(
            "Uvicorn did not exit within ten seconds after interrupt"
        ) from error

    assert process.returncode != -signal.SIGTERM
    assert process.returncode == 0


def _codex_child_pids() -> set[int]:
    processes = subprocess.run(
        ["ps", "-axo", "pid=,command="],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.splitlines()
    return {
        int(line.strip().split(maxsplit=1)[0])
        for line in processes
        if " ".join(PRODUCTION_COMMAND) in line
    }


def _wait_for_fake_state(fake_state: Path, expected: list[str]) -> None:
    deadline = time.monotonic() + 1
    while time.monotonic() < deadline:
        if fake_state.exists() and fake_state.read_text().splitlines() == expected:
            return
        time.sleep(0.01)
    actual = fake_state.read_text().splitlines() if fake_state.exists() else []
    assert actual == expected


def test_real_uvicorn_health_contract(tmp_path: Path, socket_enabled: None) -> None:
    port = _allocate_port()
    environment, _, fake_state = _production_environment(tmp_path)
    original_codex_children = _codex_child_pids()
    process = _start_uvicorn(environment, port)

    try:
        _wait_for_process_ready(process, port)
        with httpx.Client(base_url=f"http://127.0.0.1:{port}") as client:
            health = client.get("/tiered-assist/broker/health")
            missing = [
                client.get(path) for path in ("/openapi.json", "/docs", "/redoc")
            ]

        assert health.status_code == 200
        assert health.json() == {"status": "ready"}
        assert [response.status_code for response in missing] == [404, 404, 404]
        assert fake_state.read_text().splitlines() == ["start"]
        assert _codex_child_pids() <= original_codex_children
    finally:
        _terminate_and_reap(process)
    assert fake_state.read_text().splitlines() == ["start", "stop"]
    assert _codex_child_pids() <= original_codex_children


def test_real_uvicorn_post_request_never_returns_204(
    tmp_path: Path, socket_enabled: None
) -> None:
    port = _allocate_port()
    environment, database_path, fake_state = _production_environment(tmp_path)
    original_codex_children = _codex_child_pids()
    process = _start_uvicorn(environment, port)

    try:
        _wait_for_process_ready(process, port)
        with httpx.Client(base_url=f"http://127.0.0.1:{port}") as client:
            response = client.post(
                ROUTE,
                headers={"Authorization": f"Bearer {TOKEN_TEXT}"},
                json={
                    "request_id": "11111111-1111-4111-8111-111111111111",
                    "satellite_id": "assist_satellite.kitchen",
                    "action": "prompt",
                    "text": "check the server",
                },
            )

        assert response.status_code == 200
        assert response.content
        assert response.content == (
            b'{"request_id":"11111111-1111-4111-8111-111111111111",'
            b'"disposition":"accepted","reason":"prompt_accepted",'
            b'"acknowledgement":"Hal accepted your request."}'
        )
        with sqlite3.connect(database_path) as connection:
            assert connection.execute(
                "SELECT request_id, action, text FROM requests"
            ).fetchall() == [
                (
                    "11111111-1111-4111-8111-111111111111",
                    "prompt",
                    "check the server",
                )
            ]
        _wait_for_fake_state(
            fake_state,
            [
                "start",
                "thread_start",
                "turn_start:11111111-1111-4111-8111-111111111111:check the server",
            ],
        )
        assert _codex_child_pids() <= original_codex_children
    finally:
        _terminate_and_reap(process)
    assert fake_state.read_text().splitlines() == [
        "start",
        "thread_start",
        "turn_start:11111111-1111-4111-8111-111111111111:check the server",
        "stop",
    ]
    assert _codex_child_pids() <= original_codex_children


def test_exact_production_uvicorn_command_starts_and_stops(
    tmp_path: Path, socket_enabled: None
) -> None:
    logging_config, destinations = _derived_logging_config(tmp_path)
    port = _allocate_port()
    environment, database_path, _ = _production_environment(tmp_path)
    environment["TIERED_ASSIST_TEST_CHILD"] = str(_write_fake_app_server(tmp_path))
    process = _start_exact_production_uvicorn(
        environment,
        "tests.process.fake_broker_factory:create_app",
        port,
        logging_config,
    )

    try:
        _wait_for_process_ready(process, port)
        deadline = time.monotonic() + 10
        response: httpx.Response | None = None
        with httpx.Client(base_url=f"http://127.0.0.1:{port}") as client:
            while time.monotonic() < deadline:
                response = client.get("/tiered-assist/broker/health")
                if response.status_code == 200 and response.json() == {
                    "status": "ready"
                }:
                    break
                time.sleep(0.05)
        assert response is not None
        assert response.status_code == 200
        assert response.json() == {"status": "ready"}
        assert database_path.is_file()
        with sqlite3.connect(database_path) as connection:
            assert connection.execute("PRAGMA user_version").fetchone() == (1,)
        assert not (
            Path(environment["TIERED_ASSIST_STATE_ROOT"]) / "broker.sqlite3"
        ).exists()
    finally:
        _interrupt_and_reap(process)

    assert all(path.parent == tmp_path / "logs" for path in destinations.values())


def test_startup_import_failure_is_captured_before_factory(
    tmp_path: Path, socket_enabled: None
) -> None:
    logging_config, destinations = _derived_logging_config(tmp_path)
    raw_failure_detail = "controlled_raw_import_failure_detail"
    port = _allocate_port()
    environment, _, _ = _production_environment(tmp_path)
    process = _start_exact_production_uvicorn(
        environment,
        f"{raw_failure_detail}:create_app",
        port,
        logging_config,
    )

    stdout, stderr = process.communicate(timeout=10)

    assert process.returncode != 0
    assert stdout == ""
    assert stderr == ""
    broker_lines = destinations["broker"].read_text().splitlines()
    assert broker_lines
    captured = "\n".join(broker_lines)
    assert "Error loading ASGI app" in captured
    assert raw_failure_detail in captured
