from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from tiered_assist_broker import app as app_module
from tiered_assist_broker.app import HealthReason, create_app
from tiered_assist_broker.app_server import ThreadIdentity, TurnIdentity
from tiered_assist_broker.config import BrokerConfig


class FakeAppServer:
    instances: list["FakeAppServer"] = []

    def __init__(self, *, command: tuple[str, ...], cwd: str) -> None:
        self.command = command
        self.cwd = cwd
        self.started = False
        self.stopped = False
        self.instances.append(self)

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def thread_start(self) -> ThreadIdentity:
        return ThreadIdentity(
            "fake-thread", False, self.cwd, "dangerFullAccess", "never"
        )

    async def turn_start(
        self, thread_id: str, request_id: str, text: str
    ) -> TurnIdentity:
        del request_id, text
        return TurnIdentity(thread_id, "fake-turn")

    async def events(self):
        import asyncio

        await asyncio.Event().wait()
        yield


@pytest.fixture
def app(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    state_root = tmp_path / "state"
    state_root.mkdir(mode=0o700)
    database_state = state_root / "state"
    database_state.mkdir(mode=0o700)
    secrets = state_root / "secrets"
    secrets.mkdir(mode=0o700)
    token_file = secrets / "ha-broker.token"
    token_file.write_text("A" * 43)
    token_file.chmod(0o600)
    monkeypatch.setenv("TIERED_ASSIST_STATE_ROOT", str(state_root))
    monkeypatch.setenv("TIERED_ASSIST_LOG_ROOT", str(tmp_path / "logs"))
    monkeypatch.setenv("TIERED_ASSIST_SHARED_TOKEN_FILE", str(token_file))
    monkeypatch.setenv(
        "TIERED_ASSIST_HA_CALLBACK_URL",
        "https://home-assistant.example.test/api/tiered_assist/hal_result",
    )
    monkeypatch.setenv("TIERED_ASSIST_CODEX_EXECUTABLE", "/example/bin/codex")
    monkeypatch.setenv("TIERED_ASSIST_CODEX_CWD", "/example/workspace")
    FakeAppServer.instances.clear()
    monkeypatch.setattr(app_module, "AppServer", FakeAppServer)
    return create_app()


def test_health_exact_ready_response(app) -> None:

    with TestClient(app) as client:
        response = client.get("/tiered-assist/broker/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ready"}


def test_lifespan_owns_fake_app_server_handshake_and_shutdown(app) -> None:
    assert len(FakeAppServer.instances) == 1
    fake = FakeAppServer.instances[0]

    with TestClient(app) as client:
        assert fake.started
        assert client.get("/tiered-assist/broker/health").status_code == 200

    assert fake.stopped


@pytest.mark.parametrize(
    ("reasons", "expected_reason"),
    [
        ({"app_server_unavailable"}, "app_server_unavailable"),
        ({"starting", "app_server_unavailable"}, "starting"),
        ({"recovering", "starting"}, "recovering"),
        ({"database_unavailable", "recovering"}, "database_unavailable"),
        ({"shutting_down", "database_unavailable"}, "shutting_down"),
    ],
)
def test_health_reason_priority(
    app, reasons: set[str], expected_reason: str
) -> None:
    with TestClient(app) as client:
        app.state.health.reasons = {HealthReason(reason) for reason in reasons}
        response = client.get("/tiered-assist/broker/health")

    assert response.status_code == 503
    assert response.json() == {
        "status": "degraded",
        "reason": expected_reason,
    }


def test_framework_docs_and_openapi_are_absent(app) -> None:
    with TestClient(app) as client:
        responses = [
            client.get(path) for path in ("/openapi.json", "/docs", "/redoc")
        ]
        legacy_health = client.get("/health")

    assert [response.status_code for response in responses] == [404, 404, 404]
    assert legacy_health.status_code == 404
    assert {route.path for route in app.routes} == {
        "/tiered-assist/broker/health",
        "/tiered-assist/broker/requests",
    }


def test_config_environment_contract(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("TIERED_ASSIST_STATE_ROOT", str(tmp_path / "state"))
    monkeypatch.setenv("TIERED_ASSIST_LOG_ROOT", str(tmp_path / "logs"))
    monkeypatch.setenv(
        "TIERED_ASSIST_SHARED_TOKEN_FILE", str(tmp_path / "token")
    )
    monkeypatch.setenv(
        "TIERED_ASSIST_HA_CALLBACK_URL",
        "https://home-assistant.example.test/api/tiered_assist/hal_result",
    )
    monkeypatch.setenv(
        "TIERED_ASSIST_CODEX_EXECUTABLE", "/opt/homebrew/bin/codex"
    )
    monkeypatch.setenv(
        "TIERED_ASSIST_CODEX_CWD", str(tmp_path / "workspace")
    )

    config = BrokerConfig.from_environment()

    assert config.state_root == tmp_path / "state"
    assert config.log_root == tmp_path / "logs"
    assert config.token_file == tmp_path / "token"
    assert config.codex_executable == Path("/opt/homebrew/bin/codex")
    assert config.codex_cwd == tmp_path / "workspace"
    assert config.callback_url.endswith("/api/tiered_assist/hal_result")


def test_config_rejects_missing_callback_without_detail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("TIERED_ASSIST_HA_CALLBACK_URL", raising=False)

    with pytest.raises(
        RuntimeError, match=r"^broker configuration is invalid$"
    ):
        BrokerConfig.from_environment()


def test_config_derives_default_token_file_from_state_root(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    state_root = tmp_path / "state"
    monkeypatch.setenv("TIERED_ASSIST_STATE_ROOT", str(state_root))
    monkeypatch.delenv("TIERED_ASSIST_SHARED_TOKEN_FILE", raising=False)
    monkeypatch.setenv(
        "TIERED_ASSIST_HA_CALLBACK_URL",
        "https://home-assistant.example.test/api/tiered_assist/hal_result",
    )

    config = BrokerConfig.from_environment()

    assert config.token_file == state_root / "secrets/ha-broker.token"
