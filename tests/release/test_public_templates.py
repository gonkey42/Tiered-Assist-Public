import json
from pathlib import Path
import plistlib
import re


PLACEHOLDER_PATTERN = re.compile(r"@@[A-Z_]+@@")
ENVIRONMENT_KEYS = {
    "TIERED_ASSIST_HA_CALLBACK_URL",
    "TIERED_ASSIST_SHARED_TOKEN_FILE",
    "TIERED_ASSIST_CODEX_EXECUTABLE",
    "TIERED_ASSIST_CODEX_CWD",
}


def test_gitignore_excludes_rendered_logging_configuration() -> None:
    ignored_paths = Path(".gitignore").read_text().splitlines()

    assert "config/uvicorn-logging.json" in ignored_paths


def test_plist_template_renders_with_documented_values(tmp_path: Path) -> None:
    text = Path(
        "config/io.github.gonkey42.tiered-assist-broker.plist.in"
    ).read_text()
    assert set(PLACEHOLDER_PATTERN.findall(text)) == {
        "@@INSTALL_ROOT@@",
        "@@HOME@@",
        "@@HA_CALLBACK_URL@@",
        "@@TOKEN_FILE@@",
    }
    rendered = (
        text.replace("@@INSTALL_ROOT@@", str(tmp_path / "Tiered-Assist-Public"))
        .replace("@@HOME@@", str(tmp_path))
        .replace(
            "@@HA_CALLBACK_URL@@",
            "https://home-assistant.example.test/api/tiered_assist/hal_result",
        )
        .replace("@@TOKEN_FILE@@", str(tmp_path / "secrets/broker.token"))
    )
    assert "@@" not in rendered
    document = plistlib.loads(rendered.encode())
    assert document["Label"] == "io.github.gonkey42.tiered-assist-broker"
    assert document["ProgramArguments"] == [
        "/usr/bin/env",
        "-u",
        "CODEX_HOME_ASSISTANT_TOKEN",
        str(tmp_path / "Tiered-Assist-Public/.venv/bin/python"),
        "-m",
        "uvicorn",
        "tiered_assist_broker.app:create_app",
        "--factory",
        "--host",
        "127.0.0.1",
        "--port",
        "8771",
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
        str(tmp_path / "Tiered-Assist-Public/config/uvicorn-logging.json"),
    ]
    assert document["WorkingDirectory"] == str(tmp_path / "Tiered-Assist-Public")
    assert document["EnvironmentVariables"] == {
        "TIERED_ASSIST_HA_CALLBACK_URL": (
            "https://home-assistant.example.test/api/tiered_assist/hal_result"
        ),
        "TIERED_ASSIST_SHARED_TOKEN_FILE": str(tmp_path / "secrets/broker.token"),
        "TIERED_ASSIST_CODEX_EXECUTABLE": "/opt/homebrew/bin/codex",
        "TIERED_ASSIST_CODEX_CWD": str(tmp_path),
    }
    assert document["KeepAlive"] is True
    assert document["ThrottleInterval"] == 10
    assert document["LimitLoadToSessionType"] == "Aqua"
    assert document["Umask"] == 63
    assert document["StandardOutPath"] == "/dev/null"
    assert document["StandardErrorPath"] == "/dev/null"


def test_logging_template_uses_only_home_placeholder_and_rotating_handlers() -> None:
    text = Path("config/uvicorn-logging.example.json").read_text()
    assert set(PLACEHOLDER_PATTERN.findall(text)) == {"@@HOME@@"}
    document = json.loads(text)

    assert document["formatters"] == {
        "startup_failure": {
            "format": '{"category":"uvicorn_startup_failure"}%(message).0s'
        }
    }
    assert document["handlers"] == {
        "broker": {
            "class": "logging.handlers.RotatingFileHandler",
            "formatter": "startup_failure",
            "filename": "@@HOME@@/Library/Logs/TieredAssistBroker/broker.jsonl",
            "maxBytes": 5_242_880,
            "backupCount": 3,
            "encoding": "utf-8",
            "delay": True,
        },
    }
    assert document["loggers"] == {
        "uvicorn": {
            "handlers": ["broker"],
            "level": "WARNING",
            "propagate": False,
        },
        "uvicorn.error": {"level": "WARNING"},
        "uvicorn.access": {"level": "WARNING"},
    }


def test_environment_example_contains_only_documented_keys_and_example_values() -> None:
    text = Path("config/broker.env.example").read_text()
    assert PLACEHOLDER_PATTERN.findall(text) == []
    entries = dict(
        line.split("=", 1)
        for line in text.splitlines()
        if line and not line.startswith("#")
    )
    assert set(entries) == ENVIRONMENT_KEYS
    assert entries == {
        "TIERED_ASSIST_HA_CALLBACK_URL": (
            "https://home-assistant.example.test/api/tiered_assist/hal_result"
        ),
        "TIERED_ASSIST_SHARED_TOKEN_FILE": (
            "/Users/your-account/Library/Application Support/"
            "TieredAssistBroker/secrets/ha-broker.token"
        ),
        "TIERED_ASSIST_CODEX_EXECUTABLE": "/opt/homebrew/bin/codex",
        "TIERED_ASSIST_CODEX_CWD": "/Users/your-account",
    }
