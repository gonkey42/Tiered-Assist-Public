"""Runtime configuration for the Tiered Assist broker."""

import base64
import binascii
from dataclasses import dataclass, field
import os
from pathlib import Path
import re
import stat


_TOKEN_PATTERN = re.compile(rb"[A-Za-z0-9_-]{43}")
_TOKEN_CONFIGURATION_ERROR = "shared token configuration is invalid"
_BROKER_CONFIGURATION_ERROR = "broker configuration is invalid"


@dataclass(frozen=True, slots=True)
class BrokerConfig:
    host: str = "127.0.0.1"
    port: int = 8771
    state_root: Path = field(
        default_factory=lambda: Path.home()
        / "Library/Application Support/TieredAssistBroker"
    )
    log_root: Path = field(
        default_factory=lambda: Path.home() / "Library/Logs/TieredAssistBroker"
    )
    token_file: Path = field(
        default_factory=lambda: Path.home()
        / "Library/Application Support/TieredAssistBroker/secrets/ha-broker.token"
    )
    callback_url: str = ""
    codex_executable: Path = Path("/opt/homebrew/bin/codex")
    codex_cwd: Path = field(default_factory=Path.home)

    @classmethod
    def from_environment(cls) -> "BrokerConfig":
        defaults = cls()
        state_root = Path(
            os.environ.get("TIERED_ASSIST_STATE_ROOT", defaults.state_root)
        )
        callback_url = os.environ.get("TIERED_ASSIST_HA_CALLBACK_URL")
        if callback_url is None or not callback_url.strip():
            raise RuntimeError(_BROKER_CONFIGURATION_ERROR)
        token_file_value = os.environ.get("TIERED_ASSIST_SHARED_TOKEN_FILE")
        return cls(
            state_root=state_root,
            log_root=Path(os.environ.get("TIERED_ASSIST_LOG_ROOT", defaults.log_root)),
            token_file=(
                Path(token_file_value)
                if token_file_value is not None
                else state_root / "secrets/ha-broker.token"
            ),
            callback_url=callback_url,
            codex_executable=Path(
                os.environ.get(
                    "TIERED_ASSIST_CODEX_EXECUTABLE",
                    defaults.codex_executable,
                )
            ),
            codex_cwd=Path(
                os.environ.get("TIERED_ASSIST_CODEX_CWD", defaults.codex_cwd)
            ),
        )

    def load_shared_token(self) -> bytes:
        """Read and validate the shared bearer token without following symlinks."""

        try:
            state_root = Path(os.path.normpath(self.state_root))
            token_file = Path(os.path.normpath(self.token_file))
            self._validate_token_parents(token_file, state_root)
            flags = os.O_RDONLY | os.O_NOFOLLOW
            if hasattr(os, "O_CLOEXEC"):
                flags |= os.O_CLOEXEC
            descriptor = os.open(token_file, flags)
            try:
                file_stat = os.fstat(descriptor)
                if (
                    not stat.S_ISREG(file_stat.st_mode)
                    or file_stat.st_uid != os.getuid()
                    or stat.S_IMODE(file_stat.st_mode) != 0o600
                ):
                    raise ValueError

                content = bytearray()
                while len(content) <= 44:
                    chunk = os.read(descriptor, 45 - len(content))
                    if not chunk:
                        break
                    content.extend(chunk)
                if os.read(descriptor, 1):
                    raise ValueError
            finally:
                os.close(descriptor)

            encoded = bytes(content)
            if encoded.endswith(b"\n"):
                encoded = encoded[:-1]
            if _TOKEN_PATTERN.fullmatch(encoded) is None:
                raise ValueError
            decoded = base64.b64decode(
                encoded + b"=", altchars=b"-_", validate=True
            )
            if len(decoded) != 32:
                raise ValueError
            return decoded
        except (OSError, ValueError, binascii.Error):
            raise RuntimeError(_TOKEN_CONFIGURATION_ERROR) from None

    def _validate_token_parents(
        self, token_file: Path, state_root: Path
    ) -> None:
        token_parent = token_file.parent
        if token_parent != state_root and state_root not in token_parent.parents:
            raise ValueError

        parents = [token_parent]
        current = token_parent
        while current != state_root:
            current = current.parent
            parents.append(current)

        for parent in parents:
            parent_stat = parent.lstat()
            if (
                not stat.S_ISDIR(parent_stat.st_mode)
                or stat.S_ISLNK(parent_stat.st_mode)
                or parent_stat.st_uid != os.getuid()
                or stat.S_IMODE(parent_stat.st_mode) != 0o700
            ):
                raise ValueError
