"""Exact JSON wire contracts shared by broker components."""

import json
import re
import uuid
from collections.abc import AsyncIterable
from dataclasses import asdict, dataclass
from enum import StrEnum
from typing import Literal


_MAX_BODY_BYTES = 16_384
_MAX_TEXT_CODE_POINTS = 4_000
_MAX_SATELLITE_CHARACTERS = 255
_SATELLITE_PATTERN = re.compile(r"assist_satellite\.[a-z0-9_]+")


class Action(StrEnum):
    PROMPT = "prompt"
    DONE = "done"
    RESET = "reset"


class HealthReason(StrEnum):
    STARTING = "starting"
    RECOVERING = "recovering"
    DATABASE_UNAVAILABLE = "database_unavailable"
    APP_SERVER_UNAVAILABLE = "app_server_unavailable"
    SHUTTING_DOWN = "shutting_down"


@dataclass(frozen=True, slots=True)
class IngressRequest:
    request_id: str
    satellite_id: str
    action: Action
    text: str | None


@dataclass(frozen=True, slots=True)
class ReceiptResponse:
    request_id: str
    disposition: Literal["accepted", "queued", "rejected"]
    reason: str
    acknowledgement: str


@dataclass(frozen=True, slots=True)
class TerminalResult:
    outcome: Literal["succeeded", "failed"]
    spoken_summary: str
    card_text: str


@dataclass(frozen=True, slots=True)
class CallbackPayload:
    request_id: str
    satellite_id: str
    attachment_id: str
    thread_id: str
    turn_id: str
    outcome: Literal["succeeded", "failed"]
    spoken_summary: str
    card_text: str


class ValidationFailure(ValueError):
    """A deliberately detail-free wire validation failure."""


def _reject() -> None:
    raise ValidationFailure


def _validate_content_type(content_type: str | None) -> None:
    if content_type is None:
        _reject()

    parts = content_type.split(";")
    if parts[0].strip().lower() != "application/json" or len(parts) > 2:
        _reject()
    if len(parts) == 1:
        return

    parameter = parts[1].strip().split("=", 1)
    if len(parameter) != 2 or parameter[0].strip().lower() != "charset":
        _reject()
    charset = parameter[1].strip()
    if len(charset) >= 2 and charset[0] == charset[-1] == '"':
        charset = charset[1:-1]
    if charset.lower() != "utf-8":
        _reject()


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            _reject()
        result[key] = value
    return result


def _canonical_uuid(value: object) -> str:
    if not isinstance(value, str):
        _reject()
    try:
        parsed = uuid.UUID(value)
    except (AttributeError, ValueError):
        _reject()
    if parsed.int == 0 or parsed.variant != uuid.RFC_4122:
        _reject()
    return str(parsed)


def _satellite(value: object) -> str:
    if (
        not isinstance(value, str)
        or len(value) > _MAX_SATELLITE_CHARACTERS
        or _SATELLITE_PATTERN.fullmatch(value) is None
    ):
        _reject()
    return value


def parse_ingress(raw: bytes, content_type: str | None) -> IngressRequest:
    """Decode and validate one authenticated ingress JSON document."""

    _validate_content_type(content_type)
    if len(raw) > _MAX_BODY_BYTES:
        _reject()
    try:
        document = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_object)
    except (UnicodeDecodeError, json.JSONDecodeError):
        _reject()
    if not isinstance(document, dict):
        _reject()

    action_value = document.get("action")
    try:
        action = Action(action_value)
    except (TypeError, ValueError):
        _reject()

    expected_members = (
        {"request_id", "satellite_id", "action", "text"}
        if action is Action.PROMPT
        else {"request_id", "satellite_id", "action"}
    )
    if set(document) != expected_members:
        _reject()

    text: str | None = None
    if action is Action.PROMPT:
        candidate = document["text"]
        if (
            not isinstance(candidate, str)
            or not 1 <= len(candidate) <= _MAX_TEXT_CODE_POINTS
            or not candidate.strip()
            or "\x00" in candidate
        ):
            _reject()
        text = candidate

    return IngressRequest(
        request_id=_canonical_uuid(document["request_id"]),
        satellite_id=_satellite(document["satellite_id"]),
        action=action,
        text=text,
    )


async def read_bounded_body(chunks: AsyncIterable[bytes]) -> bytes:
    """Read an async byte stream while enforcing the actual body-size limit."""

    body = bytearray()
    async for chunk in chunks:
        if len(body) + len(chunk) > _MAX_BODY_BYTES:
            _reject()
        body.extend(chunk)
    return bytes(body)


def encode_receipt(receipt: ReceiptResponse) -> bytes:
    return json.dumps(
        asdict(receipt), ensure_ascii=False, separators=(",", ":")
    ).encode("utf-8")


def encode_error() -> bytes:
    return b'{"error":"validation_failed"}'
