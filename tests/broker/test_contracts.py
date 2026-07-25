import json
import uuid
from collections.abc import AsyncIterator
from dataclasses import fields

import pytest

from tiered_assist_broker.contracts import (
    Action,
    CallbackPayload,
    HealthReason,
    IngressRequest,
    ReceiptResponse,
    TerminalResult,
    ValidationFailure,
    encode_error,
    encode_receipt,
    parse_ingress,
    read_bounded_body,
)


REQUEST_ID = "11111111-1111-4111-8111-111111111111"
SATELLITE_ID = "assist_satellite.kitchen"


def _body(**overrides: object) -> bytes:
    body: dict[str, object] = {
        "request_id": REQUEST_ID,
        "satellite_id": SATELLITE_ID,
        "action": "prompt",
        "text": "check the server",
    }
    body.update(overrides)
    return json.dumps(body, ensure_ascii=False).encode()


def _rejects(raw: bytes, content_type: str | None = "application/json") -> None:
    with pytest.raises(ValidationFailure):
        parse_ingress(raw, content_type)


async def _chunks(*chunks: bytes) -> AsyncIterator[bytes]:
    for chunk in chunks:
        yield chunk


def test_prompt_preserves_unicode_text() -> None:
    text = "  Café 🛰️\n第二行  "

    request = parse_ingress(_body(text=text), "application/json")

    assert request == IngressRequest(
        request_id=REQUEST_ID,
        satellite_id=SATELLITE_ID,
        action=Action.PROMPT,
        text=text,
    )


@pytest.mark.parametrize("action", ["done", "reset"])
def test_control_forbids_text(action: str) -> None:
    valid = _body(action=action)
    valid = valid.replace(b', "text": "check the server"', b"")

    request = parse_ingress(valid, "application/json")

    assert request.action is Action(action)
    assert request.text is None
    _rejects(_body(action=action, text="must not be present"))


def test_duplicate_and_unknown_members_fail() -> None:
    duplicate = (
        b'{"request_id":"11111111-1111-4111-8111-111111111111",'
        b'"request_id":"22222222-2222-4222-8222-222222222222",'
        b'"satellite_id":"assist_satellite.kitchen",'
        b'"action":"prompt","text":"check the server"}'
    )

    _rejects(duplicate)
    _rejects(_body(unexpected=True))
    _rejects(
        b'{"request_id":"11111111-1111-4111-8111-111111111111",'
        b'"satellite_id":"assist_satellite.kitchen","action":"prompt"}'
    )


@pytest.mark.asyncio
async def test_media_type_and_stream_limit() -> None:
    assert parse_ingress(_body(), "application/json").action is Action.PROMPT
    assert (
        parse_ingress(_body(), "Application/JSON; Charset=uTf-8").action
        is Action.PROMPT
    )

    for content_type in (
        None,
        "text/json",
        "application/json; charset=latin-1",
        "application/json; charset='utf-8'",
        "application/json; profile=example",
        "application/json; charset=utf-8; charset=utf-8",
    ):
        _rejects(_body(), content_type)

    assert len(await read_bounded_body(_chunks(b"a" * 16_384))) == 16_384
    with pytest.raises(ValidationFailure):
        await read_bounded_body(_chunks(b"a" * 8_000, b"b" * 8_385))


@pytest.mark.parametrize(
    "request_id",
    [
        "11111111111101118111111111111111",
        "F81D4FAE-7DEC-11D0-A765-00A0C91E6BF6",
        "6fa459ea-ee8a-3ca4-894e-db77e160355e",
        "11111111-1111-4111-8111-111111111111",
        "886313e1-3b8a-5372-9b90-0c9aee199e5d",
        "11111111-1111-f111-8111-111111111111",
    ],
)
def test_uuid_satellite_and_text_bounds(request_id: str) -> None:
    request = parse_ingress(
        _body(request_id=request_id, satellite_id="assist_satellite." + "a" * 238),
        "application/json",
    )

    assert request.request_id == str(uuid.UUID(request_id))
    assert len(request.satellite_id) == 255
    assert parse_ingress(_body(text="é" * 4_000), "application/json").text == (
        "é" * 4_000
    )

    for invalid_id in (
        "00000000-0000-0000-0000-000000000000",
        "11111111-1111-4111-7111-111111111111",
        "not-a-uuid",
    ):
        _rejects(_body(request_id=invalid_id))

    for invalid_satellite in (
        "assist_satellite." + "a" * 239,
        "assist_satellite.Kitchen",
        "assist_satellite.kitchen-table",
        "assist_satellite.",
    ):
        _rejects(_body(satellite_id=invalid_satellite))

    for invalid_text in ("é" * 4_001, "", " \n\t ", "contains\x00nul"):
        _rejects(_body(text=invalid_text))


def test_success_and_error_bodies_are_exact() -> None:
    receipt = ReceiptResponse(
        request_id=REQUEST_ID,
        disposition="accepted",
        reason="new_request",
        acknowledgement="Working on it.",
    )

    assert encode_receipt(receipt) == (
        b'{"request_id":"11111111-1111-4111-8111-111111111111",'
        b'"disposition":"accepted","reason":"new_request",'
        b'"acknowledgement":"Working on it."}'
    )
    assert encode_error() == b'{"error":"validation_failed"}'


def test_public_contract_types_are_exact() -> None:
    assert [reason.value for reason in HealthReason] == [
        "starting",
        "recovering",
        "database_unavailable",
        "app_server_unavailable",
        "shutting_down",
    ]
    assert [field.name for field in fields(TerminalResult)] == [
        "outcome",
        "spoken_summary",
        "card_text",
    ]
    assert [field.name for field in fields(CallbackPayload)] == [
        "request_id",
        "satellite_id",
        "attachment_id",
        "thread_id",
        "turn_id",
        "outcome",
        "spoken_summary",
        "card_text",
    ]
