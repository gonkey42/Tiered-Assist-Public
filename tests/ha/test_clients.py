from __future__ import annotations

import asyncio
import json
from unittest.mock import patch

import pytest


REQUEST_ID = "123e4567-e89b-42d3-a456-426614174000"
SATELLITE_ID = "assist_satellite.kitchen"


class _Content:
    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = chunks

    async def iter_chunked(self, _size: int):
        for chunk in self._chunks:
            yield chunk


class _Response:
    def __init__(self, status: int, body: object, *, raw: bytes | None = None) -> None:
        self.status = status
        encoded = raw if raw is not None else json.dumps(body).encode()
        self.content = _Content([encoded])

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return None


class _RaisingRequest:
    def __init__(self, error: Exception) -> None:
        self._error = error

    async def __aenter__(self):
        raise self._error

    async def __aexit__(self, *_args):
        return None


class _Session:
    def __init__(self, outcomes: list[object]) -> None:
        self.outcomes = list(outcomes)
        self.calls: list[tuple[str, dict[str, object]]] = []

    def post(self, url: str, **kwargs):
        self.calls.append((url, kwargs))
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            return _RaisingRequest(outcome)
        return outcome


def _broker(session):
    from custom_components.tiered_assist.clients import BrokerClient

    return BrokerClient(session, "https://broker.example", "broker-secret")


def _submission(action="prompt", text="Exact request"):
    from custom_components.tiered_assist.clients import BrokerSubmission

    return BrokerSubmission(REQUEST_ID, SATELLITE_ID, action, text)


def _receipt(reason="prompt_accepted", **updates):
    rows = {
        "prompt_accepted": ("accepted", "Hal accepted your request."),
        "prompt_queued": ("queued", "Your request is queued for Hal."),
        "queue_full": ("rejected", "Hal already has a request waiting."),
        "attachment_detaching": ("rejected", "Hal is finishing the current request."),
        "done_detached": (
            "accepted",
            "Done. Your next Hal request will start a new task.",
        ),
        "done_after_turn": ("accepted", "Done. Hal is finishing up."),
        "done_noop": ("accepted", "Done. Your next Hal request will start a new task."),
        "reset_detached": (
            "accepted",
            "Reset. Your next Hal request will start a new task.",
        ),
        "reset_noop": (
            "accepted",
            "Reset. Your next Hal request will start a new task.",
        ),
    }
    disposition, acknowledgement = rows[reason]
    value = {
        "request_id": REQUEST_ID,
        "disposition": disposition,
        "reason": reason,
        "acknowledgement": acknowledgement,
    }
    value.update(updates)
    return value


async def test_broker_budget_750ms_then_remaining_to_1500ms() -> None:
    from custom_components.tiered_assist import clients

    session = _Session([TimeoutError("first"), _Response(200, _receipt())])
    real_timeout = asyncio.timeout
    durations: list[float] = []

    def recording_timeout(delay: float):
        durations.append(delay)
        return real_timeout(delay)

    with patch.object(clients.asyncio, "timeout", side_effect=recording_timeout):
        reply = await _broker(session).submit(_submission())

    assert reply.acknowledgement == "Hal accepted your request."
    assert durations[0:2] == [1.5, 0.75]
    assert len(session.calls) == 2


async def test_retry_reuses_uuid_for_only_eligible_outcomes() -> None:
    eligible = [
        TimeoutError("late"),
        ConnectionError("offline"),
        _Response(500, {}),
        _Response(502, {}),
        _Response(503, {}),
        _Response(504, {}),
        _Response(200, {}, raw=b"bad-json"),
        _Response(200, {**_receipt(), "unknown": 1}),
    ]
    for first in eligible:
        session = _Session([first, _Response(200, _receipt())])
        await _broker(session).submit(_submission())
        assert len(session.calls) == 2
        assert [call[1]["json"]["request_id"] for call in session.calls] == [
            REQUEST_ID,
            REQUEST_ID,
        ]
        assert session.calls[0][0] == "https://broker.example/requests"
        assert session.calls[0][1]["headers"] == {
            "Authorization": "Bearer broker-secret",
            "Content-Type": "application/json",
        }
        assert session.calls[0][1]["allow_redirects"] is False


async def test_unlisted_http_statuses_are_final_unconfirmed_without_retry() -> None:
    from custom_components.tiered_assist.clients import BrokerUnconfirmed

    for status in (301, 400, 403, 404, 429, 501):
        session = _Session([_Response(status, {}), _Response(200, _receipt())])

        with pytest.raises(BrokerUnconfirmed):
            await _broker(session).submit(_submission())

        assert len(session.calls) == 1


async def test_no_retry_for_401_409_422() -> None:
    from custom_components.tiered_assist.clients import (
        BrokerRejected,
        BrokerUnauthorized,
    )

    for status, error in (
        (401, BrokerUnauthorized),
        (409, BrokerRejected),
        (422, BrokerRejected),
    ):
        session = _Session([_Response(status, {}), _Response(200, _receipt())])
        with pytest.raises(error):
            await _broker(session).submit(_submission())
        assert len(session.calls) == 1


async def test_broker_posts_exact_prompt_and_control_payloads() -> None:
    headers = {
        "Authorization": "Bearer broker-secret",
        "Content-Type": "application/json",
    }
    cases = (
        (
            _submission(action="prompt", text="  Exact unchanged request!  "),
            "prompt_accepted",
            {
                "request_id": REQUEST_ID,
                "satellite_id": SATELLITE_ID,
                "action": "prompt",
                "text": "  Exact unchanged request!  ",
            },
        ),
        (
            _submission(action="done", text="must be omitted"),
            "done_noop",
            {
                "request_id": REQUEST_ID,
                "satellite_id": SATELLITE_ID,
                "action": "done",
            },
        ),
        (
            _submission(action="reset", text="must be omitted"),
            "reset_noop",
            {
                "request_id": REQUEST_ID,
                "satellite_id": SATELLITE_ID,
                "action": "reset",
            },
        ),
    )
    for submission, reason, payload in cases:
        session = _Session([_Response(200, _receipt(reason))])

        await _broker(session).submit(submission)

        assert session.calls == [
            (
                "https://broker.example/requests",
                {
                    "headers": headers,
                    "json": payload,
                    "allow_redirects": False,
                },
            )
        ]


async def test_broker_exact_semantic_receipts_and_final_errors() -> None:
    from custom_components.tiered_assist.clients import (
        BrokerUnconfirmed,
        BrokerUnavailable,
    )

    for reason in (
        "prompt_accepted",
        "prompt_queued",
        "queue_full",
        "attachment_detaching",
        "done_detached",
        "done_after_turn",
        "done_noop",
        "reset_detached",
        "reset_noop",
    ):
        reply = await _broker(_Session([_Response(200, _receipt(reason))])).submit(
            _submission()
        )
        assert reply.reason == reason

    for body in (
        _receipt(disposition="queued"),
        _receipt(acknowledgement="Almost accepted."),
        _receipt(request_id="different-request"),
    ):
        with pytest.raises(BrokerUnconfirmed):
            await _broker(
                _Session([_Response(200, body), _Response(200, body)])
            ).submit(_submission())
    with pytest.raises(BrokerUnavailable):
        await _broker(_Session([_Response(503, {}), _Response(503, {})])).submit(
            _submission()
        )
