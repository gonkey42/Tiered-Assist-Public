from __future__ import annotations

import asyncio
from dataclasses import dataclass
import json
from typing import Any, Literal


_RETRYABLE_HTTP_STATUSES = {500, 502, 503, 504}
_BROKER_ROWS = {
    "prompt_accepted": ("accepted", "Hal accepted your request."),
    "prompt_queued": ("queued", "Your request is queued for Hal."),
    "queue_full": ("rejected", "Hal already has a request waiting."),
    "attachment_detaching": ("rejected", "Hal is finishing the current request."),
    "done_detached": (
        "accepted",
        "Done. Your next Hal request will start a new task.",
    ),
    "done_after_turn": ("accepted", "Done. Hal is finishing up."),
    "done_noop": (
        "accepted",
        "Done. Your next Hal request will start a new task.",
    ),
    "reset_detached": (
        "accepted",
        "Reset. Your next Hal request will start a new task.",
    ),
    "reset_noop": (
        "accepted",
        "Reset. Your next Hal request will start a new task.",
    ),
}


@dataclass(frozen=True, slots=True)
class BrokerSubmission:
    request_id: str
    satellite_id: str
    action: Literal["prompt", "done", "reset"]
    text: str | None


@dataclass(frozen=True, slots=True)
class BrokerReply:
    request_id: str
    disposition: Literal["accepted", "queued", "rejected"]
    reason: str
    acknowledgement: str


class BrokerUnauthorized(Exception):
    pass


class BrokerRejected(Exception):
    pass


class BrokerUnavailable(Exception):
    pass


class BrokerUnconfirmed(Exception):
    pass


class _RetryableBrokerOutcome(Exception):
    def __init__(self, status: int | None = None) -> None:
        self.status = status


def _duplicate_free_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for key, member in pairs:
        if key in value:
            raise ValueError("duplicate member")
        value[key] = member
    return value


def _decode_json(raw: bytes) -> Any:
    return json.loads(
        raw.decode("utf-8"),
        object_pairs_hook=_duplicate_free_object,
        parse_constant=lambda _value: (_ for _ in ()).throw(ValueError("constant")),
    )


async def _read_capped(response: Any, limit: int = 65_536) -> bytes:
    body = bytearray()
    async for chunk in response.content.iter_chunked(16_384):
        body.extend(chunk)
        if len(body) > limit:
            raise ValueError("response too large")
    return bytes(body)


class BrokerClient:
    def __init__(self, session: Any, base_url: str, token: str) -> None:
        self._session = session
        self._base_url = base_url
        self._token = token

    async def _attempt(self, request: BrokerSubmission) -> BrokerReply:
        payload: dict[str, Any] = {
            "request_id": request.request_id,
            "satellite_id": request.satellite_id,
            "action": request.action,
        }
        if request.action == "prompt":
            payload["text"] = request.text
        try:
            async with self._session.post(
                f"{self._base_url}/requests",
                headers={
                    "Authorization": f"Bearer {self._token}",
                    "Content-Type": "application/json",
                },
                json=payload,
                allow_redirects=False,
            ) as response:
                status = response.status
                if status == 401:
                    raise BrokerUnauthorized
                if status in {409, 422}:
                    raise BrokerRejected
                if status in _RETRYABLE_HTTP_STATUSES:
                    raise _RetryableBrokerOutcome(status)
                if status != 200:
                    raise BrokerUnconfirmed
                raw = await _read_capped(response)
        except (
            BrokerUnauthorized,
            BrokerRejected,
            BrokerUnconfirmed,
            _RetryableBrokerOutcome,
        ):
            raise
        except Exception as error:
            raise _RetryableBrokerOutcome from error

        try:
            value = _decode_json(raw)
            if not isinstance(value, dict) or set(value) != {
                "request_id",
                "disposition",
                "reason",
                "acknowledgement",
            }:
                raise ValueError("invalid receipt")
            expected = _BROKER_ROWS.get(value["reason"])
            if (
                value["request_id"] != request.request_id
                or expected is None
                or (value["disposition"], value["acknowledgement"]) != expected
            ):
                raise ValueError("invalid receipt")
            return BrokerReply(
                request_id=value["request_id"],
                disposition=value["disposition"],
                reason=value["reason"],
                acknowledgement=value["acknowledgement"],
            )
        except Exception as error:
            raise _RetryableBrokerOutcome from error

    async def submit(self, request: BrokerSubmission) -> BrokerReply:
        last_status: int | None = None
        try:
            async with asyncio.timeout(1.5):
                for attempt in range(2):
                    try:
                        if attempt == 0:
                            async with asyncio.timeout(0.75):
                                return await self._attempt(request)
                        return await self._attempt(request)
                    except BrokerUnauthorized, BrokerRejected:
                        raise
                    except _RetryableBrokerOutcome as error:
                        last_status = error.status
                    except TimeoutError:
                        last_status = None
        except BrokerUnauthorized, BrokerRejected:
            raise
        except TimeoutError:
            raise BrokerUnconfirmed from None

        if last_status == 503:
            raise BrokerUnavailable
        raise BrokerUnconfirmed
