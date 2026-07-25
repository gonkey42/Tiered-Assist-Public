"""Single bounded result-publication loop for Home Assistant callbacks."""

from __future__ import annotations

import asyncio
import base64
from dataclasses import asdict
import json
import ssl
import time
from typing import Any

import httpx

from tiered_assist_broker.contracts import CallbackPayload
from tiered_assist_broker.database import BrokerDatabase, DeliveryOutcome


_MAX_RESPONSE_BYTES = 4_096
_EXCHANGE_DEADLINE_SECONDS = 2.0
_POLL_SECONDS = 0.05
_RETRYABLE_STATUSES = frozenset({201, 202, 204, 500, 502, 503, 504})


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    document: dict[str, Any] = {}
    for key, value in pairs:
        if key in document:
            raise ValueError
        document[key] = value
    return document


def _valid_json_content_type(value: str | None) -> bool:
    if value is None:
        return False
    parts = value.split(";")
    if parts[0].strip().lower() != "application/json" or len(parts) > 2:
        return False
    if len(parts) == 1:
        return True
    parameter = parts[1].strip().split("=", 1)
    if len(parameter) != 2 or parameter[0].strip().lower() != "charset":
        return False
    charset = parameter[1].strip()
    if len(charset) >= 2 and charset[0] == charset[-1] == '"':
        charset = charset[1:-1]
    return charset.lower() == "utf-8"


def _valid_success(body: bytes, content_type: str | None, request_id: str) -> bool:
    if not _valid_json_content_type(content_type):
        return False
    try:
        document = json.loads(
            body.decode("utf-8"), object_pairs_hook=_unique_object
        )
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
        return False
    return (
        isinstance(document, dict)
        and set(document) == {"request_id", "status"}
        and document["request_id"] == request_id
        and document["status"] in ("accepted", "duplicate")
    )


def _is_tls_error(error: BaseException) -> bool:
    seen: set[int] = set()
    current: BaseException | None = error
    while current is not None and id(current) not in seen:
        if isinstance(current, ssl.SSLError):
            return True
        seen.add(id(current))
        current = current.__cause__ or current.__context__
    return False


class DeliveryWorker:
    """Run one non-overlapping callback attempt at a time from durable rows."""

    def __init__(
        self,
        database: BrokerDatabase,
        client: httpx.AsyncClient,
        shared_token: bytes,
        callback_url: str,
    ) -> None:
        self._database = database
        self._client = client
        self._callback_url = callback_url
        self._authorization = (
            "Bearer "
            + base64.urlsafe_b64encode(shared_token).rstrip(b"=").decode("ascii")
        )
        self._stopping = False
        self._wake = asyncio.Event()
        self._runner: asyncio.Task[None] | None = None
        self._attempt_authorized = False

    async def run(self) -> None:
        if self._runner is not None:
            raise RuntimeError("delivery worker already running")
        self._runner = asyncio.current_task()
        try:
            while not self._stopping:
                now_ms = _now_ms()
                due = await self._database.due_delivery(now_ms)
                if self._stopping:
                    return
                if due is None or due.next_attempt_at_ms > now_ms:
                    delay = _POLL_SECONDS
                    if due is not None:
                        delay = min(
                            delay,
                            max(0.0, (due.next_attempt_at_ms - now_ms) / 1_000),
                        )
                    await self._wait(delay)
                    continue

                payload = await self._database.commit_publication_attempt(
                    due.request_id, _now_ms()
                )
                if payload is None:
                    continue
                self._attempt_authorized = True
                try:
                    outcome = await self._exchange(payload)
                    await self._database.finish_publication(
                        payload.request_id, outcome, _now_ms()
                    )
                finally:
                    self._attempt_authorized = False
        except asyncio.CancelledError:
            if not self._stopping or self._attempt_authorized:
                raise
        finally:
            self._runner = None

    def stop_new_commits(self) -> None:
        self._stopping = True
        self._wake.set()
        if self._runner is not None and not self._attempt_authorized:
            self._runner.cancel()

    async def _wait(self, delay: float) -> None:
        self._wake.clear()
        if self._stopping:
            return
        try:
            await asyncio.wait_for(self._wake.wait(), timeout=delay)
        except TimeoutError:
            pass

    async def _exchange(self, payload: CallbackPayload) -> DeliveryOutcome:
        body = json.dumps(
            asdict(payload), ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
        try:
            async with asyncio.timeout(_EXCHANGE_DEADLINE_SECONDS):
                async with self._client.stream(
                    "POST",
                    self._callback_url,
                    headers={
                        "Accept-Encoding": "identity",
                        "Authorization": self._authorization,
                        "Content-Type": "application/json",
                    },
                    content=body,
                    timeout=None,
                ) as response:
                    if response.status_code != 200:
                        kind = (
                            "retryable"
                            if response.status_code in _RETRYABLE_STATUSES
                            else "exhausting"
                        )
                        return DeliveryOutcome(kind, "http_status")

                    content_encoding = response.headers.get("content-encoding")
                    if (
                        content_encoding is not None
                        and content_encoding.strip().lower() != "identity"
                    ):
                        return DeliveryOutcome("retryable", "response_invalid")
                    content_length = response.headers.get("content-length")
                    if content_length is not None:
                        try:
                            if int(content_length) > _MAX_RESPONSE_BYTES:
                                return DeliveryOutcome(
                                    "retryable", "response_invalid"
                                )
                        except ValueError:
                            return DeliveryOutcome("retryable", "response_invalid")
                    response_body = bytearray()
                    async for chunk in response.aiter_raw():
                        if len(response_body) + len(chunk) > _MAX_RESPONSE_BYTES:
                            return DeliveryOutcome("retryable", "response_invalid")
                        response_body.extend(chunk)
                    if _valid_success(
                        bytes(response_body),
                        response.headers.get("content-type"),
                        payload.request_id,
                    ):
                        return DeliveryOutcome("delivered", None)
                    return DeliveryOutcome("retryable", "response_invalid")
        except (TimeoutError, httpx.TimeoutException):
            return DeliveryOutcome("retryable", "timeout")
        except ssl.SSLError:
            return DeliveryOutcome("retryable", "tls")
        except httpx.ReadError:
            return DeliveryOutcome("retryable", "body_read")
        except httpx.ConnectError as error:
            return DeliveryOutcome(
                "retryable", "tls" if _is_tls_error(error) else "connection"
            )
        except httpx.NetworkError:
            return DeliveryOutcome("retryable", "connection")
        except httpx.StreamError:
            return DeliveryOutcome("retryable", "body_read")
        except httpx.HTTPError:
            return DeliveryOutcome("retryable", "other")
