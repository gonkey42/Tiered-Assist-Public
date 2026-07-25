from __future__ import annotations

import asyncio
from collections.abc import Mapping, MutableMapping
from dataclasses import dataclass
from datetime import UTC, datetime
import hashlib
import hmac
import json
import logging
import re
from typing import Any
from uuid import RFC_4122, UUID

from aiohttp import web
from homeassistant.components.assist_satellite.const import (
    AssistSatelliteEntityFeature,
)
from homeassistant.components.http import HomeAssistantView
from homeassistant.core import HomeAssistant

from .const import (
    CALLBACK_MAX_BYTES,
    CONF_BROKER_TOKEN,
    DOMAIN,
    RESULT_RECEIPT_LIMIT,
    RESULT_RECEIPT_MAX_AGE,
)

_LOGGER = logging.getLogger(__name__)
_FIELDS = frozenset(
    {
        "request_id",
        "satellite_id",
        "attachment_id",
        "thread_id",
        "turn_id",
        "outcome",
        "spoken_summary",
        "card_text",
    }
)
_SATELLITE = re.compile(r"assist_satellite\.[a-z0-9_]+\Z")
_STANDALONE_HAL = re.compile(r"(?<![A-Za-z0-9])HAL(?![A-Za-z0-9])")


def _canonical_uuid(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError
    try:
        parsed = UUID(value)
    except ValueError, AttributeError:
        raise ValueError from None
    if parsed.int == 0 or parsed.variant != RFC_4122:
        raise ValueError
    return str(parsed)


def _opaque_identifier(value: object) -> str:
    if (
        not isinstance(value, str)
        or not 1 <= len(value) <= 255
        or any(not 0x21 <= ord(character) <= 0x7E for character in value)
    ):
        raise ValueError
    return value


def _bounded_text(value: object, maximum: int) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > maximum:
        raise ValueError
    return value


@dataclass(frozen=True, slots=True)
class CallbackPayload:
    request_id: str
    satellite_id: str
    attachment_id: str
    thread_id: str
    turn_id: str
    outcome: str
    spoken_summary: str
    card_text: str

    @property
    def fingerprint(self) -> str:
        document = {field: getattr(self, field) for field in sorted(_FIELDS)}
        canonical = json.dumps(
            document,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        return hashlib.sha256(canonical).hexdigest()


def parse_callback(raw: bytes, content_type: str) -> CallbackPayload:
    """Validate one bounded callback without importing broker runtime code."""

    if len(raw) > CALLBACK_MAX_BYTES:
        raise ValueError
    media_type, separator, parameters = content_type.partition(";")
    if media_type.strip().lower() != "application/json":
        raise ValueError
    if separator:
        parameter = parameters.strip().lower().replace(" ", "")
        if parameter not in {"charset=utf-8", 'charset="utf-8"'}:
            raise ValueError
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError from None

    duplicate = False

    def collect(pairs: list[tuple[str, object]]) -> dict[str, object]:
        nonlocal duplicate
        result: dict[str, object] = {}
        for key, value in pairs:
            if key in result:
                duplicate = True
            result[key] = value
        return result

    try:
        document = json.loads(text, object_pairs_hook=collect)
    except json.JSONDecodeError, UnicodeError:
        raise ValueError from None
    if duplicate or not isinstance(document, dict) or set(document) != _FIELDS:
        raise ValueError

    satellite_id = document["satellite_id"]
    if not isinstance(satellite_id, str) or _SATELLITE.fullmatch(satellite_id) is None:
        raise ValueError
    outcome = document["outcome"]
    if outcome not in {"succeeded", "failed"}:
        raise ValueError
    return CallbackPayload(
        request_id=_canonical_uuid(document["request_id"]),
        satellite_id=satellite_id,
        attachment_id=_canonical_uuid(document["attachment_id"]),
        thread_id=_opaque_identifier(document["thread_id"]),
        turn_id=_opaque_identifier(document["turn_id"]),
        outcome=outcome,
        spoken_summary=_bounded_text(document["spoken_summary"], 240),
        card_text=_bounded_text(document["card_text"], 2_000),
    )


def normalize_hal(value: str) -> str:
    return _STANDALONE_HAL.sub("Hal", value)


async def _read_bounded(content: Any) -> bytes:
    body = bytearray()
    while True:
        chunk = await content.read(CALLBACK_MAX_BYTES + 1 - len(body))
        if not chunk:
            return bytes(body)
        body.extend(chunk)
        if len(body) > CALLBACK_MAX_BYTES:
            raise ValueError


@dataclass(frozen=True, slots=True)
class PresentationReservation:
    satellite_id: str
    mapped_sensor_entity_id: str | None


@dataclass(slots=True)
class GatedPresentation:
    task: asyncio.Task[None]
    start_gate: asyncio.Event

    def release(self) -> None:
        self.start_gate.set()

    async def cancel_and_wait(self) -> None:
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)


class ResultPresenter:
    def __init__(
        self,
        hass: HomeAssistant,
        presentation_tasks: set[asyncio.Task[None]],
        reservations: MutableMapping[str, PresentationReservation],
    ) -> None:
        self._hass = hass
        self._presentation_tasks = presentation_tasks
        self._reservations = reservations
        self.transaction_lock = asyncio.Lock()
        self.dispatch_available = True

    async def preflight_and_reserve(
        self, payload: CallbackPayload
    ) -> PresentationReservation:
        if not self.dispatch_available or payload.satellite_id in self._reservations:
            raise RuntimeError
        satellite = self._hass.states.get(payload.satellite_id)
        if satellite is None or not (
            int(satellite.attributes.get("supported_features", 0))
            & int(AssistSatelliteEntityFeature.ANNOUNCE)
        ):
            raise RuntimeError
        if not self._hass.services.has_service("assist_satellite", "announce"):
            raise RuntimeError
        sensors = [
            state
            for state in self._hass.states.async_all("sensor")
            if state.attributes.get("mic_device") == payload.satellite_id
        ]
        card_available = len(sensors) == 1 and all(
            self._hass.services.has_service(domain, service)
            for domain, service in (
                ("view_assist", "navigate"),
                ("view_assist", "set_state"),
            )
        )
        reservation = PresentationReservation(
            payload.satellite_id,
            sensors[0].entity_id if card_available else None,
        )
        self._reservations[payload.satellite_id] = reservation
        return reservation

    def release_reservation(self, reservation: PresentationReservation) -> None:
        if self._reservations.get(reservation.satellite_id) == reservation:
            self._reservations.pop(reservation.satellite_id, None)

    def register_gated(
        self,
        payload: CallbackPayload,
        reservation: PresentationReservation,
    ) -> GatedPresentation:
        if not self.dispatch_available:
            raise RuntimeError
        start_gate = asyncio.Event()
        task = asyncio.create_task(
            self._present(payload, reservation, start_gate),
            name=f"{DOMAIN}-present-{payload.request_id}",
        )
        self._presentation_tasks.add(task)
        task.add_done_callback(self._presentation_tasks.discard)
        return GatedPresentation(task, start_gate)

    async def _present(
        self,
        payload: CallbackPayload,
        reservation: PresentationReservation,
        start_gate: asyncio.Event,
    ) -> None:
        try:
            await start_gate.wait()
            if reservation.mapped_sensor_entity_id is not None:
                try:
                    await self._hass.services.async_call(
                        "view_assist",
                        "navigate",
                        {
                            "entity_id": reservation.mapped_sensor_entity_id,
                            "path": "/view-assist/info",
                            "revert_timeout": 20,
                        },
                        blocking=True,
                    )
                    await self._hass.services.async_call(
                        "view_assist",
                        "set_state",
                        {
                            "entity_id": reservation.mapped_sensor_entity_id,
                            "title": "HAL",
                            "message": payload.card_text,
                            "message_font_size": "6vw",
                        },
                        blocking=True,
                    )
                except Exception:
                    _LOGGER.warning("Tiered Assist card presentation failed")
            try:
                await self._hass.services.async_call(
                    "assist_satellite",
                    "announce",
                    {
                        "entity_id": payload.satellite_id,
                        "message": normalize_hal(payload.spoken_summary),
                    },
                    blocking=True,
                )
            except Exception:
                _LOGGER.warning("Tiered Assist speech presentation failed")
        finally:
            self.release_reservation(reservation)

    async def shutdown(self) -> None:
        self.dispatch_available = False
        async with self.transaction_lock:
            tasks = tuple(self._presentation_tasks)
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            self._reservations.clear()


def _prune_receipts(stored: object, now: datetime) -> dict[str, dict[str, str]]:
    if not isinstance(stored, Mapping):
        return {}
    cutoff = now - RESULT_RECEIPT_MAX_AGE
    candidates: list[tuple[datetime, str, dict[str, str]]] = []
    for request_id, value in stored.items():
        if not isinstance(request_id, str) or not isinstance(value, Mapping):
            continue
        timestamp = value.get("received_at")
        fingerprint = value.get("fingerprint")
        if not isinstance(timestamp, str) or not isinstance(fingerprint, str):
            continue
        try:
            received_at = datetime.fromisoformat(timestamp)
        except ValueError:
            continue
        if received_at.tzinfo is None:
            continue
        received_at = received_at.astimezone(UTC)
        if received_at <= cutoff:
            continue
        candidates.append(
            (
                received_at,
                request_id,
                {
                    "received_at": received_at.isoformat(),
                    "fingerprint": fingerprint,
                },
            )
        )
    candidates.sort(key=lambda item: (item[0], item[1]), reverse=True)
    return {
        request_id: receipt
        for _, request_id, receipt in candidates[:RESULT_RECEIPT_LIMIT]
    }


async def load_and_prune_receipts(
    store: Any, *, now: datetime | None = None
) -> dict[str, dict[str, str]]:
    return _prune_receipts(await store.async_load(), now or datetime.now(UTC))


class HAResultView(HomeAssistantView):
    url = "/api/tiered_assist/hal_result"
    name = "api:tiered_assist:hal_result"
    requires_auth = False

    def __init__(self, hass: HomeAssistant) -> None:
        self._hass = hass

    def _json(self, status: int, body: dict[str, str]) -> web.Response:
        return self.json(body, status_code=status)

    async def post(self, request: web.Request) -> web.Response:
        entries = self._hass.config_entries.async_entries(DOMAIN)
        authorization = request.headers.get("Authorization", "")
        supplied = authorization[7:] if authorization.startswith("Bearer ") else ""
        if len(entries) != 1:
            return self._json(401, {"error": "unauthorized"})
        expected = entries[0].data.get(CONF_BROKER_TOKEN, "")
        if not isinstance(expected, str) or not hmac.compare_digest(
            supplied.encode("utf-8"), expected.encode("utf-8")
        ):
            return self._json(401, {"error": "unauthorized"})
        try:
            raw = await _read_bounded(request.content)
            payload = parse_callback(raw, request.headers.get("Content-Type", ""))
        except ValueError, TypeError:
            return self._json(422, {"error": "validation_failed"})

        runtime = self._hass.data.get(DOMAIN)
        if runtime is None:
            return self._json(503, {"error": "presentation_unavailable"})
        presenter = runtime.presenter
        async with presenter.transaction_lock:
            if not presenter.dispatch_available:
                return self._json(503, {"error": "presentation_unavailable"})
            now = datetime.now(UTC)
            pruned_receipts = _prune_receipts(runtime.result_receipts, now)
            runtime.result_receipts.clear()
            runtime.result_receipts.update(pruned_receipts)
            existing = runtime.result_receipts.get(payload.request_id)
            if existing is not None:
                if existing.get("fingerprint") == payload.fingerprint:
                    return self._json(
                        200,
                        {"request_id": payload.request_id, "status": "duplicate"},
                    )
                return self._json(409, {"error": "result_conflict"})

            try:
                reservation = await presenter.preflight_and_reserve(payload)
            except Exception:
                return self._json(503, {"error": "presentation_unavailable"})
            try:
                gated = presenter.register_gated(payload, reservation)
            except Exception:
                presenter.release_reservation(reservation)
                return self._json(503, {"error": "presentation_unavailable"})

            pre_insert_receipts = dict(runtime.result_receipts)
            runtime.result_receipts[payload.request_id] = {
                "received_at": now.isoformat(),
                "fingerprint": payload.fingerprint,
            }
            bounded_receipts = _prune_receipts(runtime.result_receipts, now)
            runtime.result_receipts.clear()
            runtime.result_receipts.update(bounded_receipts)
            try:
                await runtime.result_store.async_save(runtime.result_receipts)
            except Exception:
                runtime.result_receipts.clear()
                runtime.result_receipts.update(pre_insert_receipts)
                await gated.cancel_and_wait()
                presenter.release_reservation(reservation)
                return self._json(503, {"error": "presentation_unavailable"})
            gated.release()
            return self._json(
                200, {"request_id": payload.request_id, "status": "accepted"}
            )
