from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest
from homeassistant.components.assist_satellite.const import (
    AssistSatelliteEntityFeature,
)

from custom_components.tiered_assist.result_view import (
    CallbackPayload,
    GatedPresentation,
    HAResultView,
    PresentationReservation,
    ResultPresenter,
    load_and_prune_receipts,
    parse_callback,
)


FIXTURES = Path(__file__).parents[1] / "contracts" / "fixtures"
VALID = {
    "request_id": "9ce78676-51de-4c10-852c-29a58af41003",
    "satellite_id": "assist_satellite.kitchen",
    "attachment_id": "7dc4ce3e-42f1-49a9-852e-df37d554ca1a",
    "thread_id": "thread-1",
    "turn_id": "turn-1",
    "outcome": "succeeded",
    "spoken_summary": "HAL finished the request.",
    "card_text": "HAL finished the request.",
}
FROZEN_NOW = datetime(2026, 7, 17, 12, 0, tzinfo=UTC)


class _FrozenDateTime(datetime):
    @classmethod
    def now(cls, tz=None):
        if tz is None:
            return FROZEN_NOW.replace(tzinfo=None)
        return FROZEN_NOW.astimezone(tz)


class _Content:
    def __init__(self, body: bytes) -> None:
        self.body = body
        self.reads = 0

    async def read(self, size: int) -> bytes:
        self.reads += 1
        chunk = self.body[:size]
        self.body = self.body[len(chunk) :]
        return chunk


class _PartialContent:
    def __init__(self, chunks: list[bytes]) -> None:
        self.chunks = chunks
        self.reads = 0

    async def read(self, _size: int) -> bytes:
        self.reads += 1
        return self.chunks.pop(0) if self.chunks else b""


class _ObservedContent(_Content):
    def __init__(self, body: bytes, read_started: asyncio.Event) -> None:
        super().__init__(body)
        self._read_started = read_started

    async def read(self, size: int) -> bytes:
        self._read_started.set()
        return await super().read(size)


class _Request:
    def __init__(self, body: object = VALID, token: str = "current-token") -> None:
        raw = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.content = _Content(raw)
        self.headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        }
        self.content_type = "application/json"
        self.charset = None


def _payload(**changes: object) -> CallbackPayload:
    return parse_callback(json.dumps({**VALID, **changes}).encode(), "application/json")


def _response(response) -> tuple[int, dict[str, object]]:
    return response.status, json.loads(response.body)


def _retained_receipts(count: int = 100) -> dict[str, dict[str, str]]:
    return {
        f"00000000-0000-4000-8000-{index:012x}": {
            "received_at": (FROZEN_NOW - timedelta(minutes=index)).isoformat(),
            "fingerprint": f"fingerprint-{index}",
        }
        for index in range(1, count + 1)
    }


def _gated_presentation() -> GatedPresentation:
    gate = asyncio.Event()

    async def worker() -> None:
        await gate.wait()

    return GatedPresentation(asyncio.create_task(worker()), gate)


def _view_runtime(*, receipts=None, save=None, presenter=None):
    entry = SimpleNamespace(data={"broker_token": "current-token"})
    store = SimpleNamespace(async_save=save or AsyncMock())
    presenter = presenter or SimpleNamespace(
        preflight_and_reserve=AsyncMock(
            return_value=PresentationReservation(
                "assist_satellite.kitchen", "sensor.kitchen"
            )
        ),
        register_gated=Mock(),
        release_reservation=Mock(),
        transaction_lock=asyncio.Lock(),
        dispatch_available=True,
    )
    runtime = SimpleNamespace(
        presenter=presenter,
        result_store=store,
        result_receipts={} if receipts is None else receipts,
    )
    hass = SimpleNamespace(
        config_entries=SimpleNamespace(async_entries=Mock(return_value=[entry])),
        data={"tiered_assist": runtime},
    )
    return HAResultView(hass), runtime, presenter, store


def _install_presentation_environment(hass, handler: AsyncMock | None = None) -> None:
    hass.states.async_set(
        "assist_satellite.kitchen",
        "idle",
        {"supported_features": AssistSatelliteEntityFeature.ANNOUNCE},
    )
    hass.states.async_set(
        "sensor.kitchen", "idle", {"mic_device": "assist_satellite.kitchen"}
    )
    service_handler = handler or AsyncMock()
    for domain, service in (
        ("view_assist", "navigate"),
        ("view_assist", "set_state"),
        ("assist_satellite", "announce"),
    ):
        hass.services.async_register(domain, service, service_handler)


def _production_view_runtime(hass, save: AsyncMock):
    tasks: set[asyncio.Task[None]] = set()
    reservations: dict[str, PresentationReservation] = {}
    presenter = ResultPresenter(hass, tasks, reservations)
    store = SimpleNamespace(async_save=save)
    runtime = SimpleNamespace(
        presenter=presenter,
        result_store=store,
        result_receipts={},
    )
    hass.data["tiered_assist"] = runtime
    entry = SimpleNamespace(data={"broker_token": "current-token"})
    return HAResultView(hass), runtime, presenter, store, entry, tasks, reservations


async def test_result_view_registers_once() -> None:
    import custom_components.tiered_assist as integration
    from custom_components.tiered_assist import async_setup

    first_register = Mock()
    first_hass = SimpleNamespace(
        data={}, http=SimpleNamespace(register_view=first_register)
    )
    second_register = Mock()
    second_hass = SimpleNamespace(
        data={}, http=SimpleNamespace(register_view=second_register)
    )
    with patch("custom_components.tiered_assist.id", return_value=7, create=True):
        assert await async_setup(first_hass, {}) is True
        assert await async_setup(first_hass, {}) is True
        assert await async_setup(second_hass, {}) is True
    first_register.assert_called_once()
    second_register.assert_called_once()
    assert isinstance(first_register.call_args.args[0], HAResultView)
    assert isinstance(second_register.call_args.args[0], HAResultView)
    assert not hasattr(integration, "_REGISTERED_VIEW_HASSES")


async def test_callback_authenticates_before_parse() -> None:
    view, _, _, _ = _view_runtime()
    request = _Request(b"not-json", token="wrong-token")
    assert _response(await view.post(request)) == (401, {"error": "unauthorized"})
    assert request.content.reads == 0

    non_ascii = _Request(b"not-json", token="tökén")
    assert _response(await view.post(non_ascii)) == (
        401,
        {"error": "unauthorized"},
    )
    assert non_ascii.content.reads == 0


def test_callback_validation_matches_contract_fixtures() -> None:
    for case in json.loads((FIXTURES / "callback_valid.json").read_text()):
        raw = case["body"]
        if not isinstance(raw, str):
            raw = json.dumps(raw, separators=(",", ":"))
        parse_callback(raw.encode(), "application/json")
    for case in json.loads((FIXTURES / "callback_invalid.json").read_text()):
        raw = case["body"]
        if not isinstance(raw, str):
            raw = json.dumps(raw, separators=(",", ":"))
        with pytest.raises(ValueError):
            parse_callback(raw.encode(), "application/json")


async def test_reload_gap_uses_replacement_token_and_returns_unavailable() -> None:
    entry = SimpleNamespace(data={"broker_token": "replacement-token"})
    hass = SimpleNamespace(
        config_entries=SimpleNamespace(async_entries=Mock(return_value=[entry])),
        data={},
    )
    view = HAResultView(hass)
    assert _response(await view.post(_Request(token="replacement-token"))) == (
        503,
        {"error": "presentation_unavailable"},
    )
    assert _response(await view.post(_Request(token="current-token"))) == (
        401,
        {"error": "unauthorized"},
    )


async def test_callback_consumes_partial_chunks_within_bound() -> None:
    payload = _payload()
    receipts = {
        payload.request_id: {
            "received_at": datetime.now(UTC).isoformat(),
            "fingerprint": payload.fingerprint,
        }
    }
    view, _, _, _ = _view_runtime(receipts=receipts)
    request = _Request()
    raw = json.dumps(VALID).encode()
    request.content = _PartialContent([raw[:7], raw[7:31], raw[31:]])
    assert _response(await view.post(request)) == (
        200,
        {"request_id": VALID["request_id"], "status": "duplicate"},
    )
    assert request.content.reads == 4


async def test_new_task_is_registered_but_gated_until_receipt_save_then_released_before_200() -> (
    None
):
    ran = asyncio.Event()
    gate_seen_during_save = False

    async def worker(gate: asyncio.Event) -> None:
        await gate.wait()
        ran.set()

    gate = asyncio.Event()
    task = asyncio.create_task(worker(gate))
    gated = GatedPresentation(task, gate)

    async def save(_receipts) -> None:
        nonlocal gate_seen_during_save
        await asyncio.sleep(0)
        gate_seen_during_save = not gate.is_set() and not ran.is_set()

    view, runtime, presenter, _ = _view_runtime(save=AsyncMock(side_effect=save))
    presenter.register_gated.return_value = gated
    response = await view.post(_Request())
    await asyncio.wait_for(ran.wait(), 1)
    await task
    assert _response(response) == (
        200,
        {"request_id": VALID["request_id"], "status": "accepted"},
    )
    assert gate_seen_during_save
    assert VALID["request_id"] in runtime.result_receipts


async def test_task_registration_failure_creates_no_receipt_and_returns_503() -> None:
    view, runtime, presenter, store = _view_runtime()
    presenter.register_gated.side_effect = RuntimeError("registration failed")
    assert _response(await view.post(_Request())) == (
        503,
        {"error": "presentation_unavailable"},
    )
    assert runtime.result_receipts == {}
    store.async_save.assert_not_awaited()
    presenter.release_reservation.assert_called_once() if hasattr(
        presenter, "release_reservation"
    ) else None


async def test_receipt_save_failure_cancels_gated_task_removes_unsaved_receipt_and_returns_503() -> (
    None
):
    gate = asyncio.Event()

    async def worker() -> None:
        await gate.wait()

    task = asyncio.create_task(worker())
    gated = GatedPresentation(task, gate)
    view, runtime, presenter, _ = _view_runtime(
        save=AsyncMock(side_effect=OSError("disk unavailable"))
    )
    presenter.register_gated.return_value = gated
    assert _response(await view.post(_Request())) == (
        503,
        {"error": "presentation_unavailable"},
    )
    assert runtime.result_receipts == {}
    assert task.cancelled()
    assert not gate.is_set()


async def test_same_fingerprint_returns_duplicate_without_task_registration() -> None:
    payload = _payload()
    receipts = {
        payload.request_id: {
            "received_at": datetime.now(UTC).isoformat(),
            "fingerprint": payload.fingerprint,
        }
    }
    view, _, presenter, store = _view_runtime(receipts=receipts)
    assert _response(await view.post(_Request())) == (
        200,
        {"request_id": VALID["request_id"], "status": "duplicate"},
    )
    presenter.preflight_and_reserve.assert_not_awaited()
    presenter.register_gated.assert_not_called()
    store.async_save.assert_not_awaited()


async def test_conflicting_fingerprint_returns_409() -> None:
    receipts = {
        VALID["request_id"]: {
            "received_at": datetime.now(UTC).isoformat(),
            "fingerprint": "different",
        }
    }
    view, _, presenter, _ = _view_runtime(receipts=receipts)
    assert _response(await view.post(_Request())) == (409, {"error": "result_conflict"})
    presenter.preflight_and_reserve.assert_not_awaited()


async def test_store_prunes_24_hours_and_newest_100() -> None:
    now = datetime.now(UTC)
    stored = {
        "old": {
            "received_at": (now - timedelta(hours=24)).isoformat(),
            "fingerprint": "old",
        },
        **{
            f"new-{index:03}": {
                "received_at": (now - timedelta(minutes=index)).isoformat(),
                "fingerprint": str(index),
            }
            for index in range(101)
        },
    }
    receipts = await load_and_prune_receipts(
        SimpleNamespace(async_load=AsyncMock(return_value=stored)), now=now
    )
    assert len(receipts) == 100
    assert "old" not in receipts
    assert "new-100" not in receipts


async def test_live_callback_bounds_receipts_to_newest_100() -> None:
    receipts = _retained_receipts()
    receipt_mapping = receipts
    oldest_request_id = "00000000-0000-4000-8000-000000000064"
    saved: dict[str, dict[str, str]] = {}

    async def save(value) -> None:
        saved.update({key: dict(receipt) for key, receipt in value.items()})

    view, runtime, presenter, store = _view_runtime(
        receipts=receipts, save=AsyncMock(side_effect=save)
    )
    gated = _gated_presentation()
    presenter.register_gated.return_value = gated
    with patch("custom_components.tiered_assist.result_view.datetime", _FrozenDateTime):
        response = await view.post(_Request())
    if response.status != 200 or _response(response)[1].get("status") != "accepted":
        await gated.cancel_and_wait()

    assert _response(response) == (
        200,
        {"request_id": VALID["request_id"], "status": "accepted"},
    )
    await gated.task
    assert runtime.result_receipts is receipt_mapping
    assert len(runtime.result_receipts) == 100
    assert VALID["request_id"] in runtime.result_receipts
    assert oldest_request_id not in runtime.result_receipts
    assert saved == runtime.result_receipts
    assert runtime.result_receipts[VALID["request_id"]]["received_at"] == (
        FROZEN_NOW.isoformat()
    )
    store.async_save.assert_awaited_once()


async def test_expired_same_request_id_follows_new_result_path() -> None:
    payload = _payload()
    receipts = {
        payload.request_id: {
            "received_at": (FROZEN_NOW - timedelta(hours=24)).isoformat(),
            "fingerprint": payload.fingerprint,
        }
    }
    view, runtime, presenter, store = _view_runtime(receipts=receipts)
    gated = _gated_presentation()
    presenter.register_gated.return_value = gated
    with patch("custom_components.tiered_assist.result_view.datetime", _FrozenDateTime):
        response = await view.post(_Request())
    if response.status != 200 or _response(response)[1].get("status") != "accepted":
        await gated.cancel_and_wait()

    assert _response(response) == (
        200,
        {"request_id": VALID["request_id"], "status": "accepted"},
    )
    await gated.task
    presenter.preflight_and_reserve.assert_awaited_once()
    presenter.register_gated.assert_called_once()
    store.async_save.assert_awaited_once()
    assert runtime.result_receipts == {
        payload.request_id: {
            "received_at": FROZEN_NOW.isoformat(),
            "fingerprint": payload.fingerprint,
        }
    }


async def test_save_failure_restores_pruned_receipts_after_temporary_eviction() -> None:
    receipts = _retained_receipts()
    expired_request_id = "ffffffff-ffff-4fff-8fff-ffffffffffff"
    receipts[expired_request_id] = {
        "received_at": (FROZEN_NOW - timedelta(hours=24)).isoformat(),
        "fingerprint": "expired",
    }
    receipt_mapping = receipts
    expected_restored = _retained_receipts()
    oldest_request_id = "00000000-0000-4000-8000-000000000064"
    saved: dict[str, dict[str, str]] = {}

    async def fail_save(value) -> None:
        saved.update({key: dict(receipt) for key, receipt in value.items()})
        raise OSError("disk unavailable")

    view, runtime, presenter, store = _view_runtime(
        receipts=receipts, save=AsyncMock(side_effect=fail_save)
    )
    gated = _gated_presentation()
    presenter.register_gated.return_value = gated
    with patch("custom_components.tiered_assist.result_view.datetime", _FrozenDateTime):
        response = await view.post(_Request())

    assert _response(response) == (
        503,
        {"error": "presentation_unavailable"},
    )
    assert gated.task.cancelled()
    assert runtime.result_receipts is receipt_mapping
    assert runtime.result_receipts == expected_restored
    assert VALID["request_id"] not in runtime.result_receipts
    assert expired_request_id not in runtime.result_receipts
    assert oldest_request_id in runtime.result_receipts
    assert len(saved) == 100
    assert VALID["request_id"] in saved
    assert oldest_request_id not in saved
    assert expired_request_id not in saved
    store.async_save.assert_awaited_once()


async def test_retained_receipts_keep_duplicate_and_conflict_behavior() -> None:
    payload = _payload()
    received_at = (FROZEN_NOW - timedelta(minutes=1)).isoformat()
    duplicate_view, _, duplicate_presenter, duplicate_store = _view_runtime(
        receipts={
            payload.request_id: {
                "received_at": received_at,
                "fingerprint": payload.fingerprint,
            }
        }
    )
    conflict_view, _, conflict_presenter, conflict_store = _view_runtime(
        receipts={
            payload.request_id: {
                "received_at": received_at,
                "fingerprint": "different",
            }
        }
    )
    with patch("custom_components.tiered_assist.result_view.datetime", _FrozenDateTime):
        duplicate_response = await duplicate_view.post(_Request())
        conflict_response = await conflict_view.post(_Request())

    assert _response(duplicate_response) == (
        200,
        {"request_id": VALID["request_id"], "status": "duplicate"},
    )
    assert _response(conflict_response) == (409, {"error": "result_conflict"})
    duplicate_presenter.preflight_and_reserve.assert_not_awaited()
    conflict_presenter.preflight_and_reserve.assert_not_awaited()
    duplicate_store.async_save.assert_not_awaited()
    conflict_store.async_save.assert_not_awaited()


async def test_preflight_requires_announce_capable_satellite_and_supports_full_card(
    hass,
) -> None:
    import custom_components.tiered_assist.result_view as result_view

    assert not hasattr(result_view, "_ANNOUNCE_FEATURE")
    presenter = ResultPresenter(hass, set(), {})
    with pytest.raises(RuntimeError):
        await presenter.preflight_and_reserve(_payload())

    hass.states.async_set("assist_satellite.kitchen", "idle", {"supported_features": 0})
    hass.states.async_set(
        "sensor.kitchen", "idle", {"mic_device": "assist_satellite.kitchen"}
    )
    hass.services.async_register("view_assist", "navigate", AsyncMock())
    hass.services.async_register("view_assist", "set_state", AsyncMock())
    hass.services.async_register("assist_satellite", "announce", AsyncMock())
    with pytest.raises(RuntimeError):
        await presenter.preflight_and_reserve(_payload())

    hass.states.async_set(
        "assist_satellite.kitchen",
        "idle",
        {"supported_features": AssistSatelliteEntityFeature.ANNOUNCE},
    )
    reservation = await presenter.preflight_and_reserve(_payload())
    assert reservation.mapped_sensor_entity_id == "sensor.kitchen"

    presenter.release_reservation(reservation)


@pytest.mark.parametrize(
    ("matching_sensors", "view_services"),
    [
        ((), ()),
        (("sensor.kitchen",), ("navigate",)),
        (
            ("sensor.kitchen", "sensor.kitchen_two"),
            ("navigate", "set_state"),
        ),
    ],
)
async def test_preflight_reserves_speech_only_without_complete_view_assist(
    hass, matching_sensors, view_services
) -> None:
    hass.states.async_set(
        "assist_satellite.kitchen",
        "idle",
        {"supported_features": AssistSatelliteEntityFeature.ANNOUNCE},
    )
    for sensor in matching_sensors:
        hass.states.async_set(
            sensor, "idle", {"mic_device": "assist_satellite.kitchen"}
        )
    for service in view_services:
        hass.services.async_register("view_assist", service, AsyncMock())
    hass.services.async_register("assist_satellite", "announce", AsyncMock())
    presenter = ResultPresenter(hass, set(), {})

    reservation = await presenter.preflight_and_reserve(_payload())

    assert reservation.mapped_sensor_entity_id is None


async def test_busy_reservation_returns_503_before_receipt(hass) -> None:
    _install_presentation_environment(hass)
    save = AsyncMock()
    view, runtime, presenter, store, entry, _, _ = _production_view_runtime(hass, save)
    reservation = await presenter.preflight_and_reserve(_payload())
    with (
        patch.object(hass.config_entries, "async_entries", return_value=[entry]),
        patch.object(
            presenter, "register_gated", wraps=presenter.register_gated
        ) as register,
    ):
        response = await view.post(_Request())
    assert _response(response) == (503, {"error": "presentation_unavailable"})
    assert runtime.result_receipts == {}
    store.async_save.assert_not_awaited()
    register.assert_not_called()
    presenter.release_reservation(reservation)


async def test_concurrent_callbacks_serialize_receipt_and_task_registration(
    hass,
) -> None:
    save_entered = asyncio.Event()
    save_release = asyncio.Event()
    presentation_entered = asyncio.Event()
    presentation_release = asyncio.Event()

    async def save(_receipts) -> None:
        save_entered.set()
        await save_release.wait()

    async def service_handler(call) -> None:
        if call.service == "navigate":
            presentation_entered.set()
            await presentation_release.wait()

    _install_presentation_environment(hass, AsyncMock(side_effect=service_handler))
    view, runtime, presenter, store, entry, tasks, _ = _production_view_runtime(
        hass, AsyncMock(side_effect=save)
    )
    second_read = asyncio.Event()
    second_request = _Request()
    second_request.content = _ObservedContent(json.dumps(VALID).encode(), second_read)

    with (
        patch.object(hass.config_entries, "async_entries", return_value=[entry]),
        patch.object(
            presenter, "register_gated", wraps=presenter.register_gated
        ) as register,
    ):
        first_task = asyncio.create_task(view.post(_Request()))
        await save_entered.wait()
        second_task = asyncio.create_task(view.post(second_request))
        await second_read.wait()
        assert not second_task.done()
        assert register.call_count == 1
        assert len(tasks) == 1
        save_release.set()
        first_response, second_response = await asyncio.gather(first_task, second_task)
        await presentation_entered.wait()
        assert _response(first_response) == (
            200,
            {"request_id": VALID["request_id"], "status": "accepted"},
        )
        assert _response(second_response) == (
            200,
            {"request_id": VALID["request_id"], "status": "duplicate"},
        )
        assert register.call_count == 1
        store.async_save.assert_awaited_once()
        assert list(runtime.result_receipts) == [VALID["request_id"]]
        assert len(tasks) == 1
        presentation_release.set()
        await asyncio.gather(*tuple(tasks))
    assert tasks == set()


async def _presenter_with_services(hass, *, failures=()):
    calls = []

    async def handler(call):
        calls.append((call.domain, call.service, dict(call.data)))
        if call.service in failures:
            raise RuntimeError(call.service)

    hass.states.async_set(
        "assist_satellite.kitchen",
        "idle",
        {"supported_features": AssistSatelliteEntityFeature.ANNOUNCE},
    )
    hass.states.async_set(
        "sensor.kitchen", "idle", {"mic_device": "assist_satellite.kitchen"}
    )
    for domain, service in (
        ("view_assist", "navigate"),
        ("view_assist", "set_state"),
        ("assist_satellite", "announce"),
    ):
        hass.services.async_register(domain, service, handler)
    tasks: set[asyncio.Task[None]] = set()
    reservations = {}
    presenter = ResultPresenter(hass, tasks, reservations)
    payload = _payload()
    reservation = await presenter.preflight_and_reserve(payload)
    gated = presenter.register_gated(payload, reservation)
    gated.release()
    await gated.task
    return calls, reservations, tasks


async def test_card_navigation_state_then_speech_order(hass) -> None:
    calls, _, _ = await _presenter_with_services(hass)
    assert [(domain, service) for domain, service, _ in calls] == [
        ("view_assist", "navigate"),
        ("view_assist", "set_state"),
        ("assist_satellite", "announce"),
    ]


async def test_exact_card_arguments_and_twenty_second_revert(hass) -> None:
    calls, _, _ = await _presenter_with_services(hass)
    assert calls[0][2] == {
        "entity_id": "sensor.kitchen",
        "path": "/view-assist/info",
        "revert_timeout": 20,
    }
    assert calls[1][2] == {
        "entity_id": "sensor.kitchen",
        "title": "HAL",
        "message": VALID["card_text"],
        "message_font_size": "6vw",
    }
    assert calls[2][2] == {
        "entity_id": "assist_satellite.kitchen",
        "message": "Hal finished the request.",
    }


async def test_speech_only_presentation_skips_view_assist_and_announces(hass) -> None:
    calls = []

    async def handler(call):
        calls.append((call.domain, call.service, dict(call.data)))

    for domain, service in (
        ("view_assist", "navigate"),
        ("view_assist", "set_state"),
        ("assist_satellite", "announce"),
    ):
        hass.services.async_register(domain, service, handler)
    tasks: set[asyncio.Task[None]] = set()
    reservations = {}
    presenter = ResultPresenter(hass, tasks, reservations)
    reservation = PresentationReservation("assist_satellite.kitchen", None)
    reservations[reservation.satellite_id] = reservation

    gated = presenter.register_gated(_payload(), reservation)
    gated.release()
    await gated.task

    assert calls == [
        (
            "assist_satellite",
            "announce",
            {
                "entity_id": "assist_satellite.kitchen",
                "message": "Hal finished the request.",
            },
        )
    ]
    assert reservations == {}
    assert tasks == set()


async def test_card_failure_does_not_block_speech(hass) -> None:
    calls, _, _ = await _presenter_with_services(hass, failures={"navigate"})
    assert calls[-1][1] == "announce"


async def test_speech_failure_leaves_card(hass) -> None:
    calls, reservations, _ = await _presenter_with_services(hass, failures={"announce"})
    assert [call[1] for call in calls] == ["navigate", "set_state", "announce"]
    assert reservations == {}


async def test_reservation_always_clears(hass) -> None:
    _, reservations, tasks = await _presenter_with_services(
        hass, failures={"set_state", "announce"}
    )
    assert reservations == {}
    assert tasks == set()


async def test_no_retry_timer_or_receipt_removal_after_200() -> None:
    gate = asyncio.Event()

    async def worker() -> None:
        await gate.wait()

    task = asyncio.create_task(worker())
    view, runtime, presenter, store = _view_runtime()
    presenter.register_gated.return_value = GatedPresentation(task, gate)
    assert (await view.post(_Request())).status == 200
    await task
    store.async_save.assert_awaited_once()
    assert VALID["request_id"] in runtime.result_receipts
