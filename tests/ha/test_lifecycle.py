from __future__ import annotations

import asyncio
from dataclasses import fields
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from homeassistant import config_entries
from homeassistant.components.assist_satellite.const import (
    AssistSatelliteEntityFeature,
)
from homeassistant.data_entry_flow import FlowResultType

DOMAIN = "tiered_assist"


def _entry(data, *, version: int = 1, minor_version: int = 2):
    return config_entries.ConfigEntry(
        version=version,
        minor_version=minor_version,
        domain=DOMAIN,
        title="Tiered Assist",
        data=data,
        source=config_entries.SOURCE_USER,
        unique_id=DOMAIN,
        discovery_keys={},
        options={},
        subentries_data={},
    )


async def test_setup_validates_downstream_exists_and_is_not_wrapper(
    hass, three_field_data
) -> None:
    from homeassistant.components import conversation
    from custom_components.tiered_assist import async_setup_entry

    missing = _entry(three_field_data)
    with (
        patch.object(conversation, "async_get_agent", return_value=None),
        patch.object(
            hass.config_entries, "async_forward_entry_setups", AsyncMock()
        ) as forward,
    ):
        assert await async_setup_entry(hass, missing) is False
    forward.assert_not_awaited()
    assert DOMAIN not in hass.data

    self_target = _entry(
        {**three_field_data, "downstream_agent_id": "conversation.tiered_assist"}
    )
    with (
        patch.object(conversation, "async_get_agent", return_value=object()),
        patch.object(
            hass.config_entries, "async_forward_entry_setups", AsyncMock()
        ) as forward,
    ):
        assert await async_setup_entry(hass, self_target) is False
    forward.assert_not_awaited()
    assert DOMAIN not in hass.data


async def test_invalid_initial_setup_has_one_sanitized_error(
    hass, three_field_data, caplog
) -> None:
    from custom_components.tiered_assist import async_setup_entry

    invalid = {**three_field_data, "broker_token": "secret-that-must-not-leak"}
    invalid.pop("broker_base_url")
    entry = _entry(invalid)

    caplog.set_level(logging.ERROR, logger="custom_components.tiered_assist")
    assert await async_setup_entry(hass, entry) is False

    records = [
        record
        for record in caplog.records
        if record.name == "custom_components.tiered_assist"
        and record.levelno >= logging.ERROR
    ]
    assert [record.getMessage() for record in records] == [
        "Tiered Assist configuration is invalid"
    ]
    assert "secret-that-must-not-leak" not in caplog.text


async def test_malformed_bracketed_host_has_one_sanitized_setup_error(
    hass, three_field_data, caplog
) -> None:
    from custom_components.tiered_assist import async_setup_entry

    malformed_url = "https://[malformed-bracketed-host"
    entry = _entry({**three_field_data, "broker_base_url": malformed_url})

    caplog.set_level(logging.ERROR, logger="custom_components.tiered_assist")
    assert await async_setup_entry(hass, entry) is False

    records = [
        record
        for record in caplog.records
        if record.name == "custom_components.tiered_assist"
        and record.levelno >= logging.ERROR
    ]
    assert [record.getMessage() for record in records] == [
        "Tiered Assist configuration is invalid"
    ]
    assert malformed_url not in caplog.text
    assert "Invalid IPv6 URL" not in caplog.text


async def test_real_entry_setup_builds_broker_only_runtime(
    hass, three_field_data
) -> None:
    from homeassistant.components import conversation
    from homeassistant.helpers import entity_registry as er
    from custom_components.tiered_assist import TieredAssistRuntime

    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": config_entries.SOURCE_USER},
        data=three_field_data,
    )
    await hass.async_block_till_done()

    assert result["type"] is FlowResultType.CREATE_ENTRY
    entry = result["result"]
    assert entry.unique_id == DOMAIN

    registry = er.async_get(hass)
    wrappers = [
        registry_entry
        for registry_entry in registry.entities.values()
        if registry_entry.platform == DOMAIN
    ]
    assert len(wrappers) == 1
    assert wrappers[0].entity_id == "conversation.tiered_assist"
    assert wrappers[0].unique_id == DOMAIN

    runtime = hass.data[DOMAIN]
    assert isinstance(runtime, TieredAssistRuntime)
    assert runtime.entry is entry
    assert tuple(field.name for field in fields(runtime)) == (
        "entry",
        "wrapper",
        "broker_client",
        "presenter",
        "result_store",
        "result_receipts",
        "presentation_tasks",
        "reservations",
    )
    assert runtime.broker_client._base_url == three_field_data["broker_base_url"]
    assert (
        conversation.async_get_agent(hass, "conversation.tiered_assist")
        is runtime.wrapper
    )


async def test_unload_clears_pointer_before_wrapper_entity(
    hass, three_field_data
) -> None:
    from homeassistant.components import conversation
    from custom_components.tiered_assist import async_setup_entry, async_unload_entry

    entry = _entry(three_field_data)
    downstream = object()

    with (
        patch.object(conversation, "async_get_agent", return_value=downstream),
        patch.object(hass.config_entries, "async_forward_entry_setups", AsyncMock()),
    ):
        assert await async_setup_entry(hass, entry) is True

    async def assert_pointer_cleared(_entry, _platforms):
        assert DOMAIN not in hass.data
        return True

    with patch.object(
        hass.config_entries,
        "async_unload_platforms",
        AsyncMock(side_effect=assert_pointer_cleared),
    ) as unload:
        assert await async_unload_entry(hass, entry) is True

    unload.assert_awaited_once()
    assert DOMAIN not in hass.data


async def test_unload_cancels_task_while_start_gated_and_waits_for_inflight_receipt_save(
    hass, three_field_data
) -> None:
    from homeassistant.components import conversation
    from custom_components.tiered_assist import async_setup_entry, async_unload_entry
    from custom_components.tiered_assist.result_view import HAResultView

    entry = _entry(three_field_data)
    with (
        patch.object(conversation, "async_get_agent", return_value=object()),
        patch.object(hass.config_entries, "async_forward_entry_setups", AsyncMock()),
    ):
        assert await async_setup_entry(hass, entry) is True

    runtime = hass.data[DOMAIN]
    save_entered = asyncio.Event()
    save_release = asyncio.Event()
    shutdown_entered = asyncio.Event()

    async def hold_save(_receipts) -> None:
        assert len(runtime.result_receipts) == 1
        save_entered.set()
        await save_release.wait()

    async def service_handler(_call) -> None:
        await asyncio.Event().wait()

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
        hass.services.async_register(domain, service, service_handler)

    body = json.dumps(
        {
            "request_id": "9ce78676-51de-4c10-852c-29a58af41003",
            "satellite_id": "assist_satellite.kitchen",
            "attachment_id": "7dc4ce3e-42f1-49a9-852e-df37d554ca1a",
            "thread_id": "thread-1",
            "turn_id": "turn-1",
            "outcome": "succeeded",
            "spoken_summary": "HAL finished the request.",
            "card_text": "HAL finished the request.",
        }
    ).encode()

    class Content:
        async def read(self, size: int) -> bytes:
            nonlocal body
            chunk = body[:size]
            body = body[len(chunk) :]
            return chunk

    request = SimpleNamespace(
        headers={
            "Authorization": f"Bearer {entry.data['broker_token']}",
            "Content-Type": "application/json",
        },
        content=Content(),
    )
    original_shutdown = runtime.presenter.shutdown

    async def observed_shutdown() -> None:
        assert DOMAIN not in hass.data
        shutdown_entered.set()
        await original_shutdown()

    with (
        patch.object(hass.config_entries, "async_entries", return_value=[entry]),
        patch.object(
            runtime.result_store,
            "async_save",
            AsyncMock(side_effect=hold_save),
        ) as store_save,
        patch.object(runtime.presenter, "shutdown", side_effect=observed_shutdown),
        patch.object(
            hass.config_entries,
            "async_unload_platforms",
            AsyncMock(return_value=True),
        ) as unload,
    ):
        callback_task = asyncio.create_task(HAResultView(hass).post(request))
        await save_entered.wait()
        assert len(runtime.presentation_tasks) == 1
        assert len(runtime.reservations) == 1
        unload_task = asyncio.create_task(async_unload_entry(hass, entry))
        await shutdown_entered.wait()
        assert DOMAIN not in hass.data
        assert not unload_task.done()
        assert not callback_task.done()
        save_release.set()
        response = await callback_task
        assert response.status == 200
        assert json.loads(response.body) == {
            "request_id": "9ce78676-51de-4c10-852c-29a58af41003",
            "status": "accepted",
        }
        assert await unload_task is True
        store_save.assert_awaited_once()
        unload.assert_awaited_once()

    assert runtime.presentation_tasks == set()
    assert runtime.reservations == {}
    assert list(runtime.result_receipts) == ["9ce78676-51de-4c10-852c-29a58af41003"]
