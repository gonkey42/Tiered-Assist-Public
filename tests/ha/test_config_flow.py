from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import AsyncMock, patch

from homeassistant import config_entries
from homeassistant.data_entry_flow import FlowResultType

from custom_components.tiered_assist.config_flow import TieredAssistConfigFlow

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


async def _open_user_form(hass):
    return await hass.config_entries.flow.async_init(
        DOMAIN, context={"source": config_entries.SOURCE_USER}
    )


async def test_one_entry_and_stable_unique_id(hass, three_field_data) -> None:
    from homeassistant.components import conversation

    with patch.object(conversation, "async_get_agent", return_value=object()):
        with patch(
            "custom_components.tiered_assist.async_setup_entry", return_value=True
        ):
            result = await hass.config_entries.flow.async_init(
                DOMAIN,
                context={"source": config_entries.SOURCE_USER},
                data=three_field_data,
            )

    assert result["type"] is FlowResultType.CREATE_ENTRY
    entry = result["result"]
    assert entry.unique_id == DOMAIN

    second = await _open_user_form(hass)
    assert second["type"] is FlowResultType.ABORT
    assert second["reason"] == "single_instance_allowed"


async def test_exact_three_fields_and_masked_broker_credential(hass) -> None:
    result = await _open_user_form(hass)

    assert result["type"] is FlowResultType.FORM
    schema = result["data_schema"].schema
    assert {marker.schema for marker in schema} == {
        "downstream_agent_id",
        "broker_base_url",
        "broker_token",
    }
    assert (
        schema[next(k for k in schema if k.schema == "broker_token")].config["type"]
        == "password"
    )
async def test_reconfigure_validates_then_updates_and_reloads_once(
    hass, three_field_data
) -> None:
    from homeassistant.components import conversation

    entry = _entry(three_field_data)
    await hass.config_entries.async_add(entry)
    replacement = {
        **three_field_data,
        "broker_base_url": "https://new-broker.example.test",
        "broker_token": "new-broker-secret",
    }

    with (
        patch.object(conversation, "async_get_agent", return_value=object()),
        patch.object(
            hass.config_entries,
            "async_update_entry",
            wraps=hass.config_entries.async_update_entry,
        ) as update,
        patch.object(
            hass.config_entries, "async_reload", AsyncMock(return_value=True)
        ) as reload_entry,
    ):
        result = await hass.config_entries.flow.async_init(
            DOMAIN,
            context={
                "source": config_entries.SOURCE_RECONFIGURE,
                "entry_id": entry.entry_id,
            },
            data=replacement,
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert entry.data == replacement
    update.assert_called_once()
    reload_entry.assert_awaited_once_with(entry.entry_id)


async def test_failed_reconfigure_preserves_runtime(hass, three_field_data) -> None:
    from homeassistant.components import conversation

    entry = _entry(three_field_data)
    await hass.config_entries.async_add(entry)
    original = dict(entry.data)
    invalid = {
        **three_field_data,
        "downstream_agent_id": "conversation.tiered_assist",
    }

    with (
        patch.object(conversation, "async_get_agent", return_value=None),
        patch.object(
            hass.config_entries,
            "async_update_entry",
            wraps=hass.config_entries.async_update_entry,
        ) as update,
        patch.object(hass.config_entries, "async_reload", AsyncMock()) as reload_entry,
    ):
        result = await hass.config_entries.flow.async_init(
            DOMAIN,
            context={
                "source": config_entries.SOURCE_RECONFIGURE,
                "entry_id": entry.entry_id,
            },
            data=invalid,
        )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "invalid_config"}
    assert entry.data == original
    update.assert_not_called()
    reload_entry.assert_not_awaited()


async def test_malformed_bracketed_host_returns_invalid_config(
    hass, three_field_data
) -> None:
    malformed = {
        **three_field_data,
        "broker_base_url": "https://[malformed-bracketed-host",
    }

    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": config_entries.SOURCE_USER},
        data=malformed,
    )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "invalid_config"}


def test_manifest_points_to_public_repository():
    manifest = json.loads(
        Path("custom_components/tiered_assist/manifest.json").read_text()
    )
    assert manifest["documentation"] == (
        "https://github.com/gonkey42/Tiered-Assist-Public"
    )


def test_manifest_names_public_codeowner():
    manifest = json.loads(
        Path("custom_components/tiered_assist/manifest.json").read_text()
    )
    assert manifest["codeowners"] == ["@gonkey42"]


def test_current_config_entry_requires_no_private_migration():
    assert TieredAssistConfigFlow.VERSION == 1
    assert TieredAssistConfigFlow.MINOR_VERSION == 2
