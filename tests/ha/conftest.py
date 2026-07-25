from __future__ import annotations

from pathlib import Path

import custom_components
import pytest
from homeassistant.setup import async_setup_component


@pytest.fixture(autouse=True)
async def enable_tiered_assist(hass, enable_custom_integrations):
    """Enable loading the local Tiered Assist integration."""

    component_root = str(Path(__file__).resolve().parents[2] / "custom_components")
    custom_components.__path__ = [
        component_root,
        *(path for path in custom_components.__path__ if path != component_root),
    ]
    assert await async_setup_component(hass, "homeassistant", {})


@pytest.fixture
def three_field_data() -> dict[str, str]:
    return {
        "downstream_agent_id": "conversation.home_assistant",
        "broker_base_url": "https://broker.example.test",
        "broker_token": "broker-secret",
    }
