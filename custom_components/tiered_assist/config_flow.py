from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import voluptuous as vol

from homeassistant import config_entries
from homeassistant.helpers import selector

from . import async_validate_config
from .const import (
    CONF_BROKER_BASE_URL,
    CONF_BROKER_TOKEN,
    CONF_DOWNSTREAM_AGENT_ID,
    DOMAIN,
)


def _text_selector(text_type: selector.TextSelectorType) -> selector.TextSelector:
    return selector.TextSelector(selector.TextSelectorConfig(type=text_type))


def _data_schema(defaults: Mapping[str, Any] | None = None) -> vol.Schema:
    defaults = defaults or {}

    def required(key: str) -> vol.Required:
        if key in defaults:
            return vol.Required(key, default=defaults[key])
        return vol.Required(key)

    return vol.Schema(
        {
            required(CONF_DOWNSTREAM_AGENT_ID): _text_selector(
                selector.TextSelectorType.TEXT
            ),
            required(CONF_BROKER_BASE_URL): _text_selector(
                selector.TextSelectorType.URL
            ),
            required(CONF_BROKER_TOKEN): _text_selector(
                selector.TextSelectorType.PASSWORD
            ),
        }
    )


class TieredAssistConfigFlow(config_entries.ConfigFlow, domain=DOMAIN):
    """Configure the single Tiered Assist entry."""

    VERSION = 1
    MINOR_VERSION = 2

    async def async_step_user(self, user_input=None):
        """Create the sole config entry."""

        await self.async_set_unique_id(DOMAIN)
        self._abort_if_unique_id_configured()
        errors = {}
        if user_input is not None:
            if async_validate_config(self.hass, user_input):
                return self.async_create_entry(title="Tiered Assist", data=user_input)
            errors["base"] = "invalid_config"
        return self.async_show_form(
            step_id="user", data_schema=_data_schema(user_input), errors=errors
        )

    async def async_step_reconfigure(self, user_input=None):
        """Validate and replace the complete entry data."""

        entry = self._get_reconfigure_entry()
        errors = {}
        if user_input is not None:
            if async_validate_config(self.hass, user_input):
                return self.async_update_reload_and_abort(entry, data=user_input)
            errors["base"] = "invalid_config"
        return self.async_show_form(
            step_id="reconfigure",
            data_schema=_data_schema(user_input or entry.data),
            errors=errors,
        )
