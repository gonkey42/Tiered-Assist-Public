from __future__ import annotations

from dataclasses import dataclass
import asyncio
import logging
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlparse

from homeassistant.components import conversation as ha_conversation
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import Platform
from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.storage import Store

from .clients import BrokerClient
from .const import (
    CONF_BROKER_BASE_URL,
    CONF_BROKER_TOKEN,
    CONF_DOWNSTREAM_AGENT_ID,
    DATA_KEYS,
    DOMAIN,
    RESULT_RECEIPT_STORE_KEY,
    WRAPPER_AGENT_ID,
)
from .conversation import TieredAssistConversationEntity
from .result_view import (
    HAResultView,
    PresentationReservation,
    ResultPresenter,
    load_and_prune_receipts,
)

_LOGGER = logging.getLogger(__name__)
_PLATFORMS = [Platform.CONVERSATION]
_SANITIZED_ERROR = "Tiered Assist configuration is invalid"
_RESULT_VIEW_DATA_KEY = f"{DOMAIN}.result_view"


@dataclass(slots=True)
class TieredAssistRuntime:
    """Base runtime owned by the current config entry."""

    entry: ConfigEntry
    wrapper: TieredAssistConversationEntity
    broker_client: BrokerClient
    presenter: ResultPresenter
    result_store: Store[dict[str, dict[str, str]]]
    result_receipts: dict[str, dict[str, str]]
    presentation_tasks: set[asyncio.Task[None]]
    reservations: dict[str, PresentationReservation]


async def async_setup(hass: HomeAssistant, config: Mapping[str, Any]) -> bool:
    """Register the one fixed domain callback view."""

    if _RESULT_VIEW_DATA_KEY not in hass.data:
        view = HAResultView(hass)
        hass.http.register_view(view)
        hass.data[_RESULT_VIEW_DATA_KEY] = view
    return True


def _valid_url(value: str) -> bool:
    try:
        parsed = urlparse(value)
    except ValueError:
        return False
    return parsed.scheme in {"http", "https"} and bool(parsed.netloc)


def _structurally_valid_config(data: Mapping[str, Any]) -> bool:
    """Validate the exact retained configuration without runtime lookups."""

    if set(data) != set(DATA_KEYS):
        return False
    if any(
        not isinstance(data[key], str) or not data[key].strip() for key in DATA_KEYS
    ):
        return False
    if not _valid_url(data[CONF_BROKER_BASE_URL]):
        return False
    return data[CONF_DOWNSTREAM_AGENT_ID] not in {DOMAIN, WRAPPER_AGENT_ID}


def async_validate_config(
    hass: HomeAssistant,
    data: Mapping[str, Any],
) -> bool:
    """Structurally validate a complete config and its downstream identity."""

    if not _structurally_valid_config(data):
        return False

    downstream_id = data[CONF_DOWNSTREAM_AGENT_ID]
    downstream = ha_conversation.async_get_agent(hass, downstream_id)
    if downstream is None:
        return False
    runtime = hass.data.get(DOMAIN)
    return (
        not isinstance(runtime, TieredAssistRuntime)
        or downstream is not runtime.wrapper
    )


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Set up one Tiered Assist config entry."""

    if not async_validate_config(hass, entry.data):
        _LOGGER.error(_SANITIZED_ERROR)
        return False

    try:
        wrapper = TieredAssistConversationEntity(entry)
        session = async_get_clientsession(hass, verify_ssl=True)
        broker_client = BrokerClient(
            session,
            entry.data[CONF_BROKER_BASE_URL],
            entry.data[CONF_BROKER_TOKEN],
        )
        result_store: Store[dict[str, dict[str, str]]] = Store(
            hass,
            1,
            RESULT_RECEIPT_STORE_KEY,
            private=True,
            atomic_writes=True,
        )
        result_receipts = await load_and_prune_receipts(result_store)
        presentation_tasks: set[asyncio.Task[None]] = set()
        reservations: dict[str, PresentationReservation] = {}
        presenter = ResultPresenter(hass, presentation_tasks, reservations)
        runtime = TieredAssistRuntime(
            entry=entry,
            wrapper=wrapper,
            broker_client=broker_client,
            presenter=presenter,
            result_store=result_store,
            result_receipts=result_receipts,
            presentation_tasks=presentation_tasks,
            reservations=reservations,
        )
        entry.runtime_data = runtime
        await hass.config_entries.async_forward_entry_setups(entry, _PLATFORMS)
    except Exception:  # HA must receive one fixed error without raw details.
        _LOGGER.error(_SANITIZED_ERROR)
        return False

    hass.data[DOMAIN] = runtime
    return True


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Unload the wrapper after removing the published runtime pointer."""

    runtime = hass.data.pop(DOMAIN, None)
    if isinstance(runtime, TieredAssistRuntime):
        await runtime.presenter.shutdown()
    return await hass.config_entries.async_unload_platforms(entry, _PLATFORMS)
