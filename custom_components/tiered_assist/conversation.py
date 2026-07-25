from __future__ import annotations

import re
from uuid import uuid4

from homeassistant.components import conversation as ha_conversation
from homeassistant.components.conversation import ChatLog, ConversationInput
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import MATCH_ALL
from homeassistant.helpers import intent
from homeassistant.helpers.entity_platform import AddConfigEntryEntitiesCallback
from homeassistant.core import HomeAssistant

from .const import CONF_DOWNSTREAM_AGENT_ID, DOMAIN
from .clients import (
    BrokerRejected,
    BrokerSubmission,
    BrokerUnauthorized,
    BrokerUnavailable,
    BrokerUnconfirmed,
)

HAL_TARGET = r"(?:Hal|Hale|Hail|Hall|H A L|H-A-L)"
ROUTE_RE = re.compile(
    rf"^\s*(ask|tell)\s+({HAL_TARGET})(?=$|\s|,|:)", re.IGNORECASE
)
BARE_ROUTE_RE = re.compile(
    rf"^\s*(ask|tell)\s+({HAL_TARGET})\s*[,.:!?]?\s*$", re.IGNORECASE
)
SATELLITE_RE = re.compile(r"^assist_satellite\.[a-z0-9_]+$")
HAL_SPEECH_RE = re.compile(r"(?<![\w])HAL(?![\w])")


class TieredAssistConversationEntity(ha_conversation.ConversationEntity):
    """The sole Tiered Assist conversation wrapper."""

    _attr_name = "Tiered Assist"
    _attr_unique_id = DOMAIN

    def __init__(self, entry: ConfigEntry) -> None:
        self._entry = entry

    @property
    def supported_languages(self):
        """Accept every Home Assistant language."""

        return MATCH_ALL

    @staticmethod
    def parse_route(text: str) -> tuple[str, str] | None:
        """Parse the exact Tiered Assist prefix without changing its remainder."""

        match = ROUTE_RE.match(text)
        if match is None:
            return None
        remainder_start = match.end()
        if remainder_start < len(text) and text[remainder_start] in ",:":
            remainder_start += 1
        while remainder_start < len(text) and text[remainder_start].isspace():
            remainder_start += 1
        return "Hal", text[remainder_start:]

    @staticmethod
    def _result(user_input: ConversationInput, speech: str):
        response = intent.IntentResponse(language=user_input.language)
        response.async_set_speech(HAL_SPEECH_RE.sub("Hal", speech))
        return ha_conversation.ConversationResult(
            response=response,
            conversation_id=user_input.conversation_id,
            continue_conversation=False,
        )

    async def _async_handle_message(
        self,
        user_input: ConversationInput,
        chat_log: ChatLog,
    ) -> ha_conversation.ConversationResult:
        bare_match = BARE_ROUTE_RE.match(user_input.text)
        if bare_match is not None:
            response = intent.IntentResponse(language=user_input.language)
            response.async_set_speech(
                "Please say ask or tell Hal, followed by your request."
            )
            return ha_conversation.ConversationResult(
                response=response,
                conversation_id=user_input.conversation_id,
                continue_conversation=False,
            )

        route = self.parse_route(user_input.text)
        if route is not None:
            _, prompt = route
            request_id = str(uuid4())
            runtime = self._entry.runtime_data
            satellite_id = user_input.satellite_id
            if (
                not isinstance(satellite_id, str)
                or SATELLITE_RE.fullmatch(satellite_id) is None
            ):
                return self._result(user_input, "Hal could not identify this device.")

            comparison = prompt.strip().casefold()
            if comparison.endswith((".", "!", "?")):
                comparison = comparison[:-1]
            if comparison in {"done", "reset"}:
                action = comparison
                text = None
            else:
                action = "prompt"
                text = prompt
            submission = BrokerSubmission(
                request_id=request_id,
                satellite_id=satellite_id,
                action=action,
                text=text,
            )
            try:
                reply = await runtime.broker_client.submit(submission)
                speech = reply.acknowledgement
            except BrokerUnauthorized:
                speech = "Hal’s connection is not authorized."
            except BrokerRejected:
                speech = "Hal could not accept that request."
            except BrokerUnavailable:
                speech = "Hal is unavailable right now."
            except BrokerUnconfirmed:
                speech = "I couldn’t confirm that Hal accepted your request."
            return self._result(user_input, speech)

        downstream_id = self._entry.data[CONF_DOWNSTREAM_AGENT_ID]
        ha_conversation.async_get_agent(self.hass, downstream_id)
        return await ha_conversation.async_converse(
            self.hass,
            user_input.text,
            user_input.conversation_id,
            user_input.context,
            user_input.language,
            downstream_id,
            user_input.device_id,
            user_input.satellite_id,
            user_input.extra_system_prompt,
        )


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddConfigEntryEntitiesCallback,
) -> None:
    """Add the sole conversation entity."""

    async_add_entities([entry.runtime_data.wrapper])
