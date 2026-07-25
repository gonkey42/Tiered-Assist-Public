from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from homeassistant import config_entries

DOMAIN = "tiered_assist"
REQUEST_ID = "123e4567-e89b-42d3-a456-426614174000"
HAL_ALIASES = ["Hal", "Hale", "Hail", "Hall", "H A L", "H-A-L"]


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


def _input(
    text: str,
    *,
    conversation_id: str | None = "conversation-123",
    satellite_id: str | None = "satellite-123",
) -> object:
    from homeassistant.components import conversation
    from homeassistant.core import Context

    return conversation.ConversationInput(
        text=text,
        context=Context(user_id="user-123"),
        conversation_id=conversation_id,
        device_id="device-123",
        language="en",
        agent_id=DOMAIN,
        satellite_id=satellite_id,
        extra_system_prompt="system prompt",
    )


@pytest.mark.parametrize(
    ("text", "remainder"),
    [
        ("ask HAL check the server", "check the server"),
        ("  Tell hAl, check the server", "check the server"),
        ("tell HALE to check the logs", "to check the logs"),
        ("ASK hAiL:\tstatus", "status"),
        ("tell HALL report status", "report status"),
        ("ask h a l, status", "status"),
        ("tell h-a-l: status", "status"),
    ],
)
def test_parse_route_accepts_hal_aliases_case_and_delimiters(text, remainder) -> None:
    from custom_components.tiered_assist.conversation import (
        TieredAssistConversationEntity,
    )

    assert TieredAssistConversationEntity.parse_route(text) == ("Hal", remainder)


@pytest.mark.parametrize(
    ("text", "remainder"),
    [
        ("tell Hal to check", "to check"),
        ("tell Hal that the light is on", "that the light is on"),
        ("tell Hal,, check", ", check"),
        ("tell Hal:: check", ": check"),
    ],
)
def test_prefix_consumes_only_allowed_text(text, remainder) -> None:
    from custom_components.tiered_assist.conversation import (
        TieredAssistConversationEntity,
    )

    assert TieredAssistConversationEntity.parse_route(text) == ("Hal", remainder)


@pytest.mark.parametrize(
    "text",
    ["ask Codex", "ask Jeeves", "ask Atlas", "ask H A-L", "ask Hal? prompt"],
)
def test_near_matches_are_not_routes(text) -> None:
    from custom_components.tiered_assist.conversation import (
        TieredAssistConversationEntity,
    )

    assert TieredAssistConversationEntity.parse_route(text) is None


@pytest.mark.parametrize("target", HAL_ALIASES)
@pytest.mark.parametrize("punctuation", ["", ".", "!", "?", ",", ":"])
async def test_bare_hal_aliases_are_local_and_never_submit_or_delegate(
    hass, three_field_data, target, punctuation
) -> None:
    from homeassistant.components import conversation

    broker = AsyncMock()
    entity = _entity_with_broker(hass, three_field_data, broker)
    with patch.object(conversation, "async_converse", AsyncMock()) as converse:
        result = await entity._async_handle_message(
            _input(f"ask {target}{punctuation}"), None
        )

    assert result.response.speech["plain"]["speech"] == (
        "Please say ask or tell Hal, followed by your request."
    )
    assert result.continue_conversation is False
    broker.submit.assert_not_awaited()
    converse.assert_not_awaited()


async def test_bare_local_responses_preserve_conversation_id(
    hass, three_field_data
) -> None:
    broker = AsyncMock()
    entity = _entity_with_broker(hass, three_field_data, broker)

    result = await entity._async_handle_message(_input("tell Hail!"), None)

    assert result.conversation_id == "conversation-123"
    assert result.response.speech["plain"]["speech"] == (
        "Please say ask or tell Hal, followed by your request."
    )
    broker.submit.assert_not_awaited()


async def test_tier1_preserves_every_input_field_and_returns_same_result_object(
    hass, three_field_data
) -> None:
    from homeassistant.components import conversation
    from homeassistant.helpers import intent
    from custom_components.tiered_assist.conversation import (
        TieredAssistConversationEntity,
    )

    entity = TieredAssistConversationEntity(_entry(three_field_data))
    entity.hass = hass
    user_input = _input("tell me about Hal")
    downstream_response = intent.IntentResponse(language="en")
    downstream_result = conversation.ConversationResult(
        response=downstream_response,
        conversation_id="downstream-conversation",
        continue_conversation=True,
    )

    with (
        patch.object(conversation, "async_get_agent", return_value=object()),
        patch.object(
            conversation, "async_converse", AsyncMock(return_value=downstream_result)
        ) as converse,
    ):
        result = await entity._async_handle_message(user_input, None)

    assert result is downstream_result
    converse.assert_awaited_once_with(
        hass,
        user_input.text,
        user_input.conversation_id,
        user_input.context,
        user_input.language,
        three_field_data["downstream_agent_id"],
        user_input.device_id,
        user_input.satellite_id,
        user_input.extra_system_prompt,
    )


async def test_missing_downstream_uses_normal_ha_failure(hass, three_field_data) -> None:
    from homeassistant.components import conversation
    from custom_components.tiered_assist.conversation import (
        TieredAssistConversationEntity,
    )

    entity = TieredAssistConversationEntity(_entry(three_field_data))
    entity.hass = hass

    with (
        patch.object(conversation, "async_get_agent", return_value=None),
        patch.object(
            conversation, "async_converse", AsyncMock(wraps=conversation.async_converse)
        ) as converse,
    ):
        with pytest.raises(
            ValueError, match="Agent conversation.home_assistant not found"
        ):
            await entity._async_handle_message(_input("direct Tier 1 request"), None)

    converse.assert_awaited_once()


def _entity_with_broker(hass, three_field_data, broker):
    from custom_components.tiered_assist.conversation import (
        TieredAssistConversationEntity,
    )

    entry = _entry(three_field_data)
    entity = TieredAssistConversationEntity(entry)
    entity.hass = hass
    entry.runtime_data = SimpleNamespace(wrapper=entity, broker_client=broker)
    return entity


@pytest.mark.parametrize("verb", ["ask", "tell"])
@pytest.mark.parametrize("target", HAL_ALIASES)
async def test_all_twelve_hal_invocations_submit_once(
    hass, three_field_data, verb, target
) -> None:
    from custom_components.tiered_assist.clients import BrokerReply

    broker = AsyncMock()
    broker.submit.return_value = BrokerReply(
        REQUEST_ID,
        "accepted",
        "prompt_accepted",
        "Hal accepted your request.",
    )
    entity = _entity_with_broker(hass, three_field_data, broker)

    await entity._async_handle_message(
        _input(
            f"{verb} {target}:  Keep THIS spacing",
            satellite_id="assist_satellite.kitchen",
        ),
        None,
    )

    broker.submit.assert_awaited_once()
    assert broker.submit.await_args.args[0].text == "Keep THIS spacing"


async def test_hal_requires_valid_input_satellite_without_call(
    hass, three_field_data
) -> None:
    broker = AsyncMock()
    entity = _entity_with_broker(hass, three_field_data, broker)

    for satellite_id in (None, "", "satellite.kitchen", "assist_satellite.Kitchen"):
        result = await entity._async_handle_message(
            _input("ask Hal check status", satellite_id=satellite_id), None
        )
        assert result.response.speech["plain"]["speech"] == (
            "Hal could not identify this device."
        )

    broker.submit.assert_not_awaited()


async def test_done_reset_comparison_only_for_hal(hass, three_field_data) -> None:
    from custom_components.tiered_assist.clients import BrokerReply

    broker = AsyncMock()
    broker.submit.return_value = BrokerReply(
        REQUEST_ID,
        "accepted",
        "done_noop",
        "Done. Your next Hal request will start a new task.",
    )
    entity = _entity_with_broker(hass, three_field_data, broker)

    with patch(
        "custom_components.tiered_assist.conversation.uuid4", return_value=REQUEST_ID
    ):
        for text, action, submitted_text in (
            ("ask Hal  DoNe!  ", "done", None),
            ("tell Hal RESET?", "reset", None),
            ("ask Hal done now", "prompt", "done now"),
            ("ask Hal reset!!", "prompt", "reset!!"),
        ):
            await entity._async_handle_message(
                _input(text, satellite_id="assist_satellite.kitchen"), None
            )
            submission = broker.submit.await_args.args[0]
            assert submission.action == action
            assert submission.text == submitted_text


async def test_ack_and_error_speech_and_no_error_card(hass, three_field_data) -> None:
    from custom_components.tiered_assist.clients import (
        BrokerRejected,
        BrokerReply,
        BrokerUnauthorized,
        BrokerUnavailable,
        BrokerUnconfirmed,
    )

    broker = AsyncMock()
    entity = _entity_with_broker(hass, three_field_data, broker)
    cases = (
        (
            BrokerReply(
                "id", "accepted", "prompt_accepted", "HAL accepted HALyard and HAL."
            ),
            "Hal accepted HALyard and Hal.",
        ),
        (BrokerUnauthorized(), "Hal’s connection is not authorized."),
        (BrokerRejected(), "Hal could not accept that request."),
        (BrokerUnavailable(), "Hal is unavailable right now."),
        (BrokerUnconfirmed(), "I couldn’t confirm that Hal accepted your request."),
    )
    for outcome, expected in cases:
        if isinstance(outcome, Exception):
            broker.submit.side_effect = outcome
        else:
            broker.submit.side_effect = None
            broker.submit.return_value = outcome
        result = await entity._async_handle_message(
            _input("ask Hal status", satellite_id="assist_satellite.kitchen"), None
        )
        assert result.response.speech["plain"]["speech"] == expected
        assert not result.response.card


async def test_intercepted_result_preserves_conversation_id_and_stops(
    hass, three_field_data
) -> None:
    from custom_components.tiered_assist.clients import BrokerReply

    broker = AsyncMock()
    broker.submit.return_value = BrokerReply(
        "id", "accepted", "prompt_accepted", "Hal accepted your request."
    )
    entity = _entity_with_broker(hass, three_field_data, broker)

    result = await entity._async_handle_message(
        _input(
            "tell Hal status",
            conversation_id="incoming-id",
            satellite_id="assist_satellite.kitchen",
        ),
        None,
    )

    assert result.conversation_id == "incoming-id"
    assert result.continue_conversation is False


@pytest.mark.parametrize(
    "text",
    ["ask Codex", "ask Jeeves", "ask Atlas", "ask H A-L", "ask Hal? prompt"],
)
async def test_rejected_near_matches_delegate_original_input_without_broker_call(
    hass, three_field_data, text
) -> None:
    from homeassistant.components import conversation
    from homeassistant.helpers import intent

    broker = AsyncMock()
    entity = _entity_with_broker(hass, three_field_data, broker)
    user_input = _input(text, satellite_id="assist_satellite.kitchen")
    downstream_result = conversation.ConversationResult(
        response=intent.IntentResponse(language="en"),
        conversation_id="downstream-conversation",
        continue_conversation=True,
    )

    with (
        patch.object(conversation, "async_get_agent", return_value=object()),
        patch.object(
            conversation, "async_converse", AsyncMock(return_value=downstream_result)
        ) as converse,
    ):
        result = await entity._async_handle_message(user_input, None)

    assert result is downstream_result
    converse.assert_awaited_once_with(
        hass,
        user_input.text,
        user_input.conversation_id,
        user_input.context,
        user_input.language,
        three_field_data["downstream_agent_id"],
        user_input.device_id,
        user_input.satellite_id,
        user_input.extra_system_prompt,
    )
    broker.submit.assert_not_awaited()


async def test_hal_prompt_preserves_broker_submission_contract(
    hass, three_field_data
) -> None:
    from custom_components.tiered_assist.clients import BrokerReply, BrokerSubmission

    broker = AsyncMock()
    broker.submit.return_value = BrokerReply(
        REQUEST_ID,
        "queued",
        "prompt_queued",
        "Your request is queued for Hal.",
    )
    entity = _entity_with_broker(hass, three_field_data, broker)
    with patch(
        "custom_components.tiered_assist.conversation.uuid4",
        return_value=REQUEST_ID,
    ):
        result = await entity._async_handle_message(
            _input(
                "tell H-A-L, exact follow-up",
                satellite_id="assist_satellite.kitchen",
            ),
            None,
        )

    assert broker.submit.await_args.args[0] == BrokerSubmission(
        request_id=REQUEST_ID,
        satellite_id="assist_satellite.kitchen",
        action="prompt",
        text="exact follow-up",
    )
    assert result.response.speech["plain"]["speech"] == "Your request is queued for Hal."
