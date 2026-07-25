"""Deterministic selection and bounding of one completed turn's output."""

import json
import re
from typing import Any

from tiered_assist_broker.contracts import TerminalResult


_MAX_BUFFER_BYTES = 64 * 1024
_MAX_SPEECH_CODE_POINTS = 240
_MAX_CARD_CODE_POINTS = 2_000
_ENVELOPE_KEYS = {"spoken_summary", "card_text"}
_SENTENCE_BOUNDARY = re.compile(r'''[.!?]+["'\u201d\u2019\xbb)\]}]*(?=\s|$)''')
_MARKDOWN_FENCE = re.compile(r"(?:`{3,}|~{3,})")


class TerminalOutputMissing(RuntimeError):
    """A completed turn did not contain usable terminal output."""


class _DuplicateEnvelopeKey(ValueError):
    pass


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise _DuplicateEnvelopeKey
        result[key] = value
    return result


def _turn(value: object) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    nested = value.get("turn")
    if isinstance(nested, dict):
        return nested
    return value


def _utf8_prefix(value: str, byte_limit: int) -> str:
    encoded = value.encode("utf-8")
    if len(encoded) <= byte_limit:
        return value
    return encoded[:byte_limit].decode("utf-8", errors="ignore")


def _selected_message(value: object) -> str | None:
    turn = _turn(value)
    if turn is None:
        return None
    items_view = turn.get("itemsView")
    if items_view is None and isinstance(value, dict):
        items_view = value.get("itemsView")
    if items_view != "full":
        return None

    items = turn.get("items")
    if not isinstance(items, list):
        return None

    seen_ids: set[str] = set()
    final_answer: str | None = None
    phase_unknown: str | None = None

    for item in items:
        if not isinstance(item, dict):
            continue
        item_id = item.get("id")
        if not isinstance(item_id, str) or item_id in seen_ids:
            continue
        seen_ids.add(item_id)
        if item.get("type") != "agentMessage":
            continue

        phase = item.get("phase")
        if phase not in ("final_answer", None):
            continue
        text = item.get("text")
        if not isinstance(text, str):
            continue

        if phase == "final_answer":
            final_answer = text
            phase_unknown = None
        elif final_answer is None:
            phase_unknown = text

    selected = final_answer if final_answer is not None else phase_unknown
    return None if selected is None else _utf8_prefix(selected, _MAX_BUFFER_BYTES)


def _bound(value: str, limit: int) -> str:
    if len(value) <= limit:
        return value
    return value[: limit - 1].rstrip() + "…"


def _terminal_result(spoken_summary: str, card_text: str) -> TerminalResult:
    return TerminalResult(
        outcome="succeeded",
        spoken_summary=_bound(spoken_summary, _MAX_SPEECH_CODE_POINTS),
        card_text=_bound(card_text, _MAX_CARD_CODE_POINTS),
    )


def _strict_envelope(raw: str) -> TerminalResult | None:
    try:
        envelope = json.loads(raw, object_pairs_hook=_unique_object)
    except (json.JSONDecodeError, _DuplicateEnvelopeKey):
        return None
    if not isinstance(envelope, dict) or set(envelope) != _ENVELOPE_KEYS:
        return None

    spoken_summary = envelope["spoken_summary"]
    card_text = envelope["card_text"]
    if not isinstance(spoken_summary, str) or not isinstance(card_text, str):
        return None
    spoken_summary = " ".join(spoken_summary.strip().split())
    card_text = card_text.strip()
    if not spoken_summary or not card_text:
        return None
    return _terminal_result(spoken_summary, card_text)


def _contains_letter_or_number(value: str) -> bool:
    return any(character.isalnum() for character in value)


def _ordinary_text(raw: str) -> TerminalResult:
    card_text = raw.strip()
    if (
        not card_text
        or card_text.startswith(("{", "["))
        or _MARKDOWN_FENCE.match(card_text) is not None
        or not _contains_letter_or_number(card_text)
    ):
        raise TerminalOutputMissing

    collapsed = " ".join(card_text.split())
    boundaries = list(_SENTENCE_BOUNDARY.finditer(collapsed))
    spoken_summary = (
        collapsed[: boundaries[1].end()] if len(boundaries) >= 2 else collapsed
    )
    return _terminal_result(spoken_summary, card_text)


def select_terminal_result(
    event: object,
    thread_read: object | None,
) -> TerminalResult:
    """Select a bounded successful result without performing I/O."""

    selected = _selected_message(event)
    if selected is None and thread_read is not None:
        selected = _selected_message(thread_read)
    if selected is None:
        raise TerminalOutputMissing

    envelope = _strict_envelope(selected)
    if envelope is not None:
        return envelope
    return _ordinary_text(selected)


def fixed_failure_result() -> TerminalResult:
    """Return the fixed user-safe result for a native terminal failure."""

    return TerminalResult(
        outcome="failed",
        spoken_summary="Hal could not complete that request.",
        card_text="HAL could not complete that request. Please try again.",
    )
