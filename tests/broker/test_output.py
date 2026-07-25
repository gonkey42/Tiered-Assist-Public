import pytest

from tiered_assist_broker.contracts import TerminalResult
from tiered_assist_broker.output import (
    TerminalOutputMissing,
    fixed_failure_result,
    select_terminal_result,
)


def _message(
    item_id: str,
    text: str,
    *,
    phase: str | None = "final_answer",
) -> dict[str, object]:
    item: dict[str, object] = {
        "id": item_id,
        "type": "agentMessage",
        "text": text,
    }
    if phase is not None:
        item["phase"] = phase
    return item


def _turn(*items: dict[str, object], items_view: str = "full") -> dict[str, object]:
    return {"itemsView": items_view, "items": list(items)}


def test_full_items_last_final_answer_wins() -> None:
    event = _turn(
        _message(
            "final-first",
            '{"spoken_summary":"First.","card_text":"First card."}',
        ),
        _message(
            "final-last",
            '{"spoken_summary":"  Final\u2003answer.  ",'
            '"card_text":"  Final card.\\n\\nDetails stay.  "}',
        ),
        _message(
            "unknown-later",
            '{"spoken_summary":"Unknown.","card_text":"Unknown card."}',
            phase=None,
        ),
    )

    assert select_terminal_result(event, None) == TerminalResult(
        outcome="succeeded",
        spoken_summary="Final answer.",
        card_text="Final card.\n\nDetails stay.",
    )


def test_deduplicates_item_ids_and_never_selects_commentary() -> None:
    event = _turn(
        _message(
            "answer",
            '{"spoken_summary":"Selected.","card_text":"Selected card."}',
        ),
        _message(
            "answer",
            '{"spoken_summary":"Duplicate.","card_text":"Duplicate card."}',
        ),
        _message(
            "commentary",
            '{"spoken_summary":"Secret.","card_text":"Secret commentary."}',
            phase="commentary",
        ),
    )

    assert select_terminal_result(event, None) == TerminalResult(
        outcome="succeeded",
        spoken_summary="Selected.",
        card_text="Selected card.",
    )


def test_summary_items_require_exact_turn_read() -> None:
    event = _turn(
        _message(
            "summary-answer",
            '{"spoken_summary":"Wrong.","card_text":"Wrong summary."}',
        ),
        items_view="summary",
    )
    exact_turn_read = _turn(
        _message(
            "read-answer",
            '{"spoken_summary":"Read.","card_text":"Exact turn read."}',
        )
    )

    assert select_terminal_result(event, exact_turn_read) == TerminalResult(
        outcome="succeeded",
        spoken_summary="Read.",
        card_text="Exact turn read.",
    )
    with pytest.raises(TerminalOutputMissing):
        select_terminal_result(event, None)


def test_strict_duplicate_aware_envelope() -> None:
    duplicate = _turn(
        _message(
            "duplicate-key",
            '{"spoken_summary":"One.","spoken_summary":"Two.",'
            '"card_text":"Card."}',
        )
    )
    extra = _turn(
        _message(
            "extra-key",
            '{"spoken_summary":"One.","card_text":"Card.","extra":true}',
        )
    )

    with pytest.raises(TerminalOutputMissing):
        select_terminal_result(duplicate, None)
    with pytest.raises(TerminalOutputMissing):
        select_terminal_result(extra, None)


def test_unicode_bounds_and_ellipsis() -> None:
    speech = "猫" * 238 + "  猫猫"
    card = "界" * 1_998 + "  界界"
    event = _turn(
        _message(
            "bounded",
            '{"spoken_summary":"' + speech + '","card_text":"' + card + '"}',
        )
    )

    result = select_terminal_result(event, None)

    assert result.spoken_summary == "猫" * 238 + "…"
    assert len(result.spoken_summary) == 239
    assert result.card_text == "界" * 1_998 + "…"
    assert len(result.card_text) == 1_999


def test_ordinary_text_two_sentence_fallback() -> None:
    event = _turn(
        _message(
            "ordinary",
            "  First sentence!   Second question?\u2003Third sentence.\n\nDetails.  ",
        )
    )

    assert select_terminal_result(event, None) == TerminalResult(
        outcome="succeeded",
        spoken_summary="First sentence! Second question?",
        card_text=(
            "First sentence!   Second question?\u2003Third sentence.\n\nDetails."
        ),
    )


def test_json_markdown_machine_and_blank_output_fail() -> None:
    unusable = (
        '{"spoken_summary":"Only one field."}',
        "[" * 2_000 + "0" + "]" * 2_000,
        "```json\n{}\n```",
        ":::=---===",
        "\u2003\n\t",
    )

    for index, text in enumerate(unusable):
        with pytest.raises(TerminalOutputMissing):
            select_terminal_result(_turn(_message(str(index), text)), None)


def test_native_failure_uses_fixed_content() -> None:
    assert fixed_failure_result() == TerminalResult(
        outcome="failed",
        spoken_summary="Hal could not complete that request.",
        card_text="HAL could not complete that request. Please try again.",
    )


def test_buffer_bounds_selected_candidate_without_stopping_item_scan() -> None:
    event = _turn(
        _message("fills-buffer", "A" * 65_535 + "猫"),
        _message("must-not-be-retained", "Later answer."),
    )

    result = select_terminal_result(event, None)

    assert result == TerminalResult(
        outcome="succeeded",
        spoken_summary="Later answer.",
        card_text="Later answer.",
    )
