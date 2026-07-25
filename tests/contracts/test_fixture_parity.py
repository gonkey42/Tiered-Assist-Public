import json
from pathlib import Path

import pytest

from tiered_assist_broker.contracts import ValidationFailure, parse_ingress
from custom_components.tiered_assist.result_view import parse_callback


FIXTURE_DIRECTORY = Path(__file__).parent / "fixtures"
FIXTURE_FILES = (
    "ingress_valid.json",
    "ingress_invalid.json",
    "callback_valid.json",
    "callback_invalid.json",
)


def _load(name: str) -> list[dict[str, object]]:
    document = json.loads((FIXTURE_DIRECTORY / name).read_text(encoding="utf-8"))
    assert isinstance(document, list) and document
    return document


def _raw_body(body: object) -> bytes:
    if isinstance(body, str):
        return body.encode("utf-8")
    return json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _duplicate_members(raw: str) -> set[str]:
    duplicates: set[str] = set()

    def collect(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in pairs:
            if key in result:
                duplicates.add(key)
            result[key] = value
        return result

    json.loads(raw, object_pairs_hook=collect)
    return duplicates


@pytest.mark.parametrize("fixture_name", FIXTURE_FILES)
def test_fixture_documents_have_exact_case_structure(fixture_name: str) -> None:
    expected_valid = "_valid." in fixture_name
    cases = _load(fixture_name)
    names: set[str] = set()

    for case in cases:
        expected_members = {"name", "body", "valid"}
        if not expected_valid:
            expected_members.add("category")
        assert set(case) == expected_members
        assert isinstance(case["name"], str) and case["name"]
        assert case["name"] not in names
        names.add(case["name"])
        assert case["valid"] is expected_valid
        assert isinstance(case["body"], (dict, str))
        if not expected_valid:
            assert isinstance(case["category"], str) and case["category"]
        if case.get("category") == "duplicate_member":
            assert isinstance(case["body"], str)
            assert _duplicate_members(case["body"])


def test_broker_matches_every_ingress_fixture() -> None:
    for case in _load("ingress_valid.json"):
        parse_ingress(_raw_body(case["body"]), "application/json")

    for case in _load("ingress_invalid.json"):
        with pytest.raises(ValidationFailure):
            parse_ingress(_raw_body(case["body"]), "application/json")


def test_ha_callback_matches_every_callback_fixture() -> None:
    for case in _load("callback_valid.json"):
        parse_callback(_raw_body(case["body"]), "application/json")

    for case in _load("callback_invalid.json"):
        with pytest.raises(ValueError):
            parse_callback(_raw_body(case["body"]), "application/json")
