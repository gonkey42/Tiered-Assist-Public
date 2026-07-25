from pathlib import Path
import re

import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
README = REPOSITORY_ROOT / "README.md"
INSTALLATION_DOCUMENTS = (
    REPOSITORY_ROOT / "docs/installation.md",
    REPOSITORY_ROOT / "docs/install-with-codex.md",
)
REQUIRED_DOCUMENTS = {
    "docs/architecture.md",
    "docs/installation.md",
    "docs/install-with-codex.md",
    "docs/troubleshooting.md",
    "docs/privacy.md",
    "docs/post-install-acceptance.md",
}
REQUIRED_TERMS = {
    "TIERED_ASSIST_HA_CALLBACK_URL",
    "TIERED_ASSIST_SHARED_TOKEN_FILE",
    "TIERED_ASSIST_CODEX_EXECUTABLE",
    "TIERED_ASSIST_CODEX_CWD",
    "/tiered-assist/broker",
    "/api/tiered_assist/hal_result",
}
MARKDOWN_LINK = re.compile(r"(?<!!)\[[^]]*]\(([^)]+)\)")


def _normalize_markdown(text: str) -> str:
    return " ".join(re.sub(r"(?m)^>\s?", "", text).lower().split())


def test_readme_links_resolve_to_public_documents() -> None:
    text = README.read_text()
    destinations = {
        match.group(1).split("#", 1)[0]
        for match in MARKDOWN_LINK.finditer(text)
        if not match.group(1).startswith(("http://", "https://", "#"))
    }

    assert REQUIRED_DOCUMENTS <= destinations
    assert all((REPOSITORY_ROOT / destination).is_file() for destination in destinations)


def test_readme_keeps_early_release_notice_near_top() -> None:
    first_twenty_lines = " ".join(
        re.sub(
            r"(?m)^>\s?",
            "",
            "\n".join(README.read_text().splitlines()[:20]),
        )
        .lower()
        .split()
    )

    assert "early mac-first release" in first_twenty_lines
    assert "not yet been independently clean-installed" in first_twenty_lines
    assert "report" in first_twenty_lines
    assert "installation" in first_twenty_lines


def test_installation_documents_cover_runtime_configuration_and_routes() -> None:
    text = "\n".join(path.read_text() for path in INSTALLATION_DOCUMENTS)
    normalized = " ".join(text.lower().split())

    assert REQUIRED_TERMS <= {term for term in REQUIRED_TERMS if term in text}
    assert "never edit home assistant `.storage` directly" in normalized


def test_installation_failure_form_collects_sanitized_reproduction_details() -> None:
    path = REPOSITORY_ROOT / ".github/ISSUE_TEMPLATE/installation-failure.yml"
    document = yaml.safe_load(path.read_text())
    rendered = yaml.safe_dump(document).lower()

    assert "macos version" in rendered
    assert "home assistant version" in rendered
    assert "failed step" in rendered
    assert "sanitized output" in rendered
    assert "secret" in rendered
    assert "token" in rendered


def test_public_docs_disclose_unattended_full_access_codex_authority() -> None:
    paths = (
        README,
        REPOSITORY_ROOT / "docs/installation.md",
        REPOSITORY_ROOT / "docs/privacy.md",
    )

    for path in paths:
        normalized = _normalize_markdown(path.read_text())
        assert "danger-full-access" in normalized
        assert "approval policy `never`" in normalized
        assert "tiered_assist_codex_cwd" in normalized
        assert "without per-request confirmation" in normalized
        assert "choose" in normalized and "deliberately" in normalized
        assert "accept that authority" in normalized


def test_manual_configuration_fails_closed_outside_expected_checkout() -> None:
    installation = (
        REPOSITORY_ROOT / "docs/installation.md"
    ).read_text()
    section = installation.split("## 2. Record the configuration", 1)[1]
    block = section.split("```sh", 1)[1].split("```", 1)[0].strip()

    assert block.splitlines()[0] == (
        "cd /Users/your-account/Tiered-Assist-Public || exit 1"
    )
    identity_checks = (
        "pyproject.toml",
        "src/tiered_assist_broker",
        "custom_components/tiered_assist",
    )
    install_root = 'export INSTALL_ROOT="$(pwd -P)"'
    assert all(item in block for item in identity_checks)
    assert install_root in block
    assert max(block.index(item) for item in identity_checks) < block.index(
        install_root
    )
    assert "exit 1" in block[: block.index(install_root)]


def test_readme_describes_queue_capacity_per_attached_conversation() -> None:
    normalized = _normalize_markdown(README.read_text())

    assert (
        "one active and at most one waiting request for each attached "
        "conversation, while different satellites may run independently"
    ) in normalized
    assert "one durable codex task at a time" not in normalized
