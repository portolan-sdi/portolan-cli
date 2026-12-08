"""Tests for the skills install sync in scripts/sync_skills_readme.py."""

from __future__ import annotations

import pytest

from scripts.sync_skills_readme import (
    OUTPUT_PATH,
    UPSTREAM_REPO,
    absolutize_link,
    absolutize_links,
    extract_installation_section,
)

README = """# Portolan skills

[Quickstart](#quickstart) · [Installation](#installation)

## Quickstart

Run the quickstart.

## Installation

Use the commands in the [quickstart](#quickstart).

Pick a directory from the [skills list](#skills), read [the license](./LICENSE),
open [a skill](skills/portolan-cli/SKILL.md#usage), or see [docs](https://example.com/a#b).

[ref]: #skills

```markdown
Keep [this](#quickstart) as written.
```

## Skills

- portolan-cli
"""


@pytest.mark.unit
@pytest.mark.parametrize(
    ("target", "expected"),
    [
        ("#quickstart", f"{UPSTREAM_REPO}#quickstart"),
        ("./LICENSE", f"{UPSTREAM_REPO}/blob/main/LICENSE"),
        ("/docs/a.md", f"{UPSTREAM_REPO}/blob/main/docs/a.md"),
        ("skills/x/SKILL.md#usage", f"{UPSTREAM_REPO}/blob/main/skills/x/SKILL.md#usage"),
        ("https://example.com/a#b", "https://example.com/a#b"),
        ("mailto:team@example.com", "mailto:team@example.com"),
    ],
)
def test_absolutize_link(target: str, expected: str) -> None:
    """Relative targets point at the upstream repo, and absolute targets stay the same."""
    assert absolutize_link(target) == expected


@pytest.mark.unit
def test_extract_rewrites_links_to_headings_outside_the_excerpt() -> None:
    """The excerpt has no Quickstart or Skills heading, so their links go to the upstream README."""
    section = extract_installation_section(README)

    assert section.startswith("## Installation\n")
    assert "## Skills" not in section
    assert f"[quickstart]({UPSTREAM_REPO}#quickstart)" in section
    assert f"[skills list]({UPSTREAM_REPO}#skills)" in section
    assert f"[the license]({UPSTREAM_REPO}/blob/main/LICENSE)" in section
    assert f"[a skill]({UPSTREAM_REPO}/blob/main/skills/portolan-cli/SKILL.md#usage)" in section
    assert "[docs](https://example.com/a#b)" in section
    assert f"[ref]: {UPSTREAM_REPO}#skills" in section


@pytest.mark.unit
def test_extract_keeps_code_fences_unchanged() -> None:
    """A link inside a code fence is example text, so the sync keeps it."""
    assert "Keep [this](#quickstart) as written." in extract_installation_section(README)


@pytest.mark.unit
@pytest.mark.parametrize(
    "block",
    [
        "````markdown\n```bash\nKeep [this](#quickstart) as written.\n```\n````",
        "~~~~\n~~~\nKeep [this](#quickstart) as written.\n~~~~",
        "```\nKeep [this](#quickstart) as written.\n```python\n```",
    ],
    ids=["nested-backticks", "shorter-tilde-run", "info-string-is-no-close"],
)
def test_absolutize_links_keeps_nested_fence_content(block: str) -> None:
    """Only a closing run as long as the opener, with no info string, ends the fence."""
    markdown = f"{block}\n\nSee [the quickstart](#quickstart)."

    result = absolutize_links(markdown)

    assert result.startswith(block)
    assert result.endswith(f"See [the quickstart]({UPSTREAM_REPO}#quickstart).")


@pytest.mark.unit
def test_committed_install_md_has_no_relative_links() -> None:
    """The packaged copy prints outside the upstream README, so each link must be absolute."""
    text = OUTPUT_PATH.read_text(encoding="utf-8")

    assert "](#" not in text
    assert "](./" not in text
