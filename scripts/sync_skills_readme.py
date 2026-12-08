#!/usr/bin/env python3
"""Sync the install section of the portolan-skills README to portolan_cli/skills/INSTALL.md.

Use ``--update`` to write the file and ``--check`` to exit 1 when it is stale.
"""

from __future__ import annotations

import argparse
import posixpath
import re
import sys
import urllib.request
from pathlib import Path
from urllib.parse import urlsplit

UPSTREAM_REPO = "https://github.com/portolan-sdi/portolan-skills"
UPSTREAM_URL = "https://raw.githubusercontent.com/portolan-sdi/portolan-skills/main/README.md"
# The excerpt leaves the upstream README, so its relative links must point back there.
_INLINE_LINK = re.compile(r"(\]\(\s*<?)([^)\s>]+)")
_REFERENCE_LINK = re.compile(r"^( {0,3}\[[^\]]+\]:\s*<?)([^\s>]+)")
# A fence is 3 or more backticks or tildes. CommonMark closes it only with a run of the same
# character that is at least as long and has no info string after it.
_FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
OUTPUT_PATH = Path(__file__).parent.parent / "portolan_cli" / "skills" / "INSTALL.md"


def fetch_readme() -> str:
    """Fetch README content from upstream repository."""
    with urllib.request.urlopen(UPSTREAM_URL, timeout=30) as response:
        body: bytes = response.read()
        return body.decode("utf-8")


def absolutize_link(target: str) -> str:
    """Return the upstream URL for a link target that is relative to the upstream README."""
    if urlsplit(target).scheme or target.startswith("//"):
        return target
    if target.startswith("#"):
        return UPSTREAM_REPO + target
    path, hash_mark, fragment = target.partition("#")
    path = posixpath.normpath(path.lstrip("/")).removeprefix("./")
    return f"{UPSTREAM_REPO}/blob/main/{path}{hash_mark}{fragment}"


def absolutize_links(markdown: str) -> str:
    """Rewrite the relative and in-page link targets outside code fences to upstream URLs."""
    out: list[str] = []
    fence: str | None = None
    for line in markdown.split("\n"):
        marker = _FENCE.match(line)
        if fence is None and marker and not _is_backtick_info(marker):
            fence = marker.group(1)
            out.append(line)
        elif fence is not None and marker and _closes(marker, fence):
            fence = None
            out.append(line)
        elif fence is None:
            out.append(
                _INLINE_LINK.sub(_absolutize_match, _REFERENCE_LINK.sub(_absolutize_match, line))
            )
        else:
            out.append(line)
    return "\n".join(out)


def _is_backtick_info(marker: re.Match[str]) -> bool:
    """Return True when a backtick run has a backtick in its info string, so it opens no fence."""
    return marker.group(1)[0] == "`" and "`" in marker.group(2)


def _closes(marker: re.Match[str], fence: str) -> bool:
    """Return True when the marker closes the open fence."""
    run = marker.group(1)
    return run[0] == fence[0] and len(run) >= len(fence) and not marker.group(2).strip()


def _absolutize_match(match: re.Match[str]) -> str:
    return match.group(1) + absolutize_link(match.group(2))


def extract_installation_section(readme: str) -> str:
    """Extract installation section from README."""
    lines = readme.split("\n")
    in_section = False
    section_lines: list[str] = []

    for line in lines:
        # Start at ## Install
        if line.startswith("## Install"):
            in_section = True
            section_lines.append(line)
            continue

        # Stop at next ## heading
        if in_section and line.startswith("## ") and "Install" not in line:
            break

        if in_section:
            section_lines.append(line)

    if not section_lines:
        raise ValueError("Could not find ## Install section in README")

    return absolutize_links("\n".join(section_lines)).rstrip() + "\n"


def main() -> int:
    """Run the skills README sync from the command line."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--update", action="store_true", help="Write changes to file")
    parser.add_argument("--check", action="store_true", help="CI mode: exit 1 if stale")
    args = parser.parse_args()

    try:
        readme = fetch_readme()
        new_content = extract_installation_section(readme)
    except Exception as e:
        print(f"Error fetching upstream README: {e}", file=sys.stderr)
        return 1

    current_content = OUTPUT_PATH.read_text(encoding="utf-8") if OUTPUT_PATH.exists() else ""

    if new_content == current_content:
        print("INSTALL.md is up to date")
        return 0

    if args.check:
        print("INSTALL.md is stale. Run: python scripts/sync_skills_readme.py --update")
        return 1

    if args.update:
        OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
        OUTPUT_PATH.write_text(new_content, encoding="utf-8")
        print(f"Updated {OUTPUT_PATH}")
        return 0

    # Preview mode
    print("Would write to", OUTPUT_PATH)
    print("-" * 40)
    print(new_content)
    print("-" * 40)
    print("Run with --update to apply")
    return 0


if __name__ == "__main__":
    sys.exit(main())
