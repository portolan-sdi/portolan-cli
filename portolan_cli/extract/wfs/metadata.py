"""WFS metadata extraction."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from portolan_cli.metadata_extraction import ExtractedMetadata


# Phrases that indicate software-generated boilerplate, not real descriptions.
# These are specific default phrases, not just software names.
_BOILERPLATE_PHRASES = [
    "this is the reference implementation of wfs",
    "this is the default geoserver",
    "this is a geoserver instance",
    "geoserver web feature service",
    "mapserver web feature service",
    "supports all wfs operations including",
    "reference implementation of wfs",
    "deegree web feature service",
    "qgis server wfs",
    "a compliant implementation of ogc",
]

# Short generic titles that are boilerplate
_BOILERPLATE_TITLES = [
    "geoserver",
    "mapserver",
    "web feature service",
    "wfs",
]


def is_boilerplate_description(text: str | None) -> bool:
    """Check if description is software boilerplate rather than real content."""
    if not text:
        return False

    lower = text.lower().strip()

    # Check for exact match to short boilerplate titles
    if lower in _BOILERPLATE_TITLES:
        return True

    # Check for boilerplate phrases anywhere in text
    return any(phrase in lower for phrase in _BOILERPLATE_PHRASES)


# Keywords that a server adds by default. They say nothing about the data.
_SOFTWARE_KEYWORDS = {"features", "geoserver", "mapserver", "qgis server", "deegree", "wfs", "wms"}


def public_keywords(keywords: list[str] | None, typenames: list[str]) -> list[str] | None:
    """Drop software defaults, layer names, and database identifiers such as ``SDI_P_ROADS``."""
    internal = _SOFTWARE_KEYWORDS | {
        name.lower() for typename in typenames for name in (typename, typename.split(":")[-1])
    }
    kept = [
        word
        for word in keywords or []
        if word.strip().lower() not in internal and not ("_" in word and " " not in word.strip())
    ]
    return kept or None


@dataclass
class WFSMetadata:
    """Metadata extracted from a WFS service."""

    source_url: str
    service_title: str | None = None
    service_abstract: str | None = None
    provider_name: str | None = None
    keywords: list[str] | None = None
    fees: str | None = None
    access_constraints: str | None = None

    @property
    def description(self) -> str | None:
        """Alias for service_abstract (common field name)."""
        return self.service_abstract

    @property
    def attribution(self) -> str | None:
        """Alias for provider_name (common field name)."""
        return self.provider_name

    @property
    def license_info_raw(self) -> str | None:
        """Combined license info from fees and access_constraints."""
        parts = []
        if self.fees and self.fees.lower() not in ("none", "no fee", ""):
            parts.append(f"Fees: {self.fees}")
        if self.access_constraints:
            parts.append(self.access_constraints)
        return "; ".join(parts) if parts else None

    def to_extracted(self) -> ExtractedMetadata:
        """Convert to common ExtractedMetadata format."""
        from portolan_cli.metadata_extraction import ExtractedMetadata
        from portolan_core.licensing import license_url_from_text

        # Use abstract unless it's boilerplate, then fall back to title
        description = self.service_abstract
        if is_boilerplate_description(description) or not description:
            # Only use title if it's not also boilerplate
            if self.service_title and not is_boilerplate_description(self.service_title):
                description = self.service_title
            else:
                description = None

        return ExtractedMetadata(
            source_type="wfs",
            source_url=self.source_url,
            description=description,
            attribution=self.provider_name,
            keywords=self.keywords,
            processing_notes=None,
            known_issues=None,
            license_raw=self.license_info_raw,
            license_url=license_url_from_text(self.license_info_raw),
        )


def extract_wfs_metadata(
    capabilities: dict[str, Any],
    source_url: str,
) -> WFSMetadata:
    """Extract metadata from WFS capabilities dict."""
    return WFSMetadata(
        source_url=source_url,
        service_title=capabilities.get("service_title"),
        service_abstract=capabilities.get("service_abstract"),
        provider_name=capabilities.get("provider_name"),
        keywords=capabilities.get("keywords"),
        fees=capabilities.get("fees"),
        access_constraints=capabilities.get("access_constraints"),
    )
