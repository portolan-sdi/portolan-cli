"""Tests for metadata.yaml schema and validation."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from pathlib import Path


class TestMetadataValidation:
    """Tests for validate_metadata function."""

    @pytest.mark.unit
    def test_valid_metadata_passes_validation(self) -> None:
        """validate_metadata returns no errors for valid metadata with required fields."""
        from portolan_cli.metadata_yaml import validate_metadata

        # Only contact and license are required - title/description come from STAC
        metadata = {
            "contact": {
                "name": "Data Team",
                "email": "data@example.org",
            },
            "license": "CC-BY-4.0",
        }

        errors = validate_metadata(metadata)

        assert errors == []

    @pytest.mark.unit
    def test_title_is_optional(self) -> None:
        """validate_metadata does not require title (comes from STAC)."""
        from portolan_cli.metadata_yaml import validate_metadata

        metadata = {
            "contact": {"name": "Data Team", "email": "data@example.org"},
            "license": "CC-BY-4.0",
            # No title - should be fine
        }

        errors = validate_metadata(metadata)

        assert not any("title" in e.lower() for e in errors)

    @pytest.mark.unit
    def test_description_is_optional(self) -> None:
        """validate_metadata does not require description (comes from STAC)."""
        from portolan_cli.metadata_yaml import validate_metadata

        metadata = {
            "contact": {"name": "Data Team", "email": "data@example.org"},
            "license": "CC-BY-4.0",
            # No description - should be fine
        }

        errors = validate_metadata(metadata)

        assert not any("description" in e.lower() for e in errors)

    @pytest.mark.unit
    def test_missing_contact_returns_error(self) -> None:
        """validate_metadata returns error when contact is missing."""
        from portolan_cli.metadata_yaml import validate_metadata

        metadata = {
            "license": "CC-BY-4.0",
        }

        errors = validate_metadata(metadata)

        assert any("contact" in e.lower() for e in errors)

    @pytest.mark.unit
    def test_missing_contact_name_returns_error(self) -> None:
        """validate_metadata returns error when contact.name is missing."""
        from portolan_cli.metadata_yaml import validate_metadata

        metadata = {
            "contact": {"email": "data@example.org"},  # Missing name
            "license": "CC-BY-4.0",
        }

        errors = validate_metadata(metadata)

        assert any("contact.name" in e.lower() or "name" in e.lower() for e in errors)

    @pytest.mark.unit
    def test_missing_contact_email_returns_error(self) -> None:
        """validate_metadata returns error when contact.email is missing."""
        from portolan_cli.metadata_yaml import validate_metadata

        metadata = {
            "contact": {"name": "Data Team"},  # Missing email
            "license": "CC-BY-4.0",
        }

        errors = validate_metadata(metadata)

        assert any("contact.email" in e.lower() or "email" in e.lower() for e in errors)

    @pytest.mark.unit
    def test_missing_license_returns_error(self) -> None:
        """validate_metadata returns error when license is missing."""
        from portolan_cli.metadata_yaml import validate_metadata

        metadata = {
            "contact": {"name": "Data Team", "email": "data@example.org"},
        }

        errors = validate_metadata(metadata)

        assert any("license" in e.lower() for e in errors)

    @pytest.mark.unit
    def test_invalid_email_format_returns_error(self) -> None:
        """validate_metadata returns error for invalid email format."""
        from portolan_cli.metadata_yaml import validate_metadata

        metadata = {
            "contact": {"name": "Data Team", "email": "not-an-email"},
            "license": "CC-BY-4.0",
        }

        errors = validate_metadata(metadata)

        assert any("email" in e.lower() for e in errors)

    @pytest.mark.unit
    def test_invalid_spdx_license_returns_error(self) -> None:
        """validate_metadata returns error for invalid SPDX license identifier."""
        from portolan_cli.metadata_yaml import validate_metadata

        metadata = {
            "contact": {"name": "Data Team", "email": "data@example.org"},
            "license": "NOT-A-REAL-LICENSE",
        }

        errors = validate_metadata(metadata)

        assert any("license" in e.lower() or "spdx" in e.lower() for e in errors)

    @pytest.mark.unit
    def test_valid_spdx_licenses_pass(self) -> None:
        """validate_metadata accepts common SPDX license identifiers."""
        from portolan_cli.metadata_yaml import validate_metadata

        valid_licenses = ["MIT", "Apache-2.0", "CC-BY-4.0", "CC0-1.0", "GPL-3.0-only"]

        for license_id in valid_licenses:
            metadata = {
                "contact": {"name": "Data Team", "email": "data@example.org"},
                "license": license_id,
            }

            errors = validate_metadata(metadata)

            # No license-related errors
            license_errors = [e for e in errors if "license" in e.lower()]
            assert license_errors == [], f"License {license_id} should be valid"

    @pytest.mark.unit
    def test_stac_other_license_passes_with_a_license_url(self) -> None:
        """'other' is conformant alongside a link to the license text."""
        from portolan_cli.metadata_yaml import validate_metadata

        metadata = {
            "contact": {"name": "Data Team", "email": "data@example.org"},
            "license": "other",
            "license_url": "https://example.org/terms.html",
        }

        errors = validate_metadata(metadata)

        license_errors = [e for e in errors if "license" in e.lower()]
        assert license_errors == [], "STAC 1.1 'other' license should be valid"

    @pytest.mark.unit
    def test_stac_other_license_without_a_url_is_rejected(self) -> None:
        """rashid fires PTL-LIC-002 on 'other' with no license link."""
        from portolan_cli.metadata_yaml import validate_metadata

        metadata = {
            "contact": {"name": "Data Team", "email": "data@example.org"},
            "license": "other",
        }

        errors = validate_metadata(metadata)

        assert any("license_url" in e for e in errors), errors

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "license_id",
        [
            "LicenseRef-CityOfPhiladelphia",
            "LicenseRef-Proprietary-1.0",
            "LicenseRef-Internal.Use.Only",
            "LicenseRef-Custom-123",
        ],
    )
    def test_licenseref_is_rejected_and_names_the_migration(self, license_id: str) -> None:
        from portolan_cli.metadata_yaml import validate_metadata

        metadata = {
            "contact": {"name": "Data Team", "email": "data@example.org"},
            "license": license_id,
        }

        errors = validate_metadata(metadata)

        license_errors = [e for e in errors if license_id in e]
        assert len(license_errors) == 1, errors
        assert "other" in license_errors[0]

    @pytest.mark.unit
    @pytest.mark.parametrize("license_id", ["EUPL-1.2", "CC-BY-3.0", "OGL-UK-3.0", "ODbL-1.0"])
    def test_a_real_identifier_outside_the_old_subset_passes(self, license_id: str) -> None:
        """The validator accepts the real identifiers that ``check`` accepts."""
        from portolan_cli.metadata_yaml import validate_metadata

        metadata = {
            "contact": {"name": "Data Team", "email": "data@example.org"},
            "license": license_id,
        }

        errors = validate_metadata(metadata)

        license_errors = [e for e in errors if "license" in e.lower()]
        assert license_errors == [], f"{license_id} is a real SPDX identifier"

    @pytest.mark.unit
    def test_case_mismatch_names_the_official_spelling(self) -> None:
        """The message must print what rashid's PTL-LIC-001 hint prints."""
        from portolan_cli.metadata_yaml import validate_metadata

        metadata = {
            "contact": {"name": "Data Team", "email": "data@example.org"},
            "license": "cc-by-4.0",
        }

        errors = validate_metadata(metadata)

        license_errors = [e for e in errors if "cc-by-4.0" in e]
        assert len(license_errors) == 1, errors
        assert "CC-BY-4.0" in license_errors[0]

    @pytest.mark.unit
    def test_proprietary_is_named_as_deprecated(self) -> None:
        """'proprietary' was rejected as an unknown identifier, which misled."""
        from portolan_cli.metadata_yaml import validate_metadata

        metadata = {
            "contact": {"name": "Data Team", "email": "data@example.org"},
            "license": "proprietary",
        }

        errors = validate_metadata(metadata)

        assert any("deprecated" in e for e in errors), errors

    @pytest.mark.unit
    def test_the_seeded_placeholder_is_named_as_a_placeholder(self) -> None:
        """The seeded TODO reaches collection.license verbatim, so say so."""
        from portolan_cli.metadata_yaml import validate_metadata

        metadata = {
            "contact": {"name": "Data Team", "email": "data@example.org"},
            "license": "TODO: Add value",
        }

        errors = validate_metadata(metadata)

        assert any("placeholder" in e for e in errors), errors

    @pytest.mark.unit
    def test_invalid_doi_format_returns_error(self) -> None:
        """validate_metadata returns error for invalid DOI format."""
        from portolan_cli.metadata_yaml import validate_metadata

        metadata = {
            "contact": {"name": "Data Team", "email": "data@example.org"},
            "license": "CC-BY-4.0",
            "doi": "invalid-doi",  # Should be like 10.xxxx/xxxxx
        }

        errors = validate_metadata(metadata)

        assert any("doi" in e.lower() for e in errors)

    @pytest.mark.unit
    def test_valid_doi_passes(self) -> None:
        """validate_metadata accepts valid DOI formats."""
        from portolan_cli.metadata_yaml import validate_metadata

        valid_dois = [
            "10.5281/zenodo.1234567",
            "10.1000/xyz123",
            "10.1234/example.2024.01",
        ]

        for doi in valid_dois:
            metadata = {
                "contact": {"name": "Data Team", "email": "data@example.org"},
                "license": "CC-BY-4.0",
                "doi": doi,
            }

            errors = validate_metadata(metadata)

            doi_errors = [e for e in errors if "doi" in e.lower()]
            assert doi_errors == [], f"DOI {doi} should be valid"

    @pytest.mark.unit
    def test_all_optional_fields_accepted(self) -> None:
        """validate_metadata accepts all optional fields when present."""
        from portolan_cli.metadata_yaml import validate_metadata

        metadata = {
            "contact": {"name": "Data Team", "email": "data@example.org"},
            "license": "CC-BY-4.0",
            # Optional fields
            "license_url": "https://creativecommons.org/licenses/by/4.0/",
            "citation": "Data Team (2024). Census Data. DOI: 10.5281/zenodo.1234567",
            "doi": "10.5281/zenodo.1234567",
            "keywords": ["census", "demographics", "population"],
            "attribution": "Data provided by Census Bureau",
            "source_url": "https://census.gov/data",
            "processing_notes": "Aggregated from county-level data",
            "known_issues": "Coverage gaps in rural areas for 2020 data.",
        }

        errors = validate_metadata(metadata)

        assert errors == []

    @pytest.mark.unit
    def test_multiple_errors_returned(self) -> None:
        """validate_metadata returns all errors, not just the first one."""
        from portolan_cli.metadata_yaml import validate_metadata

        # Empty metadata - missing required fields
        metadata: dict[str, object] = {}

        errors = validate_metadata(metadata)

        # Should have errors for contact and license (2 required fields)
        assert len(errors) >= 2


class TestMetadataTemplate:
    """Tests for generate_metadata_template function."""

    @pytest.mark.unit
    def test_generates_yaml_string(self) -> None:
        """generate_metadata_template returns valid YAML string."""
        import yaml

        from portolan_cli.metadata_yaml import generate_metadata_template

        template = generate_metadata_template()

        # Should be parseable YAML
        parsed = yaml.safe_load(template)
        assert isinstance(parsed, dict)

    @pytest.mark.unit
    def test_template_has_required_fields(self) -> None:
        """generate_metadata_template includes required fields."""
        import yaml

        from portolan_cli.metadata_yaml import generate_metadata_template

        template = generate_metadata_template()
        parsed = yaml.safe_load(template)

        # Required fields should be present
        assert "contact" in parsed
        assert "license" in parsed

    @pytest.mark.unit
    def test_template_has_comments(self) -> None:
        """generate_metadata_template includes helpful comments."""
        from portolan_cli.metadata_yaml import generate_metadata_template

        template = generate_metadata_template()

        # Should have comments explaining fields
        assert "#" in template
        # Should mention optional fields
        assert "optional" in template.lower()

    @pytest.mark.unit
    def test_template_explains_stac_sourced_fields(self) -> None:
        """generate_metadata_template explains that title/description come from STAC."""
        from portolan_cli.metadata_yaml import generate_metadata_template

        template = generate_metadata_template()

        # Should mention that title/description come from STAC
        assert "stac" in template.lower() or "catalog" in template.lower()


class TestLoadAndValidate:
    """Tests for load_and_validate_metadata function."""

    @pytest.mark.unit
    def test_loads_and_validates_from_path(self, tmp_path: Path) -> None:
        """load_and_validate_metadata loads YAML from path and validates."""
        from portolan_cli.metadata_yaml import load_and_validate_metadata

        # Create catalog structure
        catalog_root = tmp_path / "catalog"
        catalog_root.mkdir()
        (catalog_root / ".portolan").mkdir()
        (catalog_root / ".portolan" / "metadata.yaml").write_text(
            "contact:\n  name: Data Team\n  email: data@example.org\nlicense: CC-BY-4.0\n"
        )

        metadata, errors = load_and_validate_metadata(
            path=catalog_root,
            catalog_root=catalog_root,
        )

        assert metadata["contact"]["name"] == "Data Team"
        assert errors == []

    @pytest.mark.unit
    def test_returns_errors_for_invalid_metadata(self, tmp_path: Path) -> None:
        """load_and_validate_metadata returns validation errors."""
        from portolan_cli.metadata_yaml import load_and_validate_metadata

        catalog_root = tmp_path / "catalog"
        catalog_root.mkdir()
        (catalog_root / ".portolan").mkdir()
        (catalog_root / ".portolan" / "metadata.yaml").write_text(
            "citation: Some citation\n"  # Missing required fields
        )

        _metadata, errors = load_and_validate_metadata(
            path=catalog_root,
            catalog_root=catalog_root,
        )

        assert len(errors) > 0
        assert any("contact" in e.lower() or "license" in e.lower() for e in errors)

    @pytest.mark.unit
    def test_uses_hierarchical_merge(self, tmp_path: Path) -> None:
        """load_and_validate_metadata merges metadata from hierarchy."""
        from portolan_cli.metadata_yaml import load_and_validate_metadata

        # Setup hierarchy
        catalog_root = tmp_path / "catalog"
        catalog_root.mkdir()
        (catalog_root / ".portolan").mkdir()
        (catalog_root / ".portolan" / "metadata.yaml").write_text(
            "contact:\n  name: Default Contact\n  email: default@example.org\nlicense: CC-BY-4.0\n"
        )

        collection = catalog_root / "demographics"
        collection.mkdir()
        (collection / ".portolan").mkdir()
        (collection / ".portolan" / "metadata.yaml").write_text(
            "contact:\n  email: demographics@example.org\n"  # Override only email
        )

        metadata, errors = load_and_validate_metadata(
            path=collection,
            catalog_root=catalog_root,
        )

        # Should merge correctly
        assert metadata["contact"]["name"] == "Default Contact"  # Inherited
        assert metadata["contact"]["email"] == "demographics@example.org"  # Overridden
        assert errors == []

    @pytest.mark.unit
    def test_returns_empty_metadata_when_no_files(self, tmp_path: Path) -> None:
        """load_and_validate_metadata returns empty dict when no metadata.yaml exists."""
        from portolan_cli.metadata_yaml import load_and_validate_metadata

        catalog_root = tmp_path / "catalog"
        catalog_root.mkdir()

        metadata, errors = load_and_validate_metadata(
            path=catalog_root,
            catalog_root=catalog_root,
        )

        assert metadata == {}
        # Should still report missing required fields
        assert len(errors) > 0


class TestQuickStartWindow:
    """``quick_start.bbox`` sets the window of the raster examples."""

    @pytest.mark.unit
    @pytest.mark.parametrize("value", [None, {}, {"bbox": [103.6, 12.4, 104.6, 13.2]}])
    def test_valid(self, value: object) -> None:
        from portolan_core.collection_facts import quick_start_errors

        assert quick_start_errors({"quick_start": value}) == []

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("value", "message"),
        [
            ("x", "Field 'quick_start' must be a mapping"),
            (
                {"bbox": [1, 2, 3]},
                "Field 'quick_start.bbox' must be four numbers: [west, south, east, north]",
            ),
            (
                {"bbox": [1, 2, "3", 4]},
                "Field 'quick_start.bbox' must be four numbers: [west, south, east, north]",
            ),
            (
                {"bbox": [3, 2, 1, 4]},
                "Field 'quick_start.bbox' must be [west, south, east, north] in WGS 84 degrees",
            ),
            (
                {"bbox": [500000, 2, 500001, 4]},
                "Field 'quick_start.bbox' must be [west, south, east, north] in WGS 84 degrees",
            ),
        ],
    )
    def test_invalid_is_reported_and_leaves_the_default_window(
        self, value: object, message: str
    ) -> None:
        from portolan_cli.metadata_yaml import validate_metadata
        from portolan_core.collection_facts import quick_start_window

        metadata = {
            "contact": {"name": "A", "email": "a@b.org"},
            "license": "MIT",
            "quick_start": value,
        }

        [error] = validate_metadata(metadata)
        assert error == message
        assert quick_start_window(metadata) is None
