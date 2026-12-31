"""One geometry type is a scalar, and several are a sorted list under the plural key."""

from __future__ import annotations

import pytest
from hypothesis import example, given
from hypothesis import strategies as st

from portolan_cli.metadata.geoparquet import geometry_type_properties
from portolan_cli.stac import summarize_properties

pytestmark = pytest.mark.unit

GEOMETRY_TYPES = ["Point", "LineString", "Polygon", "MultiPolygon", "Point Z"]


@given(st.lists(st.sampled_from(GEOMETRY_TYPES)))
@example(["Polygon", "MultiPolygon", "Polygon"])
def test_the_key_tells_one_geometry_type_from_several(types: list[str]) -> None:
    props = geometry_type_properties(types)

    names = sorted(set(types))
    if len(names) > 1:
        assert props == {"geoparquet:geometry_types": names}
    else:
        assert props == ({"geoparquet:geometry_type": names[0]} if names else {})


def test_a_summary_reads_a_list_under_the_singular_key() -> None:
    """Catalogs published before the plural key hold the list under the singular one."""
    summaries = summarize_properties(
        [
            {"geoparquet:geometry_type": ["Polygon", "MultiPolygon"]},
            {"geoparquet:geometry_types": ["MultiPolygon", "Polygon"]},
            {"geoparquet:geometry_type": "Point"},
            {"geoparquet:geometry_type": ["Point"]},
        ]
    )

    assert summaries["geoparquet:geometry_type"] == ["Point"]
    assert sorted(summaries["geoparquet:geometry_types"]) == ["MultiPolygon", "Polygon"]
