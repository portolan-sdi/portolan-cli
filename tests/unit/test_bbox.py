"""Unit tests for bbox validation utilities."""

from __future__ import annotations

from typing import ClassVar

import pytest
from hypothesis import assume, example, given
from hypothesis import strategies as st
from shapely.geometry import shape

from portolan_cli.stac import create_item
from portolan_core.bbox import (
    BboxValidationResult,
    bbox_geometry,
    compute_bbox_union,
    filter_valid_bboxes,
    is_antimeridian_crossing,
    is_valid_bbox,
    normalize_antimeridian_bbox,
    to_2d_bbox,
)

pytestmark = pytest.mark.unit


class TestTo2dBbox:
    """Tests for to_2d_bbox: reducing STAC 3D bboxes to 2D."""

    def test_2d_bbox_returned_unchanged(self) -> None:
        """A 4-element bbox is already 2D and returned as-is."""
        assert to_2d_bbox([-74.0, 40.0, -73.0, 41.0]) == [-74.0, 40.0, -73.0, 41.0]

    def test_3d_bbox_keeps_indices_0_1_3_4(self) -> None:
        """A 6-element bbox [w, s, min_z, e, n, max_z] reduces to [w, s, e, n]."""
        # min_z=100, max_z=500 must be dropped; a naive bbox[:4] would keep
        # min_z (index 2) as east and drop north (index 4).
        assert to_2d_bbox([-74.0, 40.0, 100.0, -73.0, 41.0, 500.0]) == [
            -74.0,
            40.0,
            -73.0,
            41.0,
        ]

    def test_3d_reduction_differs_from_naive_slice(self) -> None:
        """The correct reduction must not equal the buggy bbox[:4] slice."""
        bbox = [-74.0, 40.0, 100.0, -73.0, 41.0, 500.0]
        assert to_2d_bbox(bbox) != bbox[:4]

    def test_returns_new_list(self) -> None:
        """The result is a fresh list, not an alias of the input."""
        src = [-74.0, 40.0, -73.0, 41.0]
        assert to_2d_bbox(src) is not src


class TestIsValidBbox:
    """Tests for is_valid_bbox function."""

    def test_valid_bbox_returns_true(self) -> None:
        """Standard WGS84 bbox should be valid."""
        assert is_valid_bbox([-74.0, 40.0, -73.0, 41.0]) is True

    def test_global_bbox_valid(self) -> None:
        """Global extent bbox should be valid."""
        assert is_valid_bbox([-180.0, -90.0, 180.0, 90.0]) is True

    def test_inf_west_invalid(self) -> None:
        """Infinity in west coordinate should be invalid."""
        assert is_valid_bbox([float("inf"), 40.0, -73.0, 41.0]) is False
        assert is_valid_bbox([float("-inf"), 40.0, -73.0, 41.0]) is False

    def test_inf_south_invalid(self) -> None:
        """Infinity in south coordinate should be invalid."""
        assert is_valid_bbox([-74.0, float("inf"), -73.0, 41.0]) is False

    def test_inf_east_invalid(self) -> None:
        """Infinity in east coordinate should be invalid."""
        assert is_valid_bbox([-74.0, 40.0, float("inf"), 41.0]) is False

    def test_inf_north_invalid(self) -> None:
        """Infinity in north coordinate should be invalid."""
        assert is_valid_bbox([-74.0, 40.0, -73.0, float("inf")]) is False

    def test_nan_invalid(self) -> None:
        """NaN in any coordinate should be invalid."""
        assert is_valid_bbox([float("nan"), 40.0, -73.0, 41.0]) is False
        assert is_valid_bbox([-74.0, float("nan"), -73.0, 41.0]) is False
        assert is_valid_bbox([-74.0, 40.0, float("nan"), 41.0]) is False
        assert is_valid_bbox([-74.0, 40.0, -73.0, float("nan")]) is False

    def test_sentinel_inf_value_invalid(self) -> None:
        """The specific sentinel value from IGN Argentina should be invalid."""
        sentinel = -1.79e308
        assert is_valid_bbox([sentinel, sentinel, 180.0, 66.55]) is False

    def test_longitude_out_of_range_invalid(self) -> None:
        """Longitude outside [-180, 180] should be invalid."""
        assert is_valid_bbox([-181.0, 40.0, -73.0, 41.0]) is False
        assert is_valid_bbox([-74.0, 40.0, 181.0, 41.0]) is False

    def test_latitude_out_of_range_invalid(self) -> None:
        """Latitude outside [-90, 90] should be invalid."""
        assert is_valid_bbox([-74.0, -91.0, -73.0, 41.0]) is False
        assert is_valid_bbox([-74.0, 40.0, -73.0, 91.0]) is False

    def test_south_greater_than_north_invalid(self) -> None:
        """South > north should be invalid."""
        assert is_valid_bbox([-74.0, 50.0, -73.0, 40.0]) is False

    def test_antimeridian_crossing_valid(self) -> None:
        """Antimeridian crossing bbox (west > east) should be valid per RFC 7946."""
        # Fiji-style bbox crossing the antimeridian
        assert is_valid_bbox([177.0, -20.0, -175.0, -15.0]) is True

    def test_wrong_length_invalid(self) -> None:
        """Bbox with wrong number of elements should be invalid."""
        assert is_valid_bbox([-74.0, 40.0, -73.0]) is False  # 3 elements
        assert is_valid_bbox([-74.0, 40.0, -73.0, 41.0, 0.0]) is False  # 5 elements

    def test_6d_bbox_valid(self) -> None:
        # west=-74, south=40, min_z=0, east=-73, north=41, max_z=100
        assert is_valid_bbox([-74.0, 40.0, 0.0, -73.0, 41.0, 100.0]) is True

    def test_6d_bbox_range_check_uses_correct_indices(self) -> None:
        # west=-74, south=40, min_z=0, east=190 (invalid), north=41, max_z=100
        assert is_valid_bbox([-74.0, 40.0, 0.0, 190.0, 41.0, 100.0]) is False

    def test_6d_bbox_south_gt_north_invalid(self) -> None:
        assert is_valid_bbox([-74.0, 40.0, -73.0, 41.0, 0.0, 100.0]) is False

    def test_6d_bbox_with_invalid_2d_components(self) -> None:
        """6D bbox with invalid 2D components should be invalid."""
        assert is_valid_bbox([float("inf"), 40.0, 0.0, -73.0, 41.0, 100.0]) is False


class TestIsAntimeridianCrossing:
    """Tests for antimeridian crossing detection."""

    def test_normal_bbox_not_crossing(self) -> None:
        """Standard bbox should not be detected as crossing."""
        assert is_antimeridian_crossing([-74.0, 40.0, -73.0, 41.0]) is False

    def test_fiji_bbox_crossing(self) -> None:
        """Fiji-style bbox should be detected as crossing."""
        assert is_antimeridian_crossing([177.0, -20.0, -175.0, -15.0]) is True

    def test_russia_bbox_crossing(self) -> None:
        """Russia far-east bbox crossing antimeridian."""
        assert is_antimeridian_crossing([160.0, 50.0, -170.0, 70.0]) is True

    def test_exactly_at_antimeridian_not_crossing(self) -> None:
        """Bbox ending exactly at 180 should not be crossing."""
        assert is_antimeridian_crossing([170.0, -20.0, 180.0, -15.0]) is False

    def test_exactly_at_negative_antimeridian_not_crossing(self) -> None:
        """Bbox starting exactly at -180 should not be crossing."""
        assert is_antimeridian_crossing([-180.0, -20.0, -170.0, -15.0]) is False


class TestNormalizeAntimeridianBbox:
    """Tests for splitting antimeridian-crossing bboxes."""

    def test_normal_bbox_returns_single(self) -> None:
        """Non-crossing bbox should return single bbox in list."""
        result = normalize_antimeridian_bbox([-74.0, 40.0, -73.0, 41.0])
        assert result == [[-74.0, 40.0, -73.0, 41.0]]

    def test_crossing_bbox_returns_two(self) -> None:
        """Crossing bbox should be split into two bboxes."""
        result = normalize_antimeridian_bbox([177.0, -20.0, -175.0, -15.0])
        assert len(result) == 2
        # Western part: from west to 180
        assert result[0] == [177.0, -20.0, 180.0, -15.0]
        # Eastern part: from -180 to east
        assert result[1] == [-180.0, -20.0, -175.0, -15.0]

    def test_russia_crossing_split(self) -> None:
        """Russia crossing should split correctly."""
        result = normalize_antimeridian_bbox([160.0, 50.0, -170.0, 70.0])
        assert len(result) == 2
        assert result[0] == [160.0, 50.0, 180.0, 70.0]
        assert result[1] == [-180.0, 50.0, -170.0, 70.0]


class TestFilterValidBboxes:
    """Tests for filtering bbox lists."""

    def test_all_valid_returns_all(self) -> None:
        """All valid bboxes should be returned."""
        bboxes = [
            [-74.0, 40.0, -73.0, 41.0],
            [-122.0, 37.0, -121.0, 38.0],
        ]
        result = filter_valid_bboxes(bboxes)
        assert result.valid == bboxes
        assert result.invalid == []

    def test_filters_out_inf(self) -> None:
        """Should filter out bboxes with inf."""
        bboxes = [
            [-74.0, 40.0, -73.0, 41.0],
            [float("-inf"), float("-inf"), 180.0, 66.55],  # IGN Argentina poison
        ]
        result = filter_valid_bboxes(bboxes)
        assert len(result.valid) == 1
        assert result.valid[0] == [-74.0, 40.0, -73.0, 41.0]
        assert len(result.invalid) == 1

    def test_filters_out_nan(self) -> None:
        """Should filter out bboxes with NaN."""
        bboxes = [
            [-74.0, 40.0, -73.0, 41.0],
            [float("nan"), 40.0, -73.0, 41.0],
        ]
        result = filter_valid_bboxes(bboxes)
        assert len(result.valid) == 1
        assert len(result.invalid) == 1

    def test_empty_list_returns_empty(self) -> None:
        """Empty list should return empty results."""
        result = filter_valid_bboxes([])
        assert result.valid == []
        assert result.invalid == []

    def test_all_invalid_returns_empty_valid(self) -> None:
        """All invalid bboxes should return empty valid list."""
        bboxes = [
            [float("inf"), 40.0, -73.0, 41.0],
            [float("nan"), 40.0, -73.0, 41.0],
        ]
        result = filter_valid_bboxes(bboxes)
        assert result.valid == []
        assert len(result.invalid) == 2

    def test_preserves_antimeridian_crossing(self) -> None:
        """Antimeridian crossing bboxes should be preserved as valid."""
        bboxes = [
            [177.0, -20.0, -175.0, -15.0],  # Fiji
        ]
        result = filter_valid_bboxes(bboxes)
        assert len(result.valid) == 1

    def test_invalid_reasons_captured(self) -> None:
        """Invalid bboxes should have reasons captured."""
        bboxes = [
            [float("inf"), 40.0, -73.0, 41.0],
        ]
        result = filter_valid_bboxes(bboxes)
        assert len(result.invalid) == 1
        _bbox, reason = result.invalid[0]
        assert "inf" in reason.lower() or "finite" in reason.lower()


class TestComputeBboxUnion:
    """Tests for computing bbox union with validation."""

    def test_single_bbox_returns_same(self) -> None:
        """Single bbox should return itself."""
        result = compute_bbox_union([[-74.0, 40.0, -73.0, 41.0]])
        assert result.bbox == [-74.0, 40.0, -73.0, 41.0]
        assert result.bboxes == [[-74.0, 40.0, -73.0, 41.0]]

    def test_two_bboxes_union(self) -> None:
        """Two non-overlapping bboxes should union correctly."""
        bboxes = [
            [-74.0, 40.0, -73.0, 41.0],  # NYC area
            [-122.5, 37.5, -122.0, 38.0],  # SF area
        ]
        result = compute_bbox_union(bboxes)
        assert result.bbox == [-122.5, 37.5, -73.0, 41.0]

    def test_filters_invalid_before_union(self) -> None:
        """Invalid bboxes should be filtered before computing union."""
        bboxes = [
            [-74.0, 40.0, -73.0, 41.0],
            [float("-inf"), float("-inf"), 180.0, 66.55],  # Poison
            [-122.5, 37.5, -122.0, 38.0],
        ]
        result = compute_bbox_union(bboxes)
        # Should only union the two valid bboxes
        assert result.bbox == [-122.5, 37.5, -73.0, 41.0]
        assert len(result.skipped) == 1

    def test_all_invalid_returns_none(self) -> None:
        """All invalid bboxes should return None."""
        bboxes = [
            [float("inf"), 40.0, -73.0, 41.0],
            [float("nan"), 40.0, -73.0, 41.0],
        ]
        result = compute_bbox_union(bboxes)
        assert result.bbox is None
        assert len(result.skipped) == 2

    def test_empty_list_returns_none(self) -> None:
        """Empty list should return None."""
        result = compute_bbox_union([])
        assert result.bbox is None

    def test_3d_bboxes_union_uses_2d_extent(self) -> None:
        bboxes = [
            [-74.0, 40.0, 0.0, -73.0, 41.0, 100.0],  # NYC, elevation 0..100
            [-122.5, 37.5, 0.0, -122.0, 38.0, 100.0],  # SF, elevation 0..100
        ]
        result = compute_bbox_union(bboxes)
        assert result.bbox == [-122.5, 37.5, -73.0, 41.0]

    @pytest.mark.parametrize(
        ("bboxes", "expected"),
        [
            # NYC and a Fiji box that crosses 180.
            (
                [[-74.0, 40.0, -73.0, 41.0], [177.0, -20.0, -175.0, -15.0]],
                [
                    [-180.0, -20.0, 180.0, 41.0],
                    [-180.0, -20.0, -73.0, 41.0],
                    [177.0, -20.0, 180.0, -15.0],
                ],
            ),
            # Two crossing boxes: Fiji and the Russian far east.
            (
                [[177.0, -20.0, -175.0, -15.0], [160.0, 50.0, -170.0, 70.0]],
                [
                    [-180.0, -20.0, 180.0, 70.0],
                    [-180.0, -20.0, -170.0, 70.0],
                    [160.0, -20.0, 180.0, 70.0],
                ],
            ),
            # A normal box joins the hemisphere it lies in.
            (
                [
                    [-74.0, 40.0, -73.0, 41.0],
                    [150.0, 30.0, 160.0, 40.0],
                    [177.0, -20.0, -175.0, -15.0],
                ],
                [
                    [-180.0, -20.0, 180.0, 41.0],
                    [-180.0, -20.0, -73.0, 41.0],
                    [150.0, -20.0, 180.0, 40.0],
                ],
            ),
        ],
    )
    def test_a_crossing_union_is_the_envelope_then_the_parts(
        self, bboxes: list[list[float]], expected: list[list[float]]
    ) -> None:
        assert compute_bbox_union(bboxes).bboxes == expected

    def test_us_counties_extent_is_never_two_bboxes(self) -> None:
        crossing = [172.4616709015344, 17.884812999999998, -65.22111000000001, 71.3525606439998]
        result = compute_bbox_union([crossing])
        assert result.bboxes == [
            [-180.0, 17.884812999999998, 180.0, 71.3525606439998],
            [-180.0, 17.884812999999998, -65.22111000000001, 71.3525606439998],
            [172.4616709015344, 17.884812999999998, 180.0, 71.3525606439998],
        ]
        assert result.bbox == [-180.0, 17.884812999999998, 180.0, 71.3525606439998]

    @pytest.mark.parametrize(
        ("part", "western", "eastern"),
        [
            # Spans 0, so it joins both hemispheres.
            ([-10.0, 0.0, 10.0, 5.0], [-180.0, 0.0, 10.0, 5.0], [-10.0, 0.0, 180.0, 5.0]),
            # Starts on 0: eastern only.
            ([0.0, 0.0, 10.0, 5.0], [-180.0, 0.0, -170.0, 5.0], [0.0, 0.0, 180.0, 5.0]),
            # Ends on 0: western only.
            ([-10.0, 0.0, 0.0, 5.0], [-180.0, 0.0, 0.0, 5.0], [170.0, 0.0, 180.0, 5.0]),
            # East of 0 and narrower than one degree: eastern only.
            ([0.2, 0.0, 0.8, 5.0], [-180.0, 0.0, -170.0, 5.0], [0.2, 0.0, 180.0, 5.0]),
            ([0.5, 0.0, 2.0, 5.0], [-180.0, 0.0, -170.0, 5.0], [0.5, 0.0, 180.0, 5.0]),
        ],
    )
    def test_a_part_near_the_prime_meridian_joins_the_right_hemisphere(
        self, part: list[float], western: list[float], eastern: list[float]
    ) -> None:
        result = compute_bbox_union([[170.0, 0.0, -170.0, 5.0], part])
        assert result.bboxes == [[-180.0, 0.0, 180.0, 5.0], western, eastern]

    def test_hemispheres_that_meet_give_one_bbox(self) -> None:
        """Equal hemisphere unions collapse, and STAC never gets two bboxes."""
        result = compute_bbox_union([[170.0, 0.0, -170.0, 5.0], [-180.0, 0.0, 180.0, 5.0]])
        assert result.bboxes == [[-180.0, 0.0, 180.0, 5.0]]

    def test_a_crossing_union_reports_the_skipped_bbox(self) -> None:
        result = compute_bbox_union([[170.0, 0.0, -170.0, 5.0], [float("nan"), 0.0, 1.0, 1.0]])
        assert [reason for _, reason in result.skipped] == ["west is NaN"]

    def test_no_valid_bbox_has_no_extent(self) -> None:
        """No valid input gives no extent, never a whole-world default."""
        result = compute_bbox_union([[float("nan"), 0.0, 1.0, 1.0]])
        assert result.bboxes is None


class TestIsValidBboxBounds:
    """Each WGS84 bound is inclusive, and each check stands on its own."""

    UTM: ClassVar[list[float]] = [500000.0, 4000000.0, 600000.0, 4100000.0]

    def test_wgs84_ranges_apply_by_default(self) -> None:
        assert is_valid_bbox(self.UTM) is False

    def test_projected_bbox_is_valid_without_the_wgs84_ranges(self) -> None:
        assert is_valid_bbox(self.UTM, wgs84_only=False) is True

    @pytest.mark.parametrize(
        "bbox",
        [
            [180.0, 0.0, 180.0, 1.0],  # west on the eastern bound
            [-180.0, 0.0, -180.0, 1.0],  # east on the western bound
            [0.0, 90.0, 1.0, 90.0],  # south on the northern bound, south == north
            [0.0, -90.0, 1.0, -90.0],  # north on the southern bound
        ],
    )
    def test_a_coordinate_on_a_bound_is_valid(self, bbox: list[float]) -> None:
        assert is_valid_bbox(bbox) is True


class TestBboxValidationResult:
    """Tests for BboxValidationResult dataclass."""

    def test_has_valid_true_when_valid_present(self) -> None:
        """has_valid should be True when valid bboxes exist."""
        result = BboxValidationResult(
            valid=[[-74.0, 40.0, -73.0, 41.0]],
            invalid=[],
        )
        assert result.has_valid is True

    def test_has_valid_false_when_empty(self) -> None:
        """has_valid should be False when no valid bboxes."""
        result = BboxValidationResult(valid=[], invalid=[])
        assert result.has_valid is False


class TestWgs84EdgeTolerance:
    """A coordinate that rounds past a bound is the bound."""

    def test_rounded_longitude_is_valid(self) -> None:
        from portolan_core.bbox import is_valid_bbox

        assert is_valid_bbox([-180.0, -90.0, 180.00000000000006, 83.64513000000001])

    def test_rounded_longitude_has_no_validation_reason(self) -> None:
        from portolan_core.bbox import get_bbox_validation_reason

        assert get_bbox_validation_reason([-180.0, -90.0, 180.00000000000006, 83.6]) is None

    def test_a_degree_past_the_bound_is_still_invalid(self) -> None:
        from portolan_core.bbox import get_bbox_validation_reason, is_valid_bbox

        assert not is_valid_bbox([-180.0, -90.0, 181.0, 83.6])
        assert get_bbox_validation_reason([-180.0, -90.0, 181.0, 83.6]) is not None

    def test_filter_keeps_the_snapped_value(self) -> None:
        """The filter validates the snapped bbox, so it must keep the snapped one."""
        from portolan_core.bbox import filter_valid_bboxes

        result = filter_valid_bboxes([[-180.0, -90.0, 180.00000000000006, 83.6]])

        assert result.valid == [[-180.0, -90.0, 180.0, 83.6]]

    def test_union_emits_the_bound_not_the_raw_value(self) -> None:
        """An unsnapped value reached the collection extent through the union."""
        from portolan_core.bbox import compute_bbox_union

        result = compute_bbox_union(
            [[-180.0, -90.0, 180.00000000000006, 83.6], [10.0, 10.0, 20.0, 20.0]]
        )

        assert result.bbox == [-180.0, -90.0, 180.0, 83.6]

    def test_a_stored_extent_past_the_bound_is_repairable(self) -> None:
        """check --fix skipped the extent, because the raw value validated."""
        from portolan_cli.validation.fixers import _looks_valid

        assert not _looks_valid([-180.0, -90.0, 180.00000000000006, 83.6])
        assert _looks_valid([-180.0, -90.0, 180.0, 83.6])

    def test_snap_returns_the_bound(self) -> None:
        from portolan_core.bbox import snap_to_wgs84_range

        assert snap_to_wgs84_range([-180.0, -90.0, 180.00000000000006, 90.0000000000001]) == [
            -180.0,
            -90.0,
            180.0,
            90.0,
        ]

    def test_snap_leaves_an_interior_coordinate_alone(self) -> None:
        from portolan_core.bbox import snap_to_wgs84_range

        assert snap_to_wgs84_range([-7.33, 38.04, -4.70, 40.49]) == [-7.33, 38.04, -4.70, 40.49]

    def test_snap_leaves_a_real_out_of_range_coordinate_alone(self) -> None:
        from portolan_core.bbox import snap_to_wgs84_range

        assert snap_to_wgs84_range([-180.0, -90.0, 181.0, 83.6]) == [-180.0, -90.0, 181.0, 83.6]


@given(
    west=st.floats(0.1, 179.9),
    east=st.floats(-180.0, -0.1),
    south=st.floats(-90.0, 0.0),
    north=st.floats(1.0, 90.0),
)
@example(west=177.0, east=-175.0, south=-20.0, north=1.0)
@example(west=177.0, east=-180.0, south=-20.0, north=1.0)
def test_a_crossing_geometry_covers_the_bbox_and_no_more(
    west: float, east: float, south: float, north: float
) -> None:
    geometry = shape(bbox_geometry([west, south, east, north]))

    assert geometry.is_valid
    assert geometry.bounds[0] >= -180.0
    assert geometry.bounds[2] <= 180.0
    width = east - west + 360.0
    assert geometry.area == pytest.approx(width * (north - south), abs=1e-6)


@given(
    west=st.floats(-180.0, 180.0),
    east=st.floats(-180.0, 180.0),
    south=st.floats(-90.0, 0.0),
    north=st.floats(1.0, 90.0),
)
@example(west=10.0, east=20.0, south=0.0, north=10.0)
def test_each_ring_of_an_item_is_counterclockwise(
    west: float, east: float, south: float, north: float
) -> None:
    assume(abs(west - east) > 1e-3)

    item = create_item(item_id="a", bbox=[west, south, east, north])
    geometry = shape(item.geometry or {})

    parts = getattr(geometry, "geoms", [geometry])
    assert all(part.exterior.is_ccw for part in parts if part.area > 1e-6)
