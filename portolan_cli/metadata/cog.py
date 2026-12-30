"""COG (Cloud-Optimized GeoTIFF) metadata extraction."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, overload

import rasterio

from portolan_core.models.schema import BandSchema, SchemaModel, nodata_to_json
from portolan_core.trace import count

if TYPE_CHECKING:
    from pathlib import Path


@dataclass
class COGMetadata:
    """Metadata extracted from a COG file. ``transform`` is in ``proj:transform`` order."""

    bbox: tuple[float, float, float, float]
    crs: str | None
    width: int
    height: int
    band_count: int
    dtype: str
    nodata: float | None
    resolution: tuple[float, float]
    nodatavals: tuple[float | None, ...] | None = None
    transform: tuple[float, float, float, float, float, float] | None = None

    def to_dict(self) -> dict[str, Any]:
        """Convert to JSON-serializable dict."""
        result: dict[str, Any] = {
            "bbox": list(self.bbox),
            "crs": self.crs,
            "width": self.width,
            "height": self.height,
            "band_count": self.band_count,
            "dtype": self.dtype,
            "nodata": nodata_to_json(self.nodata),
            "resolution": list(self.resolution),
        }
        if self.nodatavals is not None:
            # Convert tuple to list, preserving None values
            result["nodatavals"] = [nodata_to_json(value) for value in self.nodatavals]
        if self.transform is not None:
            result["transform"] = list(self.transform)
        return result

    def to_stac_properties(self) -> dict[str, Any]:
        """Convert to STAC Item properties format (STAC v1.1.0 unified bands)."""
        # Build unified bands array (STAC v1.1.0)
        bands: list[dict[str, Any]] = []
        for i in range(self.band_count):
            band: dict[str, Any] = {
                "name": f"band_{i + 1}",
                "data_type": self.dtype,
            }
            # Per-band nodata (preferred)
            if self.nodatavals is not None and i < len(self.nodatavals):
                if self.nodatavals[i] is not None:
                    band["nodata"] = nodata_to_json(self.nodatavals[i])
            elif self.nodata is not None:
                # Fall back to uniform nodata
                band["nodata"] = nodata_to_json(self.nodata)
            bands.append(band)

        props: dict[str, Any] = {"bands": bands}

        # Add raster:spatial_resolution (average of x and y resolution)
        if self.resolution:
            x_res, y_res = self.resolution
            props["raster:spatial_resolution"] = (x_res + y_res) / 2

        return props


def extract_cog_metadata(path: Path) -> COGMetadata:
    """Extract metadata from a COG file.

    Uses rasterio to read file metadata without loading pixel data.

    Args:
        path: Path to COG file.

    Returns:
        COGMetadata with extracted information.

    Raises:
        FileNotFoundError: If file doesn't exist.
        rasterio.errors.RasterioIOError: If file is not valid raster.
    """
    if not path.exists():
        raise FileNotFoundError(f"File not found: {path}")

    count("raster.opens")
    with rasterio.open(path) as src:
        return cog_metadata_of(src)


def cog_metadata_of(src: Any) -> COGMetadata:
    """Read the COG metadata from an open dataset.

    A caller that has the COG open for another reason reads it once.
    """
    # Extract CRS
    crs = None
    if src.crs:
        epsg = src.crs.to_epsg()
        crs = f"EPSG:{epsg}" if epsg else src.crs.to_wkt()

    # Extract bbox from bounds
    # A south-up raster has its bottom above its top, so sort each axis.
    left, bottom, right, top = src.bounds
    bbox = (min(left, right), min(bottom, top), max(left, right), max(bottom, top))

    # The length of each pixel side, which a rotation keeps.
    a, b, c, d, e, f = tuple(src.transform)[:6]
    resolution = (math.hypot(a, d), math.hypot(b, e))

    # Extract per-band nodata values
    # src.nodatavals returns a tuple with one value per band
    nodatavals = src.nodatavals or None

    return COGMetadata(
        bbox=bbox,
        crs=crs,
        width=src.width,
        height=src.height,
        band_count=src.count,
        dtype=str(src.dtypes[0]),
        nodata=src.nodata,  # Keep for backward compatibility
        resolution=resolution,
        nodatavals=nodatavals,
        transform=(a, b, c, d, e, f),
    )


# Overloaded signatures for extract_schema_from_cog
@overload
def extract_schema_from_cog(
    path: Path,
    *,
    return_warnings: Literal[False] = False,
) -> SchemaModel: ...


@overload
def extract_schema_from_cog(
    path: Path,
    *,
    return_warnings: Literal[True],
) -> tuple[SchemaModel, list[str]]: ...


def extract_schema_from_cog(
    path: Path,
    *,
    return_warnings: bool = False,
) -> SchemaModel | tuple[SchemaModel, list[str]]:
    """Extract SchemaModel from a COG file."""
    if not path.exists():
        raise FileNotFoundError(f"File not found: {path}")

    warnings: list[str] = []
    crs_value: str | None = None

    count("raster.opens")
    with rasterio.open(path) as src:
        # Extract CRS as schema-level spatial metadata
        if src.crs:
            epsg = src.crs.to_epsg()
            crs_value = f"EPSG:{epsg}" if epsg else src.crs.to_wkt()
        else:
            warnings.append("Raster has no CRS defined. Consider adding CRS metadata.")

        # Get per-band nodata values (fallback to uniform nodata if not available)
        nodatavals = src.nodatavals or None

        # Build BandSchema for each band
        bands: list[BandSchema] = []
        for i in range(1, src.count + 1):
            # Get band description if available
            description = src.descriptions[i - 1] if src.descriptions else None

            # Use per-band nodata if available, otherwise fall back to uniform nodata
            if nodatavals is not None and len(nodatavals) >= i:
                band_nodata = nodatavals[i - 1]
            else:
                band_nodata = src.nodata

            band = BandSchema(
                name=f"band_{i}",
                data_type=str(src.dtypes[i - 1]),
                nodata=band_nodata,
                description=description,
            )
            bands.append(band)

    # For COG, we store bands as "columns" in the schema
    # BandSchema is now properly typed in SchemaModel.columns union
    schema = SchemaModel(
        schema_version="1.0.0",
        format="cog",
        columns=list(bands),
        crs=crs_value,
    )

    if return_warnings:
        return schema, warnings
    return schema
