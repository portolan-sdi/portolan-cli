"""The generated quick starts run as written, on disk and over HTTP."""

from __future__ import annotations

import io
import json
import re
import shutil
import subprocess
import sys
import threading
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import TYPE_CHECKING, Any, BinaryIO

import numpy as np
import pytest

from portolan_cli.readme import generate_readmes

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = pytest.mark.integration

COG = "image/tiff; application=geotiff; profile=cloud-optimized"
PARQUET = "application/vnd.apache.parquet"
PIXELS = 4096
WEST, NORTH, DEGREES = 100.0, 20.0, 10.0


class RangeServer(ThreadingHTTPServer):
    """Serve a directory with byte ranges, and count the bytes that leave it."""

    sent = 0


class _Handler(SimpleHTTPRequestHandler):
    server: RangeServer

    def log_message(self, *_args: object) -> None:
        """Stay quiet."""

    def send_head(self) -> io.BytesIO | BinaryIO | None:
        path = Path(self.translate_path(self.path))
        wanted = re.fullmatch(r"bytes=(\d+)-(\d*)", self.headers.get("Range") or "")
        if wanted is None or not path.is_file():
            if self.command == "GET" and path.is_file():
                self.server.sent += path.stat().st_size
            return super().send_head()
        body = path.read_bytes()
        first, last = int(wanted[1]), int(wanted[2] or len(body) - 1)
        part = body[first : last + 1]
        self.send_response(206)
        self.send_header("Content-Range", f"bytes {first}-{first + len(part) - 1}/{len(body)}")
        self.send_header("Content-Length", str(len(part)))
        self.end_headers()
        self.server.sent += len(part)
        return io.BytesIO(part)

    def end_headers(self) -> None:
        self.send_header("Accept-Ranges", "bytes")
        super().end_headers()


@pytest.fixture
def root(tmp_path: Path) -> Path:
    root = tmp_path / "published"
    (root / ".portolan").mkdir(parents=True)
    (root / ".portolan" / "config.yaml").write_text("version: 1\n", encoding="utf-8")
    (root / "catalog.json").write_text(json.dumps({"type": "Catalog", "id": "c", "links": []}))
    return root


@pytest.fixture
def server(root: Path) -> Iterator[RangeServer]:
    def handler(*args: Any) -> _Handler:
        return _Handler(*args, directory=str(root))

    with RangeServer(("127.0.0.1", 0), handler) as httpd:
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        yield httpd
        httpd.shutdown()


def _publish_at(root: Path, server: RangeServer) -> None:
    (root / ".portolan" / "config.yaml").write_text(
        f"publish:\n  public_url: http://127.0.0.1:{server.server_port}\n", encoding="utf-8"
    )


def _write_collection(directory: Path, assets: dict[str, Any]) -> None:
    directory.mkdir(exist_ok=True)
    data = {"type": "Collection", "id": directory.name, "links": [], "assets": assets}
    if any(asset.get("type") == COG for asset in assets.values()):
        box = [WEST, NORTH - DEGREES, WEST + DEGREES, NORTH]
        data["extent"] = {"spatial": {"bbox": [box]}}
    (directory / "collection.json").write_text(json.dumps(data), encoding="utf-8")


def _vector_collection(root: Path, source: Path) -> Path:
    directory = root / "buildings é"
    directory.mkdir()
    data = directory / "all buildings #2 (1).parquet"
    shutil.copy(source, data)
    _write_collection(
        directory,
        {
            "tiles": {
                "href": "./b.pmtiles",
                "type": "application/vnd.pmtiles",
                "roles": ["visual"],
            },
            "data": {
                "href": f"./{data.name}",
                "type": PARQUET,
                "roles": ["data"],
                "file:size": data.stat().st_size,
            },
        },
    )
    return directory


def _raster_collection(root: Path) -> tuple[Path, Path]:
    import rasterio
    from rasterio.transform import from_origin

    directory = root / "tiles"
    directory.mkdir()
    path = directory / "tile.tif"
    noise = np.random.default_rng(0).integers(1, 255, (PIXELS, PIXELS), dtype="uint8")
    with rasterio.open(
        path,
        "w",
        driver="COG",
        width=PIXELS,
        height=PIXELS,
        count=1,
        dtype="uint8",
        crs="EPSG:4326",
        transform=from_origin(WEST, NORTH, DEGREES / PIXELS, DEGREES / PIXELS),
    ) as dst:
        dst.write(noise, 1)
    asset = {
        "href": "./tile.tif",
        "type": COG,
        "roles": ["data"],
        "proj:shape": [PIXELS, PIXELS],
        "bands": [{"name": "noise", "nodata": 0}],
    }
    _write_collection(directory, {"data": asset})
    return directory, path


def _block(directory: Path, language: str) -> str:
    readme = (directory / "README.md").read_text(encoding="utf-8")
    [code] = re.findall(rf"```{language}\n(.*?)\n```", readme, re.DOTALL)
    return str(code)


def _run(code: str, cwd: Path) -> str:
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=cwd,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=90,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


def test_the_vector_example_runs_over_http(
    root: Path, server: RangeServer, fixtures_dir: Path, tmp_path: Path
) -> None:
    directory = _vector_collection(root, fixtures_dir / "realdata" / "open-buildings.parquet")
    _publish_at(root, server)
    generate_readmes(root)

    assert "boundary_id" in _run(_block(directory, "python"), tmp_path)


def test_the_vector_examples_run_beside_the_data(root: Path, fixtures_dir: Path) -> None:
    directory = _vector_collection(root, fixtures_dir / "realdata" / "open-buildings.parquet")
    generate_readmes(root)

    query = _block(directory, "sql")
    rows = _run(f"import duckdb; print(len(duckdb.sql({query!r}).fetchall()))", directory)

    assert rows.strip() == "10"
    assert "boundary_id" in _run(_block(directory, "python"), directory)


def test_the_raster_example_reads_a_small_part_over_http(
    root: Path, server: RangeServer, tmp_path: Path
) -> None:
    directory, path = _raster_collection(root)
    _publish_at(root, server)
    generate_readmes(root)

    output = _run(_block(directory, "python"), tmp_path)

    # The box is 256 pixels wide, and rounding can add or drop one pixel.
    shape = re.search(r"\((\d+), (\d+), (\d+)\) EPSG:4326", output)
    assert shape is not None, output
    assert int(shape[1]) == 1
    assert all(255 <= int(size) <= 257 for size in shape.groups()[1:])
    assert "(512, 512)" in output
    assert 0 < server.sent < path.stat().st_size / 5


def test_the_overview_of_a_narrow_raster_has_pixels(root: Path) -> None:
    import rasterio
    from rasterio.transform import from_origin

    directory = root / "strip"
    directory.mkdir()
    with rasterio.open(
        directory / "strip.tif",
        "w",
        driver="GTiff",
        width=10240,
        height=10,
        count=1,
        dtype="uint8",
        crs="EPSG:4326",
        transform=from_origin(WEST, NORTH, 0.001, 0.001),
    ) as dst:
        dst.write(np.ones((1, 10, 10240), dtype="uint8"))
    asset = {"href": "./strip.tif", "type": COG, "roles": ["data"], "proj:shape": [10, 10240]}
    _write_collection(directory, {"data": asset})
    generate_readmes(root)

    assert "(1, 512)" in _run(_block(directory, "python"), directory)


@pytest.mark.skipif(shutil.which("gdallocationinfo") is None, reason="needs the GDAL programs")
def test_the_gdal_examples_run_over_http(root: Path, server: RangeServer, tmp_path: Path) -> None:
    import rasterio

    directory, _ = _raster_collection(root)
    _publish_at(root, server)
    generate_readmes(root)

    result = subprocess.run(
        ["bash", "-e", "-c", _block(directory, "bash")],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=90,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert "Value:" in result.stdout
    with rasterio.open(tmp_path / "window.tif") as window:
        assert all(255 <= size <= 257 for size in window.shape)


def test_a_second_run_changes_nothing(root: Path, fixtures_dir: Path) -> None:
    _vector_collection(root, fixtures_dir / "realdata" / "open-buildings.parquet")
    _raster_collection(root)
    generate_readmes(root)
    before = {path: path.read_bytes() for path in root.rglob("*") if path.is_file()}

    assert generate_readmes(root, check=True).stale == []
    generate_readmes(root)

    assert {path: path.read_bytes() for path in root.rglob("*") if path.is_file()} == before
