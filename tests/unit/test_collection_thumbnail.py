"""Unit tests for the collection-level thumbnail orchestrator."""

from __future__ import annotations

import json
import os
import shutil
import sys
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from portolan_cli.collection_thumbnail import (
    ensure_collection_thumbnails,
    register_collection_thumbnail,
)

JPEG_BYTES = b"\xff\xd8\xff fake-jpeg-bytes"
PNG_BYTES = b"\x89PNG\r\n\x1a\n fake-png-bytes"

#: A real GeoParquet. Geospatial status is derived by reading the ``geo`` schema
#: metadata, so a collection built from placeholder bytes reads as tabular and is
#: skipped — the same way ``PTL-VIZ-001`` skips it.
GEOPARQUET_FIXTURE = Path(__file__).parent.parent / "fixtures" / "simple.parquet"


def _write_collection(collection_dir: Path, assets: dict[str, Any] | None = None) -> Path:
    """Write a minimal collection.json and return its path."""
    collection_dir.mkdir(parents=True, exist_ok=True)
    data: dict[str, Any] = {
        "type": "Collection",
        "id": collection_dir.name,
        "assets": assets if assets is not None else {},
        "links": [],
    }
    path = collection_dir / "collection.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


def _vector_collection(catalog_root: Path, name: str = "roads") -> Path:
    """A single-file vector collection: one collection-level GeoParquet asset."""
    collection_dir = catalog_root / name
    collection_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy(GEOPARQUET_FIXTURE, collection_dir / f"{name}.parquet")
    _write_collection(
        collection_dir,
        {
            name: {
                "href": f"./{name}.parquet",
                "type": "application/vnd.apache.parquet",
                "roles": ["data"],
            }
        },
    )
    return collection_dir


def _read_assets(collection_dir: Path) -> dict[str, Any]:
    data = json.loads((collection_dir / "collection.json").read_text(encoding="utf-8"))
    assets: dict[str, Any] = data.get("assets", {})
    return assets


def _thumbnail_assets(collection_dir: Path) -> dict[str, Any]:
    return {
        key: asset
        for key, asset in _read_assets(collection_dir).items()
        if "thumbnail" in asset.get("roles", [])
    }


class TestRegisterCollectionThumbnail:
    """The single writer for a collection-level thumbnail asset."""

    @pytest.mark.unit
    def test_writes_canonical_key_roles_and_media_type(self, tmp_path: Path) -> None:
        collection_dir = tmp_path / "roads"
        _write_collection(collection_dir)
        thumb = collection_dir / "roads.thumb.jpg"
        thumb.write_bytes(JPEG_BYTES)

        register_collection_thumbnail(collection_dir, thumb)

        assets = _read_assets(collection_dir)
        assert "thumbnail" in assets, "The canonical asset key is 'thumbnail'"
        assert assets["thumbnail"]["href"] == "./roads.thumb.jpg"
        assert assets["thumbnail"]["type"] == "image/jpeg"
        assert assets["thumbnail"]["roles"] == ["thumbnail"]

    @pytest.mark.unit
    def test_alias_uses_physical_target_type_and_encoded_href(self, tmp_path: Path) -> None:
        collection = tmp_path / "roads"
        _write_collection(collection)
        target = collection / "scene#1.thumb.jpg"
        target.write_bytes(JPEG_BYTES)
        alias = collection / "image"
        alias.symlink_to(target)

        assert register_collection_thumbnail(collection, alias)

        asset = _read_assets(collection)["thumbnail"]
        assert asset["href"] == "./scene%231.thumb.jpg"
        assert asset["type"] == "image/jpeg"
        assert asset["file:size"] == len(JPEG_BYTES)

    @pytest.mark.unit
    def test_carries_file_size_and_multihash_checksum(self, tmp_path: Path) -> None:
        """PTL-AST-003 wants file:size and file:checksum; the checksum is a multihash."""
        collection_dir = tmp_path / "roads"
        _write_collection(collection_dir)
        thumb = collection_dir / "roads.thumb.jpg"
        thumb.write_bytes(JPEG_BYTES)

        register_collection_thumbnail(collection_dir, thumb)

        asset = _read_assets(collection_dir)["thumbnail"]
        assert asset["file:size"] == len(JPEG_BYTES)
        # sha2-256 multihash: 0x12 (fn code), 0x20 (32-byte length), then the digest.
        assert asset["file:checksum"].startswith("1220")
        assert len(asset["file:checksum"]) == 68

    @pytest.mark.unit
    def test_png_gets_png_media_type(self, tmp_path: Path) -> None:
        """Media type comes from the extension registry, not a hardcoded jpeg."""
        collection_dir = tmp_path / "roads"
        _write_collection(collection_dir)
        thumb = collection_dir / "preview.png"
        thumb.write_bytes(PNG_BYTES)

        register_collection_thumbnail(collection_dir, thumb)

        assert _read_assets(collection_dir)["thumbnail"]["type"] == "image/png"

    @pytest.mark.unit
    def test_href_for_an_item_thumbnail_stays_collection_relative(self, tmp_path: Path) -> None:
        """A raster collection points at an item's sidecar, one directory down."""
        collection_dir = tmp_path / "imagery"
        _write_collection(collection_dir)
        item_dir = collection_dir / "scene1"
        item_dir.mkdir()
        thumb = item_dir / "scene1.thumb.jpg"
        thumb.write_bytes(JPEG_BYTES)

        register_collection_thumbnail(collection_dir, thumb)

        assert _read_assets(collection_dir)["thumbnail"]["href"] == "./scene1/scene1.thumb.jpg"

    @pytest.mark.unit
    def test_missing_collection_json_is_a_no_op(self, tmp_path: Path) -> None:
        collection_dir = tmp_path / "roads"
        collection_dir.mkdir()
        thumb = collection_dir / "roads.thumb.jpg"
        thumb.write_bytes(JPEG_BYTES)

        register_collection_thumbnail(collection_dir, thumb)

        assert not (collection_dir / "collection.json").exists()


class TestOptOut:
    """Two ways to switch generation off, and neither may write anything."""

    @pytest.mark.unit
    def test_config_disabled_writes_nothing(self, tmp_path: Path) -> None:
        collection_dir = _vector_collection(tmp_path)
        (tmp_path / ".portolan").mkdir()
        (tmp_path / ".portolan" / "config.yaml").write_text(
            "thumbnails:\n  enabled: false\n", encoding="utf-8"
        )

        with patch("portolan_cli.collection_thumbnail.generate_vector_thumbnail") as render:
            ensure_collection_thumbnails(tmp_path, {"roads"})

        render.assert_not_called()
        assert _thumbnail_assets(collection_dir) == {}

    @pytest.mark.unit
    def test_generate_false_overrides_an_enabled_config(self, tmp_path: Path) -> None:
        """``--no-thumbnails`` wins over the catalog default for a single run."""
        collection_dir = _vector_collection(tmp_path)

        with patch("portolan_cli.collection_thumbnail.generate_vector_thumbnail") as render:
            ensure_collection_thumbnails(tmp_path, {"roads"}, generate=False)

        render.assert_not_called()
        assert _thumbnail_assets(collection_dir) == {}


class TestAdoption:
    """An image already on disk is adopted rather than overwritten."""

    @pytest.mark.unit
    def test_existing_thumbnail_asset_is_left_alone(self, tmp_path: Path) -> None:
        """A registered thumbnail — hand-made or from the PMTiles render — wins."""
        collection_dir = tmp_path / "roads"
        _write_collection(
            collection_dir,
            {
                "thumbnail": {
                    "href": "./curated.png",
                    "type": "image/png",
                    "roles": ["thumbnail"],
                    "title": "Hand-picked",
                }
            },
        )

        with patch("portolan_cli.collection_thumbnail.generate_vector_thumbnail") as render:
            ensure_collection_thumbnails(tmp_path, {"roads"})

        render.assert_not_called()
        assert _read_assets(collection_dir)["thumbnail"]["title"] == "Hand-picked"

    @pytest.mark.unit
    @pytest.mark.parametrize("filename", ["roads.thumb.jpg", "thumbnail.png", "preview.jpeg"])
    def test_adopts_a_conventional_image(self, tmp_path: Path, filename: str) -> None:
        """The names the CLI and the MapLibre skill actually write."""
        collection_dir = _vector_collection(tmp_path)
        (collection_dir / filename).write_bytes(JPEG_BYTES)

        with patch("portolan_cli.collection_thumbnail.generate_vector_thumbnail") as render:
            ensure_collection_thumbnails(tmp_path, {"roads"})

        render.assert_not_called()
        assert _read_assets(collection_dir)["thumbnail"]["href"] == f"./{filename}"

    @pytest.mark.unit
    def test_does_not_adopt_an_unconventional_image(self, tmp_path: Path) -> None:
        """A legend or logo PNG must never be promoted to the collection thumbnail."""
        collection_dir = _vector_collection(tmp_path)
        (collection_dir / "legend.png").write_bytes(PNG_BYTES)

        rendered = collection_dir / "roads.thumb.jpg"

        def _render(**_kwargs: Any) -> Path:
            rendered.write_bytes(JPEG_BYTES)
            return rendered

        with patch(
            "portolan_cli.collection_thumbnail.generate_vector_thumbnail", side_effect=_render
        ):
            ensure_collection_thumbnails(tmp_path, {"roads"})

        assert _read_assets(collection_dir)["thumbnail"]["href"] == "./roads.thumb.jpg"

    @pytest.mark.unit
    def test_does_not_adopt_an_image_another_asset_claims(self, tmp_path: Path) -> None:
        """A conventional name already registered under another role is off limits."""
        collection_dir = tmp_path / "roads"
        collection_dir.mkdir(parents=True)
        shutil.copy(GEOPARQUET_FIXTURE, collection_dir / "roads.parquet")
        (collection_dir / "preview.png").write_bytes(PNG_BYTES)
        _write_collection(
            collection_dir,
            {
                "roads": {
                    "href": "./roads.parquet",
                    "type": "application/vnd.apache.parquet",
                    "roles": ["data"],
                },
                "legend": {
                    "href": "./preview.png",
                    "type": "image/png",
                    "roles": ["legend"],
                },
            },
        )

        rendered = collection_dir / "roads.thumb.jpg"

        def _render(**_kwargs: Any) -> Path:
            rendered.write_bytes(JPEG_BYTES)
            return rendered

        with patch(
            "portolan_cli.collection_thumbnail.generate_vector_thumbnail", side_effect=_render
        ):
            ensure_collection_thumbnails(tmp_path, {"roads"})

        assets = _read_assets(collection_dir)
        assert assets["legend"]["roles"] == ["legend"], "The claimed image keeps its own role"
        assert assets["thumbnail"]["href"] == "./roads.thumb.jpg"


@pytest.mark.unit
@pytest.mark.parametrize(
    "bad",
    [
        None,
        1,
        {"href": "./legend.png", "roles": None},
        {"href": "./legend.png", "roles": "thumbnail"},
        {"href": "./legend.png", "roles": ["thumbnail", None]},
        {"href": ["./legend.png"], "roles": ["data"]},
    ],
)
def test_malformed_collection_asset_does_not_prevent_thumbnail(tmp_path: Path, bad: Any) -> None:
    from portolan_cli.collection_thumbnail import would_generate_thumbnail

    collection = _vector_collection(tmp_path)
    assets = _read_assets(collection) | {"bad": bad}
    _write_collection(collection, assets)
    (collection / "preview.png").write_bytes(PNG_BYTES)

    assert would_generate_thumbnail(collection, tmp_path, generate=True)
    ensure_collection_thumbnails(tmp_path, {"roads"}, generate=True)

    result = _read_assets(collection)
    assert result["thumbnail"]["href"] == "./preview.png"
    assert result["bad"] == bad
    assert result["roads"] == assets["roads"]


@pytest.mark.unit
@pytest.mark.parametrize(
    "assets",
    [
        [],
        [1],
        "invalid",
        {"thumbnail": None},
        {"thumbnail": {"href": "./old.jpg", "roles": [None]}},
    ],
)
def test_unwritable_assets_are_left_untouched(tmp_path: Path, assets: Any) -> None:
    from portolan_cli.collection_thumbnail import would_generate_thumbnail

    collection = _vector_collection(tmp_path)
    document = collection / "collection.json"
    data = json.loads(document.read_text())
    data["assets"] = assets
    if isinstance(assets, dict):
        assets["roads"] = {"href": "./roads.parquet", "roles": ["data"]}
    document.write_text(json.dumps(data))
    (collection / "preview.png").write_bytes(PNG_BYTES)
    before = document.read_bytes()

    assert not would_generate_thumbnail(collection, tmp_path, generate=True)
    ensure_collection_thumbnails(tmp_path, {"roads"}, generate=True)

    assert not register_collection_thumbnail(collection, collection / "preview.png")
    assert document.read_bytes() == before
    assert not (collection / "versions.json").exists()


def _link_encoded_thumbnail_alias(root: Path, item_dir: Path) -> None:
    (root / "shared thumb.jpg").symlink_to(item_dir / "scene1.thumb.jpg")
    item = item_dir / "scene1.json"
    data = json.loads(item.read_text())
    data["assets"]["thumbnail"]["href"] = "../../shared%20thumb.jpg"
    item.write_text(json.dumps(data))


def _link_damaged_item(root: Path, item_dir: Path, kind: str) -> None:
    broken = root / "broken.json"
    broken.write_bytes(
        {
            "array_item": b"[]",
            "utf8_item": b"\xff",
            "array_assets": b'{"assets":[1]}',
            "nonobject_asset": b'{"assets":{"bad":1}}',
            "invalid_roles": b'{"assets":{"bad":{"href":"./scene1.thumb.jpg","roles":null}}}',
            "invalid_roles_unrelated": b'{"assets":{"bad":{"href":"./legend.jpg","roles":null}}}',
        }[kind]
    )
    (item_dir / "damaged.json").symlink_to(broken)


class TestRasterCollections:
    """Rasters reference the item sidecar that add already generates."""

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "organizer_kind",
        [
            "none",
            "damaged",
            "alias",
            "alias_outside_asset",
            "item_alias",
            "encoded_asset_alias",
            "array_item",
            "utf8_item",
            "array_assets",
            "nonobject_asset",
            "invalid_roles",
            "invalid_roles_unrelated",
        ],
    )
    def test_references_an_item_thumbnail_without_rendering(
        self, tmp_path: Path, organizer_kind: str
    ) -> None:
        from portolan_cli.collection_thumbnail import would_generate_thumbnail

        collection_dir = tmp_path / "imagery"
        item_dir = collection_dir / "scene1"
        item_dir.mkdir(parents=True)
        (item_dir / "scene1.tif").write_bytes(b"II*\x00 fake-tiff")
        (item_dir / "scene1.thumb.jpg").write_bytes(JPEG_BYTES)
        (item_dir / "scene1.json").write_text(
            json.dumps(
                {
                    "type": "Feature",
                    "id": "scene1",
                    "geometry": {"type": "Point", "coordinates": [0, 0]},
                    "assets": {
                        "data": {"href": "./scene1.tif", "type": "image/tiff"},
                        "thumbnail": {
                            "href": "./scene1.thumb.jpg",
                            "type": "image/jpeg",
                            "roles": ["thumbnail"],
                        },
                    },
                }
            ),
            encoding="utf-8",
        )
        _write_collection(collection_dir)
        data = json.loads((collection_dir / "collection.json").read_text(encoding="utf-8"))
        data["links"] = [{"rel": "item", "href": "./scene1/scene1.json"}]
        if organizer_kind == "damaged":
            organizer = collection_dir / "broken/catalog.json"
            organizer.parent.mkdir()
            organizer.write_text('{"type": "Catalog", "links": null}')
            data["links"].insert(0, {"rel": "child", "href": "broken/catalog.json"})
        elif organizer_kind.startswith("alias"):
            provider = tmp_path / "other.json"
            provider.write_text(
                json.dumps(
                    {"type": "Catalog", "links": [{"rel": "item", "href": "../scene1/scene1.json"}]}
                )
            )
            organizer = collection_dir / "2024/catalog.json"
            organizer.parent.mkdir()
            organizer.symlink_to(provider)
            data["links"] = [{"rel": "child", "href": "2024/catalog.json"}]
            if organizer_kind == "alias_outside_asset":
                thumbnail = item_dir / "scene1.thumb.jpg"
                target = tmp_path / "outside.jpg"
                thumbnail.rename(target)
                thumbnail.symlink_to(target)
        elif organizer_kind == "item_alias":
            item = item_dir / "scene1.json"
            provider = tmp_path / "shared.json"
            item.rename(provider)
            item.symlink_to(provider)
        elif organizer_kind == "encoded_asset_alias":
            _link_encoded_thumbnail_alias(tmp_path, item_dir)
        elif organizer_kind.endswith("_item") or organizer_kind in {
            "array_assets",
            "nonobject_asset",
            "invalid_roles",
            "invalid_roles_unrelated",
        }:
            _link_damaged_item(tmp_path, item_dir, organizer_kind)
            data["links"].insert(0, {"rel": "item", "href": "./scene1/damaged.json"})
        (collection_dir / "collection.json").write_text(json.dumps(data), encoding="utf-8")

        expected = organizer_kind not in {"alias_outside_asset", "invalid_roles"}
        assert would_generate_thumbnail(collection_dir, tmp_path, generate=True) is expected
        with patch("portolan_cli.collection_thumbnail.generate_vector_thumbnail") as render:
            ensure_collection_thumbnails(tmp_path, {"imagery"})

        render.assert_not_called()
        assets = _read_assets(collection_dir)
        if expected:
            assert assets["thumbnail"]["href"] == "./scene1/scene1.thumb.jpg"
            versions = json.loads((collection_dir / "versions.json").read_text())
            assert "scene1/scene1.thumb.jpg" in versions["versions"][-1]["assets"]
        else:
            assert "thumbnail" not in assets


class TestVectorRendering:
    """The render path, and the promise that it can never fail an add."""

    @pytest.mark.unit
    def test_renders_and_registers(self, tmp_path: Path) -> None:
        collection_dir = _vector_collection(tmp_path)
        rendered = collection_dir / "roads.thumb.jpg"

        def _render(**_kwargs: Any) -> Path:
            rendered.write_bytes(JPEG_BYTES)
            return rendered

        with patch(
            "portolan_cli.collection_thumbnail.generate_vector_thumbnail", side_effect=_render
        ) as render:
            ensure_collection_thumbnails(tmp_path, {"roads"})

        render.assert_called_once()
        assert _read_assets(collection_dir)["thumbnail"]["href"] == "./roads.thumb.jpg"

    @pytest.mark.unit
    def test_tracks_the_rendered_file_in_versions_json(self, tmp_path: Path) -> None:
        from portolan_core.versions import read_versions

        collection_dir = _vector_collection(tmp_path)
        rendered = collection_dir / "roads.thumb.jpg"

        def _render(**_kwargs: Any) -> Path:
            rendered.write_bytes(JPEG_BYTES)
            return rendered

        with patch(
            "portolan_cli.collection_thumbnail.generate_vector_thumbnail", side_effect=_render
        ):
            ensure_collection_thumbnails(tmp_path, {"roads"})

        versions = read_versions(collection_dir / "versions.json")
        assert "roads.thumb.jpg" in versions.versions[-1].assets

    @pytest.mark.unit
    def test_adoption_records_one_version(self, tmp_path: Path) -> None:
        collection_dir = _vector_collection(tmp_path)
        (collection_dir / "preview.png").write_bytes(PNG_BYTES)

        ensure_collection_thumbnails(tmp_path, {"roads"})

        versions = json.loads((collection_dir / "versions.json").read_text(encoding="utf-8"))
        assert len(versions["versions"]) == 1
        assert sorted(versions["versions"][-1]["assets"]) == ["preview.png"]

    @pytest.mark.unit
    def test_render_failure_warns_and_does_not_raise(self, tmp_path: Path) -> None:
        collection_dir = _vector_collection(tmp_path)

        with patch(
            "portolan_cli.collection_thumbnail.generate_vector_thumbnail",
            side_effect=RuntimeError("matplotlib exploded"),
        ):
            ensure_collection_thumbnails(tmp_path, {"roads"})

        assert _thumbnail_assets(collection_dir) == {}

    @pytest.mark.unit
    def test_render_returning_none_registers_nothing_and_warns(self, tmp_path: Path) -> None:
        from portolan_cli.report import reporting

        collection_dir = _vector_collection(tmp_path)

        lines: list[tuple[str, str]] = []
        with (
            patch("portolan_cli.collection_thumbnail.generate_vector_thumbnail", return_value=None),
            reporting(lambda level, message: lines.append((level, message))),
        ):
            ensure_collection_thumbnails(tmp_path, {"roads"})

        assert _thumbnail_assets(collection_dir) == {}
        [(level, message)] = lines
        assert level == "warn"
        assert message.startswith("No thumbnail for roads: ")


class TestNonGeospatialCollections:
    """PTL-VIZ-001 skips tabular collections, so generation must skip them too."""

    @pytest.mark.unit
    def test_tabular_collection_gets_no_thumbnail(self, tmp_path: Path) -> None:
        import pyarrow as pa
        import pyarrow.parquet as pq

        collection_dir = tmp_path / "demographics"
        collection_dir.mkdir(parents=True)
        pq.write_table(pa.table({"population": [1, 2, 3]}), collection_dir / "census.parquet")
        _write_collection(
            collection_dir,
            {
                "census": {
                    "href": "./census.parquet",
                    "type": "application/vnd.apache.parquet",
                    "roles": ["data"],
                }
            },
        )

        with patch("portolan_cli.collection_thumbnail.generate_vector_thumbnail") as render:
            ensure_collection_thumbnails(tmp_path, {"demographics"})

        render.assert_not_called()
        assert _thumbnail_assets(collection_dir) == {}

    @pytest.mark.unit
    def test_missing_collection_is_skipped(self, tmp_path: Path) -> None:
        """A collection id with no collection.json on disk must not raise."""
        with patch("portolan_cli.collection_thumbnail.ensure_collection_thumbnail") as one:
            ensure_collection_thumbnails(tmp_path, {"ghost"}, generate=True)

        one.assert_not_called()
        assert list(tmp_path.iterdir()) == []


@pytest.mark.unit
class TestSymlinkedCatalogRoot:
    """A symlink anywhere in the path must not silently drop the registration."""

    def test_item_sidecar_registers_through_a_symlink(self, tmp_path: Path) -> None:
        real = tmp_path / "real"
        collection_dir = real / "imagery"
        item_dir = collection_dir / "dem-2020"
        item_dir.mkdir(parents=True)
        (item_dir / "dem.thumb.jpg").write_bytes(JPEG_BYTES)
        (item_dir / "item.json").write_text(
            json.dumps(
                {
                    "type": "Feature",
                    "id": "dem-2020",
                    "geometry": {"type": "Point", "coordinates": [0, 0]},
                    "assets": {
                        "thumbnail": {"href": "./dem.thumb.jpg", "roles": ["thumbnail"]},
                    },
                }
            ),
            encoding="utf-8",
        )
        _write_collection(
            collection_dir,
            {"cog": {"href": "./dem-2020/dem.tif", "roles": ["data"]}},
        )
        (item_dir / "dem.tif").write_bytes(b"II*\x00 fake-tif")
        data = json.loads((collection_dir / "collection.json").read_text(encoding="utf-8"))
        data["links"] = [{"rel": "item", "href": "./dem-2020/item.json"}]
        (collection_dir / "collection.json").write_text(json.dumps(data), encoding="utf-8")

        link = tmp_path / "catalog"
        link.symlink_to(real, target_is_directory=True)

        ensure_collection_thumbnails(link, {"imagery"})

        thumbnails = _thumbnail_assets(collection_dir)
        assert thumbnails, "A symlinked catalog root must still register the sidecar"
        assert thumbnails["thumbnail"]["href"] == "./dem-2020/dem.thumb.jpg"

    def test_an_href_escaping_the_collection_is_still_rejected(self, tmp_path: Path) -> None:
        """Resolving both sides must not weaken the containment check."""
        outside = tmp_path / "outside.png"
        outside.write_bytes(PNG_BYTES)
        collection_dir = tmp_path / "roads"
        _write_collection(collection_dir)

        assert register_collection_thumbnail(collection_dir, outside) is False
        assert _thumbnail_assets(collection_dir) == {}


@pytest.mark.unit
class TestConfigOptOutOnEveryEntryPoint:
    """``thumbnails.enabled: false`` binds the fixer path too."""

    def test_disabled_config_blocks_the_singular_entry_point(self, tmp_path: Path) -> None:
        from portolan_cli.collection_thumbnail import ensure_collection_thumbnail

        (tmp_path / ".portolan").mkdir()
        (tmp_path / ".portolan" / "config.yaml").write_text(
            "thumbnails:\n  enabled: false\n", encoding="utf-8"
        )
        collection_dir = _vector_collection(tmp_path)
        (collection_dir / "thumbnail.png").write_bytes(PNG_BYTES)

        assert ensure_collection_thumbnail(collection_dir, tmp_path) is None
        assert _thumbnail_assets(collection_dir) == {}

    def test_an_explicit_generate_overrides_a_disabled_config(self, tmp_path: Path) -> None:
        from portolan_cli.collection_thumbnail import ensure_collection_thumbnail

        (tmp_path / ".portolan").mkdir()
        (tmp_path / ".portolan" / "config.yaml").write_text(
            "thumbnails:\n  enabled: false\n", encoding="utf-8"
        )
        collection_dir = _vector_collection(tmp_path)
        (collection_dir / "thumbnail.png").write_bytes(PNG_BYTES)

        assert ensure_collection_thumbnail(collection_dir, tmp_path, generate=True) is not None
        assert _thumbnail_assets(collection_dir)


@pytest.mark.unit
class TestForceRefresh:
    """Without a force, the first render is the catalog's thumbnail forever."""

    def test_force_redraws_a_generated_thumbnail(self, tmp_path: Path) -> None:
        collection_dir = _vector_collection(tmp_path)
        ensure_collection_thumbnails(tmp_path, {"roads"})
        rendered = collection_dir / "roads.thumb.jpg"
        assert rendered.exists()
        rendered.write_bytes(b"stale")

        ensure_collection_thumbnails(tmp_path, {"roads"}, force=True)

        assert rendered.read_bytes() != b"stale", "force must redraw, not re-adopt"
        asset = _thumbnail_assets(collection_dir)["thumbnail"]
        assert asset["file:size"] == rendered.stat().st_size

    def test_without_force_a_registered_thumbnail_is_left_alone(self, tmp_path: Path) -> None:
        collection_dir = _vector_collection(tmp_path)
        ensure_collection_thumbnails(tmp_path, {"roads"})
        rendered = collection_dir / "roads.thumb.jpg"
        rendered.write_bytes(b"stale")

        ensure_collection_thumbnails(tmp_path, {"roads"})

        assert rendered.read_bytes() == b"stale"

    def test_force_keeps_a_thumbnail_the_user_supplied(self, tmp_path: Path) -> None:
        collection_dir = _vector_collection(tmp_path)
        (collection_dir / "thumbnail.png").write_bytes(PNG_BYTES)
        ensure_collection_thumbnails(tmp_path, {"roads"})

        ensure_collection_thumbnails(tmp_path, {"roads"}, force=True)

        assert (collection_dir / "thumbnail.png").read_bytes() == PNG_BYTES
        assert _thumbnail_assets(collection_dir)["thumbnail"]["href"] == "./thumbnail.png"


@pytest.mark.unit
class TestEveryRegisteredThumbnailIsTracked:
    """versions.json is the source of truth, so an adopted image belongs in it."""

    def test_an_adopted_image_lands_in_versions_json(self, tmp_path: Path) -> None:
        collection_dir = _vector_collection(tmp_path)
        (collection_dir / "thumbnail.png").write_bytes(PNG_BYTES)

        ensure_collection_thumbnails(tmp_path, {"roads"})

        versions = json.loads((collection_dir / "versions.json").read_text(encoding="utf-8"))
        assert "thumbnail.png" in versions["versions"][-1]["assets"]

    def test_a_second_add_creates_no_further_version(self, tmp_path: Path) -> None:
        collection_dir = _vector_collection(tmp_path)
        (collection_dir / "thumbnail.png").write_bytes(PNG_BYTES)
        ensure_collection_thumbnails(tmp_path, {"roads"})
        first = json.loads((collection_dir / "versions.json").read_text(encoding="utf-8"))

        ensure_collection_thumbnails(tmp_path, {"roads"})

        second = json.loads((collection_dir / "versions.json").read_text(encoding="utf-8"))
        assert first["current_version"] == second["current_version"]


@pytest.mark.unit
class TestFileExtensionDeclaration:
    """``file:`` fields oblige the collection to declare the file extension."""

    FILE_EXT = "https://stac-extensions.github.io/file/v2.1.0/schema.json"

    def _extensions(self, collection_dir: Path) -> list[str]:
        data = json.loads((collection_dir / "collection.json").read_text(encoding="utf-8"))
        declared: list[str] = data.get("stac_extensions", [])
        return declared

    def test_a_thumbnail_only_collection_declares_the_extension(self, tmp_path: Path) -> None:
        collection_dir = tmp_path / "roads"
        _write_collection(collection_dir)
        thumb = collection_dir / "roads.thumb.jpg"
        thumb.write_bytes(JPEG_BYTES)

        register_collection_thumbnail(collection_dir, thumb)

        assert self._extensions(collection_dir).count(self.FILE_EXT) == 1

    def test_registering_twice_declares_it_once(self, tmp_path: Path) -> None:
        collection_dir = tmp_path / "roads"
        _write_collection(collection_dir)
        thumb = collection_dir / "roads.thumb.jpg"
        thumb.write_bytes(JPEG_BYTES)

        register_collection_thumbnail(collection_dir, thumb)
        register_collection_thumbnail(collection_dir, thumb)

        assert self._extensions(collection_dir).count(self.FILE_EXT) == 1

    def test_an_existing_declaration_is_not_duplicated(self, tmp_path: Path) -> None:
        """The mirror asset already declared it; the thumbnail must not re-add it."""
        collection_dir = tmp_path / "roads"
        _write_collection(
            collection_dir,
            {
                "items-parquet": {
                    "href": "./items.parquet",
                    "type": "application/vnd.apache.parquet",
                    "roles": ["stac-items", "collection-mirror"],
                    "file:size": 12,
                    "file:checksum": "1220" + "ab" * 32,
                }
            },
        )
        data = json.loads((collection_dir / "collection.json").read_text(encoding="utf-8"))
        data["stac_extensions"] = [self.FILE_EXT]
        (collection_dir / "collection.json").write_text(json.dumps(data), encoding="utf-8")
        thumb = collection_dir / "roads.thumb.jpg"
        thumb.write_bytes(JPEG_BYTES)

        register_collection_thumbnail(collection_dir, thumb)

        assert self._extensions(collection_dir) == [self.FILE_EXT]

    def test_the_full_ladder_leaves_the_declaration_in_place(self, tmp_path: Path) -> None:
        """The wired entry point, not just the writer, produces a valid collection."""
        collection_dir = _vector_collection(tmp_path)

        ensure_collection_thumbnails(tmp_path, {"roads"})

        assert "file:size" in _thumbnail_assets(collection_dir)["thumbnail"]
        assert self._extensions(collection_dir).count(self.FILE_EXT) == 1


@pytest.mark.unit
class TestOneAddIsOneVersion:
    """A side-step's derived asset folds into the snapshot ``add`` just wrote."""

    def _seed_version(self, collection_dir: Path, catalog_root: Path) -> None:
        """Stand in for the snapshot ``add`` writes before the side-steps run."""
        from portolan_core.versions import track_generated_assets

        track_generated_assets(
            collection_dir,
            [collection_dir / "roads.parquet"],
            catalog_root,
            message="Added roads.parquet",
        )

    def test_a_versioned_collection_gains_no_second_version(self, tmp_path: Path) -> None:
        collection_dir = _vector_collection(tmp_path)
        self._seed_version(collection_dir, tmp_path)

        ensure_collection_thumbnails(tmp_path, {"roads"}, versioned_collections={"roads"})

        versions = json.loads((collection_dir / "versions.json").read_text(encoding="utf-8"))
        assert len(versions["versions"]) == 1
        assert versions["current_version"] == "1.0.0"
        latest = versions["versions"][-1]
        assert sorted(latest["assets"]) == ["roads.parquet", "roads.thumb.jpg"]
        assert "roads.thumb.jpg" in latest["changes"]

    def test_a_skipped_collection_gets_its_own_version(self, tmp_path: Path) -> None:
        """Backfill must not edit a snapshot that may already be published."""
        collection_dir = _vector_collection(tmp_path)
        self._seed_version(collection_dir, tmp_path)

        ensure_collection_thumbnails(tmp_path, {"roads"}, versioned_collections=set())

        versions = json.loads((collection_dir / "versions.json").read_text(encoding="utf-8"))
        assert [v["version"] for v in versions["versions"]] == ["1.0.0", "1.0.1"]
        assert sorted(versions["versions"][0]["assets"]) == ["roads.parquet"]


@pytest.mark.unit
@pytest.mark.parametrize("kind", ["parent", "symlink"])
def test_thumbnail_repair_does_not_read_an_asset_outside_the_root(
    tmp_path: Path, kind: str
) -> None:
    root = tmp_path / "catalog"
    collection = _vector_collection(root)
    outside = tmp_path / "outside.parquet"
    local = collection / "roads.parquet"
    local.rename(outside)
    href = "../../outside.parquet"
    if kind == "symlink":
        local.symlink_to(outside)
        href = "./roads.parquet"
    assets = _read_assets(collection)
    assets["roads"]["href"] = href
    _write_collection(collection, assets)

    with (
        patch("portolan_cli.collection_thumbnail.is_geoparquet", return_value=True) as read,
        patch(
            "portolan_cli.collection_thumbnail.generate_vector_thumbnail", return_value=None
        ) as render,
    ):
        ensure_collection_thumbnails(root, {"roads"})

    read.assert_not_called()
    render.assert_not_called()


@pytest.mark.unit
def test_thumbnail_repair_does_not_render_through_a_dangling_symlink(tmp_path: Path) -> None:
    root = tmp_path / "catalog"
    collection = _vector_collection(root)
    outside = tmp_path / "outside.jpg"
    (collection / "roads.thumb.jpg").symlink_to(outside)

    with patch(
        "portolan_cli.collection_thumbnail.generate_vector_thumbnail", return_value=None
    ) as render:
        ensure_collection_thumbnails(root, {"roads"})

    render.assert_not_called()
    assert not outside.exists()


@pytest.mark.unit
def test_preview_skips_an_off_tree_versions_symlink(tmp_path: Path) -> None:
    from portolan_cli.collection_thumbnail import (
        ensure_collection_thumbnail,
        would_generate_thumbnail,
    )

    root = tmp_path / "catalog"
    collection = _vector_collection(root)
    (collection / "preview.jpg").write_bytes(JPEG_BYTES)
    outside = tmp_path / "versions.json"
    outside.write_text("{}")
    (collection / "versions.json").symlink_to(outside)

    assert not would_generate_thumbnail(collection, root, generate=True)
    assert ensure_collection_thumbnail(collection, root, generate=True) is None


@pytest.mark.unit
def test_registration_does_not_need_versions_json(tmp_path: Path) -> None:
    collection = _vector_collection(tmp_path)
    preview = collection / "preview.jpg"
    preview.write_bytes(JPEG_BYTES)
    versions = tmp_path / "versions.json"
    versions.write_text("{}")
    (collection / "versions.json").symlink_to(versions)

    assert register_collection_thumbnail(collection, preview)
    assert versions.read_text() == "{}"


@pytest.mark.unit
@pytest.mark.skipif(sys.platform == "win32", reason="Windows filenames cannot contain colons")
def test_preview_accepts_a_relative_colon_asset(tmp_path: Path) -> None:
    from portolan_cli.collection_thumbnail import would_generate_thumbnail

    collection = _vector_collection(tmp_path)
    (collection / "roads.parquet").rename(collection / "a:b.parquet")
    assets = _read_assets(collection)
    assets["roads"]["href"] = "./a:b.parquet"
    _write_collection(collection, assets)

    assert would_generate_thumbnail(collection, tmp_path, generate=True)


@pytest.mark.unit
@pytest.mark.parametrize("with_state", [False, True])
def test_thumbnail_registration_requires_an_owned_collection_document(
    tmp_path: Path, *, with_state: bool
) -> None:
    from portolan_cli.collection_thumbnail import (
        ensure_collection_thumbnail,
        would_generate_thumbnail,
    )
    from portolan_core.run_state import RunState

    collection = tmp_path / "imagery"
    document = _write_collection(collection)
    item = collection / "scene/item.json"
    item.parent.mkdir()
    thumbnail = item.parent / "scene.thumb.jpg"
    thumbnail.write_bytes(JPEG_BYTES)
    item.write_text(
        json.dumps(
            {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [0, 0]},
                "assets": {"thumbnail": {"href": "./scene.thumb.jpg", "roles": ["thumbnail"]}},
            }
        )
    )
    data = json.loads(document.read_text())
    data["links"] = [{"rel": "item", "href": "./scene/item.json"}]
    provider = tmp_path / "provider.json"
    provider.write_text(json.dumps(data))
    document.unlink()
    document.symlink_to(provider)
    before = provider.read_bytes()
    state = RunState.open(tmp_path) if with_state else None

    preview = would_generate_thumbnail(collection, tmp_path, generate=True, state=state)
    actual = ensure_collection_thumbnail(collection, tmp_path, generate=True, state=state)

    assert document.is_symlink()
    assert provider.read_bytes() == before
    assert actual is None
    assert not preview
    assert not register_collection_thumbnail(collection, thumbnail, state=state)
    assert document.is_symlink()
    assert provider.read_bytes() == before


@pytest.mark.unit
@pytest.mark.parametrize(
    "kind",
    [
        "unsupported_item_thumbnail",
        "claimed_item_thumbnail",
        "item_legend",
        "mixed_role",
        "absolute_item_thumbnail",
    ],
)
def test_skips_an_ineligible_item_thumbnail(tmp_path: Path, kind: str) -> None:
    from portolan_cli.collection_thumbnail import (
        ensure_collection_thumbnail,
        would_generate_thumbnail,
    )

    collection = tmp_path / "imagery"
    assets = {}
    document = _write_collection(collection)
    item_dir = collection / "scene1"
    item_dir.mkdir()
    target = item_dir / "scene1.thumb.jpg"
    target.write_bytes(JPEG_BYTES)
    bad = item_dir / "bad.png"
    bad_asset = {"href": "./bad.png", "roles": ["thumbnail"]}
    item_assets = {
        "bad": bad_asset,
        "thumbnail": {"href": "./scene1.thumb.jpg", "roles": ["thumbnail"]},
    }
    if kind == "unsupported_item_thumbnail":
        logo = item_dir / "logo.svg"
        logo.write_text("<svg/>")
        bad.symlink_to(logo)
    else:
        bad.write_bytes(PNG_BYTES)
        if kind == "claimed_item_thumbnail":
            assets["legend"] = {"href": "./scene1/bad.png", "roles": ["legend"]}
        elif kind == "item_legend":
            item_assets["legend"] = {"href": "./bad.png", "roles": ["legend"]}
        elif kind == "absolute_item_thumbnail":
            bad_asset["href"] = str(bad)
        else:
            bad_asset["roles"] = ["thumbnail", "visual"]
    (item_dir / "scene1.json").write_text(
        json.dumps(
            {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [0, 0]},
                "assets": item_assets,
            }
        )
    )
    data = json.loads(document.read_text())
    data["assets"] = assets
    data["links"] = [{"rel": "item", "href": "./scene1/scene1.json"}]
    document.write_text(json.dumps(data))

    assert would_generate_thumbnail(collection, tmp_path, generate=True)
    assert ensure_collection_thumbnail(collection, tmp_path, generate=True) == target
    assert _read_assets(collection)["thumbnail"]["href"] == "./scene1/scene1.thumb.jpg"
    assert {key: _read_assets(collection)[key] for key in assets} == assets


@pytest.mark.unit
def test_thumbnail_key_claimed_by_data_is_preserved(tmp_path: Path) -> None:
    from portolan_cli.collection_thumbnail import (
        ensure_collection_thumbnail,
        would_generate_thumbnail,
    )

    collection = _vector_collection(tmp_path, "thumbnail")
    preview = collection / "preview.png"
    preview.write_bytes(PNG_BYTES)
    document = collection / "collection.json"
    before = document.read_bytes()

    assert not would_generate_thumbnail(collection, tmp_path, generate=True)
    assert ensure_collection_thumbnail(collection, tmp_path, generate=True) is None
    assert ensure_collection_thumbnail(collection, tmp_path, generate=True, force=True) is None
    assert not register_collection_thumbnail(collection, preview)
    assert document.read_bytes() == before
    assert not (collection / "versions.json").exists()


@pytest.mark.unit
@pytest.mark.parametrize(
    "kind",
    [
        "encoded_claim",
        "literal_claim",
        "symlink_claim",
        "hardlink_claim",
        "unsupported",
        "missing",
        "directory",
    ],
)
def test_thumbnail_target_eligibility_agrees_across_entrypoints(tmp_path: Path, kind: str) -> None:
    from portolan_cli.collection_thumbnail import (
        ensure_collection_thumbnail,
        would_generate_thumbnail,
    )

    collection = tmp_path / "imagery"
    assets = {"data": {"href": "./dem.tif", "roles": ["data"]}}
    document = _write_collection(collection, assets)
    (collection / "dem.tif").write_bytes(b"II*\x00")
    candidate = collection / "scene#1.thumb.jpg"
    if kind in {"encoded_claim", "literal_claim"}:
        candidate.write_bytes(JPEG_BYTES)
        if kind == "literal_claim":
            (collection / "scene%231.thumb.jpg").write_bytes(JPEG_BYTES + b"literal")
        assets["legend"] = {"href": "./scene%231.thumb.jpg", "roles": ["legend"]}
    elif kind in {"missing", "directory"}:
        candidate = collection / "preview.png"
        if kind == "directory":
            candidate.mkdir()
    else:
        target = collection / ("logo.svg" if kind == "unsupported" else "legend.jpg")
        target.write_bytes(b"<svg/>" if kind == "unsupported" else JPEG_BYTES)
        candidate = collection / "preview.png"
        if kind == "hardlink_claim":
            candidate.hardlink_to(target)
        else:
            candidate.symlink_to(target)
        if kind != "unsupported":
            assets["legend"] = {"href": "./legend.jpg", "roles": ["legend"]}
    _write_collection(collection, assets)
    before = document.read_bytes()

    assert not would_generate_thumbnail(collection, tmp_path, generate=True)
    assert ensure_collection_thumbnail(collection, tmp_path, generate=True) is None
    assert not register_collection_thumbnail(collection, candidate)
    assert document.read_bytes() == before

    alternative = collection / "thumbnail.jpg"
    alternative.write_bytes(JPEG_BYTES)
    assert would_generate_thumbnail(collection, tmp_path, generate=True)
    assert ensure_collection_thumbnail(collection, tmp_path, generate=True) == alternative
    result = _read_assets(collection)
    assert result["thumbnail"]["href"] == "./thumbnail.jpg"
    assert result["thumbnail"]["type"] == "image/jpeg"
    assert {key: result[key] for key in assets} == assets


@pytest.mark.unit
@pytest.mark.parametrize("hardlink", [False, True])
def test_render_skips_claimed_output_and_uses_another_source(
    tmp_path: Path, hardlink: bool
) -> None:
    from portolan_cli.collection_thumbnail import (
        ensure_collection_thumbnail,
        would_generate_thumbnail,
    )

    collection = _vector_collection(tmp_path)
    destination = collection / "roads.thumb.jpg"
    claimed = collection / "legend.jpg" if hardlink else destination
    claimed.write_bytes(JPEG_BYTES)
    if hardlink:
        destination.hardlink_to(claimed)
    assets = _read_assets(collection) | {
        "legend": {"href": f"./{claimed.name}", "roles": ["legend"]},
    }
    _write_collection(collection, assets)
    with patch("portolan_cli.collection_thumbnail.generate_vector_thumbnail") as generator:
        assert ensure_collection_thumbnail(collection, tmp_path, generate=True, force=True) is None
        assert not would_generate_thumbnail(collection, tmp_path, generate=True)
        assert ensure_collection_thumbnail(collection, tmp_path, generate=True) is None
    generator.assert_not_called()
    assert not register_collection_thumbnail(collection, destination)

    other = collection / "other.parquet"
    shutil.copy(GEOPARQUET_FIXTURE, other)
    assets["other"] = {"href": "./other.parquet", "roles": ["data"]}
    _write_collection(collection, assets)
    rendered = collection / "other.thumb.jpg"

    def render(**kwargs: Any) -> Path:
        assert kwargs["geoparquet_path"] == other
        rendered.write_bytes(JPEG_BYTES + b"alternative")
        return rendered

    with patch("portolan_cli.collection_thumbnail.generate_vector_thumbnail", side_effect=render):
        assert would_generate_thumbnail(collection, tmp_path, generate=True)
        assert ensure_collection_thumbnail(collection, tmp_path, generate=True) == rendered

    assert claimed.read_bytes() == JPEG_BYTES
    result = _read_assets(collection)
    assert result["thumbnail"]["href"] == "./other.thumb.jpg"
    assert result["legend"] == assets["legend"]


@pytest.mark.unit
@pytest.mark.parametrize("claim", ["path", "hardlink", "missing"])
def test_item_claims_block_render_destination(tmp_path: Path, claim: str) -> None:
    from portolan_cli.collection_thumbnail import (
        ensure_collection_thumbnail,
        would_generate_thumbnail,
    )
    from portolan_cli.viz.thumbnail import thumbnail_path_for

    collection = tmp_path / "roads"
    document = _write_collection(collection)
    item_dir = collection / "scene"
    item_dir.mkdir()
    source = item_dir / "roads.parquet"
    shutil.copy(GEOPARQUET_FIXTURE, source)
    destination = thumbnail_path_for(source)
    legend = item_dir / "legend.jpg" if claim == "hardlink" else destination
    if claim != "missing":
        legend.write_bytes(JPEG_BYTES)
    if claim == "hardlink":
        destination.hardlink_to(legend)
    item: dict[str, Any] = {
        "geometry": {"type": "Point", "coordinates": [0, 0]},
        "assets": {
            "roads": {"href": "./roads.parquet", "roles": ["data"]},
            "legend": {"href": f"./{legend.name}", "roles": ["legend"]},
        },
    }
    item_json = item_dir / "scene.json"
    item_json.write_text(json.dumps(item))
    data = json.loads(document.read_text())
    data["links"] = [{"rel": "item", "href": "./scene/scene.json"}]
    document.write_text(json.dumps(data))

    def render(**kwargs: Any) -> Path:
        output = thumbnail_path_for(kwargs["geoparquet_path"])
        output.write_bytes(JPEG_BYTES + b"rendered")
        return output

    with patch("portolan_cli.collection_thumbnail.generate_vector_thumbnail", side_effect=render):
        assert not would_generate_thumbnail(collection, tmp_path, generate=True)
        assert ensure_collection_thumbnail(collection, tmp_path, generate=True) is None
        assert not register_collection_thumbnail(collection, destination)

        other = item_dir / "other.parquet"
        shutil.copy(GEOPARQUET_FIXTURE, other)
        item["assets"]["other"] = {"href": "./other.parquet", "roles": ["data"]}
        item_json.write_text(json.dumps(item))
        before = item_json.read_bytes()
        assert would_generate_thumbnail(collection, tmp_path, generate=True)
        assert ensure_collection_thumbnail(
            collection, tmp_path, generate=True
        ) == thumbnail_path_for(other)

    assert _read_assets(collection)["thumbnail"]["href"] == "./scene/other.thumb.jpg"
    assert item_json.read_bytes() == before
    if claim == "missing":
        assert not legend.exists()
    else:
        assert legend.read_bytes() == JPEG_BYTES


@pytest.mark.unit
@pytest.mark.parametrize(
    "claim", ["absolute", "absolute_hardlink", "absolute_symlink_parent", "untyped_organizer"]
)
def test_item_legend_claim_survives_force(tmp_path: Path, claim: str) -> None:
    from portolan_cli.collection_thumbnail import (
        ensure_collection_thumbnail,
        would_generate_thumbnail,
    )

    collection = _vector_collection(tmp_path)
    document = collection / "collection.json"
    destination = collection / "roads.thumb.jpg"
    destination.write_bytes(JPEG_BYTES)
    legend = destination
    if claim == "absolute_hardlink":
        legend = tmp_path / "legend.jpg"
        legend.hardlink_to(destination)
    item = collection / "scene.json"
    link = {"rel": "item", "href": "scene.json"}
    href = str(legend)
    if claim == "absolute_symlink_parent":
        if os.name != "posix":
            pytest.skip("POSIX resolves symlinks before parent traversal")
        nested = collection / "nested"
        nested.mkdir()
        alias = tmp_path / "alias"
        alias.symlink_to(nested, target_is_directory=True)
        (tmp_path / destination.name).write_bytes(b"other file")
        href = str(alias / ".." / destination.name)
        assert Path(href).resolve() == destination.resolve()
    if claim == "untyped_organizer":
        organizer = collection / "organizer" / "catalog.json"
        organizer.parent.mkdir()
        organizer.write_text(json.dumps({"links": [link]}))
        item = organizer.parent / item.name
        href = "../roads.thumb.jpg"
        link = {"rel": "child", "href": "organizer/catalog.json"}
    item.write_text(json.dumps({"assets": {"legend": {"href": href, "roles": ["legend"]}}}))
    data = json.loads(document.read_text())
    data["links"] = [link]
    document.write_text(json.dumps(data))
    before = document.read_bytes()

    def render(**kwargs: Any) -> Path:
        destination.write_bytes(JPEG_BYTES + b"rendered")
        return destination

    with patch("portolan_cli.collection_thumbnail.generate_vector_thumbnail", side_effect=render):
        assert ensure_collection_thumbnail(collection, tmp_path, generate=True, force=True) is None
        assert not would_generate_thumbnail(collection, tmp_path, generate=True)
        assert not register_collection_thumbnail(collection, destination, catalog_root=tmp_path)
    assert legend.read_bytes() == destination.read_bytes() == JPEG_BYTES
    assert document.read_bytes() == before


@pytest.mark.unit
@pytest.mark.parametrize(
    "href",
    [
        r"\\unavailable\share\legend.jpg",
        "//unavailable/share/legend.jpg",
        r"/\unavailable/share/legend.jpg",
        r"\\?\UNC\unavailable\share\legend.jpg",
    ],
)
def test_unc_item_claim_does_not_access_network_share(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, href: str
) -> None:
    from portolan_core import stac_links

    collection = _vector_collection(tmp_path)
    document = collection / "collection.json"
    (collection / "scene.json").write_text(
        json.dumps({"assets": {"legend": {"href": href, "roles": ["legend"]}}})
    )
    data = json.loads(document.read_text())
    data["links"] = [{"rel": "item", "href": "scene.json"}]
    document.write_text(json.dumps(data))
    thumbnail = collection / "roads.thumb.jpg"
    thumbnail.write_bytes(JPEG_BYTES)

    is_absolute = Path.is_absolute
    contained_path = stac_links.contained_path

    def windows_absolute(path: Path) -> bool:
        return str(path) == str(Path(href)) or is_absolute(path)

    def guarded_contained_path(
        root: Path, path: Path, *, physical: Path | None = None
    ) -> Path | None:
        assert "unavailable" not in str(path), "network path reached filesystem resolution"
        return contained_path(root, path, physical=physical)

    monkeypatch.setattr(Path, "is_absolute", windows_absolute)
    monkeypatch.setattr(stac_links, "contained_path", guarded_contained_path)
    assert register_collection_thumbnail(collection, thumbnail, catalog_root=tmp_path)
    assert _read_assets(collection)["thumbnail"]["href"] == "./roads.thumb.jpg"


@pytest.mark.unit
def test_unreadable_item_does_not_discard_sibling_claims(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from portolan_cli.collection_thumbnail import (
        ensure_collection_thumbnail,
        would_generate_thumbnail,
    )

    collection = _vector_collection(tmp_path)
    document = collection / "collection.json"
    destination = collection / "roads.thumb.jpg"
    destination.write_bytes(JPEG_BYTES)
    blocked = collection / "blocked.json"
    blocked.write_text("{}")
    (collection / "readable.json").write_text(
        json.dumps(
            {
                "assets": {"legend": {"href": "./roads.thumb.jpg", "roles": ["legend"]}},
            }
        )
    )
    data = json.loads(document.read_text())
    data["links"] = [{"rel": "item", "href": name} for name in ("blocked.json", "readable.json")]
    document.write_text(json.dumps(data))
    before = document.read_bytes()
    original_stat = type(blocked).stat

    def stat_path(path: Path, *, follow_symlinks: bool = True) -> os.stat_result:
        if path == blocked:
            raise PermissionError("Item directory is inaccessible")
        return original_stat(path, follow_symlinks=follow_symlinks)

    monkeypatch.setattr(type(blocked), "stat", stat_path)
    with patch("portolan_cli.collection_thumbnail.generate_vector_thumbnail") as render:
        assert not would_generate_thumbnail(collection, tmp_path, generate=True)
        assert ensure_collection_thumbnail(collection, tmp_path, generate=True, force=True) is None
    render.assert_not_called()
    assert not register_collection_thumbnail(collection, destination)
    assert destination.read_bytes() == JPEG_BYTES
    assert document.read_bytes() == before


@pytest.mark.unit
@pytest.mark.parametrize("owner", ["collection", "item"])
def test_render_cannot_shadow_encoded_asset_href(tmp_path: Path, owner: str) -> None:
    from portolan_cli.collection_thumbnail import (
        ensure_collection_thumbnail,
        would_generate_thumbnail,
    )
    from portolan_core.stac_links import contained_asset_path

    collection = _vector_collection(tmp_path, "roads%20A")
    destination = collection / "roads%20A.thumb.jpg"
    legend = collection / "roads A.thumb.jpg"
    legend.write_bytes(JPEG_BYTES)
    href = "./roads%20A.thumb.jpg"
    asset = {"href": href, "roles": ["legend"]}
    document = collection / "collection.json"
    data = json.loads(document.read_text())
    if owner == "collection":
        data["assets"]["legend"] = asset
    else:
        (collection / "scene.json").write_text(json.dumps({"assets": {"legend": asset}}))
        data["links"] = [{"rel": "item", "href": "scene.json"}]
    document.write_text(json.dumps(data))
    assert contained_asset_path(tmp_path, collection, href) == legend

    def render(**kwargs: Any) -> Path:
        assert kwargs["geoparquet_path"] == collection / "roads%20A.parquet"
        destination.write_bytes(JPEG_BYTES + b"rendered")
        return destination

    with patch("portolan_cli.collection_thumbnail.generate_vector_thumbnail", side_effect=render):
        assert not would_generate_thumbnail(collection, tmp_path, generate=True)
        assert ensure_collection_thumbnail(collection, tmp_path, generate=True) is None
    assert not destination.exists()
    assert contained_asset_path(tmp_path, collection, href) == legend
    assert legend.read_bytes() == JPEG_BYTES


@pytest.mark.unit
@pytest.mark.parametrize("alias", ["same", "hardlink"])
def test_force_preserves_authored_thumbnail_metadata(tmp_path: Path, alias: str) -> None:
    from portolan_cli.collection_thumbnail import ensure_collection_thumbnail
    from portolan_core.checksums import file_fields

    collection = _vector_collection(tmp_path)
    thumbnail = collection / "thumbnail.png"
    thumbnail.write_bytes(PNG_BYTES)
    original = thumbnail
    if alias == "hardlink":
        original = collection / "curated.png"
        original.hardlink_to(thumbnail)
    authored = {
        "href": f"./{original.name}",
        "type": "image/png",
        "roles": ["thumbnail"],
        "title": "Authored map",
        "description": "Visual overview",
        "custom:field": {"value": 12},
        "file:size": 1,
        "file:checksum": "stale",
    }
    _write_collection(collection, _read_assets(collection) | {"thumbnail": authored})
    assert ensure_collection_thumbnail(collection, tmp_path, generate=True, force=True) == thumbnail
    result = _read_assets(collection)["thumbnail"]
    assert result == {
        **authored,
        "href": "./thumbnail.png",
        **file_fields(thumbnail),
    }
    assert thumbnail.read_bytes() == PNG_BYTES
    assert register_collection_thumbnail(collection, thumbnail, title="Updated title")
    assert _read_assets(collection)["thumbnail"] == {**result, "title": "Updated title"}


@pytest.mark.unit
def test_force_preserves_multirole_thumbnail_and_metadata(tmp_path: Path) -> None:
    from portolan_cli.collection_thumbnail import ensure_collection_thumbnail

    collection = _vector_collection(tmp_path)
    thumbnail = collection / "roads.thumb.jpg"
    thumbnail.write_bytes(JPEG_BYTES)
    assets = _read_assets(collection) | {
        "thumbnail": {
            "href": "./roads.thumb.jpg",
            "roles": ["thumbnail", "visual"],
            "title": "Authored map",
            "description": "Visual overview",
        },
    }
    document = _write_collection(collection, assets)
    before = document.read_bytes()
    with patch("portolan_cli.collection_thumbnail.generate_vector_thumbnail") as render:
        assert ensure_collection_thumbnail(collection, tmp_path, generate=True, force=True) is None
    render.assert_not_called()
    assert not register_collection_thumbnail(collection, thumbnail)
    assert document.read_bytes() == before
    assert thumbnail.read_bytes() == JPEG_BYTES


@pytest.mark.unit
def test_adopts_conventional_alias_using_the_actual_media_type(tmp_path: Path) -> None:
    from portolan_cli.collection_thumbnail import (
        ensure_collection_thumbnail,
        would_generate_thumbnail,
    )

    collection = _vector_collection(tmp_path)
    target = collection / "image.jpg"
    target.write_bytes(JPEG_BYTES)
    (collection / "preview.svg").symlink_to(target)

    with patch("portolan_cli.collection_thumbnail.generate_vector_thumbnail") as render:
        assert would_generate_thumbnail(collection, tmp_path, generate=True)
        assert ensure_collection_thumbnail(collection, tmp_path, generate=True) == target

    render.assert_not_called()
    thumbnail = _thumbnail_assets(collection)["thumbnail"]
    assert thumbnail["href"] == "./image.jpg"
    assert thumbnail["type"] == "image/jpeg"


@pytest.mark.unit
@pytest.mark.parametrize("literal_only", [False, True])
def test_encoded_item_thumbnail_uses_the_owned_document(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, literal_only: bool
) -> None:
    from portolan_cli.collection_thumbnail import ensure_collection_thumbnail

    collection = tmp_path / "imagery"
    document = _write_collection(collection)
    scene = collection / "scene"
    scene.mkdir()
    literal = scene / "old%20item.json"
    item = literal if literal_only else scene / "old item.json"
    if not literal_only:
        if not hasattr(os, "mkfifo"):
            pytest.skip("Named pipes require POSIX")
        os.mkfifo(literal)
    thumbnail = scene / "preview.jpg"
    thumbnail.write_bytes(JPEG_BYTES)
    item.write_text(
        json.dumps(
            {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [0, 0]},
                "assets": {"thumbnail": {"href": "preview.jpg", "roles": ["thumbnail"]}},
            }
        ),
        encoding="utf-8",
    )
    data = json.loads(document.read_text(encoding="utf-8"))
    data["links"] = [{"rel": "item", "href": "scene/old%20item.json"}]
    document.write_text(json.dumps(data), encoding="utf-8")
    original_open = Path.open

    def guarded_open(path: Path, *args: Any, **kwargs: Any) -> Any:
        if not literal_only:
            assert path != literal, "Attempted to open a FIFO"
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", guarded_open)
    assert ensure_collection_thumbnail(collection, tmp_path, generate=True) == thumbnail
    assert _read_assets(collection)["thumbnail"]["href"] == "./scene/preview.jpg"


@pytest.mark.unit
@pytest.mark.parametrize("adopt", [False, True])
def test_extraction_validates_selected_thumbnail_before_writing(
    tmp_path: Path, adopt: bool
) -> None:
    from portolan_cli.collection_thumbnail import ensure_collection_thumbnail
    from portolan_cli.input_hardening import InputValidationError

    collection = _vector_collection(tmp_path)
    thumbnail = collection / ("preview.jpg" if adopt else "roads.thumb.jpg")
    if adopt:
        thumbnail.write_bytes(JPEG_BYTES)
    before = (collection / "collection.json").read_bytes()

    def reject(path: Path) -> None:
        assert path == thumbnail
        raise InputValidationError("Unsafe extraction thumbnail")

    with (
        patch("portolan_cli.collection_thumbnail.generate_vector_thumbnail") as render,
        pytest.raises(InputValidationError, match="Unsafe extraction thumbnail"),
    ):
        ensure_collection_thumbnail(
            collection, tmp_path, generate=True, validate_destination=reject
        )
    render.assert_not_called()
    assert (collection / "collection.json").read_bytes() == before
    assert not (collection / "versions.json").exists()
    assert thumbnail.exists() == adopt
