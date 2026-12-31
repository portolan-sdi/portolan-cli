"""Scale-gate constants of add: collection.json writes and full path resolutions. See gates.py."""

from __future__ import annotations

# fmt: off
EXPECTED: dict[tuple[str, str], tuple[int, int]] = {
    ("add-large-vector", "collection_json.writes"): (0, 1),  # finalization:_save_collection_with_links x1
    ("add-large-vector", "path.resolves"): (0, 165),  # portolan_core.stac_links:contained_path x42, portolan_core.stac_links:_visible_files x11
    ("add-many-collections", "collection_json.writes"): (3, 0),  # finalization:_save_collection_with_links x6
    ("add-many-collections", "path.resolves"): (369, 42),  # portolan_core.stac_links:contained_path x202, convert:claim_output x48
    ("add-many-collections-thumbs", "collection_json.writes"): (4, 0),  # finalization:_save_collection_with_links x4, collection_thumbnail:register_collection_thumbnail x4
    ("add-many-collections-thumbs", "path.resolves"): (316, 42),  # portolan_core.stac_links:contained_path x190, portolan_core.stac_links:contained_asset_spellings x40
    ("add-one-collection", "collection_json.writes"): (0, 1),  # finalization:_save_collection_with_links x1
    ("add-one-collection", "path.resolves"): (156, 113),  # convert:claim_output x48, portolan_core.stac_links:contained_path x47
    ("add-rasters", "collection_json.writes"): (0, 3),  # finalization:_save_collection_with_links x1, catalog:ensure_link_titles x1
    ("add-rasters", "path.resolves"): (345, 126),  # portolan_core.stac_links:contained_path x99, preparation:_scan_item_assets x72
    ("add-with-companions", "collection_json.writes"): (0, 1),  # finalization:_save_collection_with_links x1
    ("add-with-companions", "path.resolves"): (291, 113),  # convert:claim_output x96, portolan_core.stac_links:contained_path x59
    ("check-fix-geo-assets", "path.resolves"): (45, 13),  # portolan_core.stac_links:resolve_below x42, convert:claim_output x24
    ("check-fix-missing-rasters", "collection_json.writes"): (0, 3),  # validation.fixers:_write_node x1, finalization:_save_collection_with_links x1
    ("check-fix-missing-rasters", "path.resolves"): (369, 132),  # portolan_core.stac_links:contained_path x116, portolan_core.versions:versions_asset_key x72
    ("check-metadata", "path.resolves"): (39, 22),  # metadata.scan:_scan_item x24, portolan_core.stac_links:contained_asset_spellings x20
    ("re-add-unchanged", "path.resolves"): (12, 47),  # portolan_core.stac_links:local_file x15, discovery:_iter_recursive x9
    ("status", "path.resolves"): (0, 5),  # portolan_core.stac_links:_visible_files x2, catalog:find_catalog_root x1
}
# fmt: on
