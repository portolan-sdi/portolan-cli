# Write a catalog from Python

The `portolan-core` package publishes a Portolan catalog from your own Python
code. Install it with `pip install portolan-core`, which leaves out the CLI and
the geospatial stack. The writer saves the STAC documents and Markdown files
that you supply. To build those documents from your data files, see
[Build STAC documents from data](#build-stac-documents-from-data), which needs
`portolan-cli`. To also convert the data, use `portolan add`.

For each name and parameter, see the
[catalog writer reference](../reference/python.md).

## Plan the catalog

Pass `plan_catalog` your STAC documents and the text of each `README.md` and
`AGENTS.md`, keyed by path from the catalog root:

```python
--8<-- "examples/python-writer/write_catalog.py:plan"
```

The planner copies your documents and adds the links, titles, and profile URI
that the spec requires. The writes come later, when you call `apply_plan`.

A link that the planner makes keeps the other fields of your link with the
same `rel` and target, such as `auth:refs` or a hand-written `title`.

`plan_catalog` also takes these keyword arguments:

- `spec_version` sets the Portolan profile version, such as `"v0.3.0"`, for a
  catalog or collection that declares no profile. Without it, the planner uses
  the newest profile that `rashid-core` bundles. Set it to make the same
  catalog with each `rashid-core` release.
- `base_url` is the URL of the published catalog root, such as
  `"https://data.example.org/city"`. Each document then gets an absolute
  `self` link. Without it, the planner writes no `self` link, and a `self` link
  in your input stays as it is.
  An absolute asset `href` under this URL maps to the key after it, so the
  planner never deletes that key.
- `key_prefix` puts a prefix, such as `"catalogs/city"`, in front of each key.
  It does not change the `self` links.

### Styles

A collection with PMTiles names its MapLibre style with an asset that has the
`style` role. Put the style JSON in `documents` at the key that the asset
`href` names, such as `parks/styles/default.json`. The planner writes it with
the media type `application/vnd.mapbox.style+json`. Any other key in
`documents` must be a STAC catalog, collection, or item.

## Inspect the plan

A plan is plain data, a list of put and delete operations. You can print it
before a write or assert on it in a test:

```python
--8<-- "examples/python-writer/write_catalog.py:inspect"
```

## Write to a folder

`LocalSink` writes the plan into a folder:

```python
--8<-- "examples/python-writer/write_catalog.py:local"
```

The writer saves only the catalog files. Copy each asset to its `href`
yourself, which for this example means `city-catalog/parks/parks.parquet` and
`city-catalog/parks/thumbnail.png`.

## Write to an object store

`ObstoreSink` accepts any [obstore](https://developmentseed.org/obstore/)
store, such as `S3Store`, `GCSStore`, or `AzureStore`. This example uses an
in-memory store:

```python
--8<-- "examples/python-writer/write_catalog.py:store"
```

`attributes` adds object attributes to each put. A catalog behind a CDN needs
`Cache-Control`, so that readers do not get an old `catalog.json`. The media
type of each file sets `Content-Type`. A `LocalStore` gets no attributes.

For other storage, write a class with the `put` and `delete` methods of the
`Sink` protocol.

## Write from an event loop

A web service that runs in an event loop must not block it. `apply_plan_async`
awaits each operation in plan order. In a service, await it in your handler:

```python
--8<-- "examples/python-writer/write_catalog.py:async"
```

`ObstoreSink` has the `put_async` and `delete_async` methods of the
`AsyncSink` protocol. For other storage, write a class with these two methods.

## Remove files from an earlier publish

The writer never lists your storage. To delete the files that a catalog no
longer needs, store the `managed_keys` of each plan. Pass them to the next
plan as `prior_managed_keys`. In this example, the second plan drops the parks
collection:

```python
--8<-- "examples/python-writer/write_catalog.py:update"
```

Each prior key that the new plan leaves out becomes a delete. That includes a
style file from an earlier plan. Other asset files stay in place, so remove
those yourself. `managed_keys` holds no `key_prefix`, so a
plan with a prefix takes them as they are. On Linux and macOS, `LocalSink`
also removes each folder that a delete leaves empty. It never follows a
symlink to do this. On Windows, the empty folders stay.

On Source Cooperative, use the repository as the bucket. Put the account in
the endpoint, such as `https://data.source.coop/my-account`. With the account as
the bucket, puts succeed but deletes fail with `NoSuchBucket`. `ObstoreSink`
then raises an `OSError` with the key in its message, which says that the object stays.

## Build STAC documents from data

The STAC builders in `portolan_cli.api` make the Items and Collections for
`plan_catalog` from your data files. They need no catalog folder, so a job
that writes straight to object storage can use them. Install them with
`pip install portolan-cli`.

### Build the items

This example reads each GeoParquet file in a folder and makes one Item for
each file:

```python
--8<-- "examples/python-writer/build_item.py:items"
```

STAC requires a WGS84 `bbox`. The `bbox` that
`extract_geoparquet_metadata` reads is in the CRS of the file. `wgs84_bbox`
measures the geometry in the file and returns its WGS84 extent.
`create_item` raises `portolan_core.errors.InvalidBboxError` for a `bbox`
outside WGS84.
`add_projection_extension` keeps the native CRS and `bbox` as `proj:code` and
`proj:bbox`.

### Build the collection

```python
--8<-- "examples/python-writer/build_item.py:collection"
```

Each collection needs at least one provider with the `producer` role and a
thumbnail asset.

### Write the catalog

Convert each object with
`to_dict(include_self_link=False, transform_hrefs=False)` and give the dicts to
`plan_catalog`:

```python
--8<-- "examples/python-writer/build_item.py:write"
```

`transform_hrefs=False` keeps each asset `href` as you set it. A relative
`href` resolves from the folder of its Item, and an absolute URL stays as it
is. The writer sets the `root`, `parent`, `child`, `item`, and `collection`
links, so leave those out. Copy each asset to its `href` yourself. In this example, the asset files are
`wetlands-catalog/wetlands/dc-2023/dc-2023.parquet` and
`wetlands-catalog/wetlands/thumbnail.png`.
