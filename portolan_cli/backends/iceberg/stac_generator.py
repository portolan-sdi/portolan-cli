"""The ``table:*`` and ``iceberg:*`` STAC fields of a collection, from the ``loadTable`` document.

The backend queries the row count, as merge-on-read ``total-records`` counts deleted rows too.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from portolan_cli.api import sanitize_published_string

if TYPE_CHECKING:
    from portolan_cli.backends.iceberg.rest import LoadTableResult
    from portolan_cli.backends.iceberg.settings import IcebergSettings, StorageSettings

STAC_TABLE_EXTENSION = "https://stac-extensions.github.io/table/v1.2.0/schema.json"
#: The Iceberg extension a collection published as an Iceberg table declares.
#: portolan-spec pins it under incubating/iceberg, next to the partition
#: extension, and serves it from the same host.
STAC_ICEBERG_EXTENSION = "https://schemas.portolan-sdi.org/incubating/iceberg/v1.1.0/schema.json"

# Iceberg type names to STAC Table type names. A parameterized type maps by the name before the
# parenthesis. The CRS has a field of its own in the Iceberg schema, not in the type string.
_TYPE_MAP: dict[str, str] = {
    "long": "int64",
    "int": "int32",
    "double": "float64",
    "float": "float32",
    "string": "string",
    "boolean": "boolean",
    "binary": "binary",
    "date": "date",
    "timestamp": "datetime",
    "timestamptz": "datetime",
    "timestamp_ns": "datetime",
    "timestamptz_ns": "datetime",
    "geometry": "geometry",
    "geography": "geography",
    "decimal": "decimal",
    "uuid": "uuid",
}

# The extension enumerates none, oauth2, and sigv4. A static bearer is an OAuth2 access token
# from an identity provider, so a reader uses the oauth2 mode with it.
_AUTHORIZATION: dict[str, str] = {"none": "none", "oauth2": "oauth2", "bearer": "oauth2"}


def iceberg_type_to_str(iceberg_type: str | dict[str, Any]) -> str:
    """Return the STAC Table extension type name of an Iceberg schema type."""
    if isinstance(iceberg_type, dict):
        return str(iceberg_type.get("type", "struct"))
    name = iceberg_type.split("(", 1)[0].split("[", 1)[0].strip()
    return _TYPE_MAP.get(name, iceberg_type)


def _is_geometry_type(iceberg_type: str | dict[str, Any]) -> bool:
    return iceberg_type_to_str(iceberg_type) in ("geometry", "geography")


def _current_schema_fields(metadata: dict[str, Any]) -> list[dict[str, Any]]:
    schemas = metadata.get("schemas") or []
    current_id = metadata.get("current-schema-id")
    for schema in schemas:
        if schema.get("schema-id") == current_id:
            return list(schema.get("fields", []))
    if schemas:
        return list(schemas[-1].get("fields", []))
    return list((metadata.get("schema") or {}).get("fields", []))


def _default_partition_fields(metadata: dict[str, Any]) -> list[dict[str, Any]]:
    """Return the fields of the default spec in the shape the extension defines."""
    default_id = metadata.get("default-spec-id", 0)
    for spec in metadata.get("partition-specs") or []:
        if spec.get("spec-id") == default_id:
            return [
                {
                    "name": field["name"],
                    "transform": field["transform"],
                    "source-id": field["source-id"],
                    "field-id": field["field-id"],
                }
                for field in spec.get("fields", [])
            ]
    return []


def https_metadata_location(location: str, storage: StorageSettings | None) -> str:
    """Return the HTTPS form of an ``s3://`` location when the store serves one, else the location.

    A path-style endpoint over TLS serves ``s3://bucket/key`` at ``https://<endpoint>/bucket/key``.
    """
    if storage is None or storage.endpoint is None or not storage.use_ssl:
        return location
    if not location.startswith("s3://"):
        return location
    return f"https://{storage.endpoint}/{location[len('s3://') :]}"


def generate_table_metadata(loaded: LoadTableResult, *, row_count: int) -> dict[str, Any]:
    """Return the ``table:*`` fields of the table."""
    fields = _current_schema_fields(loaded.metadata)
    primary_geometry = next(
        (str(field["name"]) for field in fields if _is_geometry_type(field["type"])), None
    )
    return {
        "table:columns": [
            {"name": str(field["name"]), "type": iceberg_type_to_str(field["type"])}
            for field in fields
        ],
        "table:row_count": row_count,
        "table:primary_geometry": primary_geometry,
    }


def generate_collection_metadata(
    loaded: LoadTableResult,
    *,
    settings: IcebergSettings,
    collection: str,
    prefix: str,
    row_count: int,
) -> dict[str, Any]:
    """Return the ``table:*`` and ``iceberg:*`` fields of a collection, for ``collection.json``.

    ``collection`` is the table name and ``prefix`` the REST prefix. The backend sets the assets.
    """
    metadata = generate_table_metadata(loaded, row_count=row_count)
    document = loaded.metadata

    metadata["iceberg:catalog_type"] = "rest"
    # A credential in the URI query is dropped. A local URI has no safe form.
    catalog_uri = sanitize_published_string(settings.uri)
    if catalog_uri:
        metadata["iceberg:catalog_uri"] = catalog_uri
    if prefix:
        metadata["iceberg:rest_prefix"] = prefix
    metadata["iceberg:authorization_type"] = _AUTHORIZATION[settings.auth]
    metadata["iceberg:table_id"] = f"{settings.namespace}.{collection}"
    metadata["iceberg:format_version"] = int(document.get("format-version", 0))

    # The extension says to omit the field for an unpartitioned table.
    partition_spec = _default_partition_fields(document)
    if partition_spec:
        metadata["iceberg:partition_spec"] = partition_spec

    # A file:// location names a path on the machine that ran the command, so it is left out.
    # An s3:// location becomes https when the store serves it, for a serverless reader.
    published_location = sanitize_published_string(
        https_metadata_location(loaded.metadata_location, settings.storage)
    )
    if published_location:
        metadata["iceberg:metadata_location"] = published_location

    # A string, because a JSON double rounds a 64-bit snapshot id above 2^53.
    # A table with no snapshot has no id, and the optional field is omitted.
    current = document.get("current-snapshot-id")
    if current is not None and int(current) != -1:
        metadata["iceberg:current_snapshot_id"] = str(int(current))

    return metadata
