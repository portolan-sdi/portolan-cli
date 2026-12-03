"""Invariance properties of the portolan-core catalog writer.

``tests/unit/core/test_writer_plan.py`` and
``tests/integration/core/test_writer_apply.py`` pin the writer on one golden
catalog and on hand-picked bad keys. These properties generalize them over
generated catalogs and generated keys. Each property cites the sentence of
portolan-spec, or of a standard the spec builds on, that makes it a
requirement. The spec quotes come from portolan-spec at commit d48bae0.
"""

from __future__ import annotations

import copy
import json
import os
import random
import tempfile
from pathlib import Path
from typing import Any, NamedTuple
from urllib.parse import quote

import pytest
from hypothesis import assume, example, given
from hypothesis import strategies as st
from rashid_core.api import bundled_profile_versions, profile_uri, resolve_local_href

from portolan_core import writer
from tests.integration.core.test_writer_apply import _tree

pytestmark = pytest.mark.unit

PROFILE = "https://schemas.portolan-sdi.org/portolan/v0.3.0/schema.json"
SLUG = st.text(alphabet="abcdefghijklmnopqrstuvwxyz0123456789-", min_size=1, max_size=8).map(
    lambda s: "c" + s
)
TITLE = st.text(
    alphabet=st.characters(categories=("L", "N", "Zs"), max_codepoint=0x24F),
    min_size=1,
    max_size=12,
).filter(str.strip)

# RFC 3986 pchar, a space, and non-ASCII letters whose casefold is the same letter.
PCHAR = "abcdefghijklmnopqrstuvwxyz0123456789-._~!$&'()*+,;=:@"
NAME = (
    st.text(alphabet=PCHAR + " éñü", min_size=1, max_size=8)
    .map(lambda s: "c" + s)
    .filter(lambda name: name[1] != ":")
)
# What quote must keep literal in a path, besides the unreserved characters.
SUB_DELIMS = "/!$&'()*+,;=:@"
AUTH_REFS = st.lists(st.sampled_from(["s3", "oidc", "key"]), min_size=1, max_size=2, unique=True)

OTHER_LINKS = st.builds(
    lambda rel, slug, title, refs: {
        "rel": rel,
        "href": f"https://example.org/{slug}",
        "type": "text/html",
        "title": title,
        **({"auth:refs": refs} if refs else {}),
    },
    st.sampled_from(["via", "license", "related"]),
    SLUG,
    TITLE,
    st.one_of(st.none(), AUTH_REFS),
)

# Rashid reads an item by its type, so an item id may be a container file stem.
_WINDOWS_DEVICES = {
    "con",
    "prn",
    "aux",
    "nul",
    *(f"{d}{n}" for d in ("com", "lpt") for n in range(10)),
}


def fits_a_windows_folder(key: str) -> bool:
    """NTFS refuses these characters, a device name, and a name that ends in a dot or a space."""
    return not any(
        set(part) & set('<>:"|?*') or part[-1] in ". " or part.split(".")[0] in _WINDOWS_DEVICES
        for part in key.split("/")
    )


def assume_keys_fit_this_host(*plans: writer.WritePlan) -> None:
    """Leave out an example that a local folder on Windows cannot hold."""
    if os.name == "nt":
        assume(all(fits_a_windows_folder(op.key) for plan in plans for op in plan.operations))


ITEM_ID = st.one_of(st.sampled_from(["catalog", "collection"]), SLUG)

STYLE_ASSET = {"href": "./styles/default.json", "roles": ["style", "default"]}

Documents = dict[str, dict[str, Any]]
Input = tuple[Documents, dict[str, str]]


def _container(kind: str, node_id: str, title: str) -> dict[str, Any]:
    node: dict[str, Any] = {
        "type": kind,
        "stac_version": "1.1.0",
        "stac_extensions": [PROFILE],
        "id": node_id,
        "title": title,
        "description": f"The {title} {kind.lower()}.",
        "links": [],
    }
    if kind == "Collection":
        node["license"] = "CC-BY-4.0"
        node["extent"] = {
            "spatial": {"bbox": [[-5.0, 36.0, -4.0, 37.0]]},
            "temporal": {"interval": [["2024-01-01T00:00:00Z", None]]},
        }
        node["assets"] = {"data": {"href": "./data.parquet", "roles": ["data"]}}
    return node


def _item(item_id: str, title: str | None) -> dict[str, Any]:
    properties: dict[str, Any] = {"datetime": "2024-06-01T00:00:00Z"}
    if title is not None:
        properties["title"] = title
    return {
        "type": "Feature",
        "stac_version": "1.1.0",
        "id": item_id,
        "geometry": {"type": "Point", "coordinates": [-4.5, 36.5]},
        "bbox": [-4.5, 36.5, -4.5, 36.5],
        "properties": properties,
        "assets": {"data": {"href": f"./{item_id}.tif", "roles": ["data"]}},
        "links": [],
    }


# The shrunk failure: an item with the id "catalog" in collection c0.
ITEM_NAMED_CATALOG: Input = (
    {
        "catalog.json": _container("Catalog", "root", "Root"),
        "c0/collection.json": _container("Collection", "c0", "Zero"),
        "c0/catalog/catalog.json": _item("catalog", None),
    },
    {f"{d}{n}": f"# {n}\n" for d in ("", "c0/") for n in ("README.md", "AGENTS.md")},
)


@st.composite
def catalogs(draw: st.DrawFn) -> Input:
    """A root catalog, an optional theme catalog, and 1 to 3 collections of 0 to 3 items."""
    documents: Documents = {"catalog.json": _container("Catalog", "root", draw(TITLE))}
    theme = draw(st.one_of(st.none(), NAME))
    if theme is not None:
        documents[f"{theme}/catalog.json"] = _container("Catalog", theme, draw(TITLE))
    for name in draw(st.lists(NAME, min_size=1, max_size=3, unique=True)):
        if name == theme:
            continue
        directory = f"{theme}/{name}" if theme and draw(st.booleans()) else name
        documents[f"{directory}/collection.json"] = _container("Collection", directory, draw(TITLE))
        if draw(st.booleans()):
            # formats.md: a collection names its MapLibre style with a style asset.
            documents[f"{directory}/collection.json"]["assets"]["style"] = dict(STYLE_ASSET)
            documents[f"{directory}/styles/default.json"] = {"version": 8, "layers": []}
        for item_id in draw(st.lists(ITEM_ID, max_size=3, unique=True)):
            title = draw(st.one_of(st.none(), TITLE))
            documents[f"{directory}/{item_id}/{item_id}.json"] = _item(item_id, title)
    # Links the planner does not make pass through in their input order.
    for key, node in documents.items():
        if key.endswith("default.json"):
            continue
        node["links"] = draw(st.lists(OTHER_LINKS, max_size=3))
        if key != "catalog.json" and draw(st.booleans()):
            # A made link keeps the extra fields of an input link to the same target.
            depth = key.count("/")
            extra = {"title": draw(TITLE), "auth:refs": draw(AUTH_REFS)}
            node["links"].append({"rel": "root", "href": "../" * depth + "catalog.json", **extra})
    documentation = {
        f"{key.rsplit('/', 1)[0] + '/' if '/' in key else ''}{name}": f"# {name}\n"
        for key, node in documents.items()
        if node.get("type") in ("Catalog", "Collection")
        for name in ("README.md", "AGENTS.md")
    }
    return documents, documentation


BASE = "https://data.example.org/pub"


class Publication(NamedTuple):
    """A catalog with the key prefix and the base URL that publish it."""

    documents: Documents
    documentation: dict[str, str]
    key_prefix: str
    base_url: str | None


@st.composite
def publications(draw: st.DrawFn) -> Publication:
    """A catalog, an optional key prefix, and an optional base URL with absolute asset hrefs."""
    documents, documentation = draw(catalogs())
    tops = sorted({key.split("/")[0] for key in documents if "/" in key})
    # A prefix can have the name of a collection directory.
    prefix = draw(st.sampled_from(["", "pub/demo", *tops]))
    base = draw(st.sampled_from([None, BASE]))
    for key, node in documents.items():
        for asset in node.get("assets", {}).values():
            target = resolve_local_href(key, asset["href"])
            if base is not None and target is not None and draw(st.booleans()):
                asset["href"] = f"{base}/{quote(target.as_posix(), safe=SUB_DELIMS)}"
    return Publication(documents, documentation, prefix, base)


def _shuffled(value: Any, rng: random.Random) -> Any:
    """``value`` with the keys of every JSON object in a random order."""
    if isinstance(value, dict):
        keys = list(value)
        rng.shuffle(keys)
        return {key: _shuffled(value[key], rng) for key in keys}
    if isinstance(value, list):
        return [_shuffled(entry, rng) for entry in value]
    return value


def _parsed(plan: writer.WritePlan) -> list[tuple[str, str, Any]]:
    """Each operation as (key, media type, parsed JSON or text)."""
    parsed: list[tuple[str, str, Any]] = []
    for op in plan.operations:
        assert isinstance(op, writer.PutOperation)
        body = op.content.decode()
        parsed.append(
            (op.key, op.media_type, json.loads(body) if op.key.endswith(".json") else body)
        )
    return parsed


@given(catalog=catalogs())
def test_equal_input_gives_an_equal_plan(catalog: Input) -> None:
    """best-practices/git-backed-catalogs.md, Keep the tools and inputs:
    "Generated output should be deterministic."

    Two equal inputs built apart, not one object planned twice, give equal plans.
    """
    documents, documentation = catalog
    assert writer.plan_catalog(documents, documentation) == writer.plan_catalog(
        copy.deepcopy(documents), dict(documentation)
    )


@given(catalog=catalogs(), seed=st.integers(min_value=0), indent=st.sampled_from([None, 0, 1, 4]))
def test_key_order_and_whitespace_in_the_input_do_not_change_the_catalog(
    catalog: Input, seed: int, indent: int | None
) -> None:
    """RFC 8259, section 4: "An object is an unordered collection of zero or
    more name/value pairs". Section 2: "Insignificant whitespace is allowed
    before or after any of the six structural characters." core.md, Core
    Structure, requires a valid STAC 1.1.0 catalog, and STAC objects are JSON.

    The input passes through JSON text with shuffled keys and other
    whitespace. Every written document is then the same JSON value, and the
    operations keep their keys, order, and media types. The bytes may differ,
    because the writer keeps the key order of its input on purpose.
    """
    documents, documentation = catalog
    text = json.dumps(_shuffled(documents, random.Random(seed)), indent=indent)
    reordered = json.loads(text)
    assert _parsed(writer.plan_catalog(reordered, documentation)) == _parsed(
        writer.plan_catalog(documents, documentation)
    )


@given(catalog=catalogs())
def test_apply_twice_changes_no_byte_and_a_replan_is_a_fixed_point(catalog: Input) -> None:
    """best-practices/git-backed-catalogs.md, Links and the publish step:
    "one tree of bytes, checked by CI on a laptop or a runner, published
    unchanged." And "TriMet's `tests/test_regen.py` rebuilds the catalog and
    compares it with the committed version".

    The sink holds exactly the planned bytes. A second apply leaves them
    unchanged. A plan made from the written tree is the plan that wrote it.
    """
    plan = writer.plan_catalog(*catalog)
    assume_keys_fit_this_host(plan)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        writer.apply_plan(plan, writer.LocalSink(root))
        first = _tree(root)
        writer.apply_plan(plan, writer.LocalSink(root))
        assert _tree(root) == first
    assert first == {
        op.key: op.content for op in plan.operations if isinstance(op, writer.PutOperation)
    }
    written = {key: json.loads(body) for key, body in first.items() if key.endswith(".json")}
    texts = {key: body.decode() for key, body in first.items() if key.endswith(".md")}
    assert writer.plan_catalog(written, texts) == plan


SEGMENT = st.text(alphabet="abcxyz0123456789_-", min_size=1, max_size=6)


@st.composite
def unsafe_keys(draw: st.DrawFn) -> str:
    """A key that is absolute, holds a parent segment, or starts with a drive."""
    parts = draw(st.lists(SEGMENT, min_size=1, max_size=3))
    leaf = draw(st.sampled_from(["catalog.json", "collection.json"]))
    shape = draw(st.sampled_from(["absolute", "parent", "drive"]))
    if shape == "absolute":
        return "/" + "/".join([*parts, leaf])
    if shape == "parent":
        parts.insert(draw(st.integers(min_value=0, max_value=len(parts))), "..")
        return "/".join([*parts, leaf])
    drive = draw(st.sampled_from("ABCDEXYZabcxyz"))
    return f"{drive}:" + draw(st.sampled_from(["/", ""])) + "/".join([*parts, leaf])


@given(
    catalog=catalogs(), key=unsafe_keys(), place=st.sampled_from(["document", "prefix", "prior"])
)
def test_an_unsafe_key_is_always_refused(catalog: Input, key: str, place: str) -> None:
    """core.md, Core Structure: "A Portolan catalog is a directory of STAC
    metadata and cloud-native geospatial data." Nested Catalogs, Flat
    Collections: "A nested collection's ID is its POSIX path from the catalog
    root".

    A key names a file inside that directory as a path from its root. An
    absolute key, a parent segment, or a drive leaves the directory. The
    planner refuses each one as a document key, a key prefix, or a prior key.
    """
    documents, documentation = catalog
    options: dict[str, Any] = {}
    if place == "document":
        documents[key] = _container("Catalog", "extra", "Extra")
    elif place == "prefix":
        options["key_prefix"] = key.rsplit("/", 1)[0]
    else:
        options["prior_managed_keys"] = [key]
    with pytest.raises(writer.InvalidKeyError):
        writer.plan_catalog(documents, documentation, **options)


@given(catalog=catalogs(), version=st.sampled_from(bundled_profile_versions()))
@example(catalog=ITEM_NAMED_CATALOG, version=bundled_profile_versions()[0])
def test_spec_version_names_the_profile_of_each_document_without_one(
    catalog: Input, version: str
) -> None:
    """core.md, Conformance and Versioning: "Every catalog and collection MUST
    declare the versioned Portolan schema URI ... in its `stac_extensions`
    array."

    A document that declares none gets the profile of ``spec_version``. The
    same input and version give the same plan.
    """
    documents, documentation = catalog
    for node in documents.values():
        node.pop("stac_extensions", None)
    plan = writer.plan_catalog(documents, documentation, spec_version=version)
    for _key, _media_type, body in _parsed(plan):
        if isinstance(body, dict) and body.get("type") in ("Catalog", "Collection"):
            assert body["stac_extensions"] == [profile_uri(version)]
    assert plan == writer.plan_catalog(
        copy.deepcopy(documents), documentation, spec_version=version
    )


@given(catalog=catalogs(), slash=st.booleans())
def test_base_url_gives_each_document_one_absolute_self_link(catalog: Input, slash: bool) -> None:
    """core.md, Links: "STAC requires that a `self` link be absolute."

    Each document gets exactly one ``self`` link. Its href is the base and
    the root-relative key of the document, with each character outside pchar
    percent-encoded. A trailing slash on the base
    changes nothing.
    """
    documents, documentation = catalog
    base = "https://data.example.org/c"
    plan = writer.plan_catalog(documents, documentation, base_url=base + "/" * slash)
    for key, _media_type, body in _parsed(plan):
        if key.endswith(".json") and not key.endswith("default.json"):
            self_links = [link["href"] for link in body["links"] if link["rel"] == "self"]
            assert self_links == [f"{base}/{quote(key, safe=SUB_DELIMS)}"]
    assert plan == writer.plan_catalog(documents, documentation, base_url=base)


@given(catalog=catalogs())
def test_each_style_is_put_first_with_the_style_media_type(catalog: Input) -> None:
    """formats.md, PMTiles: "the style is a MapLibre GL style file ... in a
    `styles/` subdirectory, with media type `application/vnd.mapbox.style+json`".

    A style links to no catalog object, so the planner puts each style before
    every catalog object. Its JSON value is the input value.
    """
    documents, documentation = catalog
    parsed = _parsed(writer.plan_catalog(documents, documentation))
    styles = [key for key in documents if key.endswith("default.json")]
    assert sorted(key for key, _, _ in parsed[: len(styles)]) == sorted(styles)
    for key, media_type, body in parsed[: len(styles)]:
        assert media_type == "application/vnd.mapbox.style+json"
        assert body == documents[key]
