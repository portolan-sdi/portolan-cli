# Check an extracted layer

`portolan extract wfs`, `portolan extract arcgis`, and `portolan extract carto`
compare the rows of each layer with the row count of the server, before and
after the download. The result is in `.portolan/extraction-report.json`, in the
`completeness` object of the layer.

| `outcome` | Meaning | Layer |
|---|---|---|
| `verified` | The rows and the count agree, and the end of the layer or the requested limit is confirmed. | Kept |
| `extra` | The download has more rows than the server counts. The count can be old. | Kept, with a warning |
| `unverified` | The count, end-of-layer probe, or row identities do not establish completeness. | Kept, with a warning |
| `short` | The server has more rows than the download. | Fails |
| `changed` | The count changed during the download. | Fails |
| `repeated` | Whole rows came back more than once. | Fails |

`matched` is the count of the server, and `returned` is the number of rows in
the data file.

A server can limit its count. The run therefore also asks for one row after the
last one. A Carto count has no limit, so the run does not ask. The `next_row`
field records the answer:

- `none`: the probe returned no row.
- `found`: the server has more rows, and the layer is `short`.
- `no_answer`: the server gave an error, or it ignores the request to skip rows.
- `unclear`: the server gave a row with no geometry, a row in an unstable or
  unknown order, or an error when the order is unknown. The layer is
  `unverified`, because it may miss rows.
- `null`: the run did not ask.

The run probes ArcGIS layers with object ids and enough rows to match the count.
For WFS 1.1.0 and 2.0.0, it probes downloads that reach the count or have no count,
including non-round counts. It skips the WFS probe when repeated rows are proven
or the requested `--limit` is reached.

A matching count and `none` give `verified` when the other row checks pass.
A Carto table needs only the matching count.
Reaching an explicit `--limit` with a matching count also gives `verified`.
An inconclusive or missing probe otherwise leaves a matching download `unverified`.

When a WFS limits its count, extract the layer in parts with `--bbox`. Each part
must have fewer rows than the limit. For ArcGIS, `--bbox` works only with an
ImageServer.

## Check the position of a WFS layer

`placement` in the `request` object says if the position agrees with the extent
that the server advertises. A very wide extent also holds the data with latitude
and longitude swapped. The position is then `unverified`, `placement_detail`
gives the numbers, and the run prints one warning for all such layers.

When a layer comes back with latitude and longitude swapped, it fails. Try
`--wfs-version 1.0.0`, or `--output-crs` with a projected CRS of the layer.

## Keep a layer that does not match its count

Some servers count rows that they do not send, and some sources change all the
time. To keep such a layer, pass `--allow-incomplete`:

```bash
portolan extract wfs https://example.com/wfs ./output \
  --layers roads --allow-incomplete
```

When the count changes during the download, the run uses its `--retries` first. A
WFS layer with too few rows gets one more attempt, because a page can be lost.
More attempts do not help, because the server sends the same rows again.

Then the layer succeeds with a warning that gives both numbers. The report records
`short` or `changed`, never `verified`. The output may miss rows.

With `--json`, the layer has the same `warnings` and `completeness`.

The option covers row counts only. Repeated rows, swapped axes, a wrong CRS,
and request errors still fail the layer, also when an earlier attempt gave rows.

## Resume a run

`--resume` keeps a successful layer when its file exists and the recorded source
identity (service URL and layer identifier) and content options match the new
request. Changes to options such as `--limit`, `--bbox`, `--where`,
`--include-cols`, `--exclude-cols`, or `--output-crs` trigger a new download.
An older report missing identity or content options also triggers a download.

A layer that `--allow-incomplete` kept depends on the options of the new run:

- With `--allow-incomplete`, the run keeps the layer and does not download it.
- Without it, the run downloads the layer again and applies the full check. If
  the layer fails, nothing is deleted. The earlier, incomplete data file and its
  collection stay in the catalog, and the report records the failure.
