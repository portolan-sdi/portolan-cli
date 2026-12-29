# Check an extracted layer

`portolan extract wfs` and `portolan extract arcgis` compare the rows of each
layer with the row count of the server, before and after the download. The
result is in `.portolan/extraction-report.json`, in the `completeness` object
of the layer.

| `outcome` | Meaning | Layer |
|---|---|---|
| `verified` | The rows and the count agree. | Kept |
| `unverified` | The server gives no count, or some rows are equal and have no id. | Kept, with a warning |
| `short` | The server has more rows than the download. | Fails |
| `extra` | The server counts fewer rows than the download has. | Fails |
| `changed` | The count changed during the download. | Fails |
| `repeated` | Whole rows came back more than once. | Fails |

`matched` is the count of the server, and `returned` is the number of rows in
the data file.

A layer can be `verified` and still miss rows when the server gives a wrong
count that agrees with the download.

## Keep a layer that does not match its count

Some servers estimate their count, and some sources change all the time. To
keep such a layer, pass `--allow-incomplete`:

```bash
portolan extract wfs https://example.com/wfs ./output \
  --layers roads --allow-incomplete
```

The run first uses its `--retries`, because a retry can fix a page that was lost
or a count that changed. Then the layer succeeds with a warning that gives both numbers. The report records
`short`, `extra`, or `changed`, never `verified`. The output may miss rows.

The option covers row counts only. Repeated rows, swapped axes, a wrong CRS,
and request errors still fail the layer, also when an earlier attempt gave rows.

## Resume a run

`--resume` keeps the layers that succeeded. A layer that `--allow-incomplete`
kept depends on the options of the new run:

- With `--allow-incomplete`, the run keeps the layer and does not download it.
- Without it, the run downloads the layer again and applies the full check. If
  the layer fails, the earlier data file stays in the catalog, and the report
  records the failure.
