# Layer names with a workspace prefix (#768)

The feature type names are `gs:us_states` and `topp:tasmania_roads`.
`--exclude-layers us_states` must remove `gs:us_states` from the run.

## Source

- The upstream service is `https://gs-stable.geo-solutions.it/geoserver/wfs`,
  version 2.0.0.
- The responses date from 2026-11-27.
- The capabilities document keeps these two feature types. It drops the
  `fes:Functions` list and each `MetadataURL`.
- Each link has `{{base_url}}` in place of the upstream origin.
- Each GetFeature response keeps 2 features. Each geometry has 30 vertices or
  fewer.
- Each count says 2.
- The empty GetFeature response at offset 2 is hand-written for the two features.
- The style document keeps the `polygon` style of `gs:us_states`. The
  converter cannot read the other styles.
