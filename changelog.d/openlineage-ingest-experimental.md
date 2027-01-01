### Breaking changes

- `ENABLE_OPENLINEAGE_INGEST` now defaults to false, and the OpenLineage ingest API is marked as
  experimental. The bundled ingest provider accepts and discards every event, so clients received a
  success response for lineage that was not recorded. With the flag off, the endpoints return
  `501 Not Implemented` and are not advertised in the catalog configuration response.

### Upgrade notes

- Set `ENABLE_OPENLINEAGE_INGEST` to true to keep the OpenLineage ingest endpoints enabled.
