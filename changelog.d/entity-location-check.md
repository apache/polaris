### New Features

- New Beta Management API operation `checkEntityLocations`
  (`GET /api/management/v1/catalogs/{catalogName}/entity-locations/check`) reports the Iceberg
  tables and views of a catalog whose locations are incompatible with structured table locations,
  for example to find the affected entities before turning off `ALLOW_UNSTRUCTURED_TABLE_LOCATION`.
  It is read-only, paginated, and requires the new authorizable operation `CHECK_ENTITY_LOCATIONS`,
  which maps to the `CATALOG_MANAGE_METADATA` privilege (`catalog-metadata-manage` in Ranger). Its
  page sizes are set by the new `ENTITY_LOCATION_CHECK_DEFAULT_PAGE_SIZE` and
  `ENTITY_LOCATION_CHECK_MAX_PAGE_SIZE` features.
