### New Features

- Added server-side scan planning for Iceberg tables (beta): the `planTableScan` REST endpoint
  returns the files that match a scan. The endpoint is not advertised yet, so Iceberg clients
  can't use it. It is off by default; enable it with `ENABLE_SERVER_SIDE_SCAN_PLANNING`, or per
  catalog with `polaris.config.enable-server-side-scan-planning`. Callers need the
  `TABLE_READ_DATA` privilege. OPA policies must allow the `PLAN_TABLE_SCAN` action. Plans with more
  than `SCAN_PLANNING_MAX_FILES` files are rejected; a delete file counts once for each data file it
  applies to.
