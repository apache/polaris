### Breaking changes

- Servers that only raised a metrics logger category and never set
  `polaris.iceberg-metrics.reporting.type` no longer log Iceberg metrics
  reports. Set `polaris.iceberg-metrics.reporting.type=log` (or `default`)
  to keep logging.

### Upgrade notes

- The default Iceberg metrics reporter is `no-op`
  (`polaris.iceberg-metrics.reporting.type=no-op`). Unchanged installs that
  never set `type` still discard reports. The logging reporter identifier
  is `log`; `default` remains an alias for `log`. `type=log` logs reports
  at INFO; no extra `quarkus.log.category` setting is required.
