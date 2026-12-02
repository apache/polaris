### Breaking changes

- Default Iceberg metrics reporter is `no-op` (`polaris.iceberg-metrics.reporting.type=no-op`).
  The logging reporter identifier is `log`; `default` still selects it.

### Fixes

- The logging reporter logs under `org.apache.polaris.service.metrics.LoggingMetricsReporter`.
  Since 1.7.0 the default configuration still turned off
  `org.apache.polaris.service.reporting`. To print reports, set
  `polaris.iceberg-metrics.reporting.type=log` (or `default`) and that logger to `INFO`.
