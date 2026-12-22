### Breaking changes

- The event attribute `EventAttributes.GENERIC_TABLE_NAME` has been removed. Generic-table events
  carry the table name in `EventAttributes.TABLE_NAME`, like other table events. Accordingly, the
  OpenTelemetry event listener no longer emits `polaris.generic_table.name` (use
  `polaris.table.name`), and persisted events no longer store a `generic_table_name` property (use
  `table_name`).
- The event attribute `EventAttributes.NAMESPACE_NAME` has been removed. Generic-table and policy
  events now set `EventAttributes.NAMESPACE_FQN`, like Iceberg namespace events. OpenTelemetry
  emits `polaris.namespace.fqn` instead of `polaris.namespace.name`. Kafka and CloudEvents payloads
  use `namespace_fqn` instead of `namespace_name`.
