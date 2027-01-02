### Fixes

- `AFTER_DROP_NAMESPACE` events now contain the dropped namespace like other namespace events, so
  Kafka messages include it. For nested namespaces, persisted events now store
  `resource_identifier` with dots (`db.team`) instead of the separator character U+001F. Existing
  rows are not changed, so queries over older events must match both forms.
