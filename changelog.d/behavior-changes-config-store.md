### Upgrade notes

- The `polaris.behavior-changes` prefix is removed. Those flags now live under `polaris.features`
  (for example `polaris.features."VALIDATE_VIEW_LOCATION_OVERLAP"`). The old prefix was never
  applied by the configuration store.
