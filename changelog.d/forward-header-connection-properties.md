### Changes

- `ICEBERG_REST` connection configurations now forward all `header.*` properties to the remote REST catalog client rather than filtering to an allowlist, allowing custom connection-level headers while preserving connection-over-catalog precedence. Deployments with existing `header.*` properties stored on connection configs will start forwarding those headers after upgrade.
