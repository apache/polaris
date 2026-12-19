### New Features

- Added `HIDE_UNAUTHORIZED_NAMESPACES` (`polaris.config.hide-unauthorized-namespaces`, default
  `false`) so unauthorized namespace read probes (`namespaceExists`, `loadNamespaceMetadata`, and
  non-root `listNamespaces` when `ENABLE_ENTITY_LEVEL_LIST_FILTERING` is disabled) throw
  `NoSuchNamespaceException` (404) instead of `ForbiddenException` (403). Root listing, table/view
  operations, and write operations retain their 403 Forbidden semantics.
