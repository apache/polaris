### New Features

- Added `HIDE_UNAUTHORIZED_NAMESPACES` (`polaris.config.hide-unauthorized-namespaces`, default
  `false`) so unauthorized `namespaceExists`, `loadNamespaceMetadata`, and non-root
  `listNamespaces` requests throw `NoSuchNamespaceException` (404) instead of `ForbiddenException`
  (403), closing the namespace existence oracle while preserving 403 semantics for root listing
  and write operations.
