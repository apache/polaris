### Fixes

- Fixed pagination in `listNamespaces`, `listTables`, and `listViews` on local catalogs when
  `ENABLE_ENTITY_LEVEL_LIST_FILTERING` is enabled so unauthorized entities are filtered before
  paginating and never produce empty pages or leak unauthorized entity IDs in `next-page-token`.
