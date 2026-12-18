### New Features

- Added Directories (beta), which make objects stored on an object store, including unstructured data
  like images or documents, discoverable alongside Iceberg tables. A directory registers a base location
  in a namespace, and Polaris manages an Iceberg inventory table, named `<directory>__inventory`, that
  external scanning services populate with one row per object. Directories are disabled by default:
  set the `ENABLE_DIRECTORIES` feature flag to `true` to enable the `/polaris/v1/{prefix}/namespaces/{namespace}/directories`
  endpoints. Directories are only supported on internal catalogs.
