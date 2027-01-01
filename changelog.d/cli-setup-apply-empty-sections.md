### Fixes

- `polaris setup apply` no longer fails with an internal error when a section of the configuration
  file is present but empty, such as `namespaces:` with every entry commented out. The command
  stopped part way through, after creating some of the entities. An empty section is now treated
  like an omitted one.
