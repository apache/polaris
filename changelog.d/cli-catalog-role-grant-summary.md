### Fixes

- `polaris catalog-roles summarize` no longer fails for a role that holds a catalog, table or
  view grant. It read fields that those grant types do not declare, so the command printed part
  of the summary and then exited with an error. Grants on a policy or a semantic model now name
  the object they apply to as well, instead of showing the privilege alone.
