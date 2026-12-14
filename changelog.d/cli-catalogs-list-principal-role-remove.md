### Breaking changes

- Removed the `--principal-role` option from `polaris catalogs list`. The option was 
  previously ignored and did not filter catalogs. The management service does not 
  provide an API endpoint for this filtering. Use `polaris catalogs list` to list all catalogs.
