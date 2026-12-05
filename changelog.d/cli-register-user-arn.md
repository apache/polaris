### Fixes

- The CLI now accepts `--user-arn` in `catalogs create` for S3 catalogs. Previously the option was
  documented in the S3 error message and carried through the request, but the argument parser
  rejected it with "unrecognized arguments".
