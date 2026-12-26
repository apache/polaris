### New Features

- Native S3 catalogs can opt in to renewing vended STS credentials for long-running Iceberg staged
  creates. Iceberg Java FileIO can refresh credentials for the original Polaris-assigned location
  before the table is committed.
