### New Features

- The `endpoint`, `endpointInternal` and `stsEndpoint` of AWS storage configurations, and the SigV4 connection `stsEndpoint`, must now be absolute http or https URIs with a host. This is checked on catalog create and update. Plain http endpoints log a warning on every validation.

### Breaking changes

- Catalog create and update now reject AWS endpoints that are not absolute http or https URIs with a host. Existing catalogs with such an endpoint reject every update, including property-only changes, until the endpoint is corrected.
- `ALLOW_SETTING_S3_ENDPOINTS` is now checked on every catalog create and update, for the S3 endpoint properties of storage configurations, disabled STS (`stsUnavailable`), and the SigV4 connection `stsEndpoint`. Previously, storage endpoints and `stsUnavailable` were checked only when an update included `storageConfigInfo`, and the SigV4 `stsEndpoint` only on create.

### Upgrade notes

- Before upgrading, check existing AWS catalogs for endpoint values that are not absolute http or https URIs. After upgrading, an invalid endpoint blocks updates to that catalog, even changes to unrelated properties, until it is corrected.
- With `ALLOW_SETTING_S3_ENDPOINTS` set to false, updates to catalogs that have S3 endpoint properties, disabled STS, or a SigV4 `stsEndpoint` are rejected, even when the update doesn't touch them. Remove storage endpoints and disabled STS with a catalog update before setting the flag to false. Connection configuration can only be set on create, so recreate catalogs that have a SigV4 `stsEndpoint`, or keep the flag set to true.
