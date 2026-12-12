---
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
title: Configuring Cloudflare R2 Storage
linkTitle: Configuring Cloudflare R2 Storage
type: docs
weight: 615
---

Cloudflare R2 supports the S3 API, so use the `S3` storage type for an R2 catalog. R2 does not
provide STS. To vend credentials, set the catalog's credential vending mechanism to
`R2_LOCAL_SIGNING`.

Polaris uses a parent R2 API token from the server configuration to sign temporary credentials
locally. Each credential covers one bucket and only the key prefixes for the table. Polaris does
not contact Cloudflare to vend a credential. For details on R2 tokens and credentials, see
[Authentication](https://developers.cloudflare.com/r2/api/tokens/) and
[Temporary credentials](https://developers.cloudflare.com/r2/api/s3/temporary-credentials/) in the
Cloudflare R2 documentation.

R2 support is included in the Polaris server by default.

{{< alert warning >}}
Setting `stsUnavailable` to `true` turns off credential vending. The [S3-compatible
endpoints]({{% relref "configuring-aws-s3-cloud-storage-specific#s3-compatible-endpoints" %}})
section recommends this setting for S3-compatible stores without STS. On R2, leave the flag unset
or `false`. `R2_LOCAL_SIGNING` works without STS, and Polaris rejects a catalog that uses this
mechanism with the flag set to `true`.
{{< /alert >}}

## Before you start

You need:

- A Cloudflare account ID and one or more R2 buckets.
- An R2 API token with Object Read and Write permission on every bucket your catalogs use.
  A vended credential cannot grant more access than its parent token. Scope the token to just
  those buckets. See [Limits](#limits).
- The token's access key ID and secret access key.

## Configure the parent token

Configure the parent token only on the Polaris server. The catalog's storage configuration contains
no secrets. R2 has no ambient credential chain, so Polaris cannot vend credentials for a catalog
without a configured token.

Set the default parent token through environment variables, so the secret stays out of
configuration files. In Kubernetes, use the property names as the variable names and take the
values from a `Secret` or an external secret store. Do not put the secret access key in the pod
spec as plain text.

```yaml
env:
- name: "polaris.storage.cloudflare-r2.access-key"
  valueFrom:
    secretKeyRef:
      name: polaris-r2-parent-token
      key: access-key
- name: "polaris.storage.cloudflare-r2.secret-key"
  valueFrom:
    secretKeyRef:
      name: polaris-r2-parent-token
      key: secret-key
```

From a shell or a script, use `POLARIS_STORAGE_CLOUDFLARE_R2_ACCESS_KEY` and
`POLARIS_STORAGE_CLOUDFLARE_R2_SECRET_KEY`. See
[Configuring Polaris]({{% relref "../configuring-polaris" %}}) for the two naming conventions.

Set both properties for the default token. If you set only one, Polaris ignores the token and the
production readiness checks report the missing property. Polaris reads tokens at startup. To change
a token, update its properties and restart Polaris.

For the full list of `polaris.storage.cloudflare-r2` properties, see the
[configuration reference]({{% relref "../configuration-reference#polarisstoragecloudflare-r2" %}}).

### Named tokens

Before you enable `RESOLVE_CREDENTIALS_BY_STORAGE_NAME`, check any AWS and Azure catalogs that set
`storageName`. They also use their named credentials when the flag is on.

To use different parent tokens for different R2 catalogs, enable the flag and set one token per
storage name.

```properties
polaris.features."RESOLVE_CREDENTIALS_BY_STORAGE_NAME"=true
```

```yaml
env:
- name: "polaris.storage.cloudflare-r2.team-a.access-key"
  valueFrom:
    secretKeyRef:
      name: polaris-r2-team-a-token
      key: access-key
- name: "polaris.storage.cloudflare-r2.team-a.secret-key"
  valueFrom:
    secretKeyRef:
      name: polaris-r2-team-a-token
      key: secret-key
```

Set `storageName` in the catalog's storage configuration as shown in
[Create an R2 catalog](#create-an-r2-catalog).

When the flag is off (the default), Polaris ignores `storageName` and uses the default token for
every R2 catalog. With the flag on, you can still use the default token by omitting `storageName`.
If you specify a name, it must match a configured token, including case. Polaris rejects an unknown
name without falling back to the default token.

Set both `access-key` and `secret-key` for each named token. If you set only one, Polaris fails
to start.

A variable named after the property works for any storage name. The uppercase form works only for
storage names made up of lowercase letters and digits with no separators. For example,
`POLARIS_STORAGE_CLOUDFLARE_R2_PROD_ACCESS_KEY` sets the access key for `prod`, but Polaris
silently ignores `POLARIS_STORAGE_CLOUDFLARE_R2_TEAM_A_ACCESS_KEY`.

Quote any storage name that contains a dot, as in
`polaris.storage.cloudflare-r2."prod.eu".access-key`. Without the quotes, Polaris fails to start.

## Allow the mechanism in the realm

The realm allows only the mechanisms listed in `SUPPORTED_S3_CREDENTIAL_VENDING_MECHANISMS`.
The default is `["STS"]`. Add `R2_LOCAL_SIGNING` to allow R2 catalogs.

```properties
polaris.features."SUPPORTED_S3_CREDENTIAL_VENDING_MECHANISMS"=["STS","R2_LOCAL_SIGNING"]
```

This setting applies to all realms. To enable local signing for just one realm, use
`polaris.features.realm-overrides."<realm>".overrides."SUPPORTED_S3_CREDENTIAL_VENDING_MECHANISMS"`.
You can also set `RESOLVE_CREDENTIALS_BY_STORAGE_NAME` for all realms or for one realm. The parent
tokens are server-wide. See [Limits](#limits).

An R2 catalog sets an S3 endpoint, so leave the realm feature `ALLOW_SETTING_S3_ENDPOINTS` at its
default of `true`. For details on the realm's list of mechanisms, see the [S3 storage
guide]({{% relref "configuring-aws-s3-cloud-storage-specific#credential-vending-mechanisms" %}}).

## Create an R2 catalog

Use the Polaris admin bearer token in the `Authorization` header. See
[Configuring Polaris for Production]({{% relref "." %}}) for how to bootstrap and issue admin
tokens.

```bash
curl -X POST https://<polaris-host>/management/v1/catalogs \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
        "catalog": {
          "type": "INTERNAL",
          "name": "warehouse_r2",
          "properties": { "default-base-location": "s3://warehouse-bucket/prod/" },
          "storageConfigInfo": {
            "storageType": "S3",
            "credentialVendingMechanism": "R2_LOCAL_SIGNING",
            "endpoint": "https://<account-id>.r2.cloudflarestorage.com",
            "pathStyleAccess": true,
            "region": "auto",
            "allowedLocations": ["s3://warehouse-bucket/prod/"]
          }
        }
      }'
```

To select a named token, add `"storageName": "team-a"` to `storageConfigInfo`.

Polaris checks the storage configuration whenever you create or update a catalog. It returns
HTTP 400 if the configuration fails any of these checks.

- `endpoint` is exactly `https://<account-id>.r2.cloudflarestorage.com`, or
  `https://<account-id>.<jurisdiction>.r2.cloudflarestorage.com` for a bucket in a
  [jurisdiction](https://developers.cloudflare.com/r2/reference/data-location/). The account ID has
  32 lowercase hexadecimal characters. The jurisdiction is `eu`, `fedramp`, or `us`. Omit the port,
  path, query, and user information.
- `pathStyleAccess` is `true`.
- `region` is `auto`.
- Leave the STS and KMS key fields unset (`roleArn`, `externalId`, `stsEndpoint`,
  `endpointInternal`, `currentKmsKey`, `allowedKmsKeys`, `encryptionKeys`, and `decryptionKeys`).
- Leave `stsUnavailable` unset or set it to `false`. R2 has no KMS, so local signing ignores
  `kmsUnavailable`. Any value is valid.
- Allowed locations cannot contain an empty path segment (`//` after the bucket name).
- Configure a parent token for the catalog. If none is configured, the error names the properties
  to set.

### Table locations

Keep all locations for a table in one bucket. An R2 temporary credential covers a single bucket,
so Polaris cannot vend one if the table spans multiple buckets.

A table at the bucket root (`s3://warehouse-bucket` or `s3://warehouse-bucket/`) gets a credential
for the whole bucket. Put the table under a prefix to avoid granting access to the whole bucket.

## What clients receive

When a client requests vended credentials on a table load, Polaris returns these properties.

| Property | Value |
|----------|-------|
| `s3.access-key-id` | The access key ID of the parent token |
| `s3.secret-access-key` | A temporary secret for this credential |
| `s3.session-token` | The session token for this credential |
| `s3.session-token-expires-at-ms` | Expiration time in milliseconds since the Unix epoch |
| `s3.endpoint` | The catalog's `endpoint` |
| `s3.path-style-access` | `true` |
| `client.region` | `auto` |
| `client.refresh-credentials-endpoint` | The catalog endpoint for refreshing the credential, when Polaris provides one |

The credential is read-only if Polaris grants only read access for the request. Otherwise it is
read-write. `STORAGE_CREDENTIAL_DURATION_SECONDS` sets its lifetime and defaults to one hour. See
[Credential refresh]({{% relref "../../vended-credentials#credential-refresh" %}}) and
[Revoking table access]({{% relref "../../vended-credentials#revoking-table-access" %}}) for how
clients renew credentials and what happens after a privilege is revoked.

If the client does not request vended credentials, Polaris returns only `s3.endpoint`,
`s3.path-style-access`, and `client.region`. The client must supply its own R2 credentials.

## Limits

Before you enable local signing, review these limits of R2 credentials.

1. A read-write credential can also delete and list objects within its prefixes. R2 has no finer
   object scope.
2. STS limits each catalog to its own role. R2 parent tokens are server-wide, and every realm
   that allows `R2_LOCAL_SIGNING` can use them. Anyone with `CATALOG_CREATE` or
   `CATALOG_WRITE_PROPERTIES` can choose the catalog's buckets and endpoint within the parent
   token's permissions. Scope each parent token to the buckets its catalogs need.
3. When `RESOLVE_CREDENTIALS_BY_STORAGE_NAME` is on, a catalog update can change `storageName`.
   Users with either privilege can select any named token, so tenant isolation depends on who has
   those privileges. Scope each named token as tightly as the default token. Grant the privileges
   only to users you trust with every token.
4. When `RESOLVE_CREDENTIALS_BY_STORAGE_NAME` is off, Polaris ignores `storageName` and uses the
   default token.
5. A vended credential stays valid until it expires. The only way to revoke it early is to revoke
   the parent token in Cloudflare.
6. Clients can see the parent token's access key ID and the Cloudflare account ID in the vended
   credential. They never receive the parent token's secret access key.
7. A table at the bucket root gets a credential for the whole bucket.
8. A table whose locations span more than one bucket cannot get a credential.

## Troubleshooting

| Symptom | Cause and fix |
|---------|---------------|
| Catalog create or update fails with `S3 credential vending mechanism R2_LOCAL_SIGNING is not enabled in this realm` | Add `R2_LOCAL_SIGNING` to `SUPPORTED_S3_CREDENTIAL_VENDING_MECHANISMS` for the realm. |
| Catalog create or update fails with `S3 credential vending mechanism R2_LOCAL_SIGNING is not available in this server` | The server build does not include the `polaris-extensions-storage-cloudflare-r2` module. |
| Catalog create or update fails with `No default Cloudflare R2 parent token is configured on the server` or `No Cloudflare R2 parent token is configured for storage name '<name>'` | Set the properties named in the error and restart Polaris. |
| Catalog create or update fails with `stsUnavailable must not be true for the R2_LOCAL_SIGNING credential vending mechanism` | Remove `stsUnavailable` from the storage configuration, or set it to `false`. |
| A table load fails with HTTP 500 and `No Cloudflare R2 parent token is configured on the server` or `Storage name '<name>' has no Cloudflare R2 parent token configured on the server` | The server configuration changed after catalog creation. Either the token was removed or `RESOLVE_CREDENTIALS_BY_STORAGE_NAME` changed. A `WARN` message in the server log names the properties to set. |
| A table load fails with `R2 credentials are scoped to one bucket` | The table has locations in different buckets. Use one bucket per table. |
| The server reports `The default Cloudflare R2 parent token is ignored` at startup | Only one of `access-key` and `secret-key` is set. Set both. |

To log credential signing, set the log level of
`org.apache.polaris.extension.storage.cloudflare.r2.CloudflareR2CredentialsStorageIntegration` to
`DEBUG`. Polaris logs one line per credential it signs, with the storage name, bucket, number of
prefixes, scope, and expiration. The log entry omits the key ID, secret, and session token.
Requests served from the credential cache do not produce a log entry.

## Upgrades

- Nodes without the `polaris-extensions-storage-cloudflare-r2` module cannot vend credentials for
  an `R2_LOCAL_SIGNING` catalog. Wait until every node runs a build with the module before you
  create an R2 catalog.
- If you set a `polaris.storage.cloudflare-r2.*` system property on a node without the module,
  the node fails to start with `SRCFG00050`. Set those properties only on nodes that run a build
  with the module.
