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
title: Troubleshooting
linkTitle: Troubleshooting
type: docs
weight: 470
---

This page lists recurring Polaris errors, their causes, and how to fix them.

## Credential vending and STS

### Cloud credential vending failures (`403` / `AccessDenied`)

- **Symptom:** A `403 Forbidden` (or `500`) error from the cloud provider during table load or creation—for example an AWS `sts:AssumeRole` `AccessDenied` error, an Azure `AuthorizationPermissionMismatch` error, or `Unable to fetch access credentials <reason>` on GCP. In earlier Polaris releases, these were prefixed with `Failed to get subscoped credentials:`.
- **Cause:** Polaris's own server identity lacks permission to mint short-lived credentials for the catalog's storage (for example `sts:AssumeRole` on the catalog's `roleArn`), or the catalog's role/tenant configuration does not grant access to the target bucket or container.
- **Fix:**
  - **AWS S3:** Verify the Polaris server's IAM identity can call `sts:AssumeRole` on the catalog's `roleArn`, the role's trust policy allows Polaris (including `externalId` if set), and the role has read/write permissions on the table's bucket and prefix.
  - **Azure ADLS:** Verify `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`, and `AZURE_TENANT_ID`, and ensure the service principal has `Storage Blob Data Contributor` (or equivalent) on the storage account or container.
  - **GCP:** Verify the Polaris service account has `roles/iam.serviceAccountTokenCreator` (when impersonating) and storage permissions on the target bucket.
- **See also:** [Vended Credentials Reference]({{% relref "./vended-credentials" %}}), [Configuring AWS S3 Cloud Storage]({{% relref "./configuration/configuring-polaris-for-production/configuring-aws-s3-cloud-storage-specific" %}}), [Configuring Azure Blob Cloud Storage]({{% relref "./configuration/configuring-polaris-for-production/configuring-azure-blob-cloud-storage-specific#verifying-the-setup" %}}), [Configuring GCS Cloud Storage]({{% relref "./configuration/configuring-polaris-for-production/configuring-gcs-cloud-storage-specific" %}}).

### STS on S3-compatible storage (`stsUnavailable`)

- **Symptom:** `400 Bad Request` with `Credential vending was requested for table <namespace.table>, but no credentials are available`, or STS request failures against an S3-compatible object store (such as Apache Ozone S3 gateway or Ceph RGW without STS).
- **Cause:** The S3-compatible backend does not implement AWS STS, or the catalog has `"stsUnavailable": true` while the client still sends `X-Iceberg-Access-Delegation: vended-credentials`.
- **Fix:**
  1. Set `"stsUnavailable": true` in the catalog's `storageConfigInfo` so Polaris skips STS credential vending.
  2. Configure the client with direct object-store credentials and omit `X-Iceberg-Access-Delegation: vended-credentials` (or send `none`). In Spark, remove `spark.sql.catalog.<name>.header.X-Iceberg-Access-Delegation`.
- **See also:** [When delegation cannot be satisfied]({{% relref "./vended-credentials#when-delegation-cannot-be-satisfied" %}}), [S3-compatible endpoints]({{% relref "./configuration/configuring-polaris-for-production/configuring-aws-s3-cloud-storage-specific#s3-compatible-endpoints" %}}), [apache/polaris#5099](https://github.com/apache/polaris/issues/5099), [apache/polaris#3742](https://github.com/apache/polaris/issues/3742), [apache/polaris#2743](https://github.com/apache/polaris/issues/2743).

### STS session-policy size limit

- **Symptom:** `400 Bad Request` with `Packed policy consumes <N>% of allotted space, please use smaller policy.` (prefixed with `Failed to get subscoped credentials:` in earlier releases).
- **Cause:** AWS STS limits packed inline session policies in `AssumeRole` to 2,048 characters. Deeply nested namespaces, long bucket or namespace names, or many table locations in one request can exceed that limit.
- **Fix:** Shorten namespace or prefix names or reduce namespace nesting depth so the generated path ARNs fit within the STS limit. If per-table subscoped STS policies are not required, set `"stsUnavailable": true` on the catalog and configure storage credentials directly on the client.
- **See also:** [Vended Credentials Reference — AWS S3]({{% relref "./vended-credentials#aws-s3" %}}), [apache/polaris#3243](https://github.com/apache/polaris/issues/3243).

## Authorization

### Diagnosing `403 Forbidden` errors

- **Symptom:** `403 Forbidden` with `Principal '<principal>' with activated PrincipalRoles '<roles>' and activated grants via '<entities>' is not authorized for op <OPERATION>` (or `Authorization denied`).
- **Cause:** The principal is missing a link in the RBAC grant chain (`principal → principal role → catalog role → privilege` on the target catalog, namespace, table, or view), or the token's `scope` did not activate the expected principal role.
- **Fix:**
  1. Verify the OAuth token request includes the required `scope` (for example `PRINCIPAL_ROLE:ALL` to activate all granted principal roles, or `PRINCIPAL_ROLE:<name>` for a specific role). Note that omitting `scope` entirely returns `401 Unauthorized`.
  2. Walk the grant chain via the Management API (replace `<polaris-host>`, `<principal>`, `<principal-role>`, `<catalog>`, and `<catalog-role>`):

     ```shell
     # 1. List principal roles assigned to the principal
     curl -s "https://<polaris-host>/api/management/v1/principals/<principal>/principal-roles" \
       -H "Authorization: Bearer $TOKEN" | jq .

     # 2. List catalog roles for the catalog assigned to a principal role
     curl -s "https://<polaris-host>/api/management/v1/principal-roles/<principal-role>/catalog-roles/<catalog>" \
       -H "Authorization: Bearer $TOKEN" | jq .

     # 3. List privileges granted to a catalog role
     curl -s "https://<polaris-host>/api/management/v1/catalogs/<catalog>/catalog-roles/<catalog-role>/grants" \
       -H "Authorization: Bearer $TOKEN" | jq .
     ```

  3. Grant the missing principal role, catalog role, or privilege (for example `TABLE_READ_DATA`, `TABLE_WRITE_DATA`, or `CATALOG_MANAGE_CONTENT`).
- **See also:** [Access Control]({{% relref "./managing-security/access-control" %}}), [Using the Polaris REST APIs with curl](/guides/rest-api/), [apache/polaris#5370](https://github.com/apache/polaris/issues/5370).
