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
title: 'Retrying Iceberg table commits'
linkTitle: 'Iceberg table commit retries'
type: docs
weight: 465
---

If your request times out or Polaris reports an unknown commit state, **keep the files you wrote**.
The commit may have succeeded, and the table may already reference those files.
Before you retry, check whether Polaris supports idempotency keys for the operation and whether
your client sent one with the original request.

## Which operations support idempotency keys?

When idempotency is enabled on a native Polaris catalog, Polaris uses the key to recognize
retries of only three operations.

* Create a table directly (`stage-create: false`).
* Update an existing table.
* Commit a transaction that updates existing tables.

When Polaris recognizes the key on a retry, it returns a successful response without applying
the change again.

Starting in 1.11.0, the Iceberg Java REST client sends `Idempotency-Key` on mutation requests
when the catalog advertises support. Starting in 1.12.0, the client also uses the key to decide
whether to retry automatically. For example, if a table update receives `503 Service Unavailable`
without a `Retry-After` header, the client can resend the same request with the same key.

Polaris does not use idempotency keys to recognize retries of other mutations. These include
finishing a staged create, registering, dropping, or renaming a table, and changing views or
namespaces. Check the catalog state before retrying any of these operations, even if the client
sent a key. For example, the Java client sends a key when registering a table or replacing a view.

## Before you send the first request

Check whether your native Polaris catalog supports idempotency keys. For example, call
`GET /api/catalog/v1/config?warehouse=analytics` for the `analytics` catalog. If the response
includes `idempotency-key-lifetime`, generate a new UUIDv7 for each supported operation and send it
in the `Idempotency-Key` header, as specified by the
[Iceberg REST API](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/open-api/rest-catalog-open-api.yaml#L2255-L2260).
Keep the key and request body for retries. The advertised window starts when you first send the request.

Idempotency is off by default. Administrators can enable it with `polaris.idempotency.enabled`
and set the retry window with `polaris.idempotency.ttl` (default five minutes).

## Can I retry after a timeout?

If the original request had no key, the catalog's configuration response did not include
`idempotency-key-lifetime`, or the retry window has expired, **do not retry automatically**.
[Check what committed](#check-what-committed) first.
For a supported operation within the window, use the original request body and key.

* **Update an existing table.** If your request committed a change, the retry can return newer
  metadata from another writer. An update that changes no metadata records no key.
  If your update depended on a branch and the request omitted `assert-ref-snapshot-id`,
  check what committed before retrying if the branch may have changed.
* **Commit a transaction.** Polaris stores the key on every table that the transaction changed, and
  recognizes the retry as long as one of these tables still exists under the same name. If all of
  them may have been renamed, dropped, or recreated, check first. As with a single table, tables
  that the transaction left unchanged record no key.
* **Create a table directly** (`stage-create: false`). If someone may have renamed or dropped the
  table, check first. Polaris stores the key on the table. Once the name is free, a retry can create
  another table under that name. If the retry overlaps the first request, it can
  return `409 Conflict` even when the first request succeeds.

Finishing a staged create checks `assert-create` again if retried. If the first request created
the table, the retry can return `409 Conflict`. For either kind of create, a conflict alone
leaves the outcome uncertain.

## Check what committed

**For a create**, reload the table. If you have the UUID from a staged create, compare it with
the loaded table's UUID. The table name alone cannot tell you which request created it.

**If your write produces a new snapshot on the target branch**, load the table with `snapshots=all`.
Starting from the branch's current snapshot, follow the parent snapshots and look for the snapshot ID
from your original request. If you find it, the write succeeded, even if another writer has since
advanced the branch.

A missing snapshot ID is inconclusive. The original request may still be in progress, so reload
the table and check again.

If the outcome is still uncertain, keep the files and do not repeat the write. If the original
append succeeded, repeating it with a new snapshot ID can add the same data files twice.
