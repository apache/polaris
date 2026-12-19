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
title: smallrye-polaris_persistence_nosql
build:
  list: never
  render: never
---

Polaris persistence backend configuration.

| Property | Default Value | Type | Description |
|----------|---------------|------|-------------|
| `polaris.persistence.nosql.backend` |  | `string` | Name of the persistence backend to use.  |
| `polaris.persistence.nosql.reference-previous-head-count` | `20` | `int` |  |
| `polaris.persistence.nosql.max-index-stripes` | `20` | `int` |  |
| `polaris.persistence.nosql.max-embedded-index-size` | `32k` | `MemorySize` |  |
| `polaris.persistence.nosql.max-index-stripe-size` | `128k` | `MemorySize` |  |
| `polaris.persistence.nosql.retry.timeout` | `PT15S` | `duration` | Maximum allowed time until a retry-loop and commits (Committer#commit(CommitRetryable)) fails with a (`RetryTimeoutException`), defaults to "PT15S".  |
| `polaris.persistence.nosql.retry.retries` | `10000` | `int` | Maximum number of allowed retries, defaults to "10000".  |
| `polaris.persistence.nosql.retry.initial-sleep-lower` | `PT0.010S` | `duration` | Initial lower bound for a retry-sleep duration for the retry-loop, defaults to (`PT0.010S`). This value will be doubled after each retry, as long as (`#maxSleep()`) is not exceeded. A concrete sleep duration will be randomly chosen between the current lower and upper bounds. Must not be greater than the initial upper bound or the maximum retry-sleep duration. |
| `polaris.persistence.nosql.retry.initial-sleep-upper` | `PT0.020S` | `duration` | Initial upper bound for a retry-sleep duration for the retry-loop, defaults to (`PT0.020S`). This value will be doubled after each retry, as long as (`#maxSleep()`) is not exceeded. A concrete sleep duration will be randomly chosen between the current lower and upper bounds. |
| `polaris.persistence.nosql.retry.max-sleep` | `PT0.250S` | `duration` | Maximum retry-sleep duration, defaults to (`PT0.250S`).  |
| `polaris.persistence.nosql.retry.fair-retries` | `SLEEPING` | `enum (UNFAIR, SLEEPING)` | Without mitigation, very frequently started retry-loops running against highly contended resources can result in some retry-loops invocations never making any progress and eventually time out. <br><br>The default "fair retries type" helps in these scenarios with sacrificing the overall throughput too much. <br><br>Locally synchronized commits use a fair semaphore instead of fairness sleeps; conflict retry backoff still applies. |
| `polaris.persistence.nosql.bucketized-bulk-fetch-size` | `16` | `int` | The number of objects to fetch at once via (`Persistence#bucketizedBulkFetches(Stream,<br>Class)`).  |
| `polaris.persistence.nosql.max-serialized-value-size` | `350k` | `MemorySize` | The maximum size of a serialized value in a persisted database row.  |
| `polaris.persistence.nosql.preferred-index-write-version` | `1` | `int` | The serialization format version of new and rewritten NoSQL indexes, either `1` or `2`. Both versions can always be read. Indexes that already use version 2 keep using version 2. Only set this to `2` when all nodes, including the binaries for a potential rollback, can read version 2. |
