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
title: NoSQL index formats
type: docs
weight: 205
---

NoSQL persistence stores ordered indexes, for example of the entities in a catalog, in a binary
format. Polaris can read two versions of this format:

* Version 1 is the original format.
* Version 2 divides an index into blocks and adds a directory of the blocks. This reduces the cost of
  reading few entries from large indexes and of updating them.

The configuration option `polaris.persistence.preferred-index-write-version` defines which version
is used to write new and changed indexes. It accepts `1` and `2` and defaults to `2`.

```properties
polaris.persistence.preferred-index-write-version=1
```

Changing the option does not convert stored indexes. Indexes are converted when they are changed,
so stored indexes can contain parts in both versions. Indexes in version 2 are never converted
back to version 1. A large index is stored as an embedded part and additional stripes. If the
embedded part already uses version 2, all changed and new parts of that index are written in
version 2, even if the option is set to `1`.

## Upgrades and rollbacks

Polaris versions older than 1.10 cannot read indexes in version 2. Polaris 1.10 writes version 1
by default, newer versions write version 2 by default.

When upgrading from a version older than 1.10, or when you may need to roll back to such a version:

1. Set the option to `1` and upgrade all Polaris nodes.
2. Make sure that you will not need to roll back to a version that cannot read version 2.
3. Set the option to `2`, or remove it, and restart the Polaris nodes.

Versions older than 1.10 do not start with this option in their configuration file, so remove it
when rolling back.

Setting the option back to `1` does not make the stored data readable by older Polaris versions.
