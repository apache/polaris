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
title: smallrye-polaris_token_signing
build:
  list: never
  render: never
---

Cluster-wide token signing keys. Each feature selects a set by name.

| Property | Default Value | Type | Description |
|----------|---------------|------|-------------|
| `polaris.token-signing.key-sets.`_`<name>`_`.type` |  | `string` | Set to `pem` to load RSA keys from PEM files.  |
| `polaris.token-signing.key-sets.`_`<name>`_`.pem.active-key-id` |  | `string` | ID of the signing key. Omit together with the private key for verification only. |
| `polaris.token-signing.key-sets.`_`<name>`_`.pem.private-key-file` |  | `path` | Path to the unencrypted PKCS#8 RSA private key in PEM format.  |
| `polaris.token-signing.key-sets.`_`<name>`_`.pem.public-key-files.`_`<key-id>`_ |  | `path` | Paths to PEM-encoded RSA public keys (SubjectPublicKeyInfo), indexed by key ID.  |
