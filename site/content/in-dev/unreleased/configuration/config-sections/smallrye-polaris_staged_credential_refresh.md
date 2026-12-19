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
title: smallrye-polaris_staged_credential_refresh
build:
  list: never
  render: never
---

| Property | Default Value | Type | Description |
|----------|---------------|------|-------------|
| `polaris.staged-credential-refresh.max-token-lifetime` | `PT24H` | `duration` | Maximum lifetime of a staged location token.  |
| `polaris.staged-credential-refresh.allowed-clock-skew-seconds` | `5` | `long` | Clock skew allowed when checking a token's issuance time, in seconds.  |
| `polaris.staged-credential-refresh.active-key-id` |  | `string` | ID of the key that signs new staged location tokens.  |
| `polaris.staged-credential-refresh.private-key-file` |  | `path` | Path to the PKCS#8 PEM file for the active RSA private key.  |
| `polaris.staged-credential-refresh.public-key-files.`_`<name>`_ |  | `path` | Paths to PEM files for the RSA public keys, indexed by key ID.  |
| `polaris.staged-credential-refresh.active-encryption-key-id` |  | `string` | ID of the AES key that encrypts new staged location tokens.  |
| `polaris.staged-credential-refresh.encryption-key-files.`_`<name>`_ |  | `path` | Paths to files containing exactly 32 raw AES key bytes, indexed by key ID.  |
