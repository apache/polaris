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
| `polaris.staged-credential-refresh.max-token-lifetime` | `PT24H` | `duration` |  |
| `polaris.staged-credential-refresh.allowed-clock-skew-seconds` | `5` | `long` |  |
| `polaris.staged-credential-refresh.active-key-id` |  | `string` |  |
| `polaris.staged-credential-refresh.private-key-file` |  | `path` |  |
| `polaris.staged-credential-refresh.public-key-files.`_`<name>`_ |  | `path` |  |
