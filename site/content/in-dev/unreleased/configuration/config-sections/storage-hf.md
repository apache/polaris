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
title: storage-hf
build:
  list: never
  render: never
---

| Property | Type | Kind | Description |
|----------|------|------|-------------|
| `hf.token` | `String` | credential | Hugging Face access token the client uses to read and write bucket files; unlike S3 keys, Git LFS and Xet, it is a long-lived token and cannot be scoped to a prefix of a bucket |
| `hf.endpoint` | `String` | config | Hugging Face Hub endpoint URL; emitted only when the server is configured with a non-default Hub |

