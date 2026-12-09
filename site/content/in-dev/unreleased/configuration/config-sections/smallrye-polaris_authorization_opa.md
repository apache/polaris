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
title: smallrye-polaris_authorization_opa
build:
  list: never
  render: never
---

Configuration for OPA (Open Policy Agent) authorization. 

Multiple OPA connections ("tenants") can be configured. The unnamed tenant is configured directly under `polaris.authorization.opa.*` and is used by default. Named tenants are configured under `polaris.authorization.opa.<tenant-key>.*` and are selected per realm via `polaris.authorization.authorizer.<realm>.tenant-key`.

| Property | Default Value | Type | Description |
|----------|---------------|------|-------------|
| `polaris.authorization.opa.policy-uri` |  | `uri` |  |
| `polaris.authorization.opa.context-properties.`_`<name>`_ |  | `string` | Operator-defined static properties emitted verbatim in the OPA input under `context.properties`. Intended for values that identify the deployment, such as an environment or tier name. These values are visible to OPA and appear in its decision logs; do not use them for credentials. |
| `polaris.authorization.opa.auth.type` | `none` | `enum (NONE, BEARER)` | Type of authentication  |
| `polaris.authorization.opa.auth.bearer.static-token.value` |  | `string` | Static bearer token value  |
| `polaris.authorization.opa.auth.bearer.file-based.path` |  | `path` | Path to file containing bearer token  |
| `polaris.authorization.opa.auth.bearer.file-based.refresh-interval` |  | `duration` | How often to refresh file-based bearer tokens (defaults to 5 minutes if not specified)  |
| `polaris.authorization.opa.auth.bearer.file-based.jwt-expiration-refresh` |  | `boolean` | Whether to automatically detect JWT tokens and use their 'exp' field for refresh timing. If true and the token is a valid JWT with an 'exp' claim, the token will be refreshed based on the expiration time minus the buffer, rather than the fixed refresh interval. Defaults to true if not specified. |
| `polaris.authorization.opa.auth.bearer.file-based.jwt-expiration-buffer` |  | `duration` | Buffer time before JWT expiration to refresh the token. Only used when jwtExpirationRefresh is true and the token is a valid JWT. Defaults to 1 minute if not specified. |
| `polaris.authorization.opa.auth.bearer.file-based.initial-token-wait` |  | `duration` | How long to wait for the first token load before failing a request. Defaults to 5 seconds. |
| `polaris.authorization.opa.auth.bearer.file-based.refresh-retry-interval` |  | `duration` | How long to wait before retrying after a failed token refresh. Defaults to 1 second. |
| `polaris.authorization.opa.http.timeout` | `PT2S` | `duration` | Timeout applied to each HTTP phase (connect, pool lease, response) that does not set its own timeout. Each phase is bounded independently, not the request as a whole. |
| `polaris.authorization.opa.http.connect-timeout` |  | `duration` | Timeout for establishing the connection to the OPA server. Falls back to `timeout` when not set. |
| `polaris.authorization.opa.http.connection-request-timeout` |  | `duration` | Timeout for leasing a connection from the pool. Falls back to `timeout` when not set. |
| `polaris.authorization.opa.http.response-timeout` |  | `duration` | Timeout for reading the response from the OPA server. Falls back to `timeout` when not set. |
| `polaris.authorization.opa.http.verify-ssl` | `true` | `boolean` |  |
| `polaris.authorization.opa.http.trust-store-path` |  | `path` |  |
| `polaris.authorization.opa.http.trust-store-password` |  | `string` |  |
| `polaris.authorization.opa.`_`<tenant-key>`_`.policy-uri` |  | `uri` |  |
| `polaris.authorization.opa.`_`<tenant-key>`_`.context-properties.`_`<name>`_ |  | `string` | Operator-defined static properties emitted verbatim in the OPA input under `context.properties`. Intended for values that identify the deployment, such as an environment or tier name. These values are visible to OPA and appear in its decision logs; do not use them for credentials. |
| `polaris.authorization.opa.`_`<tenant-key>`_`.auth.type` | `none` | `enum (NONE, BEARER)` | Type of authentication  |
| `polaris.authorization.opa.`_`<tenant-key>`_`.auth.bearer.static-token.value` |  | `string` | Static bearer token value  |
| `polaris.authorization.opa.`_`<tenant-key>`_`.auth.bearer.file-based.path` |  | `path` | Path to file containing bearer token  |
| `polaris.authorization.opa.`_`<tenant-key>`_`.auth.bearer.file-based.refresh-interval` |  | `duration` | How often to refresh file-based bearer tokens (defaults to 5 minutes if not specified)  |
| `polaris.authorization.opa.`_`<tenant-key>`_`.auth.bearer.file-based.jwt-expiration-refresh` |  | `boolean` | Whether to automatically detect JWT tokens and use their 'exp' field for refresh timing. If true and the token is a valid JWT with an 'exp' claim, the token will be refreshed based on the expiration time minus the buffer, rather than the fixed refresh interval. Defaults to true if not specified. |
| `polaris.authorization.opa.`_`<tenant-key>`_`.auth.bearer.file-based.jwt-expiration-buffer` |  | `duration` | Buffer time before JWT expiration to refresh the token. Only used when jwtExpirationRefresh is true and the token is a valid JWT. Defaults to 1 minute if not specified. |
| `polaris.authorization.opa.`_`<tenant-key>`_`.auth.bearer.file-based.initial-token-wait` |  | `duration` | How long to wait for the first token load before failing a request. Defaults to 5 seconds. |
| `polaris.authorization.opa.`_`<tenant-key>`_`.auth.bearer.file-based.refresh-retry-interval` |  | `duration` | How long to wait before retrying after a failed token refresh. Defaults to 1 second. |
| `polaris.authorization.opa.`_`<tenant-key>`_`.http.timeout` | `PT2S` | `duration` | Timeout applied to each HTTP phase (connect, pool lease, response) that does not set its own timeout. Each phase is bounded independently, not the request as a whole. |
| `polaris.authorization.opa.`_`<tenant-key>`_`.http.connect-timeout` |  | `duration` | Timeout for establishing the connection to the OPA server. Falls back to `timeout` when not set. |
| `polaris.authorization.opa.`_`<tenant-key>`_`.http.connection-request-timeout` |  | `duration` | Timeout for leasing a connection from the pool. Falls back to `timeout` when not set. |
| `polaris.authorization.opa.`_`<tenant-key>`_`.http.response-timeout` |  | `duration` | Timeout for reading the response from the OPA server. Falls back to `timeout` when not set. |
| `polaris.authorization.opa.`_`<tenant-key>`_`.http.verify-ssl` | `true` | `boolean` |  |
| `polaris.authorization.opa.`_`<tenant-key>`_`.http.trust-store-path` |  | `path` |  |
| `polaris.authorization.opa.`_`<tenant-key>`_`.http.trust-store-password` |  | `string` |  |
