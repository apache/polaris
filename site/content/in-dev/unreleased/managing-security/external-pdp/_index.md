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
title: External Policy Decision Point
linkTitle: External PDP
type: docs
weight: 300
---

This section provides information about integrating Apache Polaris with external Policy Decision Points (PDPs) for authorization.

## Overview

By default, Apache Polaris uses an internal authorization system based on role-based access control (RBAC). For advanced use cases requiring external policy management, centralized authorization, or integration with existing policy infrastructure, Polaris supports integration with external Policy Decision Points (PDPs).

## What is a Policy Decision Point?

A Policy Decision Point (PDP) is a component that evaluates authorization requests against defined policies and returns authorization decisions (allow/deny). 

Organizations may choose to use an external PDP instead of Polaris's internal authorization in order to leverage a centralized policy store that manages authorization policies across multiple services and applications.

## Architecture

When using an external PDP, Polaris delegates authorization decisions as follows:

1. **Client request**: A client makes a request to Polaris (e.g., read a table)
2. **Authorization check**: Polaris sends an authorization request to the external PDP
3. **Policy evaluation**: The PDP evaluates the request against configured policies
4. **Decision**: The PDP returns an allow/deny decision
5. **Enforcement**: Polaris enforces the decision and proceeds or rejects the request

```
┌─────────┐          ┌─────────────┐         ┌──────────────┐
│ Client  │─────────>│   Polaris   │────────>│ External PDP │
│         │ Request  │             │ AuthZ   │              │
│         │          │             │ Request │              │
│         │<─────────│             │<────────│              │
│         │ Response │             │ Decision│              │
└─────────┘          └─────────────┘         └──────────────┘
```

## Available Implementations

Apache Polaris currently supports the following external PDP integrations:

- **[Open Policy Agent (OPA)]({{< relref "opa.md" >}})**: A general-purpose policy engine with a rich ecosystem and flexible policy language (Rego)
- **[Apache Ranger](https://ranger.apache.org/)**: Centralized policy management for Hadoop ecosystems. The `ranger` authorizer requires Ranger 2.8.0 or later; see the [Ranger extension setup instructions](https://github.com/apache/polaris/blob/main/extensions/auth/ranger/README.md).

## Configuration

To enable external PDP integration, set the following configuration property:

```properties
polaris.authorization.authorizer.type=<pdp-type>
```

Where `<pdp-type>` is the identifier for the PDP implementation (for example, `opa` or `ranger`). The default value is `internal`.

{{< alert note >}}
The `polaris.authorization.type` property used in previous releases is deprecated, but is still
honored when `polaris.authorization.authorizer.type` is not set.
{{< /alert >}}

### Per-realm Configuration

The authorizer can be overridden for individual realms, using the same pattern as the
authenticator configuration:

```properties
# Default authorizer for all realms
polaris.authorization.authorizer.type=internal

# Realm "realm1" uses OPA with the default OPA configuration
polaris.authorization.authorizer.realm1.type=opa

# Realm "realm2" uses OPA with the OPA configuration named "tenant2"
polaris.authorization.authorizer.realm2.type=opa
polaris.authorization.authorizer.realm2.tenant-key=tenant2
```

The optional `tenant-key` property selects a named configuration ("authorizer tenant") defined in
the PDP-specific configuration. When it is absent, the PDP's default configuration is used. Refer to
the specific PDP documentation for how to define named configurations, e.g.
[OPA tenants]({{< relref "opa.md#multiple-opa-tenants" >}}).

A realm that sets a `tenant-key` must also set its `type`. Polaris validates the authorizer
configuration of every realm listed in `polaris.realm-context.realms` at startup, and fails to start
if a realm refers to an unknown authorizer type or tenant key.

See the specific PDP documentation for detailed configuration options:

- [OPA Configuration]({{< relref "opa.md#configuration-reference" >}})
- [Ranger Configuration and service-definition setup](https://github.com/apache/polaris/blob/main/extensions/auth/ranger/README.md)
